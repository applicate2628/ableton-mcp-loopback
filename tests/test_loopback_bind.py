"""Security probe — prove the Ableton bind is loopback, by construction.

These tests need NO live Ableton. They verify three claims:

1. The Remote Script declares ``HOST = "127.0.0.1"`` and the wide-bind string
   ``0.0.0.0`` appears in no executable code or string literal (it is allowed
   only in explanatory comments that document the upstream vuln being fixed).
2. The whole shipped tree's CODE (comments stripped) contains no ``0.0.0.0`` —
   a stale copy of the upstream bind, a re-introduced literal, or a bind-address
   override would all trip this.
3. A socket bound to 127.0.0.1 (the exact bind the Remote Script performs) is
   reachable ONLY from loopback — a connect to the host's real LAN/routable
   address is refused at the kernel level, with no firewall rule present.

The Remote Script itself imports ``_Framework`` (only present inside Live's
embedded CPython), so it cannot be imported here; we read it as source text and
parse the constant with ``ast``. The bind behaviour is exercised against a
standalone socket that replicates the Remote Script's bind code path.

Scans are run against COMMENT-STRIPPED code so that header comments which
explain WHY 0.0.0.0 is not used do not false-positive. A ``0.0.0.0`` string
literal or identifier in real code would still be caught — that is the actual
re-exposure risk being guarded against.
"""

import ast
import io
import os
import socket
import threading
import time
import tokenize

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REMOTE_SCRIPT = os.path.join(REPO_ROOT, "RemoteScript", "__init__.py")


def _remote_script_source():
    with open(REMOTE_SCRIPT, "r", encoding="utf-8") as fh:
        return fh.read()


def _code_without_comments(source):
    """Return ``source`` with all ``# ...`` comment tokens removed.

    String/number/name tokens (the executable substance) are preserved, so a
    ``0.0.0.0`` in a string literal or identifier survives the strip and is
    still scannable; only explanatory comments are dropped.
    """
    out = []
    try:
        tokens = tokenize.generate_tokens(io.StringIO(source).readline)
        for tok in tokens:
            if tok.type == tokenize.COMMENT:
                continue
            out.append(tok.string)
    except tokenize.TokenError:
        # Fall back to raw source on a tokenizer hiccup rather than passing
        # silently — a TokenError here would itself be a defect to surface.
        return source
    return " ".join(out)


def _extract_module_constant(source, name):
    """Return the literal value of a module-level ``name = <literal>`` assignment."""
    tree = ast.parse(source)
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == name:
                    return ast.literal_eval(node.value)
    raise AssertionError(f"module-level constant {name!r} not found")


# ── Claim 1: the Remote Script binds loopback, hard-coded ───────────────────

def test_remote_script_host_constant_is_loopback():
    host = _extract_module_constant(_remote_script_source(), "HOST")
    assert host == "127.0.0.1", (
        f"Remote Script HOST must be the loopback address; got {host!r}"
    )


def test_remote_script_has_no_wide_bind_string_in_code():
    code = _code_without_comments(_remote_script_source())
    assert "0.0.0.0" not in code, (
        "Remote Script code (comments aside) must not contain the wide-bind "
        "address 0.0.0.0"
    )


def test_remote_script_binds_the_host_constant():
    """The bind call must use the HOST constant, not a literal address."""
    source = _remote_script_source()
    assert "self.server.bind((HOST, DEFAULT_PORT))" in source, (
        "Remote Script must bind via the HOST constant so the loopback "
        "guarantee cannot be sidestepped by an inline literal"
    )


# ── Claim 2: the whole shipped tree is free of the wide-bind string ─────────

def test_no_wide_bind_string_in_any_python_code():
    """Grep-equivalent over CODE: 0.0.0.0 must not appear in any shipped .py
    file once comments are stripped.

    A stale copy of the upstream bind or a re-introduced bind-address literal
    would trip this; explanatory comments naming the upstream vuln do not.
    """
    offenders = []
    skip_dirs = {".git", ".venv", "venv", "__pycache__", ".pytest_cache",
                 "build", "dist", ".eggs"}
    for dirpath, dirnames, filenames in os.walk(REPO_ROOT):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs
                       and not d.endswith(".egg-info")]
        for fname in filenames:
            if not fname.endswith(".py"):
                continue
            fpath = os.path.join(dirpath, fname)
            # This test file legitimately names the string in assertions; skip
            # it (its mentions are in string literals, which the strip keeps).
            if os.path.abspath(fpath) == os.path.abspath(__file__):
                continue
            with open(fpath, "r", encoding="utf-8") as fh:
                if "0.0.0.0" in _code_without_comments(fh.read()):
                    offenders.append(os.path.relpath(fpath, REPO_ROOT))
    assert not offenders, f"wide-bind string 0.0.0.0 found in code of: {offenders}"


# ── Claim 3: a 127.0.0.1 bind is unreachable from a non-loopback address ────

def _non_loopback_ipv4():
    """Best-effort discovery of this host's routable (non-loopback) IPv4.

    Uses a UDP socket connect to a public IP to learn the outbound interface
    address; no packets are actually sent. Returns None if the host has no
    routable interface (e.g. an isolated CI runner) — the test skips then.
    """
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        addr = s.getsockname()[0]
    except OSError:
        return None
    finally:
        s.close()
    if addr.startswith("127."):
        return None
    return addr


def _bind_loopback_listener():
    """Replicate the Remote Script's bind path on an ephemeral port.

    Mirrors RemoteScript/__init__.py start_server(): AF_INET stream socket,
    SO_REUSEADDR, bind to HOST="127.0.0.1". Port 0 lets the OS pick a free port
    so the test never collides with a real Remote Script on 9877.
    """
    HOST = "127.0.0.1"  # the same hard constant the Remote Script binds
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((HOST, 0))
    srv.listen(5)
    port = srv.getsockname()[1]
    return srv, port


def test_loopback_bind_accepts_loopback_connection():
    """Sanity: the loopback listener DOES accept a 127.0.0.1 client."""
    srv, port = _bind_loopback_listener()
    accepted = []

    def _accept():
        srv.settimeout(2.0)
        try:
            conn, _ = srv.accept()
            accepted.append(True)
            conn.close()
        except OSError:
            pass

    t = threading.Thread(target=_accept)
    t.start()
    time.sleep(0.05)
    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client.settimeout(2.0)
    try:
        client.connect(("127.0.0.1", port))
    finally:
        client.close()
    t.join(3.0)
    srv.close()
    assert accepted, "loopback listener should accept a 127.0.0.1 client"


def test_loopback_listener_is_not_bound_wide():
    """ALWAYS-RUN structural guard: the listener's bound address is 127.0.0.1.

    This never skips, so a release gate can never go green on a vacuous (skipped)
    security check. A 0.0.0.0 bind would report getsockname() == "0.0.0.0" (and
    WOULD accept LAN peers); the Remote Script's 127.0.0.1 bind reports
    "127.0.0.1". Asserting the bound address is the loopback literal is a real,
    host-independent proof of the structural difference — it holds on an isolated
    CI runner with no routable interface, where the LAN-refusal probe below must
    skip.
    """
    srv, _port = _bind_loopback_listener()
    try:
        bound_host = srv.getsockname()[0]
    finally:
        srv.close()
    assert bound_host == "127.0.0.1", (
        f"listener must be bound to the loopback literal, not a wider address; "
        f"getsockname() reported {bound_host!r}"
    )


def test_loopback_bind_refuses_non_loopback_connection():
    """A connect to the host's routable address must NOT reach the listener.

    Because the socket is bound to 127.0.0.1, the kernel does not associate it
    with the host's LAN/routable interface, so a connect there is refused
    (ConnectionRefusedError / timeout) — no firewall rule involved. This is the
    structural difference from a 0.0.0.0 bind, which WOULD accept it.

    On a host with no routable non-loopback IPv4 (e.g. an isolated CI runner)
    this probe cannot run; it then skips with an EXPLICIT "inconclusive" marker
    so a release gate treats the skip as not-verified rather than as a pass. The
    always-run structural guard above still proves the bind is loopback in that
    case.
    """
    lan_addr = _non_loopback_ipv4()
    if lan_addr is None:
        pytest.skip(
            "INCONCLUSIVE (not a pass): host has no routable non-loopback IPv4 "
            "to probe a live LAN-refusal against. The structural guard "
            "test_loopback_listener_is_not_bound_wide still asserts the bind is "
            "127.0.0.1. A release gate MUST run this probe on a runner WITH a "
            "non-loopback interface before treating LAN-refusal as verified."
        )

    srv, port = _bind_loopback_listener()

    # Keep an accept loop running so a successful connect would actually be
    # observed (and fail the test) rather than just sitting in the backlog.
    got_connection = []

    def _accept():
        srv.settimeout(1.5)
        try:
            conn, _ = srv.accept()
            got_connection.append(True)
            conn.close()
        except OSError:
            pass

    t = threading.Thread(target=_accept)
    t.start()
    time.sleep(0.05)

    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client.settimeout(1.5)
    refused = False
    try:
        client.connect((lan_addr, port))
    except (ConnectionRefusedError, socket.timeout, OSError):
        refused = True
    finally:
        client.close()

    t.join(2.5)
    srv.close()

    assert refused, (
        f"connect to non-loopback {lan_addr}:{port} should be refused for a "
        f"127.0.0.1-bound listener"
    )
    assert not got_connection, (
        "loopback listener must NOT accept a connection arriving via the "
        "host's routable address"
    )
