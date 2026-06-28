"""Pure-logic tests for the Remote Script (no live Ableton needed).

The Remote Script (RemoteScript/__init__.py) imports `_Framework.ControlSurface`
at module scope, which only exists inside Ableton Live's embedded Python. To test
its module-level parameter-validation helpers here, we install a minimal stub for
`_Framework` in sys.modules BEFORE importing the module, then exercise the pure
validation functions directly. No LOM, no socket, no Live involved.

These cover the P2 parameter validation: a bad pitch / index / tempo / note shape
is rejected with a ValidationError before any LOM call could run.
"""

import importlib.util
import json
import os
import sys
import types

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REMOTE_SCRIPT = os.path.join(REPO_ROOT, "RemoteScript", "__init__.py")


def _load_remote_script_module():
    """Import RemoteScript/__init__.py under a stubbed _Framework package."""
    if "_Framework" not in sys.modules:
        framework = types.ModuleType("_Framework")
        control_surface_mod = types.ModuleType("_Framework.ControlSurface")

        class _ControlSurfaceStub(object):
            def __init__(self, *a, **k):
                pass

        control_surface_mod.ControlSurface = _ControlSurfaceStub
        framework.ControlSurface = control_surface_mod
        sys.modules["_Framework"] = framework
        sys.modules["_Framework.ControlSurface"] = control_surface_mod

    spec = importlib.util.spec_from_file_location(
        "ableton_remote_script_under_test", REMOTE_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


rs = _load_remote_script_module()


# ── _validate_index ──────────────────────────────────────────────────────────

def test_validate_index_accepts_nonnegative_int():
    assert rs._validate_index(0, "i") == 0
    assert rs._validate_index(5, "i") == 5


def test_validate_index_rejects_negative_without_append():
    with pytest.raises(rs.ValidationError):
        rs._validate_index(-1, "i")


def test_validate_index_allows_append_sentinel():
    assert rs._validate_index(-1, "i", allow_append=True) == -1
    with pytest.raises(rs.ValidationError):
        rs._validate_index(-2, "i", allow_append=True)


def test_validate_index_rejects_non_int():
    for bad in (1.5, "3", None, [1]):
        with pytest.raises(rs.ValidationError):
            rs._validate_index(bad, "i")


def test_validate_index_rejects_bool():
    # bool is an int subclass; a JSON `true` must NOT be accepted as index 1.
    with pytest.raises(rs.ValidationError):
        rs._validate_index(True, "i")


# ── _validate_finite_number ──────────────────────────────────────────────────

def test_validate_finite_number_rejects_nan_inf():
    for bad in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(rs.ValidationError):
            rs._validate_finite_number(bad, "x")


def test_validate_finite_number_range_bounds():
    assert rs._validate_finite_number(120.0, "tempo",
                                      minimum=20.0, maximum=999.0) == 120.0
    with pytest.raises(rs.ValidationError):
        rs._validate_finite_number(10.0, "tempo", minimum=20.0, maximum=999.0)
    with pytest.raises(rs.ValidationError):
        rs._validate_finite_number(1500.0, "tempo", minimum=20.0, maximum=999.0)


def test_validate_finite_number_negative_guard():
    with pytest.raises(rs.ValidationError):
        rs._validate_finite_number(-1.0, "start_time", allow_negative=False)


def test_validate_finite_number_rejects_bool():
    with pytest.raises(rs.ValidationError):
        rs._validate_finite_number(True, "x")


# ── _validate_notes ──────────────────────────────────────────────────────────

def test_validate_notes_happy_path_returns_tuples():
    notes = [{"pitch": 60, "start_time": 0.0, "duration": 0.5,
              "velocity": 100, "mute": False}]
    out = rs._validate_notes(notes)
    assert out == [(60, 0.0, 0.5, 100.0, False)]


def test_validate_notes_defaults_applied():
    out = rs._validate_notes([{}])
    # upstream defaults: pitch 60, start 0.0, duration 0.25, velocity 100, mute F
    assert out == [(60, 0.0, 0.25, 100.0, False)]


def test_validate_notes_rejects_out_of_range_pitch():
    with pytest.raises(rs.ValidationError):
        rs._validate_notes([{"pitch": 200}])
    with pytest.raises(rs.ValidationError):
        rs._validate_notes([{"pitch": -1}])


def test_validate_notes_rejects_bad_velocity():
    with pytest.raises(rs.ValidationError):
        rs._validate_notes([{"pitch": 60, "velocity": 999}])


def test_validate_notes_rejects_nonpositive_duration():
    with pytest.raises(rs.ValidationError):
        rs._validate_notes([{"pitch": 60, "duration": 0.0}])


def test_validate_notes_rejects_negative_start():
    with pytest.raises(rs.ValidationError):
        rs._validate_notes([{"pitch": 60, "start_time": -1.0}])


def test_validate_notes_rejects_non_list_and_non_dict_items():
    with pytest.raises(rs.ValidationError):
        rs._validate_notes("notalist")
    with pytest.raises(rs.ValidationError):
        rs._validate_notes([42])


# ── _require_params_dict / _validate_string ──────────────────────────────────

def test_require_params_dict_rejects_non_dict():
    with pytest.raises(rs.ValidationError):
        rs._require_params_dict([1, 2, 3])
    assert rs._require_params_dict({"a": 1}) == {"a": 1}


def test_validate_string_empty_guard():
    assert rs._validate_string("ok", "name") == "ok"
    with pytest.raises(rs.ValidationError):
        rs._validate_string("", "path", allow_empty=False)
    with pytest.raises(rs.ValidationError):
        rs._validate_string(123, "name")


# ── _build_main_thread_task validates without touching the LOM ────────────────

def test_build_task_rejects_bad_tempo_before_lom():
    """A bad tempo must fail in validation, not by reaching a LOM call.

    We call _build_main_thread_task on a bare instance (no __init__), so if it
    tried to touch self._song it would AttributeError; instead it raises
    ValidationError purely from the params.
    """
    inst = rs.AbletonMCPLoopback.__new__(rs.AbletonMCPLoopback)
    with pytest.raises(rs.ValidationError):
        inst._build_main_thread_task("set_tempo", {"tempo": 5000.0})


def test_build_task_rejects_bad_index_before_lom():
    inst = rs.AbletonMCPLoopback.__new__(rs.AbletonMCPLoopback)
    with pytest.raises(rs.ValidationError):
        inst._build_main_thread_task("create_clip",
                                     {"track_index": -3, "clip_index": 0})


def test_build_task_returns_callable_for_valid_params():
    inst = rs.AbletonMCPLoopback.__new__(rs.AbletonMCPLoopback)
    task = inst._build_main_thread_task("set_tempo", {"tempo": 128.0})
    assert callable(task)


# ── _handle_client framing: oversized COMPLETE frame skipped, stream survives ─

class _FakeClient:
    """Scripted recv() client that records the frames the handler sends back."""

    def __init__(self, chunks):
        self._chunks = list(chunks)
        self.sent = []

    def settimeout(self, _t):
        pass

    def recv(self, _n):
        if self._chunks:
            return self._chunks.pop(0)
        return b""  # EOF — ends the handler loop

    def sendall(self, data):
        self.sent.append(data)

    def close(self):
        pass


def _handler_responses(client):
    out = []
    for blob in client.sent:
        for line in blob.split(b"\n"):
            if line.strip():
                out.append(json.loads(line.decode("utf-8")))
    return out


def _bare_instance():
    import threading
    inst = rs.AbletonMCPLoopback.__new__(rs.AbletonMCPLoopback)
    inst.running = True
    inst.log_message = lambda *a, **k: None
    inst.client_handlers = []
    inst._client_lock = threading.Lock()
    # Stub _process_command so we exercise ONLY framing, not the LOM.
    inst._process_command = lambda cmd: {
        "status": "success", "result": {"echo": cmd.get("type")}}
    return inst


def test_remote_script_skips_oversized_complete_frame_and_continues():
    """P3 cap-bypass fix (REMOTE SCRIPT side): a COMPLETE over-cap frame arriving
    in one recv() (with a newline already present) must be rejected with a
    'too large' error and SKIPPED, while a following valid frame in the same
    packet is still processed — the stream is not poisoned.
    """

    big_body = b'{"type":"x","junk":"' + b"a" * (rs.MAX_BUFFER_BYTES + 50)
    valid = json.dumps({"type": "get_session_info", "params": {}}).encode("utf-8")
    # Single packet: [over-cap body]\n[valid frame]\n
    packet = big_body + b"\n" + valid + b"\n"

    inst = _bare_instance()
    client = _FakeClient([packet])
    inst._handle_client(client)

    responses = _handler_responses(client)
    # The over-cap frame produced a 'too large' error, NOT a json-parse attempt.
    assert any(r.get("status") == "error" and "too large" in r.get("message", "").lower()
               for r in responses), responses
    # The trailing valid frame was still processed.
    assert any(r.get("status") == "success" and r.get("result", {}).get("echo") == "get_session_info"
               for r in responses), responses


def test_remote_script_accepts_exact_cap_complete_frame():
    """Boundary: a complete frame whose body is EXACTLY the cap is processed
    (the reject is strictly greater-than, guarding against off-by-one)."""

    # Build a valid command whose serialized length is exactly MAX_BUFFER_BYTES
    # by padding a param string.
    base = {"type": "set_track_name", "params": {"track_index": 0, "name": ""}}
    base_len = len(json.dumps(base).encode("utf-8"))
    pad = rs.MAX_BUFFER_BYTES - base_len
    assert pad >= 0
    base["params"]["name"] = "a" * pad
    body = json.dumps(base).encode("utf-8")
    assert len(body) == rs.MAX_BUFFER_BYTES

    inst = _bare_instance()
    client = _FakeClient([body + b"\n"])
    inst._handle_client(client)

    responses = _handler_responses(client)
    assert len(responses) == 1 and responses[0]["status"] == "success", responses
    assert responses[0]["result"]["echo"] == "set_track_name"
