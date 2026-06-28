"""Socket framing tests for the MCP server (no live Ableton needed).

These exercise the newline-delimited JSON (NDJSON) framing on the server side
against a scripted fake socket. The Remote Script speaks the SAME framing; its
pure framing/validation logic is covered in test_remote_script_logic.py (it
cannot be imported here because it depends on Ableton's in-process _Framework).

Covered:
- a partial frame followed by the rest of the frame is assembled correctly;
- two frames in one recv() chunk are both delivered, in order;
- a malformed (non-JSON) frame is returned as bytes without poisoning the stream
  (the surrounding send_command surfaces the JSON error per call);
- an oversized frame with no newline is rejected once it crosses the cap;
- a full send_command() round-trip writes a newline-terminated request and reads
  exactly one response frame.
"""

import json
import socket

import pytest

from ableton_mcp_loopback.server import AbletonConnection, MAX_BUFFER_BYTES


class FakeSocket:
    """A socket stand-in that yields scripted recv() chunks and records sends."""

    def __init__(self, chunks, recv_exc=None, sendall_exc=None):
        # chunks: list of bytes objects to return from successive recv() calls.
        # An empty bytes object b"" simulates the peer closing the connection.
        # recv_exc / sendall_exc: if set, raise that exception from recv/sendall
        # to drive an error path.
        self._chunks = list(chunks)
        self._recv_exc = recv_exc
        self._sendall_exc = sendall_exc
        self.sent = []
        self.timeout = None
        self.closed = False

    def recv(self, _bufsize):
        if self._recv_exc is not None:
            raise self._recv_exc
        if not self._chunks:
            raise AssertionError(
                "recv() called more times than the test scripted")
        return self._chunks.pop(0)

    def sendall(self, data):
        if self._sendall_exc is not None:
            raise self._sendall_exc
        self.sent.append(data)

    def settimeout(self, t):
        self.timeout = t

    def setblocking(self, _flag):
        pass

    def close(self):
        self.closed = True


def _conn_with(chunks):
    conn = AbletonConnection(host="127.0.0.1", port=9877)
    conn.sock = FakeSocket(chunks)
    return conn


# ── receive_frame boundary handling ─────────────────────────────────────────

def test_partial_then_complete_frame_assembled():
    obj = {"status": "success", "result": {"ok": True}}
    body = json.dumps(obj).encode("utf-8")
    half = len(body) // 2
    # First recv delivers half the body (no newline); second delivers the rest
    # plus the terminating newline.
    conn = _conn_with([body[:half], body[half:] + b"\n"])
    frame = conn.receive_frame(conn.sock)
    assert json.loads(frame.decode("utf-8")) == obj


def test_two_frames_in_one_packet_both_parsed():
    a = {"status": "success", "result": {"n": 1}}
    b = {"status": "success", "result": {"n": 2}}
    packet = (
        json.dumps(a).encode("utf-8") + b"\n" +
        json.dumps(b).encode("utf-8") + b"\n"
    )
    conn = _conn_with([packet])
    first = conn.receive_frame(conn.sock)
    # The second frame must come from the retained buffer, NOT another recv().
    second = conn.receive_frame(conn.sock)
    assert json.loads(first.decode("utf-8")) == a
    assert json.loads(second.decode("utf-8")) == b


def test_malformed_frame_returned_without_poisoning_stream():
    # A malformed frame is returned as raw bytes; the caller's json.loads raises,
    # but the NEXT (valid) frame buffered behind it is still readable — the
    # stream is not poisoned by the bad frame.
    good = {"status": "success", "result": {"ok": True}}
    packet = b"{not valid json}\n" + json.dumps(good).encode("utf-8") + b"\n"
    conn = _conn_with([packet])

    bad_frame = conn.receive_frame(conn.sock)
    with pytest.raises(json.JSONDecodeError):
        json.loads(bad_frame.decode("utf-8"))

    # The good frame survives intact.
    good_frame = conn.receive_frame(conn.sock)
    assert json.loads(good_frame.decode("utf-8")) == good


def test_oversized_frame_without_newline_rejected():
    # One big chunk with NO newline, larger than the cap, must be rejected rather
    # than buffered without bound.
    big = b"x" * (MAX_BUFFER_BYTES + 10)
    conn = _conn_with([big])
    with pytest.raises(Exception) as exc:
        conn.receive_frame(conn.sock)
    assert "exceeded" in str(exc.value).lower()
    # Buffer is dropped so the connection state is reset.
    assert conn._recv_buffer == b""


def test_oversized_complete_frame_rejected_before_parse():
    # P3 cap-bypass fix (SERVER side): a single recv() delivering a COMPLETE
    # over-cap frame (<huge body>\n). The newline-less guard does NOT catch this
    # (the buffer already contains a newline), so the complete-frame size check
    # must reject the over-cap frame BEFORE json.loads. The server side is strict
    # request/response, so it RAISES (send_command then resets the socket); it
    # does not try to recover the connection. The Remote Script side, which
    # handles a stream of independent commands, instead SKIPS the over-cap frame
    # and keeps serving — covered in test_remote_script_logic /
    # the in-tree framing smoke. This test pins the server's reject-before-parse.
    big_body = b"x" * (MAX_BUFFER_BYTES + 1)        # one byte over the cap
    conn = _conn_with([big_body + b"\n"])

    with pytest.raises(Exception) as exc:
        conn.receive_frame(conn.sock)
    assert "exceeded" in str(exc.value).lower()
    # Buffer dropped so the (now-poisoned) connection state is reset.
    assert conn._recv_buffer == b""


def test_oversized_complete_frame_at_exact_cap_accepted():
    # Boundary: a complete frame whose body is EXACTLY the cap is accepted (the
    # check rejects strictly greater than the cap, not equal). Guards against an
    # off-by-one that would reject legitimate max-size frames.
    body = b'"' + b"a" * (MAX_BUFFER_BYTES - 2) + b'"'  # JSON string, len == cap
    assert len(body) == MAX_BUFFER_BYTES
    conn = _conn_with([body + b"\n"])
    frame = conn.receive_frame(conn.sock)
    assert frame == body


def test_connection_closed_before_any_data():
    conn = _conn_with([b""])  # immediate EOF
    with pytest.raises(Exception) as exc:
        conn.receive_frame(conn.sock)
    assert "closed" in str(exc.value).lower()


def test_connection_closed_mid_frame():
    conn = _conn_with([b'{"status":"success"', b""])  # partial then EOF
    with pytest.raises(Exception) as exc:
        conn.receive_frame(conn.sock)
    assert "closed before a complete frame" in str(exc.value).lower()


# ── send_command round-trip framing ─────────────────────────────────────────

def test_send_command_round_trip_framing():
    response = {"status": "success", "result": {"tempo": 120.0}}
    conn = _conn_with([json.dumps(response).encode("utf-8") + b"\n"])

    result = conn.send_command("get_session_info")

    assert result == {"tempo": 120.0}
    # Exactly one request frame was sent, and it is newline-terminated.
    assert len(conn.sock.sent) == 1
    sent = conn.sock.sent[0]
    assert sent.endswith(b"\n")
    # Exactly one trailing newline (the frame boundary), and the body parses.
    assert sent.count(b"\n") == 1
    req = json.loads(sent[:-1].decode("utf-8"))
    assert req == {"type": "get_session_info", "params": {}}


def test_send_command_error_status_raises():
    response = {"status": "error", "message": "Track index out of range"}
    conn = _conn_with([json.dumps(response).encode("utf-8") + b"\n"])
    with pytest.raises(Exception) as exc:
        conn.send_command("get_track_info", {"track_index": 99})
    assert "Track index out of range" in str(exc.value)


def test_send_command_request_body_has_no_raw_newline():
    # A param value containing a newline must be JSON-escaped, so the only raw
    # newline on the wire is the single frame terminator.
    response = {"status": "success", "result": {}}
    conn = _conn_with([json.dumps(response).encode("utf-8") + b"\n"])
    conn.send_command("set_track_name",
                      {"track_index": 0, "name": "line1\nline2"})
    sent = conn.sock.sent[0]
    assert sent.count(b"\n") == 1  # only the frame boundary


# ── send_command closes (does not leak) the socket on error paths ────────────

def test_send_command_closes_socket_on_timeout():
    # P3 socket-leak fix: a timeout error path must close() the old socket, not
    # just null it. (Previously the FD leaked on every failure.)
    failing = FakeSocket([], recv_exc=socket.timeout())
    conn = AbletonConnection(host="127.0.0.1", port=9877)
    conn.sock = failing
    with pytest.raises(Exception):
        conn.send_command("get_session_info")
    assert failing.closed is True, "old socket must be closed on the timeout path"
    assert conn.sock is None
    assert conn._recv_buffer == b""


def test_send_command_closes_socket_on_connection_error():
    failing = FakeSocket([], recv_exc=ConnectionResetError("peer reset"))
    conn = AbletonConnection(host="127.0.0.1", port=9877)
    conn.sock = failing
    with pytest.raises(Exception):
        conn.send_command("get_session_info")
    assert failing.closed is True, (
        "old socket must be closed on the connection-error path")
    assert conn.sock is None


def test_send_command_closes_socket_on_invalid_json():
    # A response frame that is not valid JSON drives the JSONDecodeError path.
    failing = FakeSocket([b"{not json}\n"])
    conn = AbletonConnection(host="127.0.0.1", port=9877)
    conn.sock = failing
    with pytest.raises(Exception):
        conn.send_command("get_session_info")
    assert failing.closed is True, (
        "old socket must be closed on the invalid-JSON path")
    assert conn.sock is None
    assert conn._recv_buffer == b""
