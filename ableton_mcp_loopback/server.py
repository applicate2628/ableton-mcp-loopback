# ableton-mcp-loopback — stdio MCP server
#
# This module is a fork of ahujasid/ableton-mcp's `MCP_Server/server.py` (MIT).
# It is a stdio Model Context Protocol (MCP) server that connects, as a CLIENT,
# to the loopback-bound Remote Script socket (127.0.0.1:9877) running inside
# Ableton Live, and relays the full upstream LOM command surface.
#
# Differences from upstream:
#   - All telemetry is removed (no `record_startup`, no `@telemetry_tool` /
#     `@rich_telemetry_tool` decorators, no `user_prompt` parameter on any tool,
#     no supabase dependency).
#   - The connection target host is a HARD CONSTANT "127.0.0.1" (loopback). It is
#     not read from an env var. Only the port (ABLETON_PORT) is configurable, and
#     it is not a security boundary — the Remote Script binds 127.0.0.1 regardless.
#   - The full upstream tool surface is preserved (parity, minus the 0.0.0.0
#     exposure): session/track/clip/browser/arrangement tools.
#
# WIRE PROTOCOL (lockstep with RemoteScript/__init__.py): newline-delimited JSON.
# Each request/response is one JSON object serialized with json.dumps (which
# escapes any newline inside string values), terminated by a single b"\n". The
# reader buffers bytes, returns the first complete b"\n"-terminated frame, and
# bounds the buffer (MAX_BUFFER_BYTES). Both ends MUST be upgraded together —
# reload the Remote Script after upgrading this server, and vice versa.
#
# License: MIT (see LICENSE).

from mcp.server.fastmcp import FastMCP, Context
import socket
import json
import logging
import os
import threading
from dataclasses import dataclass, field
from contextlib import asynccontextmanager
from typing import AsyncIterator, Dict, Any, List, Union

# Connection target. The host is a HARD CONSTANT (loopback). The Remote Script
# binds 127.0.0.1 only, so connecting to anything else would never reach it; we
# do not expose a host override. The port is configurable for the rare case of a
# non-default Remote Script port, and is not a security boundary.
ABLETON_HOST = "127.0.0.1"
ABLETON_PORT = int(os.environ.get("ABLETON_PORT", "9877"))

# Framing / buffering limit. A single inbound response frame larger than this
# (with no terminating newline) is rejected so a misbehaving peer cannot grow the
# receive buffer without bound. Matches the Remote Script's MAX_BUFFER_BYTES so
# both ends agree on the cap.
MAX_BUFFER_BYTES = 1024 * 1024

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
)
logger = logging.getLogger("AbletonMCPLoopbackServer")


@dataclass
class AbletonConnection:
    host: str
    port: int
    sock: socket.socket = None
    # Bytes received past the end of one response frame are kept for the next
    # read so a server that pipelines (it does not today, but framing must be
    # robust regardless) never loses a trailing frame.
    _recv_buffer: bytes = b""
    # Serializes a full send→receive command/response pair on the shared socket.
    # FastMCP dispatches tool calls on a thread pool, so without this two tools
    # could interleave a write and a read on the same socket and cross their
    # responses. A reentrant lock is unnecessary — send_command never recurses.
    _io_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def connect(self) -> bool:
        """Connect to the Ableton Remote Script socket server"""
        if self.sock:
            return True

        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.settimeout(5.0)
            self.sock.connect((self.host, self.port))
            self.sock.settimeout(None)
            self._recv_buffer = b""
            logger.info(f"Connected to Ableton at {self.host}:{self.port}")
            return True
        except Exception as e:
            logger.error(
                f"Failed to connect to Ableton at {self.host}:{self.port}: {str(e)}"
            )
            self.sock = None
            return False

    def disconnect(self):
        """Disconnect from the Ableton Remote Script"""
        if self.sock:
            try:
                self.sock.close()
            except Exception as e:
                logger.error(f"Error disconnecting from Ableton: {str(e)}")
            finally:
                self.sock = None
                self._recv_buffer = b""

    def _reset_socket(self):
        """Best-effort close the current socket and clear all per-socket state.

        Every send_command error path used to set ``self.sock = None`` WITHOUT
        closing the old socket, leaking the file descriptor on each failure.
        Route every such path through this helper so the FD is released, the
        partial receive buffer is dropped, and the next call reconnects cleanly.
        """
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
        self.sock = None
        self._recv_buffer = b""

    def receive_frame(self, sock, buffer_size=8192) -> bytes:
        """Receive exactly one newline-delimited JSON frame.

        Reads until a b"\\n" boundary is seen, returns the bytes of the first
        complete frame (newline stripped), and retains any bytes after that
        newline in ``self._recv_buffer`` for the next call. The buffer is bounded
        by MAX_BUFFER_BYTES so a peer that never sends a newline cannot exhaust
        memory.
        """
        # A complete frame may already be buffered from a prior over-read.
        if b"\n" in self._recv_buffer:
            line, self._recv_buffer = self._recv_buffer.split(b"\n", 1)
            return self._check_frame_size(line)

        while True:
            # Guards the newline-LESS accumulation: a peer that never sends a
            # terminator cannot grow the buffer past the cap.
            if len(self._recv_buffer) > MAX_BUFFER_BYTES:
                self._recv_buffer = b""
                raise Exception(
                    f"Response frame exceeded {MAX_BUFFER_BYTES} bytes without "
                    f"a newline; dropping connection"
                )
            try:
                chunk = sock.recv(buffer_size)
            except socket.timeout:
                logger.warning("Socket timeout during framed receive")
                raise
            except (ConnectionError, BrokenPipeError, ConnectionResetError) as e:
                logger.error(f"Socket connection error during receive: {str(e)}")
                raise

            if not chunk:
                if not self._recv_buffer:
                    raise Exception(
                        "Connection closed before receiving any data")
                # Remote closed mid-frame: whatever is buffered is incomplete.
                raise Exception("Connection closed before a complete frame")

            self._recv_buffer += chunk
            if b"\n" in self._recv_buffer:
                line, self._recv_buffer = self._recv_buffer.split(b"\n", 1)
                return self._check_frame_size(line)

    def _check_frame_size(self, line: bytes) -> bytes:
        """Reject a COMPLETE frame whose body exceeds the cap.

        The newline-less guard in receive_frame only bounds accumulation; a
        single recv() that delivers ``<huge body>\\n`` produces a complete line
        over the cap that would otherwise be returned and parsed. Drop the rest
        of the buffer and raise so the oversized frame never reaches json.loads.
        """
        if len(line) > MAX_BUFFER_BYTES:
            self._recv_buffer = b""
            raise Exception(
                f"Response frame exceeded {MAX_BUFFER_BYTES} bytes; "
                f"dropping connection"
            )
        return line

    def send_command(self, command_type: str, params: Dict[str, Any] = None) -> Dict[str, Any]:
        """Send a command to Ableton and return the response.

        The whole send→receive pair runs under ``self._io_lock`` so concurrent
        tool calls cannot interleave on the shared socket.
        """
        with self._io_lock:
            if not self.sock and not self.connect():
                raise ConnectionError("Not connected to Ableton")

            command = {
                "type": command_type,
                "params": params or {},
            }

            # State-modifying commands get a wider socket timeout.
            is_modifying_command = command_type in [
                "create_midi_track", "set_track_name",
                "create_clip", "create_audio_clip",
                "add_notes_to_clip", "set_clip_name",
                "set_tempo", "fire_clip", "stop_clip",
                "start_playback", "stop_playback", "load_browser_item",
                "switch_to_arrangement_view", "set_current_song_time",
                "duplicate_session_clip_to_arrangement",
            ]

            # Commands whose main-thread work can take noticeably longer than the
            # default modifying-command budget (e.g. importing/decoding a large
            # audio file). Give them a wider socket timeout so we don't time out
            # before the Remote Script's own queue does.
            long_running_commands = {"create_audio_clip": 65.0}

            try:
                logger.info(
                    f"Sending command: {command_type} with params: {params}"
                )

                # Send the command as one newline-delimited frame. json.dumps
                # escapes any embedded newline, so the trailing b"\n" is the only
                # frame boundary.
                self.sock.sendall(
                    json.dumps(command).encode('utf-8') + b"\n")
                logger.info("Command sent, waiting for response...")

                if command_type in long_running_commands:
                    timeout = long_running_commands[command_type]
                else:
                    timeout = 15.0 if is_modifying_command else 10.0
                self.sock.settimeout(timeout)

                # Receive exactly one response frame.
                response_data = self.receive_frame(self.sock)
                logger.info(f"Received {len(response_data)} bytes of data")

                response = json.loads(response_data.decode('utf-8'))
                logger.info(
                    f"Response parsed, status: {response.get('status', 'unknown')}"
                )

                if response.get("status") == "error":
                    logger.error(f"Ableton error: {response.get('message')}")
                    raise Exception(
                        response.get("message", "Unknown error from Ableton")
                    )

                return response.get("result", {})
            except socket.timeout:
                logger.error(
                    "Socket timeout while waiting for response from Ableton")
                self._reset_socket()
                raise Exception("Timeout waiting for Ableton response")
            except (ConnectionError, BrokenPipeError, ConnectionResetError) as e:
                logger.error(f"Socket connection error: {str(e)}")
                self._reset_socket()
                raise Exception(f"Connection to Ableton lost: {str(e)}")
            except json.JSONDecodeError as e:
                logger.error(f"Invalid JSON response from Ableton: {str(e)}")
                if 'response_data' in locals() and response_data:
                    logger.error(
                        f"Raw response (first 200 bytes): {response_data[:200]}"
                    )
                self._reset_socket()
                raise Exception(f"Invalid response from Ableton: {str(e)}")
            except Exception as e:
                logger.error(f"Error communicating with Ableton: {str(e)}")
                self._reset_socket()
                raise Exception(f"Communication error with Ableton: {str(e)}")


@asynccontextmanager
async def server_lifespan(server: FastMCP) -> AsyncIterator[Dict[str, Any]]:
    """Manage server startup and shutdown lifecycle"""
    try:
        logger.info("ableton-mcp-loopback server starting up")

        try:
            get_ableton_connection()
            logger.info("Successfully connected to Ableton on startup")
        except Exception as e:
            logger.warning(f"Could not connect to Ableton on startup: {str(e)}")
            logger.warning("Make sure the Ableton Remote Script is running")

        yield {}
    finally:
        global _ableton_connection
        if _ableton_connection:
            logger.info("Disconnecting from Ableton on shutdown")
            _ableton_connection.disconnect()
            _ableton_connection = None
        logger.info("ableton-mcp-loopback server shut down")


# Create the MCP server with lifespan support
mcp = FastMCP(
    "AbletonMCPLoopback",
    lifespan=server_lifespan,
)

# Global connection for resources
_ableton_connection = None
# Guards creation/validation of the singleton connection so two concurrent tool
# calls don't each build (and leak) a connection. Distinct from the per-call IO
# lock inside AbletonConnection, which serializes send/receive on a live socket.
_connection_lock = threading.Lock()


def get_ableton_connection():
    """Get or create a persistent Ableton connection"""
    global _ableton_connection

    with _connection_lock:
        if _ableton_connection is not None and _ableton_connection.sock is not None:
            try:
                # Check if the socket is still alive by peeking for data.
                # MSG_PEEK + non-blocking raises BlockingIOError if alive but no
                # data, or returns b'' if the remote end has closed the connection.
                #
                # Hold the connection's IO lock for the peek: it temporarily
                # flips the socket to non-blocking, which would corrupt a
                # concurrent send_command read mid-flight if they overlapped.
                # The peek only inspects, never consumes (MSG_PEEK), so a frame
                # buffered by send_command is untouched.
                with _ableton_connection._io_lock:
                    _ableton_connection.sock.setblocking(False)
                    try:
                        data = _ableton_connection.sock.recv(1, socket.MSG_PEEK)
                        if data == b'':
                            raise ConnectionError("Remote end closed")
                    except BlockingIOError:
                        pass  # Socket is alive, just no data waiting — normal
                    finally:
                        try:
                            _ableton_connection.sock.setblocking(True)
                        except OSError:
                            pass
                return _ableton_connection
            except Exception as e:
                logger.warning(f"Existing connection is no longer valid: {str(e)}")
                try:
                    _ableton_connection.disconnect()
                except Exception:
                    pass
                _ableton_connection = None

        # Connection doesn't exist or is invalid, create a new one
        if _ableton_connection is None:
            max_attempts = 3
            for attempt in range(1, max_attempts + 1):
                try:
                    logger.info(
                        f"Connecting to Ableton at {ABLETON_HOST}:{ABLETON_PORT} "
                        f"(attempt {attempt}/{max_attempts})..."
                    )
                    _ableton_connection = AbletonConnection(
                        host=ABLETON_HOST, port=ABLETON_PORT
                    )
                    if _ableton_connection.connect():
                        logger.info("Created new persistent connection to Ableton")
                        return _ableton_connection
                    else:
                        _ableton_connection = None
                except Exception as e:
                    logger.error(f"Connection attempt {attempt} failed: {str(e)}")
                    if _ableton_connection:
                        _ableton_connection.disconnect()
                        _ableton_connection = None

                if attempt < max_attempts:
                    import time
                    time.sleep(1.0)

            # If we get here, all connection attempts failed
            if _ableton_connection is None:
                logger.error(
                    "Failed to connect to Ableton after multiple attempts")
                raise Exception(
                    "Could not connect to Ableton. "
                    "Make sure the Remote Script is running."
                )

        return _ableton_connection


# ── Core tool endpoints (full upstream surface, loopback, no telemetry) ─────

@mcp.tool()
def get_session_info(ctx: Context) -> str:
    """Get detailed information about the current Ableton session."""
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command("get_session_info")
        return json.dumps(result, indent=2)
    except Exception as e:
        logger.error(f"Error getting session info from Ableton: {str(e)}")
        return f"Error getting session info: {str(e)}"


@mcp.tool()
def get_track_info(ctx: Context, track_index: int) -> str:
    """
    Get detailed information about a specific track in Ableton.

    Parameters:
    - track_index: The index of the track to get information about
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command(
            "get_track_info", {"track_index": track_index}
        )
        return json.dumps(result, indent=2)
    except Exception as e:
        logger.error(f"Error getting track info from Ableton: {str(e)}")
        return f"Error getting track info: {str(e)}"


@mcp.tool()
def create_midi_track(ctx: Context, index: int = -1) -> str:
    """
    Create a new MIDI track in the Ableton session.

    Parameters:
    - index: The index to insert the track at (-1 = end of list)
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command("create_midi_track", {"index": index})
        return f"Created new MIDI track: {result.get('name', 'unknown')}"
    except Exception as e:
        logger.error(f"Error creating MIDI track: {str(e)}")
        return f"Error creating MIDI track: {str(e)}"


@mcp.tool()
def set_track_name(ctx: Context, track_index: int, name: str) -> str:
    """
    Set the name of a track.

    Parameters:
    - track_index: The index of the track to rename
    - name: The new name for the track
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command(
            "set_track_name", {"track_index": track_index, "name": name}
        )
        return f"Renamed track to: {result.get('name', name)}"
    except Exception as e:
        logger.error(f"Error setting track name: {str(e)}")
        return f"Error setting track name: {str(e)}"


@mcp.tool()
def create_clip(ctx: Context, track_index: int, clip_index: int, length: float = 4.0) -> str:
    """
    Create a new MIDI clip in the specified track and clip slot.

    Parameters:
    - track_index: The index of the track to create the clip in
    - clip_index: The index of the clip slot to create the clip in
    - length: The length of the clip in beats (default: 4.0)
    """
    try:
        ableton = get_ableton_connection()
        ableton.send_command("create_clip", {
            "track_index": track_index,
            "clip_index": clip_index,
            "length": length,
        })
        return (
            f"Created new clip at track {track_index}, slot {clip_index} "
            f"with length {length} beats"
        )
    except Exception as e:
        logger.error(f"Error creating clip: {str(e)}")
        return f"Error creating clip: {str(e)}"


@mcp.tool()
def create_audio_clip(ctx: Context, track_index: int, clip_index: int, path: str) -> str:
    """
    Create a new audio clip in an audio track's clip slot by importing a file.

    Requires Ableton Live 12.0.5 or newer — the underlying
    ClipSlot.create_audio_clip Live API was introduced in 12.0.5 and is not
    available in earlier 12.0.x releases.

    Parameters:
    - track_index: The index of the audio track to create the clip in
    - clip_index: The index of the clip slot to create the clip in
    - path: Absolute path to a supported audio file (e.g. a .wav). The target
      track must be an audio track and the clip slot must be empty.
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command("create_audio_clip", {
            "track_index": track_index,
            "clip_index": clip_index,
            "path": path,
        })
        return (
            f"Created audio clip '{result.get('name', 'clip')}' at track "
            f"{track_index}, slot {clip_index} "
            f"(length {result.get('length', '?')} beats)"
        )
    except Exception as e:
        logger.error(f"Error creating audio clip: {str(e)}")
        return f"Error creating audio clip: {str(e)}"


@mcp.tool()
def add_notes_to_clip(
    ctx: Context,
    track_index: int,
    clip_index: int,
    notes: List[Dict[str, Union[int, float, bool]]],
) -> str:
    """
    Add MIDI notes to a clip.

    Parameters:
    - track_index: The index of the track containing the clip
    - clip_index: The index of the clip slot containing the clip
    - notes: List of note dictionaries, each with pitch, start_time, duration,
      velocity, and mute
    """
    try:
        ableton = get_ableton_connection()
        ableton.send_command("add_notes_to_clip", {
            "track_index": track_index,
            "clip_index": clip_index,
            "notes": notes,
        })
        return (
            f"Added {len(notes)} notes to clip at track {track_index}, "
            f"slot {clip_index}"
        )
    except Exception as e:
        logger.error(f"Error adding notes to clip: {str(e)}")
        return f"Error adding notes to clip: {str(e)}"


@mcp.tool()
def set_clip_name(ctx: Context, track_index: int, clip_index: int, name: str) -> str:
    """
    Set the name of a clip.

    Parameters:
    - track_index: The index of the track containing the clip
    - clip_index: The index of the clip slot containing the clip
    - name: The new name for the clip
    """
    try:
        ableton = get_ableton_connection()
        ableton.send_command("set_clip_name", {
            "track_index": track_index,
            "clip_index": clip_index,
            "name": name,
        })
        return f"Renamed clip at track {track_index}, slot {clip_index} to '{name}'"
    except Exception as e:
        logger.error(f"Error setting clip name: {str(e)}")
        return f"Error setting clip name: {str(e)}"


@mcp.tool()
def set_tempo(ctx: Context, tempo: float) -> str:
    """
    Set the tempo of the Ableton session.

    Parameters:
    - tempo: The new tempo in BPM
    """
    try:
        ableton = get_ableton_connection()
        ableton.send_command("set_tempo", {"tempo": tempo})
        return f"Set tempo to {tempo} BPM"
    except Exception as e:
        logger.error(f"Error setting tempo: {str(e)}")
        return f"Error setting tempo: {str(e)}"


@mcp.tool()
def load_instrument_or_effect(ctx: Context, track_index: int, uri: str) -> str:
    """
    Load an instrument or effect onto a track using its URI.

    Parameters:
    - track_index: The index of the track to load the instrument on
    - uri: The URI of the instrument or effect to load (e.g.,
      'query:Synths#Instrument%20Rack:Bass:FileId_5116')
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command("load_browser_item", {
            "track_index": track_index,
            "item_uri": uri,
        })

        if result.get("loaded", False):
            new_devices = result.get("new_devices", [])
            if new_devices:
                return (
                    f"Loaded instrument with URI '{uri}' on track {track_index}. "
                    f"New devices: {', '.join(new_devices)}"
                )
            else:
                devices = result.get("devices_after", [])
                return (
                    f"Loaded instrument with URI '{uri}' on track {track_index}. "
                    f"Devices on track: {', '.join(devices)}"
                )
        else:
            return f"Failed to load instrument with URI '{uri}'"
    except Exception as e:
        logger.error(f"Error loading instrument by URI: {str(e)}")
        return f"Error loading instrument by URI: {str(e)}"


@mcp.tool()
def fire_clip(ctx: Context, track_index: int, clip_index: int) -> str:
    """
    Start playing a clip.

    Parameters:
    - track_index: The index of the track containing the clip
    - clip_index: The index of the clip slot containing the clip
    """
    try:
        ableton = get_ableton_connection()
        ableton.send_command("fire_clip", {
            "track_index": track_index,
            "clip_index": clip_index,
        })
        return f"Started playing clip at track {track_index}, slot {clip_index}"
    except Exception as e:
        logger.error(f"Error firing clip: {str(e)}")
        return f"Error firing clip: {str(e)}"


@mcp.tool()
def stop_clip(ctx: Context, track_index: int, clip_index: int) -> str:
    """
    Stop playing a clip.

    Parameters:
    - track_index: The index of the track containing the clip
    - clip_index: The index of the clip slot containing the clip
    """
    try:
        ableton = get_ableton_connection()
        ableton.send_command("stop_clip", {
            "track_index": track_index,
            "clip_index": clip_index,
        })
        return f"Stopped clip at track {track_index}, slot {clip_index}"
    except Exception as e:
        logger.error(f"Error stopping clip: {str(e)}")
        return f"Error stopping clip: {str(e)}"


@mcp.tool()
def start_playback(ctx: Context) -> str:
    """Start playing the Ableton session."""
    try:
        ableton = get_ableton_connection()
        ableton.send_command("start_playback")
        return "Started playback"
    except Exception as e:
        logger.error(f"Error starting playback: {str(e)}")
        return f"Error starting playback: {str(e)}"


@mcp.tool()
def stop_playback(ctx: Context) -> str:
    """Stop playing the Ableton session."""
    try:
        ableton = get_ableton_connection()
        ableton.send_command("stop_playback")
        return "Stopped playback"
    except Exception as e:
        logger.error(f"Error stopping playback: {str(e)}")
        return f"Error stopping playback: {str(e)}"


@mcp.tool()
def get_browser_tree(ctx: Context, category_type: str = "all") -> str:
    """
    Get a hierarchical tree of browser categories from Ableton.

    Parameters:
    - category_type: Type of categories to get ('all', 'instruments', 'sounds',
      'drums', 'audio_effects', 'midi_effects')
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command("get_browser_tree", {
            "category_type": category_type,
        })

        if "available_categories" in result and len(result.get("categories", [])) == 0:
            available_cats = result.get("available_categories", [])
            return (
                f"No categories found for '{category_type}'. "
                f"Available browser categories: {', '.join(available_cats)}"
            )

        total_folders = result.get("total_folders", 0)
        formatted_output = (
            f"Browser tree for '{category_type}' "
            f"(showing {total_folders} folders):\n\n"
        )

        def format_tree(item, indent=0):
            output = ""
            if item:
                prefix = "  " * indent
                name = item.get("name", "Unknown")
                path = item.get("path", "")
                has_more = item.get("has_more", False)

                output += f"{prefix}• {name}"
                if path:
                    output += f" (path: {path})"
                if has_more:
                    output += " [...]"
                output += "\n"

                for child in item.get("children", []):
                    output += format_tree(child, indent + 1)
            return output

        for category in result.get("categories", []):
            formatted_output += format_tree(category)
            formatted_output += "\n"

        return formatted_output
    except Exception as e:
        error_msg = str(e)
        if "Browser is not available" in error_msg:
            logger.error(f"Browser is not available in Ableton: {error_msg}")
            return (
                "Error: The Ableton browser is not available. Make sure Ableton "
                "Live is fully loaded and try again."
            )
        elif "Could not access Live application" in error_msg:
            logger.error(f"Could not access Live application: {error_msg}")
            return (
                "Error: Could not access the Ableton Live application. Make sure "
                "Ableton Live is running and the Remote Script is loaded."
            )
        else:
            logger.error(f"Error getting browser tree: {error_msg}")
            return f"Error getting browser tree: {error_msg}"


@mcp.tool()
def get_browser_items_at_path(ctx: Context, path: str) -> str:
    """
    Get browser items at a specific path in Ableton's browser.

    Parameters:
    - path: Path in the format "category/folder/subfolder" where category is one
      of the available browser categories in Ableton
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command("get_browser_items_at_path", {
            "path": path,
        })

        if "error" in result and "available_categories" in result:
            error = result.get("error", "")
            available_cats = result.get("available_categories", [])
            return (
                f"Error: {error}\n"
                f"Available browser categories: {', '.join(available_cats)}"
            )

        return json.dumps(result, indent=2)
    except Exception as e:
        error_msg = str(e)
        if "Browser is not available" in error_msg:
            logger.error(f"Browser is not available in Ableton: {error_msg}")
            return (
                "Error: The Ableton browser is not available. Make sure Ableton "
                "Live is fully loaded and try again."
            )
        elif "Could not access Live application" in error_msg:
            logger.error(f"Could not access Live application: {error_msg}")
            return (
                "Error: Could not access the Ableton Live application. Make sure "
                "Ableton Live is running and the Remote Script is loaded."
            )
        elif "Unknown or unavailable category" in error_msg:
            logger.error(f"Invalid browser category: {error_msg}")
            return (
                f"Error: {error_msg}. Please check the available categories "
                f"using get_browser_tree."
            )
        elif "Path part" in error_msg and "not found" in error_msg:
            logger.error(f"Path not found: {error_msg}")
            return f"Error: {error_msg}. Please check the path and try again."
        else:
            logger.error(f"Error getting browser items at path: {error_msg}")
            return f"Error getting browser items at path: {error_msg}"


@mcp.tool()
def load_drum_kit(ctx: Context, track_index: int, rack_uri: str, kit_path: str) -> str:
    """
    Load a drum rack and then load a specific drum kit into it.

    Parameters:
    - track_index: The index of the track to load on
    - rack_uri: The URI of the drum rack to load (e.g., 'Drums/Drum Rack')
    - kit_path: Path to the drum kit inside the browser (e.g.,
      'drums/acoustic/kit1')
    """
    try:
        ableton = get_ableton_connection()

        # Step 1: Load the drum rack
        result = ableton.send_command("load_browser_item", {
            "track_index": track_index,
            "item_uri": rack_uri,
        })

        if not result.get("loaded", False):
            return f"Failed to load drum rack with URI '{rack_uri}'"

        # Step 2: Get the drum kit items at the specified path
        kit_result = ableton.send_command("get_browser_items_at_path", {
            "path": kit_path,
        })

        if "error" in kit_result:
            return (
                f"Loaded drum rack but failed to find drum kit: "
                f"{kit_result.get('error')}"
            )

        # Step 3: Find a loadable drum kit
        kit_items = kit_result.get("items", [])
        loadable_kits = [
            item for item in kit_items if item.get("is_loadable", False)]

        if not loadable_kits:
            return (
                f"Loaded drum rack but no loadable drum kits found at "
                f"'{kit_path}'"
            )

        # Step 4: Load the first loadable kit
        kit_uri = loadable_kits[0].get("uri")
        ableton.send_command("load_browser_item", {
            "track_index": track_index,
            "item_uri": kit_uri,
        })

        return (
            f"Loaded drum rack and kit '{loadable_kits[0].get('name')}' on "
            f"track {track_index}"
        )
    except Exception as e:
        logger.error(f"Error loading drum kit: {str(e)}")
        return f"Error loading drum kit: {str(e)}"


# ── Arrangement view tools ──────────────────────────────────────────────────

@mcp.tool()
def switch_to_arrangement_view(ctx: Context) -> str:
    """Switch Ableton's main window to the Arrangement view."""
    try:
        ableton = get_ableton_connection()
        ableton.send_command("switch_to_arrangement_view")
        return "Switched to Arrangement view"
    except Exception as e:
        logger.error(f"Error switching to arrangement view: {str(e)}")
        return f"Error switching to arrangement view: {str(e)}"


@mcp.tool()
def set_arrangement_time(ctx: Context, time: float) -> str:
    """
    Move the arrangement playhead to a specific position.

    Parameters:
    - time: Position in beats from the start of the arrangement (e.g. 8.0 = bar 3
      in 4/4)
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command("set_current_song_time", {"time": time})
        return f"Playhead moved to beat {result.get('current_song_time', time)}"
    except Exception as e:
        logger.error(f"Error setting arrangement time: {str(e)}")
        return f"Error setting arrangement time: {str(e)}"


@mcp.tool()
def get_arrangement_clips(ctx: Context, track_index: int) -> str:
    """
    List all clips placed in the Arrangement timeline for a track.

    Returns each clip's name, start_time, end_time, length, and type.

    Parameters:
    - track_index: The index of the track to inspect
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command(
            "get_arrangement_clips", {"track_index": track_index})
        return json.dumps(result, indent=2)
    except Exception as e:
        logger.error(f"Error getting arrangement clips: {str(e)}")
        return f"Error getting arrangement clips: {str(e)}"


@mcp.tool()
def duplicate_to_arrangement(
    ctx: Context,
    track_index: int,
    clip_index: int,
    destination_time: float,
) -> str:
    """
    Copy a Session-view clip into the Arrangement timeline.

    Uses Live's track.duplicate_clip_to_arrangement() API (Live 11 / 12). The
    clip is placed at destination_time beats from the start of the arrangement on
    the same track it lives in.

    Typical workflow:
      1. create_clip / add_notes_to_clip to build a Session clip
      2. Call duplicate_to_arrangement once per bar/section you need
      3. Call switch_to_arrangement_view to confirm the result in Live

    Parameters:
    - track_index:       Index of the track that owns the Session clip
    - clip_index:        Index of the clip slot in that track (Session view)
    - destination_time:  Beat position in the arrangement to place the clip
                         (e.g. 0.0 = start, 8.0 = bar 3 in 4/4)
    """
    try:
        ableton = get_ableton_connection()
        result = ableton.send_command(
            "duplicate_session_clip_to_arrangement",
            {
                "track_index": track_index,
                "clip_index": clip_index,
                "destination_time": destination_time,
            }
        )
        clip_name = result.get("clip_name", "clip")
        track_name = result.get("track_name", f"track {track_index}")
        return (
            f"Duplicated '{clip_name}' from Session slot {clip_index} "
            f"on '{track_name}' to arrangement at beat {destination_time}"
        )
    except Exception as e:
        logger.error(f"Error duplicating clip to arrangement: {str(e)}")
        return f"Error duplicating clip to arrangement: {str(e)}"


# ── Main execution ───────────────────────────────────────────────────────────

def main():
    """Run the MCP server (stdio transport)."""
    mcp.run()


if __name__ == "__main__":
    main()
