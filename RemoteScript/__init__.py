# -*- coding: utf-8 -*-
# ableton-mcp-loopback — Ableton Live MIDI Remote Script (loopback-bound)
#
# This Remote Script is a fork of ahujasid/ableton-mcp's
# `AbletonMCP_Remote_Script/__init__.py` (MIT). It runs inside Ableton Live's
# embedded CPython and exposes Live's Object Model (LOM) over a small
# JSON-over-TCP socket so an out-of-process MCP server can drive Live.
#
# SECURITY — loopback by construction, NOT by firewall convention:
#   The upstream script binds the listening socket to HOST = "0.0.0.0", which
#   accepts connections from ANY network interface — i.e. any peer on the LAN can
#   reach unauthenticated Ableton control. This fork binds HOST = "127.0.0.1" as a
#   HARD CONSTANT (no operator override, no bind-address config key, no env var).
#   The kernel then refuses any non-loopback peer at the socket layer; the listener
#   is unreachable from any address other than the local host, with no firewall
#   rule required. This is the structural fix for the upstream 0.0.0.0 exposure.
#
#   Residual: any LOCAL process can reach 127.0.0.1:9877 (the same posture as
#   every local stdio MCP server). That is documented in the project README.
#
# This fork also drops the upstream `user_prompt` telemetry parameter entirely —
# there is no telemetry in this build. The full upstream LOM command surface is
# preserved (session/track/clip/browser/arrangement); mutating commands are still
# scheduled on Live's main thread (LOM is not thread-safe).
#
# WIRE PROTOCOL (lockstep with ableton_mcp_loopback/server.py): newline-delimited
# JSON. Each message is one JSON object serialized with json.dumps (which escapes
# any newline inside string values), terminated by a single b"\n". The receiver
# buffers bytes, splits on b"\n", and parses each complete line as one frame. A
# malformed frame returns a structured error for THAT frame WITHOUT poisoning the
# stream; multiple frames in one TCP packet are each handled; the receive buffer
# is bounded (MAX_BUFFER_BYTES) so a peer cannot exhaust memory. The server speaks
# the SAME framing — both ends MUST be upgraded together (reload the Remote Script
# after upgrading the server, and vice versa).
#
# Targets Ableton Live 11 / 12 (CPython 3.7+). This file is Python 3 only; the
# former Python 2 compatibility shims have been removed.
#
# License: MIT (see LICENSE). Upstream copyright (c) 2025 Siddharth Ahuja is
# preserved in LICENSE alongside this fork's copyright.

from __future__ import absolute_import, print_function, unicode_literals

from _Framework.ControlSurface import ControlSurface
import os
import socket
import json
import math
import threading
import time
import traceback
import queue

# Constants for socket communication.
#
# HOST is a HARD CONSTANT. It is intentionally NOT read from any env var, config
# file, or operator override. Binding to 127.0.0.1 is the security guarantee of
# this fork; making it configurable would reintroduce the very exposure the fork
# exists to remove. Do not change this to "0.0.0.0" or any wider interface.
HOST = "127.0.0.1"
DEFAULT_PORT = 9877

# Framing / buffering limits. A single inbound frame larger than this (with no
# terminating newline) is rejected so a malformed or hostile peer cannot grow the
# receive buffer without bound. 1 MiB comfortably exceeds any legitimate command
# (the largest realistic payload is a long add_notes_to_clip note list).
MAX_BUFFER_BYTES = 1024 * 1024

# Finite per-recv timeout on an accepted client socket. The handler loops on this
# timeout so it stays responsive to self.running going False (clean shutdown) and
# never blocks forever on a half-open peer. (Upstream used settimeout(None).)
CLIENT_RECV_TIMEOUT = 1.0

# MIDI / Live value bounds used by parameter validation.
MIDI_MIN = 0
MIDI_MAX = 127
TEMPO_MIN = 20.0      # Live's tempo floor
TEMPO_MAX = 999.0     # Live's tempo ceiling


def create_instance(c_instance):
    """Create and return the AbletonMCPLoopback script instance"""
    return AbletonMCPLoopback(c_instance)


# ── Parameter validation ────────────────────────────────────────────────────
#
# Validation runs on the socket thread BEFORE any LOM call is scheduled. A bad
# value never reaches a LOM mutator (Live can crash / corrupt state on an
# out-of-range or wrong-typed value). On failure these helpers raise ValueError,
# which _process_command turns into a {"status":"error", ...} response.

class ValidationError(ValueError):
    """Raised when a command's params fail validation before any LOM call."""


def _require_params_dict(params):
    if not isinstance(params, dict):
        raise ValidationError("params must be a JSON object")
    return params


def _validate_index(value, name, allow_append=False):
    """An int >= 0, or -1 when allow_append (the documented append sentinel).

    bool is rejected explicitly — in Python ``isinstance(True, int)`` is True,
    so a JSON ``true`` would otherwise sneak through as the index 1.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError("%s must be an integer" % name)
    if allow_append and value == -1:
        return value
    if value < 0:
        floor = "-1" if allow_append else "0"
        raise ValidationError("%s must be >= %s" % (name, floor))
    return value


def _validate_finite_number(value, name, minimum=None, maximum=None,
                            allow_negative=True):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValidationError("%s must be a number" % name)
    value = float(value)
    if not math.isfinite(value):
        raise ValidationError("%s must be a finite number" % name)
    if not allow_negative and value < 0:
        raise ValidationError("%s must be >= 0" % name)
    if minimum is not None and value < minimum:
        raise ValidationError("%s must be >= %s" % (name, minimum))
    if maximum is not None and value > maximum:
        raise ValidationError("%s must be <= %s" % (name, maximum))
    return value


def _validate_string(value, name, allow_empty=True):
    if not isinstance(value, str):
        raise ValidationError("%s must be a string" % name)
    if not allow_empty and not value:
        raise ValidationError("%s must not be empty" % name)
    return value


def _validate_notes(notes):
    """Validate the add_notes_to_clip note list and return normalized tuples.

    Each note: pitch 0-127 int, start_time finite >= 0, duration finite > 0,
    velocity 0-127 (int or float), mute bool. Missing fields fall back to the
    upstream defaults; present fields are range-checked.
    """
    if not isinstance(notes, list):
        raise ValidationError("notes must be a list")
    live_notes = []
    for i, note in enumerate(notes):
        if not isinstance(note, dict):
            raise ValidationError("notes[%d] must be an object" % i)

        pitch = note.get("pitch", 60)
        if isinstance(pitch, bool) or not isinstance(pitch, int):
            raise ValidationError("notes[%d].pitch must be an integer" % i)
        if pitch < MIDI_MIN or pitch > MIDI_MAX:
            raise ValidationError(
                "notes[%d].pitch must be %d-%d" % (i, MIDI_MIN, MIDI_MAX))

        start_time = _validate_finite_number(
            note.get("start_time", 0.0), "notes[%d].start_time" % i,
            allow_negative=False)

        duration = _validate_finite_number(
            note.get("duration", 0.25), "notes[%d].duration" % i,
            allow_negative=False)
        if duration <= 0:
            raise ValidationError("notes[%d].duration must be > 0" % i)

        velocity = _validate_finite_number(
            note.get("velocity", 100), "notes[%d].velocity" % i,
            minimum=MIDI_MIN, maximum=MIDI_MAX)

        mute = note.get("mute", False)
        if not isinstance(mute, bool):
            raise ValidationError("notes[%d].mute must be a boolean" % i)

        live_notes.append((pitch, start_time, duration, velocity, mute))
    return live_notes


class AbletonMCPLoopback(ControlSurface):
    """Loopback-bound Ableton MCP Remote Script for Ableton Live"""

    def __init__(self, c_instance):
        """Initialize the control surface"""
        ControlSurface.__init__(self, c_instance)
        self.log_message("ableton-mcp-loopback Remote Script initializing...")

        # Socket server for communication
        self.server = None
        # Track (thread, socket) pairs so disconnect() can close client sockets
        # (waking blocked recv calls) and join the handler threads boundedly.
        self.client_handlers = []
        self._client_lock = threading.Lock()
        self.server_thread = None
        self.running = False

        # Cache the song reference for easier access
        self._song = self.song()

        # Start the socket server
        self.start_server()

        self.log_message("ableton-mcp-loopback initialized")

        # Show a message in Ableton
        self.show_message(
            "ableton-mcp-loopback: Listening on 127.0.0.1:" + str(DEFAULT_PORT)
        )

    def disconnect(self):
        """Called when Ableton closes or the control surface is removed"""
        self.log_message("ableton-mcp-loopback disconnecting...")
        self.running = False

        # Stop the server
        if self.server:
            try:
                self.server.close()
            except Exception:
                pass

        # Wait for the server thread to exit
        if self.server_thread and self.server_thread.is_alive():
            self.server_thread.join(1.0)

        # Close every accepted client socket (this wakes a handler blocked in
        # recv) then join the handler threads with a bounded timeout so a stuck
        # peer cannot wedge shutdown indefinitely.
        with self._client_lock:
            handlers = list(self.client_handlers)
            self.client_handlers = []
        for thread, sock in handlers:
            try:
                sock.close()
            except Exception:
                pass
        for thread, _sock in handlers:
            if thread.is_alive():
                thread.join(1.0)
                if thread.is_alive():
                    self.log_message(
                        "Client thread did not exit within join timeout")

        ControlSurface.disconnect(self)
        self.log_message("ableton-mcp-loopback disconnected")

    def start_server(self):
        """Start the loopback socket server in a separate thread"""
        try:
            self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            # Bind to the loopback address only. HOST is a hard constant
            # ("127.0.0.1"); a non-loopback peer is refused at the kernel level.
            self.server.bind((HOST, DEFAULT_PORT))
            self.server.listen(5)  # Allow up to 5 pending connections

            self.running = True
            self.server_thread = threading.Thread(target=self._server_thread)
            self.server_thread.daemon = True
            self.server_thread.start()

            self.log_message(
                "Server started on " + HOST + ":" + str(DEFAULT_PORT)
            )
        except Exception as e:
            self.log_message("Error starting server: " + str(e))
            self.show_message(
                "ableton-mcp-loopback: Error starting server - " + str(e)
            )

    def _server_thread(self):
        """Server thread implementation - handles client connections"""
        try:
            self.log_message("Server thread started")
            # Set a timeout to allow regular checking of running flag
            self.server.settimeout(1.0)

            while self.running:
                try:
                    # Accept connections with timeout
                    client, address = self.server.accept()
                    self.log_message("Connection accepted from " + str(address))
                    self.show_message("ableton-mcp-loopback: Client connected")

                    # Handle client in a separate thread
                    client_thread = threading.Thread(
                        target=self._handle_client,
                        args=(client,)
                    )
                    client_thread.daemon = True

                    # Register (thread, socket) BEFORE start so disconnect() can
                    # always find and close the socket. Prune dead handlers here.
                    with self._client_lock:
                        self.client_handlers = [
                            (t, s) for (t, s) in self.client_handlers
                            if t.is_alive()
                        ]
                        self.client_handlers.append((client_thread, client))
                    client_thread.start()

                except socket.timeout:
                    # No connection yet, just continue
                    continue
                except Exception as e:
                    if self.running:  # Only log if still running
                        self.log_message("Server accept error: " + str(e))
                    time.sleep(0.5)

            self.log_message("Server thread stopped")
        except Exception as e:
            self.log_message("Server thread error: " + str(e))

    def _send_frame(self, client, payload):
        """Serialize ``payload`` as one newline-delimited JSON frame and send it.

        json.dumps escapes any newline inside string values, so the body never
        contains a raw b"\\n"; the single trailing b"\\n" is the frame boundary.
        """
        line = json.dumps(payload).encode('utf-8') + b"\n"
        client.sendall(line)

    def _handle_client(self, client):
        """Handle communication with a connected client (NDJSON framing)."""
        self.log_message("Client handler started")
        # Finite recv timeout (not None): keeps the loop responsive to shutdown
        # and prevents a half-open peer from wedging the handler forever.
        client.settimeout(CLIENT_RECV_TIMEOUT)
        buffer = b''  # raw bytes; frames are split on b"\n", then UTF-8 decoded

        try:
            while self.running:
                try:
                    data = client.recv(8192)
                except socket.timeout:
                    # No data this interval — loop to re-check self.running.
                    continue
                except (ConnectionError, OSError) as e:
                    self.log_message("Client recv error: " + str(e))
                    break

                if not data:
                    # Client disconnected (clean EOF)
                    self.log_message("Client disconnected")
                    break

                buffer += data

                # Reject an oversized partial frame (no newline yet) so a peer
                # cannot grow the buffer without bound.
                if b"\n" not in buffer and len(buffer) > MAX_BUFFER_BYTES:
                    self.log_message(
                        "Inbound frame exceeded %d bytes without a newline; "
                        "dropping buffer" % MAX_BUFFER_BYTES)
                    try:
                        self._send_frame(client, {
                            "status": "error",
                            "message": "Frame too large (max %d bytes)"
                                       % MAX_BUFFER_BYTES,
                        })
                    except Exception:
                        break
                    buffer = b''
                    continue

                # Process every complete frame in the buffer; keep the trailing
                # partial (if any) for the next recv. Multiple frames in one TCP
                # packet are each handled here.
                while b"\n" in buffer:
                    line, buffer = buffer.split(b"\n", 1)
                    if not line.strip():
                        continue  # tolerate blank keep-alive lines
                    # The newline-less guard above only bounds accumulation; a
                    # single recv() can still deliver a COMPLETE frame
                    # (<huge body>\n) over the cap. Reject that frame here BEFORE
                    # json.loads, skipping just it — the rest of the buffer (the
                    # next valid frame) still processes, so the stream is not
                    # poisoned.
                    if len(line) > MAX_BUFFER_BYTES:
                        self.log_message(
                            "Inbound frame exceeded %d bytes; dropping it"
                            % MAX_BUFFER_BYTES)
                        try:
                            self._send_frame(client, {
                                "status": "error",
                                "message": "Frame too large (max %d bytes)"
                                           % MAX_BUFFER_BYTES,
                            })
                        except Exception:
                            pass
                        continue
                    self._dispatch_frame(client, line)

        except Exception as e:
            self.log_message("Error in client handler: " + str(e))
            self.log_message(traceback.format_exc())
        finally:
            try:
                client.close()
            except Exception:
                pass
            # Deregister this handler so disconnect() doesn't try to re-close it.
            with self._client_lock:
                self.client_handlers = [
                    (t, s) for (t, s) in self.client_handlers
                    if s is not client
                ]
            self.log_message("Client handler stopped")

    def _dispatch_frame(self, client, line):
        """Parse one frame, process it, and send exactly one response frame.

        A malformed frame returns a structured error for THAT frame and does NOT
        poison the connection — the next frame is still processed.
        """
        try:
            command = json.loads(line.decode('utf-8'))
        except (ValueError, UnicodeDecodeError) as e:
            self.log_message("Malformed frame rejected: " + str(e))
            try:
                self._send_frame(client, {
                    "status": "error",
                    "message": "Malformed JSON frame: " + str(e),
                })
            except Exception:
                pass
            return

        if not isinstance(command, dict):
            try:
                self._send_frame(client, {
                    "status": "error",
                    "message": "Each frame must be a JSON object",
                })
            except Exception:
                pass
            return

        self.log_message(
            "Received command: " + str(command.get("type", "unknown")))
        response = self._process_command(command)
        try:
            self._send_frame(client, response)
        except Exception as e:
            self.log_message("Failed to send response: " + str(e))

    def _process_command(self, command):
        """Process a command from the client and return a response dict.

        Parameters are validated on this (socket) thread BEFORE any LOM call is
        scheduled, so a malformed value can never reach a LOM mutator.
        """
        command_type = command.get("type", "")
        params = command.get("params", {})

        response = {
            "status": "success",
            "result": {},
        }

        try:
            params = _require_params_dict(params)

            # ── Read-only commands run directly on the socket thread ──────────
            if command_type == "get_session_info":
                response["result"] = self._get_session_info()
            elif command_type == "get_track_info":
                track_index = _validate_index(
                    params.get("track_index", 0), "track_index")
                response["result"] = self._get_track_info(track_index)
            elif command_type == "get_browser_tree":
                category_type = _validate_string(
                    params.get("category_type", "all"), "category_type")
                response["result"] = self.get_browser_tree(category_type)
            elif command_type == "get_browser_items_at_path":
                path = _validate_string(params.get("path", ""), "path")
                response["result"] = self.get_browser_items_at_path(path)
            elif command_type == "get_arrangement_clips":
                track_index = _validate_index(
                    params.get("track_index", 0), "track_index")
                response["result"] = self._get_arrangement_clips(track_index)

            # ── Mutating commands MUST run on Live's main thread ─────────────
            elif command_type in [
                "create_midi_track", "set_track_name",
                "create_clip", "create_audio_clip",
                "add_notes_to_clip", "set_clip_name",
                "set_tempo", "fire_clip", "stop_clip",
                "start_playback", "stop_playback", "load_browser_item",
                "switch_to_arrangement_view", "set_current_song_time",
                "duplicate_session_clip_to_arrangement",
            ]:
                # Validate + bind args on THIS thread, then capture them in the
                # closure. A ValidationError raised here propagates to the
                # except below as a clean error response — never a LOM call.
                task = self._build_main_thread_task(command_type, params)

                response_queue = queue.Queue()

                def main_thread_task():
                    try:
                        result = task()
                        response_queue.put(
                            {"status": "success", "result": result})
                    except Exception as e:
                        self.log_message(
                            "Error in main thread task: " + str(e))
                        self.log_message(traceback.format_exc())
                        response_queue.put(
                            {"status": "error", "message": str(e)})

                # Schedule the task to run on the main thread
                try:
                    self.schedule_message(0, main_thread_task)
                except AssertionError:
                    # Already on the main thread — execute directly
                    main_thread_task()

                # create_audio_clip can take noticeably longer on the main
                # thread (it decodes/imports an audio file); give it headroom.
                long_running = {"create_audio_clip": 60.0}
                queue_timeout = long_running.get(command_type, 10.0)
                try:
                    task_response = response_queue.get(timeout=queue_timeout)
                    if task_response.get("status") == "error":
                        response["status"] = "error"
                        response["message"] = task_response.get(
                            "message", "Unknown error")
                    else:
                        response["result"] = task_response.get("result", {})
                except queue.Empty:
                    response["status"] = "error"
                    response["message"] = (
                        "Timeout waiting for operation to complete")
            else:
                response["status"] = "error"
                response["message"] = "Unknown command: " + str(command_type)
        except Exception as e:
            self.log_message("Error processing command: " + str(e))
            self.log_message(traceback.format_exc())
            response["status"] = "error"
            response["message"] = str(e)

        return response

    def _build_main_thread_task(self, command_type, params):
        """Validate params and return a zero-arg callable that runs the LOM op.

        Validation happens HERE (socket thread). The returned closure performs
        only the already-validated LOM call on the main thread.
        """
        if command_type == "create_midi_track":
            index = _validate_index(
                params.get("index", -1), "index", allow_append=True)
            return lambda: self._create_midi_track(index)

        if command_type == "set_track_name":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            name = _validate_string(params.get("name", ""), "name")
            return lambda: self._set_track_name(track_index, name)

        if command_type == "create_clip":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            clip_index = _validate_index(
                params.get("clip_index", 0), "clip_index")
            length = _validate_finite_number(
                params.get("length", 4.0), "length", allow_negative=False)
            if length <= 0:
                raise ValidationError("length must be > 0")
            return lambda: self._create_clip(track_index, clip_index, length)

        if command_type == "create_audio_clip":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            clip_index = _validate_index(
                params.get("clip_index", 0), "clip_index")
            path = _validate_string(
                params.get("path", ""), "path", allow_empty=False)
            return lambda: self._create_audio_clip(
                track_index, clip_index, path)

        if command_type == "add_notes_to_clip":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            clip_index = _validate_index(
                params.get("clip_index", 0), "clip_index")
            live_notes = _validate_notes(params.get("notes", []))
            note_count = len(live_notes)
            return lambda: self._add_notes_to_clip(
                track_index, clip_index, live_notes, note_count)

        if command_type == "set_clip_name":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            clip_index = _validate_index(
                params.get("clip_index", 0), "clip_index")
            name = _validate_string(params.get("name", ""), "name")
            return lambda: self._set_clip_name(track_index, clip_index, name)

        if command_type == "set_tempo":
            tempo = _validate_finite_number(
                params.get("tempo", 120.0), "tempo",
                minimum=TEMPO_MIN, maximum=TEMPO_MAX)
            return lambda: self._set_tempo(tempo)

        if command_type == "fire_clip":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            clip_index = _validate_index(
                params.get("clip_index", 0), "clip_index")
            return lambda: self._fire_clip(track_index, clip_index)

        if command_type == "stop_clip":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            clip_index = _validate_index(
                params.get("clip_index", 0), "clip_index")
            return lambda: self._stop_clip(track_index, clip_index)

        if command_type == "start_playback":
            return lambda: self._start_playback()

        if command_type == "stop_playback":
            return lambda: self._stop_playback()

        if command_type == "load_browser_item":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            item_uri = _validate_string(
                params.get("item_uri", ""), "item_uri", allow_empty=False)
            return lambda: self._load_browser_item(track_index, item_uri)

        if command_type == "switch_to_arrangement_view":
            return lambda: self._switch_to_arrangement_view()

        if command_type == "set_current_song_time":
            time_val = _validate_finite_number(
                params.get("time", 0.0), "time", allow_negative=False)
            return lambda: self._set_current_song_time(time_val)

        if command_type == "duplicate_session_clip_to_arrangement":
            track_index = _validate_index(
                params.get("track_index", 0), "track_index")
            clip_index = _validate_index(
                params.get("clip_index", 0), "clip_index")
            destination_time = _validate_finite_number(
                params.get("destination_time", 0.0), "destination_time",
                allow_negative=False)
            return lambda: self._duplicate_session_clip_to_arrangement(
                track_index, clip_index, destination_time)

        # Should be unreachable: the caller already gated command_type against
        # the same list. Fail closed rather than scheduling an unknown op.
        raise ValidationError("Unknown mutating command: " + str(command_type))

    # ── Command implementations ────────────────────────────────────────────

    def _safe_song_property(self, attr, cast, default):
        """Read self._song.<attr> with cast, returning default on common
        failures. Catches only narrow exceptions so genuine bugs still
        surface."""
        try:
            return cast(getattr(self._song, attr))
        except (AttributeError, TypeError, ValueError):
            return default

    def _get_session_info(self):
        """Get information about the current session"""
        try:
            result = {
                "tempo": self._song.tempo,
                "signature_numerator": self._song.signature_numerator,
                "signature_denominator": self._song.signature_denominator,
                "track_count": len(self._song.tracks),
                "return_track_count": len(self._song.return_tracks),
                "master_track": {
                    "name": "Master",
                    "volume": self._song.master_track.mixer_device.volume.value,
                    "panning": self._song.master_track.mixer_device.panning.value,
                },
                # Transport / playback state. Each property is read via
                # _safe_song_property so an attribute missing on a given Live
                # version falls back to its default rather than breaking the
                # response shape.
                "is_playing":        self._safe_song_property("is_playing",        bool,  False),
                "current_song_time": self._safe_song_property("current_song_time", float, 0.0),
                "song_length":       self._safe_song_property("song_length",       float, 0.0),
                "loop":              self._safe_song_property("loop",              bool,  False),
                "loop_start":        self._safe_song_property("loop_start",        float, 0.0),
                "loop_length":       self._safe_song_property("loop_length",       float, 0.0),
            }
            return result
        except Exception as e:
            self.log_message("Error getting session info: " + str(e))
            raise

    def _get_track_info(self, track_index):
        """Get information about a track"""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            # Get clip slots
            clip_slots = []
            for slot_index, slot in enumerate(track.clip_slots):
                clip_info = None
                if slot.has_clip:
                    clip = slot.clip
                    clip_info = {
                        "name": clip.name,
                        "length": clip.length,
                        "is_playing": clip.is_playing,
                        "is_recording": clip.is_recording,
                    }

                clip_slots.append({
                    "index": slot_index,
                    "has_clip": slot.has_clip,
                    "clip": clip_info,
                })

            # Get devices
            devices = []
            for device_index, device in enumerate(track.devices):
                devices.append({
                    "index": device_index,
                    "name": device.name,
                    "class_name": device.class_name,
                    "type": self._get_device_type(device),
                })

            result = {
                "index": track_index,
                "name": track.name,
                "is_audio_track": track.has_audio_input,
                "is_midi_track": track.has_midi_input,
                "mute": track.mute,
                "solo": track.solo,
                "arm": track.arm,
                "volume": track.mixer_device.volume.value,
                "panning": track.mixer_device.panning.value,
                "clip_slots": clip_slots,
                "devices": devices,
            }
            return result
        except Exception as e:
            self.log_message("Error getting track info: " + str(e))
            raise

    def _create_midi_track(self, index):
        """Create a new MIDI track at the specified index"""
        try:
            self._song.create_midi_track(index)

            new_track_index = (
                len(self._song.tracks) - 1 if index == -1 else index
            )
            new_track = self._song.tracks[new_track_index]

            result = {
                "index": new_track_index,
                "name": new_track.name,
            }
            return result
        except Exception as e:
            self.log_message("Error creating MIDI track: " + str(e))
            raise

    def _set_track_name(self, track_index, name):
        """Set the name of a track"""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]
            track.name = name

            result = {
                "name": track.name,
            }
            return result
        except Exception as e:
            self.log_message("Error setting track name: " + str(e))
            raise

    def _create_clip(self, track_index, clip_index, length):
        """Create a new MIDI clip in the specified track and clip slot"""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            if clip_index < 0 or clip_index >= len(track.clip_slots):
                raise IndexError("Clip index out of range")

            clip_slot = track.clip_slots[clip_index]

            if clip_slot.has_clip:
                raise Exception("Clip slot already has a clip")

            clip_slot.create_clip(length)

            result = {
                "name": clip_slot.clip.name,
                "length": clip_slot.clip.length,
            }
            return result
        except Exception as e:
            self.log_message("Error creating clip: " + str(e))
            raise

    def _create_audio_clip(self, track_index, clip_index, path):
        """Create an audio clip in an audio track clip slot by importing a file.

        Requires Ableton Live 12.0.5 or newer (the underlying
        ClipSlot.create_audio_clip Live API was introduced in 12.0.5 — it is
        not available in earlier 12.0.x releases).
        """
        try:
            if not path:
                raise ValueError("Audio file path is required")

            if not os.path.isabs(path):
                raise ValueError(
                    "Audio file path must be absolute (got: %s)" % path)

            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            # Must be an audio track. Audio tracks expose audio input; MIDI
            # tracks don't. Reject MIDI / return tracks up front so the caller
            # gets a clear error instead of a Live API exception.
            if getattr(track, "has_midi_input", False) or \
                    not getattr(track, "has_audio_input", True):
                raise ValueError("Track %d is not an audio track" % track_index)

            if clip_index < 0 or clip_index >= len(track.clip_slots):
                raise IndexError("Clip index out of range")

            clip_slot = track.clip_slots[clip_index]

            if clip_slot.has_clip:
                raise Exception("Clip slot already has a clip")

            if not hasattr(clip_slot, "create_audio_clip"):
                raise Exception(
                    "ClipSlot.create_audio_clip is unavailable in this Ableton "
                    "Live version. Requires Live 12.0.5 or newer."
                )

            clip_slot.create_audio_clip(path)

            result = {
                "name": clip_slot.clip.name,
                "length": clip_slot.clip.length,
                "is_audio_clip": clip_slot.clip.is_audio_clip,
            }
            return result
        except Exception as e:
            self.log_message("Error creating audio clip: " + str(e))
            raise

    def _add_notes_to_clip(self, track_index, clip_index, live_notes,
                           note_count):
        """Add already-validated MIDI notes (tuples) to a clip."""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            if clip_index < 0 or clip_index >= len(track.clip_slots):
                raise IndexError("Clip index out of range")

            clip_slot = track.clip_slots[clip_index]

            if not clip_slot.has_clip:
                raise Exception("No clip in slot")

            clip = clip_slot.clip
            clip.set_notes(tuple(live_notes))

            result = {
                "note_count": note_count,
            }
            return result
        except Exception as e:
            self.log_message("Error adding notes to clip: " + str(e))
            raise

    def _set_clip_name(self, track_index, clip_index, name):
        """Set the name of a clip"""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            if clip_index < 0 or clip_index >= len(track.clip_slots):
                raise IndexError("Clip index out of range")

            clip_slot = track.clip_slots[clip_index]

            if not clip_slot.has_clip:
                raise Exception("No clip in slot")

            clip = clip_slot.clip
            clip.name = name

            result = {
                "name": clip.name,
            }
            return result
        except Exception as e:
            self.log_message("Error setting clip name: " + str(e))
            raise

    def _set_tempo(self, tempo):
        """Set the tempo of the session"""
        try:
            self._song.tempo = tempo

            result = {
                "tempo": self._song.tempo,
            }
            return result
        except Exception as e:
            self.log_message("Error setting tempo: " + str(e))
            raise

    def _fire_clip(self, track_index, clip_index):
        """Fire a clip"""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            if clip_index < 0 or clip_index >= len(track.clip_slots):
                raise IndexError("Clip index out of range")

            clip_slot = track.clip_slots[clip_index]

            if not clip_slot.has_clip:
                raise Exception("No clip in slot")

            clip_slot.fire()

            result = {
                "fired": True,
            }
            return result
        except Exception as e:
            self.log_message("Error firing clip: " + str(e))
            raise

    def _stop_clip(self, track_index, clip_index):
        """Stop a clip"""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            if clip_index < 0 or clip_index >= len(track.clip_slots):
                raise IndexError("Clip index out of range")

            clip_slot = track.clip_slots[clip_index]

            clip_slot.stop()

            result = {
                "stopped": True,
            }
            return result
        except Exception as e:
            self.log_message("Error stopping clip: " + str(e))
            raise

    def _start_playback(self):
        """Start playing the session"""
        try:
            self._song.start_playing()

            result = {
                "playing": self._song.is_playing,
            }
            return result
        except Exception as e:
            self.log_message("Error starting playback: " + str(e))
            raise

    def _stop_playback(self):
        """Stop playing the session"""
        try:
            self._song.stop_playing()

            result = {
                "playing": self._song.is_playing,
            }
            return result
        except Exception as e:
            self.log_message("Error stopping playback: " + str(e))
            raise

    # ── Arrangement view implementations ────────────────────────────────────

    def _switch_to_arrangement_view(self):
        """Switch Ableton's main window to the Arrangement view"""
        try:
            self.application().view.show_view("Arranger")
            return {"view": "Arranger"}
        except Exception as e:
            self.log_message("Error switching to arrangement view: " + str(e))
            raise

    def _set_current_song_time(self, time_val):
        """Move the arrangement playhead to a position in beats"""
        try:
            self._song.current_song_time = float(time_val)
            return {"current_song_time": self._song.current_song_time}
        except Exception as e:
            self.log_message("Error setting current song time: " + str(e))
            raise

    def _get_arrangement_clips(self, track_index):
        """Return all clips placed in the Arrangement timeline for a track."""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]
            clips = []

            # track.arrangement_clips is available in Live 11 / 12
            for clip in track.arrangement_clips:
                clips.append({
                    "name": clip.name,
                    "start_time": clip.start_time,
                    "end_time": clip.end_time,
                    "length": clip.length,
                    "color": clip.color,
                    "is_midi_clip": clip.is_midi_clip,
                    "is_audio_clip": clip.is_audio_clip,
                    "is_playing": clip.is_playing,
                })

            return {
                "track_index": track_index,
                "track_name": track.name,
                "clip_count": len(clips),
                "clips": clips,
            }
        except Exception as e:
            self.log_message("Error getting arrangement clips: " + str(e))
            raise

    def _duplicate_session_clip_to_arrangement(self, track_index, clip_index,
                                               destination_time):
        """Copy a Session-view clip into the Arrangement timeline.

        Uses the real Live API:
          track.duplicate_clip_to_arrangement(clip, destination_time)

        Available in Live 11 / 12. destination_time is in beats from the
        start of the arrangement.
        """
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            if clip_index < 0 or clip_index >= len(track.clip_slots):
                raise IndexError("Clip slot index out of range")

            clip_slot = track.clip_slots[clip_index]

            if not clip_slot.has_clip:
                raise Exception(
                    "No clip in slot " + str(clip_index) +
                    " on track " + str(track_index)
                )

            clip = clip_slot.clip

            track.duplicate_clip_to_arrangement(clip, float(destination_time))

            return {
                "success": True,
                "track_index": track_index,
                "track_name": track.name,
                "clip_name": clip.name,
                "destination_time": destination_time,
            }
        except Exception as e:
            self.log_message("Error duplicating clip to arrangement: " + str(e))
            raise

    # ── Browser implementations ─────────────────────────────────────────────

    def _load_browser_item(self, track_index, item_uri):
        """Load a browser item onto a track by its URI"""
        try:
            if track_index < 0 or track_index >= len(self._song.tracks):
                raise IndexError("Track index out of range")

            track = self._song.tracks[track_index]

            # Access the application's browser instance
            app = self.application()

            # Find the browser item by URI
            item = self._find_browser_item_by_uri(app.browser, item_uri)

            if not item:
                raise ValueError(
                    "Browser item with URI '{0}' not found".format(item_uri))

            # Select the track
            self._song.view.selected_track = track

            # Load the item
            app.browser.load_item(item)

            result = {
                "loaded": True,
                "item_name": item.name,
                "track_name": track.name,
                "uri": item_uri,
            }
            return result
        except Exception as e:
            self.log_message("Error loading browser item: {0}".format(str(e)))
            self.log_message(traceback.format_exc())
            raise

    # Substring markers that point a URI at a likely root. If no marker matches
    # we fall back to the default order, so this is purely an optimisation —
    # never a correctness change.
    _URI_ROOT_HINTS = (
        ('plugins',       ('vst:', 'vst3:', 'au:', 'query:plugins', 'plugin#')),
        ('max_for_live',  ('max for live', 'maxforlive', 'm4l', 'query:max')),
        ('user_library',  ('user library', 'userlibrary', 'query:user library', 'query:user-library')),
        ('packs',         ('query:packs', '/packs/')),
        ('samples',       ('query:samples', 'sample:', '/samples/')),
        ('drums',         ('query:drums', '/drums/')),
        ('instruments',   ('query:instruments', '/instruments/')),
        ('sounds',        ('query:sounds', '/sounds/')),
        ('audio_effects', ('query:audio effects', 'audioeffects', '/audio_effects/')),
        ('midi_effects',  ('query:midi effects', 'midieffects', '/midi_effects/')),
    )

    def _order_roots_by_uri(self, roots, uri):
        """Reorder ``roots`` so the URI's likely root is walked first."""
        if not isinstance(uri, (bytes, str)) or not uri:
            return roots
        lowered = uri.lower()
        for attr, markers in self._URI_ROOT_HINTS:
            if any(m in lowered for m in markers):
                head = [(a, r) for (a, r) in roots if a == attr]
                tail = [(a, r) for (a, r) in roots if a != attr]
                return head + tail
        return roots

    def _find_browser_item_by_uri(self, browser_or_item, uri, max_depth=10,
                                  current_depth=0):
        """Find a browser item by its URI.

        Top-level lookups are memoised on ``self._uri_cache`` so repeated loads
        of the same URI don't re-walk the entire browser tree.
        """
        if current_depth == 0:
            cache = getattr(self, '_uri_cache', None)
            if cache is None:
                self._uri_cache = cache = {}
            if uri in cache:
                return cache[uri]
            result = self._walk_browser_for_uri(browser_or_item, uri,
                                                 max_depth, 0)
            if result is not None:
                cache[uri] = result
            return result
        return self._walk_browser_for_uri(browser_or_item, uri, max_depth,
                                          current_depth)

    def _walk_browser_for_uri(self, browser_or_item, uri, max_depth,
                              current_depth):
        """Recursive walk used by :py:meth:`_find_browser_item_by_uri`."""
        try:
            # Check if this is the item we're looking for
            if hasattr(browser_or_item, 'uri') and browser_or_item.uri == uri:
                return browser_or_item

            # Stop recursion if we've reached max depth
            if current_depth >= max_depth:
                return None

            # Check if this is a browser with root categories
            if hasattr(browser_or_item, 'instruments'):
                roots = [
                    ('instruments', browser_or_item.instruments),
                    ('sounds', browser_or_item.sounds),
                    ('drums', browser_or_item.drums),
                    ('audio_effects', browser_or_item.audio_effects),
                    ('midi_effects', browser_or_item.midi_effects),
                ]
                for extra_attr in ('plugins', 'max_for_live', 'user_library',
                                   'packs', 'samples'):
                    if hasattr(browser_or_item, extra_attr):
                        try:
                            roots.append(
                                (extra_attr, getattr(browser_or_item, extra_attr)))
                        except (AttributeError, RuntimeError) as e:
                            self.log_message(
                                "Could not access browser.{0}: {1}".format(
                                    extra_attr, str(e)))

                for _attr, category in self._order_roots_by_uri(roots, uri):
                    item = self._find_browser_item_by_uri(
                        category, uri, max_depth, current_depth + 1)
                    if item:
                        return item

                return None

            # Check if this item has children
            if hasattr(browser_or_item, 'children') and browser_or_item.children:
                for child in browser_or_item.children:
                    item = self._find_browser_item_by_uri(
                        child, uri, max_depth, current_depth + 1)
                    if item:
                        return item

            return None
        except Exception as e:
            self.log_message(
                "Error finding browser item by URI: {0}".format(str(e)))
            return None

    def get_browser_tree(self, category_type="all"):
        """Get a simplified tree of browser categories.

        Args:
            category_type: Type of categories to get ('all', 'instruments',
                'sounds', 'drums', 'audio_effects', 'midi_effects').

        Returns:
            Dictionary with the browser tree structure.
        """
        try:
            app = self.application()
            if not app:
                raise RuntimeError("Could not access Live application")

            if not hasattr(app, 'browser') or app.browser is None:
                raise RuntimeError(
                    "Browser is not available in the Live application")

            browser_attrs = [
                attr for attr in dir(app.browser) if not attr.startswith('_')]
            self.log_message(
                "Available browser attributes: {0}".format(browser_attrs))

            result = {
                "type": category_type,
                "categories": [],
                "available_categories": browser_attrs,
            }

            def process_item(item, depth=0):
                if not item:
                    return None
                return {
                    "name": item.name if hasattr(item, 'name') else "Unknown",
                    "is_folder": hasattr(item, 'children') and bool(item.children),
                    "is_device": hasattr(item, 'is_device') and item.is_device,
                    "is_loadable": hasattr(item, 'is_loadable') and item.is_loadable,
                    "uri": item.uri if hasattr(item, 'uri') else None,
                    "children": [],
                }

            standard = [
                ("instruments", "Instruments"),
                ("sounds", "Sounds"),
                ("drums", "Drums"),
                ("audio_effects", "Audio Effects"),
                ("midi_effects", "MIDI Effects"),
            ]
            for attr, display in standard:
                if (category_type == "all" or category_type == attr) and \
                        hasattr(app.browser, attr):
                    try:
                        category = process_item(getattr(app.browser, attr))
                        if category:
                            category["name"] = display
                            result["categories"].append(category)
                    except Exception as e:
                        self.log_message(
                            "Error processing {0}: {1}".format(attr, str(e)))

            for attr in browser_attrs:
                if attr not in [a for a, _ in standard] and \
                        (category_type == "all" or category_type == attr):
                    try:
                        item = getattr(app.browser, attr)
                        if hasattr(item, 'children') or hasattr(item, 'name'):
                            category = process_item(item)
                            if category:
                                category["name"] = attr.capitalize()
                                result["categories"].append(category)
                    except Exception as e:
                        self.log_message(
                            "Error processing {0}: {1}".format(attr, str(e)))

            self.log_message(
                "Browser tree generated for {0} with {1} root categories".format(
                    category_type, len(result['categories'])))
            return result
        except Exception as e:
            self.log_message("Error getting browser tree: {0}".format(str(e)))
            self.log_message(traceback.format_exc())
            raise

    def get_browser_items_at_path(self, path):
        """Get browser items at a specific path.

        Args:
            path: Path in the format "category/folder/subfolder" where category
                is one of: instruments, sounds, drums, audio_effects,
                midi_effects, or any other available browser category.

        Returns:
            Dictionary with items at the specified path.
        """
        try:
            app = self.application()
            if not app:
                raise RuntimeError("Could not access Live application")

            if not hasattr(app, 'browser') or app.browser is None:
                raise RuntimeError(
                    "Browser is not available in the Live application")

            browser_attrs = [
                attr for attr in dir(app.browser) if not attr.startswith('_')]
            self.log_message(
                "Available browser attributes: {0}".format(browser_attrs))

            path_parts = path.split("/")
            if not path_parts:
                raise ValueError("Invalid path")

            root_category = path_parts[0].lower()
            current_item = None

            standard_roots = (
                "instruments", "sounds", "drums", "audio_effects",
                "midi_effects")
            if root_category in standard_roots and \
                    hasattr(app.browser, root_category):
                current_item = getattr(app.browser, root_category)
            else:
                found = False
                for attr in browser_attrs:
                    if attr.lower() == root_category:
                        try:
                            current_item = getattr(app.browser, attr)
                            found = True
                            break
                        except Exception as e:
                            self.log_message(
                                "Error accessing browser attribute {0}: {1}".format(
                                    attr, str(e)))
                if not found:
                    return {
                        "path": path,
                        "error": "Unknown or unavailable category: {0}".format(
                            root_category),
                        "available_categories": browser_attrs,
                        "items": [],
                    }

            # Navigate through the path
            for i in range(1, len(path_parts)):
                part = path_parts[i]
                if not part:  # Skip empty parts
                    continue

                if not hasattr(current_item, 'children'):
                    return {
                        "path": path,
                        "error": "Item at '{0}' has no children".format(
                            '/'.join(path_parts[:i])),
                        "items": [],
                    }

                found = False
                for child in current_item.children:
                    if hasattr(child, 'name') and \
                            child.name.lower() == part.lower():
                        current_item = child
                        found = True
                        break

                if not found:
                    return {
                        "path": path,
                        "error": "Path part '{0}' not found".format(part),
                        "items": [],
                    }

            items = []
            if hasattr(current_item, 'children'):
                for child in current_item.children:
                    items.append({
                        "name": child.name if hasattr(child, 'name') else "Unknown",
                        "is_folder": hasattr(child, 'children') and bool(child.children),
                        "is_device": hasattr(child, 'is_device') and child.is_device,
                        "is_loadable": hasattr(child, 'is_loadable') and child.is_loadable,
                        "uri": child.uri if hasattr(child, 'uri') else None,
                    })

            result = {
                "path": path,
                "name": current_item.name if hasattr(current_item, 'name') else "Unknown",
                "uri": current_item.uri if hasattr(current_item, 'uri') else None,
                "is_folder": hasattr(current_item, 'children') and bool(current_item.children),
                "is_device": hasattr(current_item, 'is_device') and current_item.is_device,
                "is_loadable": hasattr(current_item, 'is_loadable') and current_item.is_loadable,
                "items": items,
            }

            self.log_message(
                "Retrieved {0} items at path: {1}".format(len(items), path))
            return result
        except Exception as e:
            self.log_message(
                "Error getting browser items at path: {0}".format(str(e)))
            self.log_message(traceback.format_exc())
            raise

    # ── Helper methods ───────────────────────────────────────────────────────

    def _get_device_type(self, device):
        """Get the type of a device"""
        try:
            if device.can_have_drum_pads:
                return "drum_machine"
            elif device.can_have_chains:
                return "rack"
            elif "instrument" in device.class_display_name.lower():
                return "instrument"
            elif "audio_effect" in device.class_name.lower():
                return "audio_effect"
            elif "midi_effect" in device.class_name.lower():
                return "midi_effect"
            else:
                return "unknown"
        except Exception:
            return "unknown"
