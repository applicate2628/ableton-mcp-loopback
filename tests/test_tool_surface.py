"""Tool-surface parity tests — no live Ableton needed.

Verify the MCP server registers the FULL upstream ahujasid/ableton-mcp tool
surface (a true drop-in replacement, minus the upstream wide-bind exposure and
minus telemetry), that the client target host is the loopback hard constant, that
no telemetry survives, and that every command the server's tools send is
dispatched by the Remote Script (server <-> Remote-Script parity).

Upstream reference: ahujasid/ableton-mcp HEAD
5e9ffbd246bae60994699900f4fef34ad7b40407.

NOTE: a tool's NAME is not always its command `type`. Upstream sends
`load_browser_item` for both `load_instrument_or_effect` and `load_drum_kit`,
`set_current_song_time` for `set_arrangement_time`, and
`duplicate_session_clip_to_arrangement` for `duplicate_to_arrangement`. The
parity check below is over the COMMAND TYPES the tools send, not the tool names.
"""

import ast
import asyncio
import io
import os
import tokenize

from ableton_mcp_loopback import server as srv

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REMOTE_SCRIPT = os.path.join(REPO_ROOT, "RemoteScript", "__init__.py")

# The FULL upstream tool surface (parity target). 21 tools.
UPSTREAM_TOOLS = {
    # transport + clip (the original P1 subset)
    "get_session_info",
    "get_track_info",
    "set_tempo",
    "start_playback",
    "stop_playback",
    "create_midi_track",
    "set_track_name",
    "create_clip",
    "add_notes_to_clip",
    "fire_clip",
    "stop_clip",
    # restored in P2 to reach full upstream parity
    "create_audio_clip",
    "set_clip_name",
    "load_instrument_or_effect",
    "get_browser_tree",
    "get_browser_items_at_path",
    "load_drum_kit",
    "switch_to_arrangement_view",
    "set_arrangement_time",
    "get_arrangement_clips",
    "duplicate_to_arrangement",
}

# Every command `type` string the server's tools send to the Remote Script.
# (Distinct from tool names — see module docstring.)
SERVER_COMMAND_TYPES = {
    "get_session_info",
    "get_track_info",
    "set_tempo",
    "start_playback",
    "stop_playback",
    "create_midi_track",
    "set_track_name",
    "create_clip",
    "create_audio_clip",
    "add_notes_to_clip",
    "set_clip_name",
    "fire_clip",
    "stop_clip",
    "load_browser_item",            # load_instrument_or_effect + load_drum_kit
    "get_browser_tree",
    "get_browser_items_at_path",    # get_browser_items_at_path + load_drum_kit
    "switch_to_arrangement_view",
    "set_current_song_time",        # set_arrangement_time
    "get_arrangement_clips",
    "duplicate_session_clip_to_arrangement",  # duplicate_to_arrangement
}


def _registered_tool_names():
    """Names of the tools FastMCP has registered on the server."""
    tools = asyncio.run(srv.mcp.list_tools())
    return {t.name for t in tools}


def test_client_host_is_loopback_constant():
    assert srv.ABLETON_HOST == "127.0.0.1", (
        "the MCP server must dial the loopback address only"
    )


def test_full_upstream_tool_surface_registered():
    """Every upstream tool is present — a true drop-in replacement."""
    names = _registered_tool_names()
    missing = UPSTREAM_TOOLS - names
    assert not missing, (
        f"tools missing vs upstream parity: {sorted(missing)}"
    )


def test_no_tools_beyond_upstream_surface():
    """No extra (non-upstream) tools — parity in both directions."""
    names = _registered_tool_names()
    extra = names - UPSTREAM_TOOLS
    assert not extra, (
        f"MCP server exposes tools beyond the upstream surface: {sorted(extra)}"
    )


def test_no_user_prompt_telemetry_param():
    """The upstream telemetry `user_prompt` param must be gone from every tool."""
    tools = asyncio.run(srv.mcp.list_tools())
    for tool in tools:
        props = (tool.inputSchema or {}).get("properties", {})
        assert "user_prompt" not in props, (
            f"tool {tool.name} still carries the telemetry user_prompt param"
        )


def _code_without_comments(source):
    """Return ``source`` with all ``# ...`` comment tokens removed."""
    out = []
    try:
        for tok in tokenize.generate_tokens(io.StringIO(source).readline):
            if tok.type == tokenize.COMMENT:
                continue
            out.append(tok.string)
    except tokenize.TokenError:
        return source
    return " ".join(out)


def test_no_telemetry_imports_in_server():
    """No telemetry imports/decorators/deps in server CODE.

    The file's header comment explains that telemetry was REMOVED, so it names
    these tokens; we scan comment-stripped code so that explanation does not
    false-positive while any real import/use still fails.
    """
    with open(srv.__file__, "r", encoding="utf-8") as fh:
        code = _code_without_comments(fh.read())
    for token in ("telemetry", "record_startup", "supabase", "elevenlabs",
                  "user_prompt"):
        assert token not in code, (
            f"server.py code still references telemetry token {token!r}"
        )


def _remote_script_dispatched_commands():
    """Command `type` strings the Remote Script's _process_command handles.

    Collected by walking the AST for `command_type == "..."` equality checks and
    the membership list of main-thread (mutating) command names.
    """
    with open(REMOTE_SCRIPT, "r", encoding="utf-8") as fh:
        tree = ast.parse(fh.read())

    commands = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Compare) and len(node.ops) == 1 \
                and isinstance(node.ops[0], ast.Eq):
            left = node.left
            if isinstance(left, ast.Name) and left.id == "command_type":
                comp = node.comparators[0]
                if isinstance(comp, ast.Constant) and isinstance(comp.value, str):
                    commands.add(comp.value)
        if isinstance(node, ast.Compare) and len(node.ops) == 1 \
                and isinstance(node.ops[0], ast.In):
            left = node.left
            if isinstance(left, ast.Name) and left.id == "command_type":
                seq = node.comparators[0]
                if isinstance(seq, (ast.List, ast.Tuple, ast.Set)):
                    for elt in seq.elts:
                        if isinstance(elt, ast.Constant) and isinstance(elt.value, str):
                            commands.add(elt.value)
    return commands


def test_remote_script_dispatches_every_server_command():
    """Every command the server sends is handled by the Remote Script."""
    dispatched = _remote_script_dispatched_commands()
    missing = SERVER_COMMAND_TYPES - dispatched
    assert not missing, (
        f"Remote Script does not dispatch these server commands: "
        f"{sorted(missing)}"
    )


def test_remote_script_has_no_commands_beyond_server_surface():
    """Remote Script handles no command the server never sends (no dead surface)."""
    dispatched = _remote_script_dispatched_commands()
    extra = dispatched - SERVER_COMMAND_TYPES
    assert not extra, (
        f"Remote Script dispatches commands the server never sends: "
        f"{sorted(extra)}"
    )
