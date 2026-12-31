"""OpenAI-compatible shim that forwards Hermes requests to `copilot --acp`.

This adapter lets Hermes treat the GitHub Copilot ACP server as a chat-style
backend. Each request starts a short-lived ACP session, sends the formatted
conversation as a single prompt, collects text chunks, and converts the result
back into the minimal shape Hermes expects from an OpenAI client.
"""

from __future__ import annotations

import html
import json
import os
import queue
import re
import shlex
import subprocess
import threading
import time
from collections import deque
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from agent.file_safety import get_read_block_error, is_write_denied
from agent.redact import redact_sensitive_text

ACP_MARKER_BASE_URL = "acp://copilot"
ACP_OPENCODE_BASE_URL = "acp://opencode"
_DEFAULT_TIMEOUT_SECONDS = 900.0


def _strict_model_pin_enabled() -> bool:
    """Fail-closed model identity pin for local ACP backends (CodeBuddy/Hy4.1).

    Enabled per-profile via ``HERMES_ACP_STRICT_MODEL_PIN=1``. When on, a
    session that does not confirm the requested model (or that rejects the
    request with a quota/rate-limit wall) is refused instead of silently
    falling through to the CLI's default model (which may be a paid SKU).
    """
    return os.getenv("HERMES_ACP_STRICT_MODEL_PIN", "").strip().lower() in {
        "1", "true", "yes", "on",
    }

_TOOL_CALL_BLOCK_RE = re.compile(r"<tool_call>\s*(\{.*?\})\s*</tool_call>", re.DOTALL)
# Hermes system prompts instruct native XML tool calls such as
# ``<terminal>{"command": "..."}</terminal>``. ACP backends that follow the
# system prompt rather than the OpenAI-shape hint emit those tags; without
# parsing them the adapter sees prose-only stop and the kanban worker blocks
# exactly when the model actually did try to call a tool.
_NATIVE_XML_TOOL_RE = re.compile(
    r"<([a-z][a-z0-9_]{1,40})\b[^>]*>(.*?)</\1>", re.DOTALL
)
_NATIVE_XML_TOOL_NAMES = frozenset({
    "terminal", "read_file", "write_file", "search_files", "patch",
    "kanban_show", "kanban_complete", "kanban_block", "kanban_heartbeat",
    "kanban_link", "kanban_comment", "kanban_list", "kanban_runs",
})
_TOOL_CALL_JSON_RE = re.compile(r"\{\s*\"id\"\s*:\s*\"[^\"]+\"\s*,\s*\"type\"\s*:\s*\"function\"\s*,\s*\"function\"\s*:\s*\{.*?\}\s*\}", re.DOTALL)

# CodeBuddy/Hy4.1 Flash ACP also emits dynamic-suffix XML envelopes where the
# tool name and each argument key are wrapped in per-turn hex-suffixed tags.
# Only known tool names and whole-turn tool-call blocks may be executed, so
# ordinary prose XML is never mistaken for a tool call.
_DYNAMIC_XML_SUFFIX = r":[0-9a-fA-F]{6,16}"
_DYNAMIC_TOOL_CALLS_RE = re.compile(
    rf"<tool_calls({_DYNAMIC_XML_SUFFIX})>(.*?)</tool_calls\1>", re.DOTALL
)
_DYNAMIC_TOOL_CALL_ITEM_RE = re.compile(
    rf"<tool_call({_DYNAMIC_XML_SUFFIX})>(.*?)</tool_call\1>", re.DOTALL
)
_DYNAMIC_ARG_RE = re.compile(
    rf"<arg_key({_DYNAMIC_XML_SUFFIX})>\s*([A-Za-z_][A-Za-z0-9_]*)\s*</arg_key\1>\s*"
    rf"<arg_value\1>(.*?)</arg_value\1>",
    re.DOTALL,
)


def _extract_dynamic_suffix_xml_calls(
    text: str, allowed: set[str] | frozenset[str]
) -> tuple[list[SimpleNamespace], list[tuple[int, int]]]:
    """Parse dynamic-suffix ``<tool_calls:SUF>`` XML into ACP tool calls.

    Returns ([], []) unless the entire turn consists of parseable tool-call
    blocks (plus whitespace), every tool name is whitelisted, each envelope
    and call body has no residual content, and no argument key repeats.
    Fail closed on any structural ambiguity or mixed known/unknown tool.
    """
    envelopes: list[tuple[int, int, str]] = []
    for env in _DYNAMIC_TOOL_CALLS_RE.finditer(text):
        envelopes.append((env.start(), env.end(), env.group(2)))
    if not envelopes:
        for bare_item in _DYNAMIC_TOOL_CALL_ITEM_RE.finditer(text):
            envelopes.append((bare_item.start(), bare_item.end(), bare_item.group(2)))
    if not envelopes:
        return [], []

    calls: list[SimpleNamespace] = []
    spans: list[tuple[int, int]] = []
    for env_start, env_end, body in envelopes:
        envelope_calls: list[SimpleNamespace] = []
        cursor = 0
        for item in _DYNAMIC_TOOL_CALL_ITEM_RE.finditer(body):
            # Envelope interior integrity: no residue between tool calls.
            if body[cursor:item.start()].strip():
                return [], []
            cursor = item.end()
            item_body = item.group(2)
            arg_matches = list(_DYNAMIC_ARG_RE.finditer(item_body))
            name_src = item_body[:arg_matches[0].start()] if arg_matches else item_body
            name = name_src.strip().lower()
            # Whole-turn rejection on any unknown or empty tool name: never
            # partially execute a mixed known/unknown envelope.
            if not name or name not in allowed:
                return [], []
            args: dict[str, str] = {}
            arg_cursor = len(name_src)
            for arg in arg_matches:
                # Call interior integrity: argument pairs must be contiguous.
                if arg.start() != arg_cursor:
                    return [], []
                arg_cursor = arg.end()
                key = arg.group(2)
                # Duplicate argument keys are ambiguous; fail closed.
                if key in args:
                    return [], []
                args[key] = html.unescape(arg.group(3))
            if item_body[arg_cursor:].strip():
                return [], []
            call_id = f"acp_dynamic_call_{len(calls) + len(envelope_calls) + 1}"
            envelope_calls.append(
                SimpleNamespace(
                    id=call_id,
                    call_id=call_id,
                    response_item_id=None,
                    type="function",
                    function=SimpleNamespace(
                        name=name,
                        arguments=json.dumps(args, ensure_ascii=False),
                    ),
                )
            )
        # Envelope interior integrity: no trailing residue after last call.
        if body[cursor:].strip():
            return [], []
        if not envelope_calls:
            return [], []
        calls.extend(envelope_calls)
        # Consume the whole envelope so wrapper tags never leak into prose.
        spans.append((env_start, env_end))

    if not calls:
        return [], []
    # Whole-turn gate: any prose outside consumed spans refuses execution.
    remainder: list[str] = []
    cursor = 0
    for start, end in sorted(spans):
        if start < cursor:
            continue
        remainder.append(text[cursor:start])
        cursor = end
    remainder.append(text[cursor:])
    if "".join(remainder).strip():
        return [], []
    return calls, spans


# DeepSeek-family DSML native tool-call dialect.  The same shared ACP text
# adapter serves every model in the pool; DeepSeek models emit tool calls as
# DSML tags wrapped in full-width vertical-bar control tokens, e.g.
#   <|DSML| calls> / <|DSML| invoke name="terminal"> / <|DSML| parameter ...>
# (single or doubled full-width bars; the token may also decode as the
# ``｜DSML｜`` special-token spelling, and the tag may carry the ``tool_`` prefix
# or omit it).  Parsing is done after normalising those markers back to the
# canonical XML shape, with the same whole-turn gate, whitelist, duplicate-key
# and parameter-integrity fail-closed rules as every other dialect.
_DSML_CONTROL_TOKEN = r"[｜|]+\s*(?:DSML|｜DSML｜)\s*[｜|]+"
_DSML_OPEN_MARK_RE = re.compile(r"<\s*" + _DSML_CONTROL_TOKEN + r"\s*", re.IGNORECASE)
_DSML_CLOSE_MARK_RE = re.compile(r"</\s*" + _DSML_CONTROL_TOKEN + r"\s*", re.IGNORECASE)
_DSML_CALLS_OPEN_RE = re.compile(r"<\s*calls\s*>")
_DSML_CALLS_CLOSE_RE = re.compile(r"</\s*calls\s*>")
_DSML_INVOKE_RE = re.compile(r"<invoke\b([^>]*)>(.*?)</invoke>", re.DOTALL)
_DSML_PARAM_RE = re.compile(r"<parameter\b([^>]*)>(.*?)</parameter>", re.DOTALL)
_DSML_NAME_ATTR_RE = re.compile(r"""\bname\s*=\s*["']([^"']+)["']""")
_DSML_STRING_ATTR_RE = re.compile(
    r"""\bstring\s*=\s*["'](true|false)["']""", re.IGNORECASE
)
_DSML_PARAM_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _normalize_dsml_markup(text: str) -> str | None:
    """Fold the DSML control-token markers back to canonical XML tags.

    Returns None when *text* carries no DSML marker at all, so the helper
    never touches ordinary prose or the other dialects.
    """
    if not isinstance(text, str) or not re.search(
        _DSML_CONTROL_TOKEN, text, re.IGNORECASE
    ):
        return None
    norm = _DSML_CLOSE_MARK_RE.sub("</", text)
    norm = _DSML_OPEN_MARK_RE.sub("<", norm)
    # `` calls`` / `` tool_calls`` -> canonical ``tool_calls`` envelope.
    norm = _DSML_CALLS_OPEN_RE.sub("<tool_calls>", norm)
    norm = _DSML_CALLS_CLOSE_RE.sub("</tool_calls>", norm)
    return norm


def _extract_dsml_xml_calls(
    text: str, allowed: set[str] | frozenset[str]
) -> tuple[list[SimpleNamespace], list[tuple[int, int]]]:
    """Parse DSML tool calls under the shared whole-turn fail-closed gate.

    The response must be exactly one ``<tool_calls>`` envelope holding one or
    more ``<invoke name=...>`` blocks (or bare invokes with no prose at all).
    Every tool name must be whitelisted, every ``<parameter>`` well formed with
    unique keys, and ``string="false"`` values valid JSON. Any residue, unknown
    tool, duplicate key, malformed value or mixed prose rejects the whole turn
    so prose-adjacent DSML is never executed.
    """
    norm = _normalize_dsml_markup(text)
    if norm is None:
        return [], []
    stripped = norm.strip()
    if stripped.startswith("<tool_calls>"):
        if not stripped.endswith("</tool_calls>"):
            return [], []
        inner = stripped[len("<tool_calls>"): -len("</tool_calls>")]
    elif "<tool_calls>" in stripped or "</tool_calls>" in stripped:
        return [], []
    else:
        inner = stripped

    allowed_lower = {str(n).strip().lower() for n in allowed}
    calls: list[SimpleNamespace] = []
    cursor = 0
    for inv in _DSML_INVOKE_RE.finditer(inner):
        # Whole-turn / envelope interior integrity: no residue between calls.
        if inner[cursor:inv.start()].strip():
            return [], []
        cursor = inv.end()
        #
        name_match = _DSML_NAME_ATTR_RE.search(inv.group(1))
        if not name_match:
            return [], []
        name = name_match.group(1).strip().lower()
        if not name or name not in allowed_lower:
            return [], []
        body = inv.group(2)
        args: dict[str, Any] = {}
        arg_cursor = 0
        for pm in _DSML_PARAM_RE.finditer(body):
            if body[arg_cursor:pm.start()].strip():
                return [], []
            arg_cursor = pm.end()
            key_match = _DSML_NAME_ATTR_RE.search(pm.group(1))
            if not key_match:
                return [], []
            key = key_match.group(1).strip()
            if not _DSML_PARAM_KEY_RE.match(key) or key in args:
                return [], []
            flag_match = _DSML_STRING_ATTR_RE.search(pm.group(1))
            is_string = (flag_match.group(1) if flag_match else "true").lower() == "true"
            raw = html.unescape(pm.group(2))
            if is_string:
                args[key] = raw
            else:
                try:
                    args[key] = json.loads(raw)
                except Exception:
                    return [], []
        if body[arg_cursor:].strip():
            return [], []
        call_id = f"acp_dsml_call_{len(calls) + 1}"
        calls.append(
            SimpleNamespace(
                id=call_id,
                call_id=call_id,
                response_item_id=None,
                type="function",
                function=SimpleNamespace(
                    name=name, arguments=json.dumps(args, ensure_ascii=False)
                ),
            )
        )
    if inner[cursor:].strip() or not calls:
        return [], []
    # Accepted only as a whole-turn response; the caller sees an empty
    # remainder because the span covers the complete text.
    return calls, [(0, len(text))]


# Stderr fingerprint of the deprecated `gh copilot` CLI extension
# (https://github.blog/changelog/2025-09-25-upcoming-deprecation-of-gh-copilot-cli-extension).
# We require BOTH the literal product name ("gh-copilot") AND a deprecation
# marker, so generic stderr from the NEW `@github/copilot` CLI — whose repo
# is github.com/github/copilot-cli and which legitimately mentions "copilot-cli"
# in its own banners and error messages — doesn't get misclassified as the
# deprecated extension.
_DEPRECATION_REQUIRED = ("gh-copilot",)
_DEPRECATION_MARKERS = (
    "has been deprecated",
    "no commands will be executed",
)


def _is_gh_copilot_deprecation_message(stderr_text: str) -> bool:
    """True iff stderr looks like the deprecated gh-copilot extension's banner."""

    lower = stderr_text.lower()
    if not any(req in lower for req in _DEPRECATION_REQUIRED):
        return False
    return any(marker in lower for marker in _DEPRECATION_MARKERS)


def _resolve_command(base_url: str | None = None) -> str:
    if str(base_url or "").startswith(ACP_OPENCODE_BASE_URL):
        explicit = (
            os.getenv("HERMES_OPENCODE_ACP_COMMAND", "").strip()
            or os.getenv("OPENCODE_CLI_PATH", "").strip()
        )
        if explicit:
            return explicit
        # Prefer the installed OpenCode desktop CLI; fall back to PATH.
        from pathlib import Path as _Path
        desktop_cli = _Path.home() / "Library/Application Support/ai.opencode.desktop/cli"
        if desktop_cli.is_dir():
            try:
                candidates = sorted(
                    (p for p in desktop_cli.iterdir() if p.is_dir()),
                    key=lambda p: p.name,
                    reverse=True,
                )
                for candidate in candidates:
                    binary = candidate / "opencode-cli"
                    if binary.is_file():
                        return str(binary)
            except Exception:
                pass
        return "opencode"
    return (
        os.getenv("HERMES_COPILOT_ACP_COMMAND", "").strip()
        or os.getenv("COPILOT_CLI_PATH", "").strip()
        or "copilot"
    )


def _resolve_args(base_url: str | None = None) -> list[str]:
    if str(base_url or "").startswith(ACP_OPENCODE_BASE_URL):
        raw = os.getenv("HERMES_OPENCODE_ACP_ARGS", "").strip()
        if not raw:
            return ["acp"]
        return shlex.split(raw)
    raw = os.getenv("HERMES_COPILOT_ACP_ARGS", "").strip()
    if not raw:
        return ["--acp", "--stdio"]
    return shlex.split(raw)


def _resolve_home_dir() -> str:
    """Return a stable HOME for child ACP processes."""
    home = os.environ.get("HOME", "").strip()
    if home:
        return home

    expanded = os.path.expanduser("~")
    if expanded and expanded != "~":
        return expanded

    try:
        import pwd

        resolved = pwd.getpwuid(os.getuid()).pw_dir.strip()  # windows-footgun: ok — POSIX fallback inside try/except (pwd import fails on Windows)
        if resolved:
            return resolved
    except Exception:
        pass

    # Last resort: /tmp (writable on any POSIX system). Avoids crashing the
    # subprocess with no HOME; callers can set HERMES_HOME explicitly if they
    # need a different writable dir.
    return "/tmp"


def _build_subprocess_env() -> dict[str, str]:
    env = os.environ.copy()
    home = _resolve_home_dir()
    env["HOME"] = home
    from hermes_constants import apply_subprocess_home_env
    apply_subprocess_home_env(env)
    return env


def _task_scoped_acp_mcp_servers() -> list[dict[str, Any]]:
    """Return ACP session/new mcpServers for a task-scoped kanban worker.

    Non-task callers keep the original empty list. A dispatched kanban worker
    gets one local stdio MCP callback named ``hermes-tools``; that server
    itself exposes only the four task-scoped kanban lifecycle tools when
    ``HERMES_KANBAN_TASK`` is set, so the ACP agent (OpenCode, etc.) can
    submit a real kanban_complete/kanban_block terminal receipt.
    """
    task = (os.environ.get("HERMES_KANBAN_TASK") or "").strip()
    if not task:
        return []
    import sys as _sys
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env_pairs: list[tuple[str, str]] = [
        ("HERMES_HOME", os.environ.get("HERMES_HOME") or str(Path.home() / ".hermes")),
        ("HERMES_KANBAN_TASK", task),
        ("HERMES_QUIET", "1"),
        ("HERMES_REDACT_SECRETS", "true"),
        ("PYTHONPATH", root + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")),
    ]
    for key in ("HERMES_KANBAN_RUN_ID", "HERMES_KANBAN_DB", "HERMES_KANBAN_BOARD", "HERMES_PROFILE"):
        value = (os.environ.get(key) or "").strip()
        if value:
            env_pairs.append((key, value))
    return [{
        "name": "hermes-tools",
        "command": _sys.executable,
        "args": ["-m", "agent.transports.hermes_tools_mcp_server"],
        "env": [{"name": k, "value": v} for k, v in env_pairs],
    }]


def _jsonrpc_error(message_id: Any, code: int, message: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": message_id,
        "error": {
            "code": code,
            "message": message,
        },
    }


def _permission_denied(message_id: Any) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": message_id,
        "result": {
            "outcome": {
                "outcome": "cancelled",
            }
        },
    }


def _render_tool_call_blocks(tool_calls: Any) -> str:
    """Re-render assistant *tool_calls* as canonical ``<tool_call>`` blocks.

    Every ACP model shares one text protocol: the adapter rebuilds the whole
    conversation into a single prompt and parses tool calls back out of the
    reply text.  Historically the transcript dropped assistant messages whose
    ``content`` was empty (all tool-call turns), so the model never saw a
    single in-context example of the required ``<tool_call>{json}</tool_call>``
    shape — it drifted to its own native dialect (DSML, prose, fenced JSON)
    and the turn was scored as "plain text".  Replaying the recorded calls in
    canonical form gives every model in the pool the same in-context format
    sample and restores the call -> result causality.
    """
    if not isinstance(tool_calls, (list, tuple)):
        return ""
    blocks: list[str] = []
    for idx, call in enumerate(tool_calls):
        if call is None:
            continue
        if isinstance(call, dict):
            fn = call.get("function")
            raw_id = call.get("id")
        else:
            fn = getattr(call, "function", None)
            raw_id = getattr(call, "id", None)
        if fn is None:
            continue
        if isinstance(fn, dict):
            name = fn.get("name")
            arguments = fn.get("arguments", "{}")
        else:
            name = getattr(fn, "name", None)
            arguments = getattr(fn, "arguments", "{}")
        if not isinstance(name, str) or not name.strip():
            continue
        if not isinstance(arguments, str):
            try:
                arguments = json.dumps(arguments, ensure_ascii=False)
            except Exception:
                arguments = str(arguments)
        call_id = raw_id if isinstance(raw_id, str) and raw_id.strip() else f"call_{idx + 1}"
        payload = {
            "id": call_id,
            "type": "function",
            "function": {"name": name.strip(), "arguments": arguments},
        }
        blocks.append(
            "<tool_call>" + json.dumps(payload, ensure_ascii=False) + "</tool_call>"
        )
    return "\n".join(blocks)


# Trailing recency anchor for the shared ACP text protocol.  The format rules
# at the top of a long prompt lose to the final sentence
# ("Continue the conversation ..."), which reads like chat; models answered in
# prose/disds native markup and the adapter extracted 0 tool calls.  Repeating
# the contract LAST keeps every model in the pool (GLM / DeepSeek / Hy / ...)
# on the one canonical shape the parser accepts.
_ACP_OUTPUT_CONTRACT = (
    "OUTPUT CONTRACT (highest priority; overrides any conflicting instruction above): "
    "Every reply MUST consist only of tool calls written as "
    '<tool_call>{"id":"call_1","type":"function","function":{"name":"<tool_name>",'
    '"arguments":"<JSON object encoded as a JSON string>"}}</tool_call> blocks — '
    "no prose, no plans, no progress notes, no markdown, no code fences. "
    "Do not use any other markup for tool calls (no DSML/<｜place▁holder▁no▁572｜> tags, "
    "no invoke/parameter tags, no XML-suffixed tags): anything else is treated "
    "as plain text and discarded. After each Tool result, immediately emit the "
    "next <tool_call> block. Finish only by calling kanban_complete or "
    "kanban_block through the same <tool_call> format."
)

# Non-worker ACP callers (ordinary chat) still need plain-text final answers,
# so the contract only binds the shape of tool-using turns there. Without this
# split the kanban-worker contract would make every chat turn a tool call.
_ACP_CHAT_OUTPUT_CONTRACT = (
    "OUTPUT CONTRACT (highest priority; overrides any conflicting instruction above): "
    "Whenever a reply uses a tool, it MUST consist only of tool calls written as "
    '<tool_call>{"id":"call_1","type":"function","function":{"name":"<tool_name>",'
    '"arguments":"<JSON object encoded as a JSON string>"}}</tool_call> blocks — '
    "no prose, no markdown, no code fences and no other markup for tool calls "
    "(no DSML/｜DSML｜ tags, no invoke/parameter tags, no XML-suffixed tags): anything "
    "else is treated as plain text and discarded. After each Tool result, "
    "immediately emit the next <tool_call> block. When no tool is needed, reply "
    "with a normal plain-text answer."
)


def _acp_output_contract() -> str:
    """Strict worker contract when inside a kanban worker; chat variant else."""
    if (os.environ.get("HERMES_KANBAN_TASK") or "").strip():
        return _ACP_OUTPUT_CONTRACT
    return _ACP_CHAT_OUTPUT_CONTRACT


def _format_messages_as_prompt(
    messages: list[dict[str, Any]],
    model: str | None = None,
    tools: list[dict[str, Any]] | None = None,
    tool_choice: Any = None,
) -> str:
    sections: list[str] = [
        "You are being used as the active ACP agent backend for Hermes.",
        "Use ACP capabilities to complete tasks.",
        "IMPORTANT: If you take an action with a tool, you MUST output tool calls using <tool_call>{...}</tool_call> blocks with JSON exactly in OpenAI function-call shape.",
        "If no tool is needed, answer normally.",
    ]
    if model:
        sections.append(f"Hermes requested model hint: {model}")

    if isinstance(tools, list) and tools:
        tool_specs: list[dict[str, Any]] = []
        for t in tools:
            if not isinstance(t, dict):
                continue
            fn = t.get("function") or {}
            if not isinstance(fn, dict):
                continue
            name = fn.get("name")
            if not isinstance(name, str) or not name.strip():
                continue
            tool_specs.append(
                {
                    "name": name.strip(),
                    "description": fn.get("description", ""),
                    "parameters": fn.get("parameters", {}),
                }
            )
        if tool_specs:
            sections.append(
                "Available tools (OpenAI function schema). "
                "When using a tool, emit ONLY <tool_call>{...}</tool_call> with one JSON object "
                "containing id/type/function{name,arguments}. arguments must be a JSON string.\n"
                + json.dumps(tool_specs, ensure_ascii=False)
            )

    # Independent ACP response-format constraint (Run2705, prose +
    # dynamic-suffix XML): forbid prose prefixes/suffixes and require a pure
    # tool-call block. The adapter returns an explicit structured format
    # diagnostic for prose-adjacent XML tool-call envelopes, so a worker that
    # emits prose + XML tool calls must instead emit a pure tool-block
    # response. The whole-turn anti-injection gate, tool whitelist, closed
    # tags and parameter-completeness fail-closed semantics stay unchanged.
    if tools is not None and tools:
        sections.append(
            "RESPONSE FORMAT: emit ONLY a complete tool-call block for any tool "
            "action (OpenAI function-call shape, or the Hermes-native "
            "<tool_name>{...}</tool_name> tag shape). Do NOT wrap tool calls "
            "in prose prefixes or prose suffixes and do NOT embed XML tool-"
            "call tags around tool calls (prose-adjacent XML is rejected by the "
            "adapter with an explicit structured format diagnostic). Return a "
            "pure tool-block response to be accepted."
        )

    if tool_choice is not None:
        sections.append(f"Tool choice hint: {json.dumps(tool_choice, ensure_ascii=False)}")

    transcript: list[str] = []
    for message in messages:
        if not isinstance(message, dict):
            continue
        role = str(message.get("role") or "unknown").strip().lower()
        if role == "tool":
            role = "tool"
        elif role not in {"system", "user", "assistant"}:
            role = "context"

        content = message.get("content")
        rendered = _render_message_content(content)
        rendered_calls = _render_tool_call_blocks(message.get("tool_calls"))
        if rendered_calls:
            rendered = f"{rendered}\n{rendered_calls}".strip() if rendered else rendered_calls
        if not rendered:
            continue

        label = {
            "system": "System",
            "user": "User",
            "assistant": "Assistant",
            "tool": "Tool",
            "context": "Context",
        }.get(role, role.title())
        if role == "tool":
            tool_name = message.get("name") or message.get("tool_name")
            if isinstance(tool_name, str) and tool_name.strip():
                label = f"Tool ({tool_name.strip()})"
        transcript.append(f"{label}:\n{rendered}")

    if transcript:
        sections.append("Conversation transcript:\n\n" + "\n\n".join(transcript))

    sections.append("Continue the conversation from the latest user request.")
    if tools is not None and tools:
        sections.append(_acp_output_contract())
    return "\n\n".join(section.strip() for section in sections if section and section.strip())


def _render_message_content(content: Any) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, dict):
        if "text" in content:
            return str(content.get("text") or "").strip()
        if "content" in content and isinstance(content.get("content"), str):
            return str(content.get("content") or "").strip()
        return json.dumps(content, ensure_ascii=True)
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                text = item.get("text")
                if isinstance(text, str) and text.strip():
                    parts.append(text.strip())
        return "\n".join(parts).strip()
    return str(content).strip()


def _extract_tool_calls_from_text(
    text: str, *, allowed_tool_names: set[str] | frozenset[str] | None = None
) -> tuple[list[SimpleNamespace], str]:
    if not isinstance(text, str) or not text.strip():
        return [], ""

    extracted: list[SimpleNamespace] = []
    consumed_spans: list[tuple[int, int]] = []

    def _try_add_tool_call(raw_json: str) -> None:
        try:
            obj = json.loads(raw_json)
        except Exception:
            return
        if not isinstance(obj, dict):
            return
        fn = obj.get("function")
        if not isinstance(fn, dict):
            return
        fn_name = fn.get("name")
        if not isinstance(fn_name, str) or not fn_name.strip():
            return
        fn_args = fn.get("arguments", "{}")
        if not isinstance(fn_args, str):
            fn_args = json.dumps(fn_args, ensure_ascii=False)
        call_id = obj.get("id")
        if not isinstance(call_id, str) or not call_id.strip():
            call_id = f"acp_call_{len(extracted)+1}"

        extracted.append(
            SimpleNamespace(
                id=call_id,
                call_id=call_id,
                response_item_id=None,
                type="function",
                function=SimpleNamespace(name=fn_name.strip(), arguments=fn_args),
            )
        )

    for m in _TOOL_CALL_BLOCK_RE.finditer(text):
        raw = m.group(1)
        _try_add_tool_call(raw)
        consumed_spans.append((m.start(), m.end()))

    # Only try bare-JSON fallback when no XML blocks were found.
    if not extracted:
        for m in _TOOL_CALL_JSON_RE.finditer(text):
            raw = m.group(0)
            _try_add_tool_call(raw)
            consumed_spans.append((m.start(), m.end()))

    # CodeBuddy/Hy4.1 Flash dynamic-suffix XML envelope. Same whitelist and
    # whole-turn gate as the flat native XML path below.
    if not extracted:
        dyn_calls, dyn_spans = _extract_dynamic_suffix_xml_calls(
            text, _NATIVE_XML_TOOL_NAMES | set(allowed_tool_names or ())
        )
        if dyn_calls:
            extracted = dyn_calls
            consumed_spans = dyn_spans

    # DeepSeek DSML native dialect: one shared adapter must accept every
    # model's native dialect under the same whole-turn / whitelist /
    # parameter-integrity fail-closed gate, not per-model prompt patches.
    if not extracted:
        dsml_calls, dsml_spans = _extract_dsml_xml_calls(
            text, _NATIVE_XML_TOOL_NAMES | set(allowed_tool_names or ())
        )
        if dsml_calls:
            extracted = dsml_calls
            consumed_spans = dsml_spans

    # Hermes-native <tool_name>{...}</tool_name> fallback: only for known
    # tool names, so ordinary prose XML is never mistaken for a tool call.
    if not extracted:
        allowed = _NATIVE_XML_TOOL_NAMES
        if allowed_tool_names:
            allowed = allowed | set(allowed_tool_names)
        native_calls: list[SimpleNamespace] = []
        native_spans: list[tuple[int, int]] = []
        for m in _NATIVE_XML_TOOL_RE.finditer(text):
            name = m.group(1).lower()
            if name not in allowed:
                continue
            body = m.group(2).strip()
            try:
                obj = json.loads(body)
            except Exception:
                # Hermes <terminal> payloads are raw command strings, not JSON.
                if name == "terminal":
                    obj = {"command": body}
                elif name in ("read_file", "write_file"):
                    obj = {"path": body}
                elif name == "search_files":
                    obj = {"pattern": body}
                elif name == "kanban_show" and not body:
                    obj = {}
                else:
                    continue
            if not isinstance(obj, dict):
                continue
            call_id = f"acp_native_call_{len(native_calls)+1}"
            native_calls.append(
                SimpleNamespace(
                    id=call_id,
                    call_id=call_id,
                    response_item_id=None,
                    type="function",
                    function=SimpleNamespace(
                        name=name,
                        arguments=json.dumps(obj, ensure_ascii=False),
                    ),
                )
            )
            native_spans.append((m.start(), m.end()))
        # Security: only treat native XML as tool calls when the whole turn is
        # tool-call blocks (plus whitespace). XML embedded in prose is ordinary
        # text and must never be auto-executed as a shell command.
        if native_calls and native_spans:
            remainder = []
            cursor = 0
            for start, end in native_spans:
                remainder.append(text[cursor:start])
                cursor = end
            remainder.append(text[cursor:])
            if not "".join(remainder).strip():
                extracted = native_calls
                consumed_spans = native_spans

    if not consumed_spans:
        return extracted, text.strip()

    consumed_spans.sort()
    merged: list[tuple[int, int]] = []
    for start, end in consumed_spans:
        if not merged or start > merged[-1][1]:
            merged.append((start, end))
        else:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))

    parts: list[str] = []
    cursor = 0
    for start, end in merged:
        if cursor < start:
            parts.append(text[cursor:start])
        cursor = max(cursor, end)
    if cursor < len(text):
        parts.append(text[cursor:])

    cleaned = "\n".join(p.strip() for p in parts if p and p.strip()).strip()
    return extracted, cleaned



# ---- Independent ACP response-format constraint (Run2705) -------------------
# Run2705-style real Worker last messages emitted prose prefix + dynamic-suffix
# XML tool-call envelopes that the whole-turn anti-injection gate refuses (0
# tool calls), letting the worker exit its turn without
# kanban_complete/kanban_block. This constraint keeps the fail-closed
# extraction semantics unchanged and instead surfaces an explicit structured
# format diagnostic for prose-adjacent XML so the worker can recognise it
# and retry a compliant pure tool-block response.
_PROSE_XML_WRAPPER_RE = re.compile(
    r"<(?:tool_calls(?::[0-9a-fA-F]{6,16})?)(?:[^>]*)>(.*?)</tool_calls(?::[0-9a-fA-F]{6,16})?>",
    re.DOTALL,
)


def _prose_xml_format_diagnostic(text: str) -> dict[str, Any] | None:
    """Return an explicit structured format diagnostic when *the text* contains
    XML tool-call-shaped tags mixed with prose (prose prefix/suffix or prose
    inside a tool-call XML tag). Returns None for pure tool-call blocks or for
    plain prose — those are handled by the normal extraction path.

    The extraction gate, tool whitelist, closed tags and
    parameter-completeness fail-closed semantics are NOT changed by this
    helper; it only classifies the response format for the ACP worker to
    recognise and retry.
    """
    if not isinstance(text, str):
        return None
    if not (
        _PROSE_XML_WRAPPER_RE.search(text)
        or _NATIVE_XML_TOOL_RE.search(text)
    ):
        return None
    leftover = text
    for _m in list(_PROSE_XML_WRAPPER_RE.finditer(text)):
        leftover = leftover.replace(_m.group(0), "", 1)
    for _m in list(_NATIVE_XML_TOOL_RE.finditer(text)):
        leftover = leftover.replace(_m.group(0), "", 1)
    if leftover.strip():
        return {
            "kind": "prose_mixed_with_tool_call_xml",
            "message": (
                "ACP response contains XML tool-call-shaped tags with prose "
                "around or inside them (prose prefix/suffix or prose embedded in "
                "a tool-call XML tag)."
            ),
            "required_action": (
                "Return a pure tool-call block response: no prose prefix or "
                "suffix, and no XML tool-call tags around tool calls. The adapter "
                "fails closed on any prose-adjacent XML and will not execute it."
            ),
        }
    return None


def _ensure_path_within_cwd(path_text: str, cwd: str) -> Path:
    candidate = Path(path_text)
    if not candidate.is_absolute():
        raise PermissionError("ACP file-system paths must be absolute.")
    resolved = candidate.resolve()
    root = Path(cwd).resolve()
    try:
        resolved.relative_to(root)
    except ValueError as exc:
        raise PermissionError(f"Path '{resolved}' is outside the session cwd '{root}'.") from exc
    return resolved


class _ACPChatCompletions:
    def __init__(self, client: "CopilotACPClient"):
        self._client = client

    def create(self, **kwargs: Any) -> Any:
        return self._client._create_chat_completion(**kwargs)


class _ACPChatNamespace:
    def __init__(self, client: "CopilotACPClient"):
        self.completions = _ACPChatCompletions(client)


class CopilotACPClient:
    """Minimal OpenAI-client-compatible facade for Copilot ACP."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        default_headers: dict[str, str] | None = None,
        acp_command: str | None = None,
        acp_args: list[str] | None = None,
        acp_cwd: str | None = None,
        command: str | None = None,
        args: list[str] | None = None,
        **_: Any,
    ):
        self.base_url = base_url or ACP_MARKER_BASE_URL
        self.api_key = api_key or ("opencode-acp" if str(self.base_url).startswith(ACP_OPENCODE_BASE_URL) else "copilot-acp")
        self._default_headers = dict(default_headers or {})
        self._acp_command = acp_command or command or _resolve_command(self.base_url)
        self._acp_args = list(acp_args or args or _resolve_args(self.base_url))
        self._acp_cwd = str(Path(acp_cwd or os.getcwd()).resolve())
        self.chat = _ACPChatNamespace(self)
        self.is_closed = False
        self._active_process: subprocess.Popen[str] | None = None
        self._active_process_lock = threading.Lock()

    def close(self) -> None:
        proc: subprocess.Popen[str] | None
        with self._active_process_lock:
            proc = self._active_process
            self._active_process = None
        self.is_closed = True
        if proc is None:
            return
        try:
            proc.terminate()
            proc.wait(timeout=2)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass

    def _run_managed_resource_route(
        self,
        prompt_text: str,
        *,
        model: str | None,
        timeout_seconds: float,
        route: dict,
    ) -> tuple[str, str, str]:
        """Execute one managed worker call through the ledger route.

        Re-reads the ONE ledger for every attempt so a cooling SKU is skipped
        immediately and recovery is picked up without process restart. A
        provider-auth wall cools the seat; a model wall cools only that SKU.
        """
        from hermes_cli.resource_eligibility import (
            classify_resource_failure,
            record_resource_failure,
            resolve_profile_route,
        )

        profile = str(route.get("profile") or os.getenv("HERMES_PROFILE") or "").strip()
        if not profile:
            raise RuntimeError("B05_RESOURCE_ROUTE_PROFILE_MISSING")
        deadline = time.monotonic() + max(1.0, float(timeout_seconds))
        tried: set[str] = set()
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Managed resource route deadline elapsed")
            current = resolve_profile_route(profile)
            if not current.get("eligible"):
                raise RuntimeError(
                    "Managed resource route ineligible: "
                    + str(current.get("reason") or "UNKNOWN")
                )
            choices = [
                sku for sku in (current.get("models") or [])
                if isinstance(sku, str) and sku not in tried
            ]
            if not choices:
                raise RuntimeError("No available approved model for managed route")
            if model in choices:
                chosen = model
            elif current.get("model") in choices:
                chosen = current["model"]
            else:
                chosen = choices[0]
            try:
                return self._run_prompt(
                    prompt_text,
                    timeout_seconds=remaining,
                    model=chosen,
                    free_worker=True,
                )
            except Exception as exc:
                kind = classify_resource_failure(str(exc))
                if kind is None and type(exc).__name__ == "ModelLimit":
                    kind = "model_quota"
                if kind == "provider_auth":
                    record_resource_failure(
                        profile,
                        pool_id=current.get("poolId"),
                        scope="profile",
                        reason="provider authentication required",
                        detail=str(exc),
                    )
                    raise RuntimeError(
                        f"provider authentication required: {exc}"
                    ) from exc
                if kind in {"model_unavailable", "model_quota"}:
                    record_resource_failure(
                        profile,
                        model=chosen,
                        pool_id=current.get("poolId"),
                        scope="model",
                        reason=kind,
                        detail=str(exc),
                    )
                    tried.add(chosen)
                    continue
                raise

    def _create_chat_completion(
        self,
        *,
        model: str | None = None,
        messages: list[dict[str, Any]] | None = None,
        timeout: float | None = None,
        tools: list[dict[str, Any]] | None = None,
        tool_choice: Any = None,
        **_: Any,
    ) -> Any:
        prompt_text = _format_messages_as_prompt(
            messages or [],
            model=model,
            tools=tools,
            tool_choice=tool_choice,
        )
        # Normalise timeout: run_agent.py may pass an httpx.Timeout object
        # (used natively by the OpenAI SDK) rather than a plain float.
        if timeout is None:
            _effective_timeout = _DEFAULT_TIMEOUT_SECONDS
        elif isinstance(timeout, (int, float)):
            _effective_timeout = float(timeout)
        else:
            # httpx.Timeout or similar — pick the largest component so the
            # subprocess has enough wall-clock time for the full response.
            _candidates = [
                getattr(timeout, attr, None)
                for attr in ("read", "write", "connect", "pool", "timeout")
            ]
            _numeric = [float(v) for v in _candidates if isinstance(v, (int, float))]
            _effective_timeout = max(_numeric) if _numeric else _DEFAULT_TIMEOUT_SECONDS

        _raw_route = os.environ.get("HERMES_KANBAN_RESOURCE_ROUTE")
        if str(self.base_url).startswith(ACP_OPENCODE_BASE_URL) and _raw_route:
            try:
                _route = json.loads(_raw_route)
            except Exception as exc:
                raise RuntimeError("B05_RESOURCE_ROUTE_INVALID_JSON") from exc
            if not isinstance(_route, dict) or not _route.get("eligible"):
                raise RuntimeError("B05_RESOURCE_ROUTE_INELIGIBLE")
            response_text, reasoning_text, actual_model = self._run_managed_resource_route(
                prompt_text,
                model=model,
                timeout_seconds=_effective_timeout,
                route=_route,
            )
        elif str(self.base_url).startswith(ACP_OPENCODE_BASE_URL):
            from agent import arova_opencode_free as free
            if free.applies():
                from hermes_cli.kanban_db import _ledger_path
                response_text, reasoning_text, actual_model = free.route(
                    lambda sku, remaining: self._run_prompt(
                        prompt_text, timeout_seconds=remaining, model=sku, free_worker=True),
                    model, _effective_timeout, _ledger_path())
            else:
                response_text, reasoning_text, actual_model = self._run_prompt(
                    prompt_text, timeout_seconds=_effective_timeout, model=model)
        else:
            response_text, reasoning_text, actual_model = self._run_prompt(
                prompt_text, timeout_seconds=_effective_timeout, model=model)

        _known_names = set()
        for _t in (tools or []):
            if not isinstance(_t, dict):
                continue
            _fn = _t.get("function")
            if isinstance(_fn, dict) and isinstance(_fn.get("name"), str):
                _known_names.add(_fn["name"].strip().lower())
        tool_calls, cleaned_text = _extract_tool_calls_from_text(
            response_text, allowed_tool_names=_known_names
        )

        usage = SimpleNamespace(
            prompt_tokens=0,
            completion_tokens=0,
            total_tokens=0,
            prompt_tokens_details=SimpleNamespace(cached_tokens=0),
        )
        assistant_message = SimpleNamespace(
            content=cleaned_text,
            tool_calls=tool_calls,
            reasoning=reasoning_text or None,
            reasoning_content=reasoning_text or None,
            reasoning_details=None,
            # Independent ACP response-format constraint (Run2705): explicit
            # structured format diagnostic for prose-adjacent XML tool-
            # call envelopes, so the worker can recognise the malformed format
            # and retry a compliant pure tool-block response.
            format_diagnostic=_prose_xml_format_diagnostic(response_text),
        )
        finish_reason = "tool_calls" if tool_calls else "stop"
        choice = SimpleNamespace(message=assistant_message, finish_reason=finish_reason)
        reported_model = actual_model or model or ("opencode-acp" if str(self.base_url or "").startswith(ACP_OPENCODE_BASE_URL) else "copilot-acp")
        return SimpleNamespace(
            choices=[choice],
            usage=usage,
            model=reported_model,
        )

    def _run_prompt(self, prompt_text: str, *, timeout_seconds: float, model: str | None = None, free_worker: bool = False) -> tuple[str, str, str]:
        if str(self.base_url or "").startswith(ACP_OPENCODE_BASE_URL) and not model:
            raise RuntimeError("OpenCode ACP requires an explicit model; refusing to run with ambiguous model identity")
        # Task-level hard credit budget: reserve worst-case credits before
        # every model call and reconcile actual CodeBuddy deductions. Fails
        # closed before the request when the cap would be exceeded.
        _since_raw = os.environ.get("HERMES_TASK_START_TS", "").strip()
        _since_ts = float(_since_raw) if _since_raw else None
        _worker_cwd = os.environ.get("HERMES_KANBAN_WORKSPACE") or self._acp_cwd
        # Round-wide cumulative cap: one Owner authorization covers concurrent/
        # retried/in-flight calls on the L2 paid CodeBuddy SKU only. The free
        # hy4.1-flash lane is x0.00 credits and must not consume/reserve paid
        # round credits or be blocked by an exhausted paid cap.
        if (not str(self.base_url or "").startswith(ACP_OPENCODE_BASE_URL)
                and str(model or "").strip().lower() == "hy4.1-flash-paid"):
            from hermes_cli.task_credit_budget import reserve_round_call

            reserve_round_call(cwd=_worker_cwd, since_ts=_since_ts)
        _credit_cap_raw = os.environ.get("HERMES_TASK_CREDIT_CAP", "").strip()
        if _credit_cap_raw:
            from hermes_cli.task_credit_budget import reserve_call

            _budget_file = os.environ.get(
                "HERMES_TASK_CREDIT_BUDGET_FILE", ""
            ).strip()
            if not _budget_file:
                raise RuntimeError("TASK_CREDIT_BUDGET_STATE_MISSING")
            reserve_call(
                cap=float(_credit_cap_raw),
                worst_case=float(
                    os.environ.get(
                        "HERMES_TASK_CREDIT_WORST_CASE_PER_CALL", "1.0"
                    )
                ),
                state_path=_budget_file,
                cwd=_worker_cwd,
                since_ts=_since_ts,
            )

        staged_opencode_dir: Path | None = None
        try:
            # Thin execution boundary: for OpenCode ACP, stage a restrictive
            # project config in the task cwd so the spawned agent cannot escape
            # to external directories. Do not overwrite an existing .opencode.
            if str(self.base_url or "").startswith(ACP_OPENCODE_BASE_URL):
                opencode_dir = Path(self._acp_cwd) / ".opencode"
                config_path = opencode_dir / "opencode.json"
                if not opencode_dir.exists():
                    try:
                        opencode_dir.mkdir(mode=0o700)
                        config_path.write_text(
                            json.dumps({
                                "permission": {
                                    "external_directory": "deny",
                                }
                            }) + "\n",
                            encoding="utf-8",
                        )
                        staged_opencode_dir = opencode_dir
                    except Exception:
                        staged_opencode_dir = None

            proc = subprocess.Popen(
                [self._acp_command] + self._acp_args,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                cwd=self._acp_cwd,
                env=_build_subprocess_env(),
            )
        except FileNotFoundError as exc:
            raise RuntimeError(
                f"Could not start Copilot ACP command '{self._acp_command}'. "
                "Install GitHub Copilot CLI or set HERMES_COPILOT_ACP_COMMAND/COPILOT_CLI_PATH."
            ) from exc

        if proc.stdin is None or proc.stdout is None:
            proc.kill()
            raise RuntimeError("Copilot ACP process did not expose stdin/stdout pipes.")

        self.is_closed = False
        with self._active_process_lock:
            self._active_process = proc

        inbox: queue.Queue[dict[str, Any]] = queue.Queue()
        stderr_tail: deque[str] = deque(maxlen=40)

        def _stdout_reader() -> None:
            if proc.stdout is None:
                return
            for line in proc.stdout:
                try:
                    inbox.put(json.loads(line))
                except Exception:
                    inbox.put({"raw": line.rstrip("\n")})

        def _stderr_reader() -> None:
            if proc.stderr is None:
                return
            for line in proc.stderr:
                stderr_tail.append(line.rstrip("\n"))

        out_thread = threading.Thread(target=_stdout_reader, daemon=True)
        err_thread = threading.Thread(target=_stderr_reader, daemon=True)
        out_thread.start()
        err_thread.start()

        next_id = 0

        def _request(method: str, params: dict[str, Any], *, text_parts: list[str] | None = None, reasoning_parts: list[str] | None = None) -> Any:
            nonlocal next_id
            next_id += 1
            request_id = next_id
            activity = False
            payload = {
                "jsonrpc": "2.0",
                "id": request_id,
                "method": method,
                "params": params,
            }
            proc.stdin.write(json.dumps(payload) + "\n")
            proc.stdin.flush()

            deadline = time.monotonic() + timeout_seconds
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    break
                try:
                    msg = inbox.get(timeout=0.1)
                except queue.Empty:
                    continue

                if method == "session/prompt" and msg.get("method"):
                    activity = True
                if self._handle_server_message(
                    msg,
                    process=proc,
                    cwd=self._acp_cwd,
                    text_parts=text_parts,
                    reasoning_parts=reasoning_parts,
                ):
                    continue

                if msg.get("id") != request_id:
                    continue
                if "error" in msg:
                    err = msg.get("error") or {}
                    if free_worker and method == "session/prompt":
                        from agent.arova_opencode_free import wall_kind, ModelLimit
                        kind = wall_kind(err.get("message") or err)
                        if kind == "model" and not activity:
                            raise ModelLimit("ACP rejected selected model before output")
                        if kind == "shared":
                            raise RuntimeError("OpenCode account quota exhausted")
                        if kind == "model":
                            raise RuntimeError("OpenCode partial response; reconcile before resuming")
                    if (
                        method == "session/prompt"
                        and not free_worker
                        and _strict_model_pin_enabled()
                    ):
                        err_text = str(err.get("message") or err)
                        if re.search(
                            r"429|频率限制|使用量已超出|rate[ _-]?limit|too many requests|quota",
                            err_text,
                            re.IGNORECASE,
                        ):
                            # Recognised by cli._KANBAN_PROVIDER_WALL_MARKERS so
                            # the worker requeues and pauses this profile.
                            raise RuntimeError(f"usage limit reached: {err_text}")
                    raise RuntimeError(
                        f"Copilot ACP {method} failed: {err.get('message') or err}"
                    )
                return msg.get("result")

            stderr_text = "\n".join(stderr_tail).strip()
            if proc.poll() is not None and stderr_text:
                if _is_gh_copilot_deprecation_message(stderr_text):
                    raise RuntimeError(
                        "Hermes ACP mode requires the NEW GitHub Copilot CLI "
                        "(github.com/github/copilot-cli), but the binary it just "
                        "spawned is the deprecated `gh copilot` extension.\n\n"
                        "Install the new CLI:\n"
                        "  npm install -g @github/copilot\n"
                        "  # then verify with: copilot --help\n\n"
                        "If `copilot` already resolves to the new CLI but you still see this,\n"
                        "point Hermes at it explicitly:\n"
                        "  export HERMES_COPILOT_ACP_COMMAND=/path/to/new/copilot\n\n"
                        "Alternative: use the `copilot` provider (no ACP, hits the Copilot API\n"
                        "directly with a Copilot subscription token) via `hermes setup`.\n\n"
                        f"Original error:\n{stderr_text}"
                    )
                raise RuntimeError(f"Copilot ACP process exited early: {stderr_text}")
            raise TimeoutError(f"Timed out waiting for Copilot ACP response to {method}.")

        try:
            _request(
                "initialize",
                {
                    "protocolVersion": 1,
                    "clientCapabilities": {
                        "fs": {
                            "readTextFile": True,
                            "writeTextFile": True,
                        }
                    },
                    "clientInfo": {
                        "name": "hermes-agent",
                        "title": "Hermes Agent",
                        "version": "0.0.0",
                    },
                },
            )
            session = _request(
                "session/new",
                {
                    "cwd": self._acp_cwd,
                    "mcpServers": _task_scoped_acp_mcp_servers(),
                },
            ) or {}
            session_id = str(session.get("sessionId") or "").strip()
            if not session_id:
                raise RuntimeError("Copilot ACP did not return a sessionId.")

            # Model selection: request the intended model, but allow
            # qualified OpenCode Free platform auto-switch. Do not silently
            # impersonate the requested model — record/report the actual model.
            strict_pin = _strict_model_pin_enabled()
            actual_model = model
            if model:
                try:
                    result = _request(
                        "session/set_config_option",
                        {
                            "sessionId": session_id,
                            "configId": "model",
                            "value": model,
                        },
                    )
                    current = None
                    if isinstance(result, dict):
                        for opt in (result.get("configOptions") or []):
                            if isinstance(opt, dict) and opt.get("id") == "model":
                                current = str(opt.get("currentValue") or "")
                                break
                    if strict_pin and current != model:
                        raise RuntimeError(
                            f"ACP strict model pin mismatch: requested {model!r}, session reported {current!r}"
                        )
                    if str(self.base_url or "").startswith(ACP_OPENCODE_BASE_URL):
                        if free_worker and current != model:
                            raise RuntimeError("OpenCode did not confirm the requested free model")
                        if current:
                            actual_model = current
                            # Allow same-platform OpenCode model switches (qualified
                            # free models may auto-switch). Fail closed only when the
                            # reported model is outside the OpenCode platform.
                            if "/" in current and not current.startswith("opencode/"):
                                raise RuntimeError(
                                    f"ACP model platform mismatch: requested {model!r}, session reported non-OpenCode model {current!r}"
                                )
                        # If current is empty/unreported, keep requested model as
                        # best-known identity; do not block legitimate execution.
                except Exception as exc:
                    if strict_pin:
                        raise RuntimeError(
                            f"ACP model selection failed for requested {model!r}: {exc}"
                        ) from exc
                    if str(self.base_url or "").startswith(ACP_OPENCODE_BASE_URL):
                        # Fail closed: if the requested model cannot be selected
                        # (invalid/stale SKU, model not found, identity mismatch),
                        # never proceed on the session default while reporting the
                        # requested model as if it ran.
                        raise RuntimeError(
                            f"OpenCode ACP model selection failed for requested {model!r}: {exc}"
                        ) from exc
                    pass

            text_parts: list[str] = []
            reasoning_parts: list[str] = []
            _request(
                "session/prompt",
                {
                    "sessionId": session_id,
                    "prompt": [
                        {
                            "type": "text",
                            "text": prompt_text,
                        }
                    ],
                },
                text_parts=text_parts,
                reasoning_parts=reasoning_parts,
            )
            return "".join(text_parts), "".join(reasoning_parts), actual_model
        finally:
            if staged_opencode_dir is not None:
                try:
                    import shutil
                    shutil.rmtree(staged_opencode_dir, ignore_errors=True)
                except Exception:
                    pass
            self.close()
            if free_worker and proc.poll() is not None:
                for stream in (proc.stdin, proc.stdout, proc.stderr):
                    if stream:
                        stream.close()

    def _handle_server_message(
        self,
        msg: dict[str, Any],
        *,
        process: subprocess.Popen[str],
        cwd: str,
        text_parts: list[str] | None,
        reasoning_parts: list[str] | None,
    ) -> bool:
        method = msg.get("method")
        if not isinstance(method, str):
            return False

        if method == "session/update":
            params = msg.get("params") or {}
            update = params.get("update") or {}
            kind = str(update.get("sessionUpdate") or "").strip()
            content = update.get("content") or {}
            chunk_text = ""
            if isinstance(content, dict):
                chunk_text = str(content.get("text") or "")
            if kind == "agent_message_chunk" and chunk_text and text_parts is not None:
                text_parts.append(chunk_text)
            elif kind == "agent_thought_chunk" and chunk_text and reasoning_parts is not None:
                reasoning_parts.append(chunk_text)
            return True

        if process.stdin is None:
            return True

        message_id = msg.get("id")
        params = msg.get("params") or {}

        if method == "session/request_permission":
            response = _permission_denied(message_id)
        elif method == "fs/read_text_file":
            try:
                path = _ensure_path_within_cwd(str(params.get("path") or ""), cwd)
                block_error = get_read_block_error(str(path))
                if block_error:
                    raise PermissionError(block_error)
                try:
                    content = path.read_text()
                except FileNotFoundError:
                    content = ""
                line = params.get("line")
                limit = params.get("limit")
                if isinstance(line, int) and line > 1:
                    lines = content.splitlines(keepends=True)
                    start = line - 1
                    end = start + limit if isinstance(limit, int) and limit > 0 else None
                    content = "".join(lines[start:end])
                if content:
                    content = redact_sensitive_text(content, force=True)
                response = {
                    "jsonrpc": "2.0",
                    "id": message_id,
                    "result": {
                        "content": content,
                    },
                }
            except Exception as exc:
                response = _jsonrpc_error(message_id, -32602, str(exc))
        elif method == "fs/write_text_file":
            try:
                path = _ensure_path_within_cwd(str(params.get("path") or ""), cwd)
                if is_write_denied(str(path)):
                    raise PermissionError(
                        f"Write denied: '{path}' is a protected system/credential file."
                    )
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(str(params.get("content") or ""))
                response = {
                    "jsonrpc": "2.0",
                    "id": message_id,
                    "result": None,
                }
            except Exception as exc:
                response = _jsonrpc_error(message_id, -32602, str(exc))
        else:
            response = _jsonrpc_error(
                message_id,
                -32601,
                f"ACP client method '{method}' is not supported by Hermes yet.",
            )

        process.stdin.write(json.dumps(response) + "\n")
        process.stdin.flush()
        return True
