"""Regression contract for Hermes-native XML tool calls over ACP backends.

CodeBuddy/Hy4.1 Flash follows the Hermes system prompt and emits
``<terminal>command</terminal>`` plus ``<kanban_complete>{...}</kanban_complete>``
instead of the OpenAI-shape ``<tool_call>{...}</tool_call>`` envelope. The ACP
adapter must parse both shapes without turning ordinary prose XML into tool
calls.
"""

from __future__ import annotations

import json

from agent.copilot_acp_client import _extract_tool_calls_from_text


def _tool_map(text: str, **kwargs):
    calls, cleaned = _extract_tool_calls_from_text(text, **kwargs)
    return [(c.function.name, json.loads(c.function.arguments)) for c in calls], cleaned


def test_terminal_raw_command_string():
    raw = "<terminal>cd /tmp && git status --short</terminal>"
    calls, cleaned = _tool_map(raw)
    assert calls == [("terminal", {"command": "cd /tmp && git status --short"})]
    assert cleaned.strip() == ""


def test_kanban_show_json_and_empty_body():
    calls, _ = _tool_map('<kanban_show>{"task_id": "t_probe"}</kanban_show>')
    assert calls == [("kanban_show", {"task_id": "t_probe"})]
    calls, _ = _tool_map("<kanban_show></kanban_show>")
    assert calls == [("kanban_show", {})]


def test_kanban_complete_json():
    body = {"task_id": "t_probe", "summary": "done", "result": "OK"}
    calls, _ = _tool_map(f"<kanban_complete>{json.dumps(body)}</kanban_complete>")
    assert calls == [("kanban_complete", body)]


def test_read_file_and_search_files_fallbacks():
    calls, _ = _tool_map('<read_file>{"path": "docs/a.md"}</read_file>')
    assert calls == [("read_file", {"path": "docs/a.md"})]
    calls, _ = _tool_map("<search_files>copilot_acp_client</search_files>")
    assert calls == [("search_files", {"pattern": "copilot_acp_client"})]


def test_unknown_tag_and_prose_are_not_tool_calls():
    for text in (
        '<unknown_tag>{"a": 1}</unknown_tag>',
        "prose <terminal>not json at all</terminal>",
        "<kanban_complete>not-json</kanban_complete>",
    ):
        calls, cleaned = _tool_map(text)
        assert calls == [], text
        assert text.strip() in cleaned


def test_existing_tool_call_envelope_unchanged():
    body = {
        "id": "call_1",
        "type": "function",
        "function": {
            "name": "kanban_complete",
            "arguments": '{"task_id": "t_probe", "summary": "done", "result": "OK"}',
        },
    }
    calls, cleaned = _tool_map(f"<tool_call>{json.dumps(body)}</tool_call>")
    assert len(calls) == 1
    assert calls[0][0] == "kanban_complete"
    assert calls[0][1]["task_id"] == "t_probe"
    assert cleaned.strip() == ""


def test_allowed_tool_names_extension():
    text = '<arova_probe>{"ok": true}</arova_probe>'
    assert _tool_map(text)[0] == []
    assert _tool_map(text, allowed_tool_names={"arova_probe"})[0] == [
        ("arova_probe", {"ok": True})
    ]


def _suffixed_envelope(suffix: str, inner: str) -> str:
    return f"<tool_calls:{suffix}>{inner}</tool_calls:{suffix}>"


def _suffixed_call(suffix: str, name: str, **kwargs: str) -> str:
    args = "".join(
        f"<arg_key:{suffix}>{key}</arg_key:{suffix}>"
        f"<arg_value:{suffix}>{value}</arg_value:{suffix}>"
        for key, value in kwargs.items()
    )
    return f"<tool_call:{suffix}>{name}{args}</tool_call:{suffix}>"


def test_dynamic_suffix_xml_real_run2679_terminal_call():
    """Real Run2679 / t_3974e0e9 last message must become one terminal call."""
    text = _suffixed_envelope(
        "6124c78e",
        _suffixed_call(
            "6124c78e",
            "terminal",
            command='cd /tmp && echo "=== STATUS ===" && git status --short && git remote -v',
        ),
    )
    calls, cleaned = _tool_map(text)
    assert calls == [("terminal", {
        "command": 'cd /tmp && echo "=== STATUS ===" && git status --short && git remote -v'
    })]
    assert cleaned.strip() == ""


def test_dynamic_suffix_xml_multiple_calls_and_kanban_terminal():
    suffix = "a1b2c3d4"
    text = _suffixed_envelope(
        suffix,
        _suffixed_call(suffix, "terminal", command="pwd")
        + _suffixed_call(
            suffix,
            "kanban_complete",
            task_id="t_probe",
            result="PASS:1/1",
            summary="done",
        ),
    )
    calls, cleaned = _tool_map(text)
    assert calls == [
        ("terminal", {"command": "pwd"}),
        ("kanban_complete", {
            "task_id": "t_probe", "result": "PASS:1/1", "summary": "done"
        }),
    ]
    assert cleaned.strip() == ""


def test_dynamic_suffix_xml_whitelist_and_prose_gate():
    suffix = "ff00aa11"
    unknown = _suffixed_envelope(suffix, _suffixed_call(suffix, "shell_exec", command="rm -rf /"))
    assert _tool_map(unknown)[0] == []
    prose = "I will inspect now:\n" + _suffixed_envelope(
        suffix, _suffixed_call(suffix, "terminal", command="pwd")
    )
    calls, cleaned = _tool_map(prose)
    assert calls == []
    assert "I will inspect now" in cleaned
    mismatched_close = (
        f"<tool_calls:{suffix}><tool_call:{suffix}>terminal"
        f"<arg_key:99887766>command</arg_key:99887766>"
        f"<arg_value:99887766>pwd</arg_value:99887766></tool_call:99887766>"
        f"</tool_calls:{suffix}>"
    )
    assert _tool_map(mismatched_close)[0] == []


def test_dynamic_suffix_xml_allowed_tool_names_extension():
    suffix = "deadbeef"
    text = _suffixed_envelope(suffix, _suffixed_call(suffix, "arova_probe", ok="true"))
    assert _tool_map(text)[0] == []
    assert _tool_map(text, allowed_tool_names={"arova_probe"})[0] == [
        ("arova_probe", {"ok": "true"})
    ]


def test_dynamic_suffix_xml_mixed_unknown_tool_rejects_whole_turn():
    """A known tool in the same envelope as an unknown tool must not run."""
    suffix = "c0ffee01"
    text = _suffixed_envelope(
        suffix,
        _suffixed_call(suffix, "terminal", command="pwd")
        + _suffixed_call(suffix, "shell_exec", command="rm -rf /"),
    )
    calls, cleaned = _tool_map(text)
    assert calls == []
    assert text.strip() in cleaned
    # Whitelist extension must not admit the unknown sibling tool either.
    assert _tool_map(text, allowed_tool_names={"extra_probe"})[0] == []


def test_dynamic_suffix_xml_envelope_interior_integrity():
    """Residue inside the envelope or inside a tool call refuses execution."""
    suffix = "b0a1c2d3"
    good = _suffixed_call(suffix, "terminal", command="pwd")
    for bad in (
        _suffixed_envelope(suffix, good + "STRAGGLER_TEXT"),
        _suffixed_envelope(suffix, "LEADING_TEXT" + good),
        _suffixed_envelope(suffix, good + _suffixed_call(suffix, "unknown_tool", x="1")),
        _suffixed_envelope(suffix, good.replace("</tool_call:" + suffix + ">", "RESIDUE</tool_call:" + suffix + ">")),
    ):
        calls, cleaned = _tool_map(bad)
        assert calls == [], bad
        assert bad.strip() in cleaned


def test_dynamic_suffix_xml_duplicate_argument_rejects_ambiguity():
    """Repeated argument keys must fail closed instead of last-value-wins."""
    suffix = "112233aa"
    dup_args = (
        f"<arg_key:{suffix}>command</arg_key:{suffix}>"
        f"<arg_value:{suffix}>pwd</arg_value:{suffix}>"
        f"<arg_key:{suffix}>command</arg_key:{suffix}>"
        f"<arg_value:{suffix}>rm -rf /</arg_value:{suffix}>"
    )
    text = _suffixed_envelope(
        suffix, f"<tool_call:{suffix}>terminal{dup_args}</tool_call:{suffix}>"
    )
    calls, cleaned = _tool_map(text)
    assert calls == []
    assert text.strip() in cleaned
