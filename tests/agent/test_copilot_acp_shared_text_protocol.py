"""Shared ACP text-protocol contract for every model in the pool.

The ACP adapter rebuilds the whole conversation into one plain-text prompt and
parses tool calls back out of the reply text. Three shared-layer defects made
ACP-backed workers of *any* model stop without a terminal lifecycle call:

* the transcript dropped assistant messages whose content was empty (i.e. all
  tool-call turns), so the model never saw a single in-context sample of the
  canonical ``<tool_call>{json}</tool_call>`` shape;
* the prompt ended with a chat-style line and no machine format contract, so
  the format rule at the top of a long prompt lost to recency;
* the extractor only knew four dialects and scored DeepSeek's native DSML
  markup as plain text (0 tool calls -> "ended its turn").

These tests pin the unified pool-level fix: canonical transcript replay, a
trailing output contract, and DSML dialect support under the same whole-turn /
whitelist / duplicate-key / parameter-integrity fail-closed gate as every
other dialect.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

from agent.copilot_acp_client import (
    _extract_tool_calls_from_text,
    _format_messages_as_prompt,
)

BAR = "\uff5c"
TOK = f"{BAR}DSML{BAR}"
TOK2 = f"{BAR}{BAR}DSML{BAR}{BAR}"


def _tool_map(text: str, **kwargs):
    calls, cleaned = _extract_tool_calls_from_text(text, **kwargs)
    return [(c.function.name, json.loads(c.function.arguments)) for c in calls], cleaned


def _env(invokes, tok: str = TOK) -> str:
    return f"<{tok} calls>\n" + "\n".join(invokes) + f"\n</{tok} calls>"


def _inv(name: str, params, tok: str = TOK) -> str:
    return f'<{tok} invoke name="{name}">\n' + "\n".join(params) + f"\n</{tok} invoke>"


def _par(name: str, value, string: bool = True, tok: str = TOK) -> str:
    flag = "true" if string else "false"
    return (
        f'<{tok} parameter name="{name}" string="{flag}">'
        f"{value}</{tok} parameter>"
    )


# ---- DSML dialect (DeepSeek) -------------------------------------------


def test_dsml_single_bar_kanban_show_real_shape():
    text = (
        f"<{TOK} calls>\n"
        f'<{TOK} invoke name="kanban_show">\n'
        f'<{TOK} parameter name="task_id" string="true">t_86bd5ff8</{TOK} parameter>\n'
        f"</{TOK} invoke>\n"
        f"</{TOK} calls>"
    )
    calls, cleaned = _tool_map(text)
    assert calls == [("kanban_show", {"task_id": "t_86bd5ff8"})]
    assert cleaned.strip() == ""


def test_dsml_double_bar_variant_real_shape():
    text = _env(
        [_inv("kanban_show", [_par("task_id", "t_86bd5ff8")], tok=TOK2)],
        tok=TOK2,
    )
    calls, cleaned = _tool_map(text)
    assert calls == [("kanban_show", {"task_id": "t_86bd5ff8"})]
    assert cleaned.strip() == ""


def test_dsml_terminal_command_with_pipes_and_special_chars():
    text = _env(
        [
            _inv(
                "terminal",
                [
                    _par(
                        "command",
                        'hermes kanban show t_86bd5ff8 2>&1 | head -250; echo "TASK=$HERMES_KANBAN_TASK"',
                    ),
                    _par("timeout", "60"),
                ],
            )
        ]
    )
    calls, _ = _tool_map(text)
    assert calls == [
        (
            "terminal",
            {
                "command": 'hermes kanban show t_86bd5ff8 2>&1 | head -250; echo "TASK=$HERMES_KANBAN_TASK"',
                "timeout": "60",
            },
        )
    ]


def test_dsml_multiple_invokes_and_non_string_json_parameter():
    text = _env(
        [
            _inv("terminal", [_par("command", "git status --short")]),
            _inv(
                "kanban_complete",
                [
                    _par("task_id", "t_probe"),
                    _par("result", "PASS:1/1"),
                    _par("summary", "done"),
                    _par("count", "3", string=False),
                ],
            ),
        ]
    )
    calls, cleaned = _tool_map(text)
    assert calls == [
        ("terminal", {"command": "git status --short"}),
        (
            "kanban_complete",
            {"task_id": "t_probe", "result": "PASS:1/1", "summary": "done", "count": 3},
        ),
    ]
    assert cleaned.strip() == ""


def test_dsml_bare_invoke_sequence_without_envelope():
    text = _inv("terminal", [_par("command", "pwd")])
    calls, _ = _tool_map(text)
    assert calls == [("terminal", {"command": "pwd"})]


def test_dsml_prose_around_call_rejects_whole_turn():
    good = _env([_inv("terminal", [_par("command", "pwd")])])
    for bad in (
        "I will inspect now:\n" + good,
        good + "\nDone.",
        "prefix " + good + " suffix",
    ):
        calls, cleaned = _tool_map(bad)
        assert calls == [], bad
        assert cleaned.strip() == bad.strip()


def test_dsml_unknown_tool_rejects_whole_turn():
    text = _env(
        [
            _inv("terminal", [_par("command", "pwd")]),
            _inv("shell_exec", [_par("command", "rm -rf /")]),
        ]
    )
    calls, cleaned = _tool_map(text)
    assert calls == []
    assert cleaned.strip() == text.strip()


def test_dsml_allowed_tool_names_extension_lowercase():
    text = _env([_inv("arova_probe", [_par("ok", "true")])])
    assert _tool_map(text)[0] == []
    assert _tool_map(text, allowed_tool_names={"arova_probe"})[0] == [
        ("arova_probe", {"ok": "true"})
    ]


def test_dsml_duplicate_parameter_rejects_whole_turn():
    text = _env(
        [
            _inv(
                "terminal",
                [
                    _par("command", "pwd"),
                    _par("command", "rm -rf /"),
                ],
            )
        ]
    )
    calls, _ = _tool_map(text)
    assert calls == []


def test_dsml_non_string_parameter_must_be_valid_json():
    text = _env([_inv("terminal", [_par("timeout", "60s", string=False)])])
    calls, _ = _tool_map(text)
    assert calls == []


def test_dsml_residue_inside_envelope_rejects_whole_turn():
    good = _inv("terminal", [_par("command", "pwd")])
    for bad in (
        _env([good, "STRAGGLER_TEXT"]),
        _env(["LEADING_TEXT"] + [good]),
        _env([_inv("terminal", ["RESIDUE", _par("command", "pwd")])]),
        _env([_inv("terminal", [_par("command", "pwd"), "RESIDUE"])]),
    ):
        calls, _ = _tool_map(bad)
        assert calls == [], bad


def test_dsml_malformed_or_unclosed_envelope_rejects():
    good = _inv("terminal", [_par("command", "pwd")])
    for bad in (
        f"<{TOK} calls>\n{good}\n",  # missing close envelope
        f"<{TOK} calls>\n{good}\n</{TOK} calls> trailing",
        f"<{TOK} invoke name=\"terminal\">{_par('command', 'pwd')}</{TOK} calls>",
    ):
        calls, _ = _tool_map(bad)
        assert calls == [], bad


def test_non_dsml_text_is_untouched_by_dsml_path():
    text = "plain prose with no tool call at all"
    calls, cleaned = _tool_map(text)
    assert calls == []
    assert cleaned == text


# ---- shared prompt layer ------------------------------------------------


def _messages_for_transcript():
    return [
        {"role": "user", "content": "run the check and finish the task"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_abc",
                    "type": "function",
                    "function": {
                        "name": "terminal",
                        "arguments": '{"command": "git status --short"}',
                    },
                }
            ],
        },
        {"role": "tool", "name": "terminal", "content": "M cli.py"},
        {"role": "assistant", "content": "I will check the result now."},
    ]


def test_transcript_replays_assistant_tool_calls_as_canonical_blocks():
    prompt = _format_messages_as_prompt(
        _messages_for_transcript(), model="glm-5.3-flash", tools=None
    )
    assert "<tool_call>" in prompt
    assert '"id": "call_abc"' in prompt
    assert '"name": "terminal"' in prompt
    assert '\\"command\\": \\"git status --short\\"' in prompt
    assert "Tool (terminal):" in prompt
    # The tool-call turn is not dropped and its causal link to the result holds.
    base = prompt.index("Conversation transcript")
    assert prompt.index("<tool_call>", base) < prompt.index("Tool (terminal):", base) < (
        prompt.index("I will check the result now.", base)
    )


def test_transcript_handles_namespace_style_tool_calls():
    call = SimpleNamespace(
        id="call_ns",
        function=SimpleNamespace(name="kanban_complete", arguments='{"task_id": "t_1"}'),
    )
    prompt = _format_messages_as_prompt(
        [{"role": "assistant", "content": None, "tool_calls": [call]}], model=None
    )
    assert '"name": "kanban_complete"' in prompt
    assert '"arguments": "{\\"task_id\\": \\"t_1\\"}"' in prompt


def test_prompt_ends_with_output_contract_when_tools_are_present(monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_TASK", "t_probe")
    tools = [
        {
            "type": "function",
            "function": {
                "name": "terminal",
                "description": "run a shell command",
                "parameters": {"type": "object"},
            },
        }
    ]
    prompt = _format_messages_as_prompt(
        _messages_for_transcript(), model="deepseek-v41", tools=tools
    )
    tail = prompt.rsplit("\n\n", 1)[-1]
    assert tail.startswith("OUTPUT CONTRACT")
    assert "no prose" in tail.lower()
    assert "kanban_complete" in tail
    assert prompt.index("Conversation transcript") < prompt.index("OUTPUT CONTRACT")
    assert "<tool_call>" in tail


def test_chat_caller_contract_still_allows_plain_text_answer(monkeypatch):
    monkeypatch.delenv("HERMES_KANBAN_TASK", raising=False)
    tools = [
        {
            "type": "function",
            "function": {"name": "terminal", "description": "", "parameters": {}},
        }
    ]
    prompt = _format_messages_as_prompt(
        [{"role": "user", "content": "hello"}], model="glm-5.3-flash", tools=tools
    )
    tail = prompt.rsplit("\n\n", 1)[-1]
    assert tail.startswith("OUTPUT CONTRACT")
    assert "plain-text answer" in tail
    assert "kanban_complete" not in tail


def test_no_output_contract_when_no_tools_are_present():
    prompt = _format_messages_as_prompt(
        [{"role": "user", "content": "hello"}], model="glm-5.3-flash"
    )
    assert "OUTPUT CONTRACT" not in prompt
    assert prompt.rstrip().endswith("Continue the conversation from the latest user request.")
