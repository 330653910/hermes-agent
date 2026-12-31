"""Headless kanban workers must end through the native terminal tools.

Regression for the SiliconFlow Xing4.1-Preview runs (t_85046a87 Run 491/496)
that made 18/22 real structured tool calls and then ended the turn with prose:
the dispatcher has no way to see that as completion, so the honest outcome is
a block. The conversation loop now nudges such a worker, bounded, to call
kanban_complete / kanban_block before the turn is accepted.

These tests cover the detection helper only; the live behaviour is verified by
a real native order run.
"""

from agent.conversation_loop import (
    KANBAN_TERMINAL_MAX_NUDGES,
    KANBAN_TERMINAL_TOOL_NAMES,
    _kanban_terminal_tool_called,
)


def test_terminal_names_are_the_native_mcp_tools():
    assert KANBAN_TERMINAL_TOOL_NAMES == ("kanban_complete", "kanban_block")
    assert KANBAN_TERMINAL_MAX_NUDGES >= 1


def test_no_tool_calls_means_not_terminal():
    assert _kanban_terminal_tool_called([]) is False
    assert _kanban_terminal_tool_called([{"role": "assistant", "content": "done"}]) is False


def test_non_terminal_tool_call_does_not_count():
    messages = [
        {"role": "assistant", "tool_calls": [{"function": {"name": "terminal"}}]},
        {"role": "tool", "content": "ok"},
    ]
    assert _kanban_terminal_tool_called(messages) is False


def test_native_terminal_call_is_detected_in_openai_shape():
    messages = [
        {"role": "assistant", "tool_calls": [{"function": {"name": "kanban_complete"}}]},
    ]
    assert _kanban_terminal_tool_called(messages) is True


def test_native_terminal_call_is_detected_in_flat_shape():
    messages = [{"role": "assistant", "tool_calls": [{"name": "kanban_block"}]}]
    assert _kanban_terminal_tool_called(messages) is True


def test_malformed_entries_are_ignored_not_trusted():
    messages = [
        {"role": "assistant", "tool_calls": [None, "x", {"function": None}, {"function": {}}]},
        {"role": "assistant", "tool_calls": "not-a-list"},
    ]
    assert _kanban_terminal_tool_called(messages) is False
