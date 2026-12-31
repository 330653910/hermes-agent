"""Skill write-origin provenance — ContextVar for distinguishing agent-sediment skill writes from foreground user-directed writes.

The curator only consolidates/prunes skills it autonomously created via the
background self-improvement review fork. Skills a user asks a foreground
agent to write belong to the user and must never be auto-curated.

This module exposes a ContextVar that run_agent.py sets before each tool
loop so tool handlers (e.g. skill_manage create) can check whether they
are executing inside the background-review fork.

The signal piggybacks on AIAgent._memory_write_origin, which is already
set to "background_review" for review-fork instances (see
_spawn_background_review in run_agent.py) and defaults to "assistant_tool"
for normal (foreground) agents.

Usage:
    from tools.skill_provenance import (
        set_current_write_origin,
        reset_current_write_origin,
        get_current_write_origin,
    )

    token = set_current_write_origin("background_review")
    try:
        ...  # tool runs here
    finally:
        reset_current_write_origin(token)

    # inside a tool:
    if get_current_write_origin() == "background_review":
        mark_agent_created(skill_name)
"""

import contextvars
import re


_write_origin: contextvars.ContextVar[str] = contextvars.ContextVar(
    "skill_write_origin",
    default="foreground",
)

# The sentinel value the background review fork uses; mirrors
# run_agent.py's AIAgent._memory_write_origin override in
# _spawn_background_review().
BACKGROUND_REVIEW = "background_review"


def set_current_write_origin(origin: str) -> contextvars.Token[str]:
    """Bind the active write origin to the current context.

    Returns a Token the caller must pass to reset_current_write_origin
    in a finally block.
    """
    return _write_origin.set(origin or "foreground")


def reset_current_write_origin(token: contextvars.Token[str]) -> None:
    """Restore the prior write origin context."""
    _write_origin.reset(token)


def get_current_write_origin() -> str:
    """Return the active write origin.

    Default: "foreground" — any tool call made by a regular (non-review)
    agent, from the CLI, the gateway, cron, or a subagent.

    "background_review" — the self-improvement review fork; only skills
    created under this origin should be marked agent-created for curator
    management.
    """
    return _write_origin.get()


def is_background_review() -> bool:
    """Convenience: True iff the current write origin is the background
    review fork."""
    return get_current_write_origin() == BACKGROUND_REVIEW


# The background-review fork runs with a memory/skill-only tool whitelist.
# That whitelist is thread-local and never applies to a construction session,
# but a review that tries (=and is denied) a file/terminal tool can describe
# the denial as a durable property of "this session".  Such a note then gets
# injected into later workers through MEMORY.md or SKILL.md and becomes a
# self-imposed restriction.  Keep those transient observations out of durable
# memory/skill writes; the review may still record the real fix or lesson.
_TRANSIENT_TOOL_RESTRICTION_CLAIM = re.compile(
    r"(?is)(?:"
    r"only\s+memory\s*/\s*skill(?:\s+tools)?"
    r"|memory\s*/\s*skill\s+tools\s+only"
    r"|(?:restricted|limited|denied|revoked|blocked).{0,70}memory\s*/\s*skill"
    r"|(?:restricted|limited|denied|revoked|blocked).{0,50}background[ -]review"
    r"|background[ -]review.{0,60}(?:denied|restricted|limited|blocked|revoked)"
    r"|tool[- ]mode\s+restriction\s+leak"
    r"|review-only\s+(?:tool\s+)?whitelist"
    r")"
)


def is_transient_tool_restriction_claim(text: str) -> bool:
    """True when *text* records a background-review tool restriction as if it
    were a durable property of the construction session."""
    return bool(text) and bool(_TRANSIENT_TOOL_RESTRICTION_CLAIM.search(text))
