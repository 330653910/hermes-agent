"""Thread-local evidence of real tool denials in the current worker Run.

Why this exists
---------------
The background self-improvement review fork runs with a memory/skill-only
tool whitelist.  That whitelist is thread-local and never applies to the
main construction thread, but a review transcript or a durable note can
still describe the restriction.  A worker has occasionally read that text
and called ``kanban_block`` claiming its own tools were "revoked" even
though every tool call in that Run succeeded.

``kanban_block`` uses this module to require *actual* denial evidence for
such a claim: the tool executor records every real pre-tool denial here,
and the block handler refuses an unverified revocation claim.  The store is
thread-local on purpose: the review fork records its own denials in its
own thread and they can never satisfy a construction thread's guard.

This is not a permission grant and not a bypass.  It only prevents a
self-diagnosed restriction from parking a card whose tools are working.
"""
from __future__ import annotations

import threading
from typing import Any, Dict, List

_state = threading.local()


def record_tool_denial(tool_name: str, message: str) -> None:
    """Record one real pre-tool denial in the current thread."""
    denials = getattr(_state, "denials", None)
    if denials is None:
        denials = []
        _state.denials = denials
    denials.append(
        {
            "tool": str(tool_name or "")[:120],
            "message": str(message or "")[:500],
        }
    )


def get_tool_denials() -> List[Dict[str, Any]]:
    """Return the real denials recorded in the current thread."""
    return list(getattr(_state, "denials", ()) or ())


def clear_tool_denials() -> None:
    """Clear the current thread's denial evidence (tests / fresh Runs)."""
    _state.denials = []
