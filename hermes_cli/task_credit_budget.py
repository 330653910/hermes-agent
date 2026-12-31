"""Task-level hard credit budget for native kanban workers.

This is a budget guard on the *existing* resource ledger/pool path, not a new
scheduler or ledger: a task contract may declare ``credit_cap=<N>`` and
``credit_worst_case_per_call=<W>``. The cap is enforced before every ACP model
call and across retries via a per-task state file under HERMES_HOME. It
reserves a conservative worst-case credit amount per call and reconciles the
actual deduction from CodeBuddy's local credit log, so in-flight calls,
concurrent workers on the same task, and retries all share one finite budget.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
from datetime import datetime
from pathlib import Path
from time import time
from typing import Any

DEFAULT_WORST_CASE_PER_CALL = 1.0
_CAP_RE = re.compile(r"(?:^|[\s,;])credit_cap\s*=\s*([0-9]+(?:\.[0-9]+)?)", re.I)
_WORST_RE = re.compile(
    r"(?:^|[\s,;])credit_worst_case_per_call\s*=\s*([0-9]+(?:\.[0-9]+)?)", re.I
)
_CREDIT_LOG_RE = re.compile(
    r"\[SessionManager\]\[credit\]\s*Credit received:\s*"
    r"rootRequestId=(\S+),\s*source=(\S+),\s*credit=([0-9]+(?:\.[0-9]+)?)"
)
_LOG_TS_RE = re.compile(r"\[([0-9]{2}/[0-9]{2}/[0-9]{4},\s*[0-9]{1,2}:[0-9]{2}:[0-9]{2}\s*(?:AM|PM)\.[0-9]{3})\]")


def _parse_log_ts(ts: str | None) -> float | None:
    if not ts:
        return None
    try:
        return datetime.strptime(ts, "%m/%d/%Y, %I:%M:%S %p.%f").timestamp()
    except ValueError:
        return None


class TaskCreditCapError(RuntimeError):
    """Raised when another model call would exceed the task's hard credit cap."""


def parse_task_credit_cap(body: str | None) -> tuple[float | None, float]:
    """Return (cap, worst_case_per_call) from a task contract body."""
    text = body or ""
    cap_match = _CAP_RE.search(text)
    cap = float(cap_match.group(1)) if cap_match else None
    worst_match = _WORST_RE.search(text)
    worst = float(worst_match.group(1)) if worst_match else DEFAULT_WORST_CASE_PER_CALL
    if cap is not None and (cap <= 0 or worst <= 0):
        raise TaskCreditCapError("TASK_CREDIT_CAP_INVALID")
    return cap, worst


def budget_state_path(hermes_home: str | Path | None, task_id: str) -> Path:
    root = Path(hermes_home) if hermes_home else Path.home() / ".hermes"
    return root / "kanban" / "credit_budget" / f"{task_id}.json"


def _log_cwd_prefix(cwd: str | None) -> str | None:
    if not cwd:
        return None
    name = Path(cwd).name
    # CodeBuddy names log files "<cwd-basename>__<hash>.log"; sanitize like it does.
    return re.sub(r"[^A-Za-z0-9_-]", "_", name) + "__"


def read_actual_credits(
    *, cwd: str | None = None, since_ts: float | None = None
) -> float:
    """Sum deduplicated CodeBuddy credit deductions for the given worker scope.

    CodeBuddy may emit both ``raw_model_stream_event`` and ``response_done``
    credit records for the same ``rootRequestId``; deduplicating by request id
    and taking the maximum avoids double-counting one model call.
    """
    if cwd is None and since_ts is None:
        # Never attribute unrelated global account spending to a task.
        return 0.0
    log_root = Path.home() / ".codebuddy" / "logs"
    if not log_root.is_dir():
        return 0.0
    day_dirs = sorted(log_root.glob("20??-??-??"))
    if since_ts is not None:
        day_dirs = [d for d in day_dirs if d.stat().st_mtime >= since_ts - 86400]
    prefix = _log_cwd_prefix(cwd)
    by_request: dict[str, float] = {}
    for day in day_dirs:
        if not day.is_dir():
            continue
        for path in day.glob("*.log"):
            try:
                st = path.stat()
                if since_ts is not None and st.st_mtime < since_ts - 60:
                    continue
                if prefix and not path.name.startswith(prefix):
                    continue
                if st.st_size > 32 * 1024 * 1024:
                    continue
                text = path.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            for line in text.splitlines():
                match = _CREDIT_LOG_RE.search(line)
                if match is None:
                    continue
                if since_ts is not None:
                    ts_match = _LOG_TS_RE.search(line)
                    parsed_ts = _parse_log_ts(ts_match.group(1) if ts_match else None)
                    # Real CodeBuddy logs carry line timestamps: enforce the
                    # round/task window per line, not just by file mtime, so a
                    # long-lived log appended later never attributes historical
                    # deductions to a new budget window.
                    if parsed_ts is not None and parsed_ts < since_ts - 2:
                        continue
                rid, _source, credit = match.groups()
                value = float(credit)
                if value > by_request.get(rid, 0.0):
                    by_request[rid] = value
    return round(sum(by_request.values()), 6)


def _default_state(cap: float, worst_case: float) -> dict[str, Any]:
    return {
        "cap": cap,
        "worst_case_per_call": worst_case,
        "max_calls": int(cap // worst_case),
        "calls": 0,
        "reserved": 0.0,
        "actual": 0.0,
    }


def read_state(state_path: str | Path) -> dict[str, Any] | None:
    path = Path(state_path)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def _write_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def reserve_call(
    *,
    cap: float,
    worst_case: float,
    state_path: str | Path,
    cwd: str | None = None,
    since_ts: float | None = None,
) -> dict[str, Any]:
    """Atomically reserve one worst-case model call under the task's hard cap.

    Raises ``TaskCreditCapError`` before the caller may dispatch the model
    request when either the worst-case reservation or the observed actual
    deduction would cross ``cap``.
    """
    if cap <= 0 or worst_case <= 0:
        raise TaskCreditCapError("TASK_CREDIT_CAP_INVALID")
    path = Path(state_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    with open(lock_path, "a+", encoding="utf-8") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            state = read_state(path)
            if (
                state is None
                or float(state.get("cap", -1)) != cap
                or float(state.get("worst_case_per_call", -1)) != worst_case
            ):
                state = _default_state(cap, worst_case)
            actual = max(float(state.get("actual") or 0.0), read_actual_credits(cwd=cwd, since_ts=since_ts))
            state["actual"] = actual
            calls = int(state.get("calls") or 0)
            reserved = float(state.get("reserved") or 0.0)
            max_calls = int(state.get("max_calls") or (cap // worst_case))
            if (
                calls >= max_calls
                or reserved + worst_case > cap
                or actual >= cap
                or actual + worst_case > cap
            ):
                _write_state(path, state)
                raise TaskCreditCapError("TASK_CREDIT_CAP_REACHED")
            state["calls"] = calls + 1
            state["reserved"] = round(reserved + worst_case, 6)
            _write_state(path, state)
            return dict(state)
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


# ── Round-level cumulative cap ──────────────────────────────────────────────
# A single Owner authorization round may span more than one task/profile (L1
# free lane rotating to L2 paid, retries, concurrent workers). The declaration
# is bound once through the legal contract entry; every ACP call under this
# round shares one atomic reservation state, independent of HERMES_HOME
# profile scoping.

ROUND_CAP_DECLARATION = "_round-cap.json"
ROUND_CAP_STATE = "_round-state.json"


def round_cap_state_path(hermes_home: str | Path | None = None) -> Path:
    root = Path(hermes_home) if hermes_home else Path.home() / ".hermes"
    return root / "kanban" / "credit_budget" / ROUND_CAP_DECLARATION


def round_budget_state_path(hermes_home: str | Path | None = None) -> Path:
    root = Path(hermes_home) if hermes_home else Path.home() / ".hermes"
    return root / "kanban" / "credit_budget" / ROUND_CAP_STATE


def read_round_credit_cap(hermes_home: str | Path | None = None) -> dict[str, Any] | None:
    """Return the active round cap declaration, or None when absent/expired."""
    data = read_state(round_cap_state_path(hermes_home))
    if not isinstance(data, dict) or data.get("schema") != "AROVA-ROUND-CREDIT-CAP-V1":
        return None
    try:
        cap = float(data["cap"])
        worst = float(data.get("worst_case_per_call") or DEFAULT_WORST_CASE_PER_CALL)
        expires_at = float(data.get("expires_at") or 0)
    except (KeyError, TypeError, ValueError):
        return None
    if cap <= 0 or worst <= 0 or expires_at <= time():
        return None
    return {"cap": cap, "worst_case_per_call": worst, "expires_at": expires_at,
            "started_at": float(data.get("started_at") or 0)}


def reserve_round_call(
    *, cwd: str | None = None, since_ts: float | None = None,
    hermes_home: str | Path | None = None,
) -> dict[str, Any] | None:
    """Atomically reserve one call against the round-wide cumulative cap.

    No-op when no active declaration exists. Raises ``TaskCreditCapError``
    before any model request would exceed the declared round budget.
    """
    declaration = read_round_credit_cap(hermes_home)
    if declaration is None:
        return None
    window_start = declaration["started_at"] or since_ts
    return reserve_call(
        cap=declaration["cap"],
        worst_case=declaration["worst_case_per_call"],
        state_path=round_budget_state_path(hermes_home),
        cwd=cwd,
        since_ts=window_start,
    )


def check_round_cap_available(
    *, hermes_home: str | Path | None = None,
) -> bool:
    """Read-only pre-spawn gate for the round-wide cumulative cap."""
    declaration = read_round_credit_cap(hermes_home)
    if declaration is None:
        return True
    state = read_state(round_budget_state_path(hermes_home)) or {}
    cap = declaration["cap"]
    worst = declaration["worst_case_per_call"]
    max_calls = int(state.get("max_calls") or (cap // worst))
    calls = int(state.get("calls") or 0)
    reserved = float(state.get("reserved") or 0.0)
    actual = float(state.get("actual") or 0.0)
    return not (calls >= max_calls or reserved + worst > cap or actual + worst > cap)
