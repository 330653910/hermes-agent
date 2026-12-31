"""Elastic task-driven concurrency controller for L1 free resource buckets.

Owner command 2026-12-31: the shared-account concurrency ceiling is a
TIME-VARYING observed limit, not a fixed seat count. A bucket may sustain 3
at one hour and 10 at another (e.g. quiet periods); the dispatcher must
follow the observed limit instead of hard-coding 2 or 4 seats.

Closed loop, stored in the existing Owner resource ledger under
``elasticConcurrency`` (no second ledger, no scheduler):

* **start conservative** - a bucket starts at its Owner-configured
  ``concurrency`` (the minimum across the shared ``quotaPoolId`` group);
* **probe upward on clean evidence** - after ``limit`` real successful task
  completions on the bucket's profiles since the last change, and only while
  the bucket is saturated with work waiting, the gateway tick may try
  ``limit + 1`` (one step at a time; each promotion resets the clean count);
* **shrink on an observed quota wall** - a wall at a RAISED level steps the
  level straight back to the Owner-configured base (that base is the anchor
  the Owner authorized; the raised part is what the wall just disproved). A
  wall at or below the base halves the level (floor 1). Walls of the same
  incident within ``WALL_DEBOUNCE_SECONDS`` shrink only once;
* **recover after cooldown** - the reduced level is retained; once the
  existing cooldown machinery expires and clean completions accrue again, the
  loop probes back up by itself (a later quiet period can climb to 10 again);
* **idle decay** - a raised level is evidence about a recent time window.
  When no clean completion, promotion, wall or decay touched the bucket for
  ``IDLE_DECAY_SECONDS``, the level steps down by one toward the base (never
  below it). A level won at night is not spent blindly on a later burst after
  hours of silence;
* **Owner reset** - editing the pool ``concurrency`` in the ledger changes
  the configured base and resets that bucket's controller state to the base;
* **scope** - only L1_FREE quota groups are governed; L2 credits-only
  fallback stays static so no unauthorized paid spend is probed.

This module never kills or pauses running work: limits only gate the next
spawn decision (through the existing dispatch-limit path).

The state block lives in ``resource-state.json`` next to the other runtime
facts (``profileQuotaCooldowns`` etc.); Owner policy fields are untouched and
every writer uses the same advisory lock + atomic replace.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Optional

ROOT_KEY = "elasticConcurrency"
SCHEMA = "AROVA-ELASTIC-CONCURRENCY-V1"
# Pure safety ceiling against pathological unbounded growth; the real limit is
# learned from observed walls and is expected to be far below this number.
MAX_LIMIT = 32
# Walls of one shared-account incident (all concurrent workers hitting 429 at
# once) must shrink the level only once, not once per worker.
WALL_DEBOUNCE_SECONDS = 300.0
# A raised level is only valid while the bucket keeps proving it (clean
# completions) or keeps being exercised; after this long with none of
# completion / promotion / wall / prior decay, the level steps down by one
# toward the Owner-configured base (never below it). 30 minutes per step:
# an overnight 10 decays to a base of 2 in ~4 idle hours.
IDLE_DECAY_SECONDS = 1800.0
# Bounded level-transition trail kept per bucket inside the existing ledger:
# answers "why did the level move" without a second ledger or time-series DB.
HISTORY_LIMIT = 32


def _history_of(entry: Any) -> list:
    """Existing bounded transition trail of a stored entry (never shared)."""
    raw = entry.get("history") if isinstance(entry, dict) else None
    if not isinstance(raw, list):
        return []
    return [dict(row) for row in raw if isinstance(row, dict)][-HISTORY_LIMIT:]


def _append_history(history: list, event: str, now: float, **fields: Any) -> None:
    record: dict = {"at": _iso(now), "ts": round(float(now), 3), "event": event}
    for key, value in fields.items():
        if value is not None:
            record[key] = value
    history.append(record)
    del history[:-HISTORY_LIMIT]


def _iso(now: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))


def _default_ledger_path() -> Path:
    from hermes_cli import kanban_db as _kb

    return _kb._ledger_path()


def _read_ledger(path: Path) -> Optional[dict]:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    return data if isinstance(data, dict) else None


def _write_ledger(path: Path, ledger: dict) -> bool:
    try:
        tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
        tmp.write_text(
            json.dumps(ledger, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, path)
        return True
    except OSError:
        return False


def _locked_update(path: Path, mutate) -> Optional[Any]:
    """Run ``mutate(ledger) -> (changed, result)`` under the shared lock.

    Uses the exact lock file + atomic replace convention of the other ledger
    writers so concurrent runtime updates never lose one another. Returns the
    mutate result, or None when the ledger is missing/unreadable or unchanged.
    """
    path = Path(path)
    lock_path = path.with_suffix(path.suffix + ".lock")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(lock_path, "a+", encoding="utf-8") as lockf:
            try:
                import fcntl

                fcntl.flock(lockf.fileno(), fcntl.LOCK_EX)
            except (ImportError, OSError):
                pass
            ledger = _read_ledger(path)
            if ledger is None:
                return None
            changed, result = mutate(ledger)
            if not changed:
                return result
            if not _write_ledger(path, ledger):
                return None
            return result
    except OSError:
        return None


def _pools(ledger: Any) -> list:
    pools = ledger.get("pools") if isinstance(ledger, dict) else None
    return pools if isinstance(pools, list) else []


def group_key_for_profile(ledger: Any, profile: str) -> Optional[str]:
    """Shared-account quota identity of the L1 free group owning ``profile``."""
    name = (profile or "").strip()
    if not name:
        return None
    try:
        from hermes_cli import kanban_db as _kb

        for index, pool in enumerate(_pools(ledger)):
            if not isinstance(pool, dict):
                continue
            if name not in _kb._b05_pool_profiles(pool):
                continue
            if _kb._b05_pool_tier_rank(pool) != 0:
                return None  # L2+ fallback stays static, never auto-probed
            return _kb._b05_pool_identity(pool, index)
    except Exception:
        return None
    return None


def configured_base(ledger: Any, group_key: str) -> Optional[int]:
    """Owner-configured concurrency for a group (min across shared records)."""
    if not isinstance(group_key, str) or not group_key:
        return None
    try:
        from hermes_cli import kanban_db as _kb

        caps: list[int] = []
        for index, pool in enumerate(_pools(ledger)):
            if not isinstance(pool, dict):
                continue
            if _kb._b05_pool_identity(pool, index) != group_key:
                continue
            raw = pool.get("concurrency")
            if isinstance(raw, bool):
                continue
            try:
                caps.append(int(raw))
            except (TypeError, ValueError, OverflowError):
                continue
        return min(caps) if caps else None
    except Exception:
        return None


def _fresh_entry(entry: Any, base: int, now: Optional[float] = None) -> dict:
    """Normalize a stored entry; an Owner base change resets the level."""
    if (
        isinstance(entry, dict)
        and entry.get("base_concurrency") == base
    ):
        try:
            limit = int(entry.get("limit"))
        except (TypeError, ValueError, OverflowError):
            limit = base
        if 1 <= limit <= MAX_LIMIT:
            out = dict(entry)
            out["base_concurrency"] = base
            out["limit"] = limit
            out["clean_required"] = limit
            try:
                out["clean_completions"] = max(0, int(out.get("clean_completions") or 0))
            except (TypeError, ValueError, OverflowError):
                out["clean_completions"] = 0
            out["history"] = _history_of(entry)
            return out
    history = _history_of(entry)
    if isinstance(entry, dict) and now is not None:
        _append_history(
            history,
            "owner_base_reset",
            float(now),
            from_base=entry.get("base_concurrency"),
            to_base=base,
        )
    return {
        "schema": SCHEMA,
        "base_concurrency": base,
        "limit": base,
        "clean_required": base,
        "clean_completions": 0,
        "last_clean_at": None,
        "last_wall_at": None,
        "last_wall_profile": None,
        "last_promoted_at": None,
        "last_decay_at": None,
        "wall_events": 0,
        "history": history,
    }


def _state_map(ledger: dict) -> dict:
    state = ledger.get(ROOT_KEY)
    if not isinstance(state, dict):
        state = {}
        ledger[ROOT_KEY] = state
    return state


def group_limit(ledger: Any, group_key: str, base: int) -> int:
    """Effective concurrency for a group: controller level or configured base.

    Pure read used by the capacity/dispatch readers. A missing, malformed or
    stale-base entry falls back to the Owner-configured base (fail-safe).
    """
    try:
        base_int = int(base)
    except (TypeError, ValueError, OverflowError):
        base_int = 0
    if base_int <= 0 or not isinstance(group_key, str) or not group_key:
        return max(0, base_int)
    if not isinstance(ledger, dict):
        return base_int
    state = ledger.get(ROOT_KEY)
    if not isinstance(state, dict):
        return base_int
    entry = state.get(group_key)
    if not isinstance(entry, dict):
        return base_int
    if entry.get("base_concurrency") != base_int:
        return base_int
    try:
        limit = int(entry.get("limit"))
    except (TypeError, ValueError, OverflowError):
        return base_int
    if limit < 1:
        return base_int
    return min(limit, MAX_LIMIT)


def snapshot(ledger: Any, *, now: Optional[float] = None) -> dict:
    """Read-only summary of controller levels for capacity.json / reports."""
    out: dict[str, dict] = {}
    try:
        from hermes_cli import kanban_db as _kb

        state = ledger.get(ROOT_KEY) if isinstance(ledger, dict) else None
        state = state if isinstance(state, dict) else {}
        seen: set[str] = set()
        for index, pool in enumerate(_pools(ledger)):
            if not isinstance(pool, dict):
                continue
            if _kb._b05_pool_tier_rank(pool) != 0:
                continue
            key = _kb._b05_pool_identity(pool, index)
            if not key or key in seen:
                continue
            seen.add(key)
            base = configured_base(ledger, key)
            if base is None or base <= 0:
                continue
            entry = state.get(key)
            limit = group_limit(ledger, key, base)
            row: dict[str, Any] = {
                "configured_base": base,
                "limit": limit,
                "direction": "raised" if limit > base else ("lowered" if limit < base else "base"),
            }
            if isinstance(entry, dict) and entry.get("base_concurrency") == base:
                row.update({
                    "clean_completions": int(entry.get("clean_completions") or 0),
                    "clean_required": limit,
                    "last_clean_at": entry.get("last_clean_at"),
                    "last_wall_at": entry.get("last_wall_at"),
                    "last_promoted_at": entry.get("last_promoted_at"),
                    "last_decay_at": entry.get("last_decay_at"),
                    "idle_decay_seconds": IDLE_DECAY_SECONDS,
                    "wall_events": int(entry.get("wall_events") or 0),
                    "history": _history_of(entry)[-16:],
                })
            out[key] = row
    except Exception:
        return {}
    return out


def note_clean_completion(
    profile: str, *, now: Optional[float] = None, path: Optional[os.PathLike | str] = None
) -> Optional[dict]:
    """Record one real successful run for the profile's L1 free bucket."""
    current = time.time() if now is None else float(now)
    target = Path(path) if path is not None else _default_ledger_path()

    def _mutate(ledger: dict):
        key = group_key_for_profile(ledger, profile)
        if not key:
            return False, None
        base = configured_base(ledger, key)
        if base is None or base <= 0:
            return False, None
        state = _state_map(ledger)
        entry = _fresh_entry(state.get(key), base, now=current)
        limit = entry["limit"]
        entry["clean_completions"] = min(limit, int(entry["clean_completions"]) + 1)
        entry["last_clean_at"] = current
        entry["updated_at"] = _iso(current)
        state[key] = entry
        return True, {"group": key, "limit": limit,
                      "clean_completions": entry["clean_completions"]}

    return _locked_update(target, _mutate)


def note_quota_wall(
    profile: str,
    *,
    detail: str = "",
    now: Optional[float] = None,
    path: Optional[os.PathLike | str] = None,
) -> Optional[dict]:
    """Shrink the profile's L1 free bucket after an observed quota wall.

    A wall at a RAISED level (above the Owner-configured base) proves the
    raised part wrong: the level returns to the base in ONE step instead of
    halving repeatedly (10 -> 5 -> 2 -> 1 across several wall incidents). A
    wall at or below the base halves the level (floor 1). Clean evidence is
    reset and walls of the same incident within ``WALL_DEBOUNCE_SECONDS``
    shrink only once.
    """
    current = time.time() if now is None else float(now)
    target = Path(path) if path is not None else _default_ledger_path()

    def _mutate(ledger: dict):
        key = group_key_for_profile(ledger, profile)
        if not key:
            return False, None
        base = configured_base(ledger, key)
        if base is None or base <= 0:
            return False, None
        state = _state_map(ledger)
        entry = _fresh_entry(state.get(key), base, now=current)
        old_limit = entry["limit"]
        prior_wall = entry.get("last_wall_at")
        same_incident = False
        if isinstance(prior_wall, (int, float)) and not isinstance(prior_wall, bool):
            age = current - float(prior_wall)
            same_incident = 0.0 <= age < WALL_DEBOUNCE_SECONDS
        if same_incident:
            new_limit = old_limit
        elif old_limit > base:
            new_limit = base
        else:
            new_limit = max(1, old_limit // 2)  # type: ignore[operator]
        entry["limit"] = new_limit
        entry["clean_required"] = new_limit
        entry["clean_completions"] = 0
        entry["last_wall_at"] = current
        entry["last_wall_profile"] = str(profile)[:120]
        if not same_incident:
            try:
                entry["wall_events"] = int(entry.get("wall_events") or 0) + 1
            except (TypeError, ValueError, OverflowError):
                entry["wall_events"] = 1
            history = _history_of(entry)
            _append_history(
                history,
                "wall_shrink",
                current,
                **{
                    "from": old_limit,
                    "to": new_limit,
                    "profile": str(profile)[:120],
                    "detail": " ".join(str(detail or "").split())[:160] or None,
                },
            )
            entry["history"] = history
        entry["updated_at"] = _iso(current)
        state[key] = entry
        return True, {
            "group": key,
            "from": old_limit,
            "to": new_limit,
            "debounced": same_incident,
        }

    return _locked_update(target, _mutate)


def try_probe(
    group_key: str, *, now: Optional[float] = None, path: Optional[os.PathLike | str] = None
) -> Optional[int]:
    """Try one +1 probe for a saturated bucket with enough clean evidence.

    Returns the new limit when promoted, otherwise None. Callers gate this on
    demand (bucket saturated + work waiting); this function only checks the
    evidence: at least ``limit`` clean completions since the last change and no
    wall inside the debounce window.
    """
    current = time.time() if now is None else float(now)
    target = Path(path) if path is not None else _default_ledger_path()

    def _mutate(ledger: dict):
        key = group_key
        base = configured_base(ledger, key)
        if base is None or base <= 0:
            return False, None
        state = _state_map(ledger)
        entry = _fresh_entry(state.get(key), base, now=current)
        limit = entry["limit"]
        if limit >= MAX_LIMIT:
            return False, None
        if entry["clean_completions"] < limit:
            return False, None
        prior_wall = entry.get("last_wall_at")
        if isinstance(prior_wall, (int, float)) and not isinstance(prior_wall, bool):
            if 0.0 <= current - float(prior_wall) < WALL_DEBOUNCE_SECONDS:
                return False, None
        clean_used = int(entry["clean_completions"])
        new_limit = limit + 1
        entry["limit"] = new_limit
        entry["clean_required"] = new_limit
        entry["clean_completions"] = 0
        entry["last_promoted_at"] = current
        history = _history_of(entry)
        _append_history(
            history, "probe_up", current,
            **{"from": limit, "to": new_limit, "clean": clean_used},
        )
        entry["history"] = history
        entry["updated_at"] = _iso(current)
        state[key] = entry
        return True, new_limit

    result = _locked_update(target, _mutate)
    return result if isinstance(result, int) else None


def _last_activity(entry: dict) -> float:
    """Most recent evidence/transition timestamp of a state entry (0 if none)."""
    latest = 0.0
    for field in (
        "last_promoted_at",
        "last_clean_at",
        "last_wall_at",
        "last_decay_at",
    ):
        value = entry.get(field)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            continue
        try:
            latest = max(latest, float(value))
        except (TypeError, ValueError, OverflowError):
            continue
    return latest


def decay_idle(
    *,
    now: Optional[float] = None,
    path: Optional[os.PathLike | str] = None,
    busy_keys: Optional[set] = None,
) -> Optional[dict]:
    """Step raised levels down by one after an idle window (never below base).

    A raised level is evidence about a recent time window (the shared-account
    ceiling is time-varying). When a bucket has seen no clean completion, no
    promotion, no wall and no prior decay for ``IDLE_DECAY_SECONDS``, the
    level steps down by one toward the Owner-configured base. Levels at or
    below the base are never decayed (walls already govern those). Returns
    ``{group_key: {"from": old, "to": new}}`` when something changed, else
    None. Never touches running work.

    A bucket with work still in flight (``busy_keys`` from the caller's
    running-task view) is NOT idle: long runs can exceed the decay window
    without producing a completion, and demoting a saturated bucket mid-run
    would shrink capacity for no observed reason. The Owner's level must be
    disproved by a wall or by real silence, not by slow tasks.
    """
    current = time.time() if now is None else float(now)
    target = Path(path) if path is not None else _default_ledger_path()
    busy = busy_keys if isinstance(busy_keys, set) else set()

    def _mutate(ledger: dict):
        state = ledger.get(ROOT_KEY)
        if not isinstance(state, dict) or not state:
            return False, None
        decayed: dict = {}
        for key in list(state.keys()):
            if not isinstance(key, str) or not key:
                continue
            if key in busy:
                continue  # work in flight: bucket is busy, not idle
            entry = state.get(key)
            if not isinstance(entry, dict):
                continue
            base = configured_base(ledger, key)
            if base is None or base <= 0:
                continue
            if entry.get("base_concurrency") != base:
                # Stale-base entry is already treated as base by group_limit;
                # leave the reset to the next writer (do not resurrect it).
                continue
            fresh = _fresh_entry(entry, base, now=current)
            limit = int(fresh["limit"])
            if limit <= base:
                continue
            last = _last_activity(fresh)
            if current - last < IDLE_DECAY_SECONDS:
                continue
            new_limit = max(base, limit - 1)
            if new_limit >= limit:
                continue
            fresh["limit"] = new_limit
            fresh["clean_required"] = new_limit
            fresh["clean_completions"] = 0
            fresh["last_decay_at"] = current
            history = _history_of(fresh)
            _append_history(
                history,
                "idle_decay",
                current,
                **{
                    "from": limit,
                    "to": new_limit,
                    "idle_seconds": round(max(0.0, current - last), 3),
                },
            )
            fresh["history"] = history
            fresh["updated_at"] = _iso(current)
            state[key] = fresh
            decayed[key] = {"from": limit, "to": new_limit}
        if not decayed:
            return False, None
        return True, decayed

    result = _locked_update(target, _mutate)
    return result if isinstance(result, dict) and result else None
