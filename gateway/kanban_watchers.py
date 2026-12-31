"""Kanban board watcher methods for GatewayRunner.

Extracted verbatim from ``gateway/run.py`` (god-file decomposition Phase 3).
These are the background-loop methods that subscribe to kanban boards, deliver
notifications/artifacts, and drive the multi-agent dispatcher. They use only
``self`` state, so they live on a mixin that ``GatewayRunner`` inherits — the
``self._kanban_*`` call sites resolve identically via the MRO, making this a
behavior-neutral move that lifts ~1,000 LOC out of run.py.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import subprocess
import time
from pathlib import Path
from typing import Any, Callable, Optional

# Match the logger run.py uses (logging.getLogger(__name__) where __name__ ==
# "gateway.run") so extracted log records keep their original logger name.
logger = logging.getLogger("gateway.run")


def _resolve_auto_decompose_settings(
    load_config: Callable[[], Any],
) -> "tuple[bool, int]":
    """Resolve the live (enabled, per_tick) auto-decompose settings.

    Read fresh from config on every dispatcher tick (#49638) so that flipping
    ``kanban.auto_decompose: false`` to STOP runaway fan-out takes effect on the
    next tick instead of requiring a gateway restart. Auto-decompose is a
    safety toggle — a user who sees it create and launch tasks they didn't
    intend reaches for this flag to halt it, and a stale boot-captured value
    silently ignoring that change is the bug reported in #49638.

    Fails **safe**: if the config read raises, return ``(False, 3)`` — a
    transient read error must never re-enable a feature the user turned off,
    nor fall back to the burst-prone default-on behaviour. ``per_tick`` is
    clamped to ``>= 1``.
    """
    try:
        cfg = load_config()
    except Exception:
        return False, 3
    kcfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
    enabled = bool(kcfg.get("auto_decompose", True))
    try:
        per_tick = int(kcfg.get("auto_decompose_per_tick", 3) or 3)
    except (TypeError, ValueError):
        per_tick = 3
    if per_tick < 1:
        per_tick = 1
    return enabled, per_tick


# ---------------------------------------------------------------------------
# AROVA B0.5 — resource ledger + per-tick dispatch capacity
# ---------------------------------------------------------------------------
# A fixed ``kanban.max_spawn`` caps concurrency at a number unrelated to how
# many model lanes are actually usable right now. The lanes here are free-quota
# endpoints that may share a rate-limit bucket, so the honest ceiling moves:
# a lane that just returned 429 must stop taking work (its tasks stay ready and
# do not burn a failure), and a lane that recovered must start taking work again
# without a gateway restart.
#
# Capacity is therefore recomputed every tick from three real inputs:
#   * the resource ledger (which pools are green, how much concurrency each can
#     absorb, when a tripped pool comes back),
#   * host headroom (never saturate the machine with workers),
#   * the real queue (no point opening 10 slots for 1 ready task).
# The result is published to ``<kanban>/capacity.json`` so a dashboard can show
# exactly what the dispatcher enforces, instead of keeping its own guess.
B05_LEDGER_FILENAME = "resource-state.json"
B05_CAPACITY_FILENAME = "capacity.json"
B05_CAPACITY_SCHEMA = "AROVA-B05-DISPATCH-CAPACITY-V1"
B05_OPENCODE_FREE_POOL_ID = "opencode:free"
# Legacy pool-ID tuple retained for backward compatibility with older callers.
# The authoritative monitored pool set is now derived dynamically from the
# single resource ledger's ``pools`` list, so a legally on-boarded provider
# enters construction monitoring without per-supplier code changes.
B05_EXACT_CHANNEL_POOL_IDS = (
    B05_OPENCODE_FREE_POOL_ID,
    "siliconflow:account-xing-4.1-preview",
    "xfyun:account-maas",
)
# Policy-level BUILD-0 retirements. Discovery stays ledger-driven; retired
# providers still publish an affirmative zero so historical capacity signals
# can never be read as available construction capacity.
B05_RETIRED_BUILD0_PROVIDERS = frozenset({"siliconflow"})


def _b05_kanban_dir() -> Path:
    """Host-global kanban dir (shared by every profile), resolved lazily."""
    from hermes_cli import kanban_db as _kb

    return Path(_kb.kanban_home()) / "kanban"


def _b05_read_ledger() -> "Optional[dict]":
    """Read the resource ledger; None when absent or unreadable."""
    try:
        with open(_b05_kanban_dir() / B05_LEDGER_FILENAME, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception:
        return None
    return data if isinstance(data, dict) else None



def _b05_pool_uses_paid_path(pool: dict) -> bool:
    """True when a ledger pool record explicitly permits paid/overage spend.

    FREE_ONLY is a hard construction boundary: a pool that declares paid
    fallback/overage is excluded from dynamic capacity entirely instead of
    being counted as free headroom. The native dispatcher's ledger guard
    applies the identical rule to the same records.
    """
    from hermes_cli import kanban_db as _kb

    return _kb._b05_pool_paid_path_violation(pool) is not None


def _b05_strict_pool_slots(
    ledger: "Optional[dict]",
    now: "Optional[float]" = None,
    *,
    conn: "Optional[sqlite3.Connection]" = None,
) -> "Optional[int]":
    """Elastic-mode resource slots: free-only, fresh-validated pool grouping.

    Reuses the installed contract trust boundary: structural validation,
    identity-conflict rejection, paid-path/lifecycle/entitlement/cooldown
    checks and the contract STALE gate (a STALE ledger qualifies a pool only
    through a fresh independent completed-Run record). Returns None when the
    ledger cannot be trusted; zero when it is valid but currently grants none.
    """
    from hermes_cli import kanban_db as _kb

    current = time.time() if now is None else now
    if _kb._b05_ledger_validation_error(ledger, now=current) is not None:
        return None
    if _kb._b05_ledger_identity_conflicts(ledger):
        return None
    for group in _kb._b05_pool_entries(ledger["pools"]):
        if any(_b05_pool_uses_paid_path(pool) for pool in group.get("pools", [])):
            continue
    return _b05_pool_slots(ledger, now=current, conn=conn)


def _b05_running_count(conn: sqlite3.Connection) -> "Optional[int]":
    """Current live RUNNING tasks, or None when the board read fails."""
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE status = 'running'"
        ).fetchone()
        return int(row[0]) if row else 0
    except sqlite3.Error:
        return None


def _b05_write_domain_key(
    task_id: object, workspace_kind: object, workspace_path: object
) -> str:
    """Stable write-domain key for one task.

    A worktree or an auto-created scratch workspace gets a per-task domain;
    an explicit shared directory/workspace path is the same domain for every
    task naming it, so two workers can never write it concurrently.
    """
    path = workspace_path.strip() if isinstance(workspace_path, str) else workspace_path
    kind = str(workspace_kind or "").strip().lower()
    if not path or kind == "worktree":
        return f"task:{task_id}"
    try:
        resolved = Path(str(path)).expanduser().resolve(strict=False)
        return f"path:{resolved}"
    except (OSError, RuntimeError, ValueError):
        return f"path:{path}"


def _b05_write_domain_capacity(
    conn: sqlite3.Connection,
) -> "Optional[int]":
    """Distinct active+pending write domains, or None when not verifiable.

    Counts unique explicit directories plus per-task worktree/auto domains
    across RUNNING, READY and REVIEW tasks. The dispatch cap can therefore
    never exceed the number of independent write domains actually present.
    """
    try:
        rows = conn.execute(
            "SELECT id, status, workspace_kind, workspace_path FROM tasks "
            "WHERE status IN ('ready','review','running') "
            "AND (status = 'running' OR claim_lock IS NULL)"
        ).fetchall()
    except sqlite3.Error:
        return None
    domains: set[str] = set()
    for row in rows:
        try:
            task_id, status = row["id"], row["status"]
            kind, path = row["workspace_kind"], row["workspace_path"]
        except (IndexError, KeyError, TypeError):
            try:
                task_id, status, kind, path = row[0], row[1], row[2], row[3]
            except (IndexError, TypeError):
                continue
        domains.add(_b05_write_domain_key(task_id, kind, path))
    return len(domains)


def _b05_declared_capacity(
    ledger: "Optional[dict]", keys: "tuple[str, ...]"
) -> "Optional[int]":
    """Optional non-negative integer supplied by the ledger top-level.

    Used for runtime facts such as isolation capacity when present. Absence
    returns None (no artificial cap added); malformed explicit evidence
    returns 0 so malformed capacity is never counted as headroom.
    """
    if not isinstance(ledger, dict):
        return None
    for key in keys:
        if key not in ledger:
            continue
        value = ledger.get(key)
        if isinstance(value, bool) or value is None:
            return 0
        try:
            number = int(value)
        except (TypeError, ValueError, OverflowError):
            return 0
        if number < 0:
            return 0
        return number
    return None


def _b05_pool_slots(
    ledger: "Optional[dict]",
    now: "Optional[float]" = None,
    *,
    conn: "Optional[sqlite3.Connection]" = None,
) -> "Optional[int]":
    """Concurrent slots the ledger allows right now.

    A pool counts only when the ledger is structurally valid and fresh, the
    pool is green, and its cooldown has expired. Under the contract STALE
    fail-closed rule a STALE ledger qualifies a pool only when ``conn`` is
    supplied and every profile the pool serves has a fresh independent
    completed-Run record; otherwise the pool contributes zero. Expiry is
    evaluated on every read, so a tripped lane rejoins the candidate pool by
    itself once its
    window clears — no manual un-trip, no restart. Shared-account/duplicate
    pool records are deduplicated by the same trust-boundary helper used by
    the native dispatcher so one quota is never counted twice.
    """
    from hermes_cli import kanban_db as _kb

    current = time.time() if now is None else now
    if _kb._b05_ledger_validation_error(ledger, now=current) is not None:
        return None
    if _kb._b05_ledger_identity_conflicts(ledger):
        return None
    pools = ledger["pools"]
    active_cooldowns = _kb._b05_active_profile_cooldowns(ledger, now=current)
    stale = _kb._b05_ledger_freshness(ledger, now=current)["status"] == "STALE"
    slots = 0
    for group in _kb._b05_pool_entries(pools):
        reason, concurrency = _kb._b05_pool_group_assessment(group, current, ledger=ledger)
        if reason is not None or concurrency <= 0:
            continue
        profiles: set[str] = set()
        for pool in group["pools"]:
            profiles |= _kb._b05_pool_profiles(pool)
        if profiles and profiles <= active_cooldowns:
            # Every profile in this pool is cooling: no effective capacity.
            continue
        if stale and (
            conn is None
            or any(
                _kb._b05_fresh_run_evidence(conn, name, now=current) is None
                for name in sorted(profiles)
            )
        ):
            # Contract STALE fail-closed: a stale ledger qualifies this pool
            # only when every profile it serves has a fresh independent
            # completed-Run record. Without one the pool contributes zero.
            continue
        slots += concurrency
    return slots


def _b05_elastic_snapshot(ledger: "Optional[dict]") -> dict:
    """Read-only controller levels for capacity.json (best effort)."""
    try:
        from hermes_cli import elastic_concurrency as _elastic

        return _elastic.snapshot(ledger)
    except Exception:
        return {}


def _b05_elastic_controller_info(ledger: "Optional[dict]") -> dict:
    """Whether the elastic controller module is loaded in this process.

    Distinguishes "controller has no state yet" from "an old gateway process
    is still running pre-controller code" when reading capacity.json.
    """
    try:
        from hermes_cli import elastic_concurrency as _elastic

        state = ledger.get(_elastic.ROOT_KEY) if isinstance(ledger, dict) else None
        return {
            "schema": _elastic.SCHEMA,
            "loaded": True,
            "state_present": isinstance(state, dict) and bool(state),
        }
    except Exception:
        return {"schema": None, "loaded": False, "state_present": False}


def _b05_elastic_probe_tick(
    conn: sqlite3.Connection,
    ledger: "Optional[dict]",
    *,
    now: "Optional[float]" = None,
) -> dict:
    """Closed-loop +1 probe for saturated, evidence-clean L1 free buckets.

    Owner 2026-12-31: the shared-account ceiling is a time-varying observed
    limit. Capacity is task-driven; this only ratchets a bucket's level up by
    ONE step when all of the following hold:

    * the bucket is an L1_FREE quota group and currently healthy;
    * every current slot of the bucket is occupied (running >= current level);
    * work is waiting on the board (ready queue > 0);
    * at least ``limit`` real successful completions on the bucket's profiles
      accrued since the level last changed (clean evidence at this level).

    Shrink on an observed quota wall and reset on Owner base edits happen in
    ``hermes_cli.elastic_concurrency`` at the wall/success writers. Never
    touches running tasks.
    """
    from hermes_cli import elastic_concurrency as _elastic
    from hermes_cli import kanban_db as _kb

    current = time.time() if now is None else float(now)
    promoted: dict = {}
    try:
        pools = ledger.get("pools") if isinstance(ledger, dict) else None
        if not isinstance(pools, list) or not pools:
            return promoted
        if _kb._b05_ledger_validation_error(ledger, now=current) is not None:
            return promoted
        if _kb._b05_ledger_identity_conflicts(ledger):
            return promoted
        queue = _b05_queue_depth(conn)
        if queue is None or queue <= 0:
            return promoted
        try:
            rows = conn.execute(
                "SELECT assignee, COUNT(*) FROM tasks WHERE status = 'running' "
                "AND assignee IS NOT NULL GROUP BY assignee"
            ).fetchall()
        except sqlite3.Error:
            return promoted
        running_by = {str(row[0]): int(row[1]) for row in rows}
        blocked = _kb._b05_blocked_profile_reasons(now=current, conn=conn)
        for group in _kb._b05_pool_entries(pools):
            reason, base = _kb._b05_pool_group_assessment(group, current)
            if reason is not None or base <= 0:
                continue
            members = [p for p in group.get("pools", []) if isinstance(p, dict)]
            if not members or any(_kb._b05_pool_tier_rank(p) != 0 for p in members):
                continue
            key = _kb._b05_pool_identity(members[0], 0)
            if not key:
                continue
            profiles: "set[str]" = set()
            for member in members:
                profiles |= _kb._b05_pool_profiles(member)
            if profiles and all(name in blocked for name in profiles):
                continue
            limit = _elastic.group_limit(ledger, key, base)
            if limit <= 0:
                continue
            used = sum(running_by.get(name, 0) for name in profiles)
            if used < limit:
                continue  # spare slot already available; no need to probe wider
            new_limit = _elastic.try_probe(key, now=current)
            if isinstance(new_limit, int) and new_limit > limit:
                promoted[key] = {"from": limit, "to": new_limit}
    except Exception:
        return promoted
    return promoted


def _b05_elastic_decay_tick(
    *, now: "Optional[float]" = None, conn: "Optional[sqlite3.Connection]" = None
) -> dict:
    """Idle decay for raised elastic levels (runs even with an empty queue).

    A level probed up under one time window's conditions must not be spent
    blindly on a much later burst: when a raised bucket saw no clean
    completion/promotion/wall for ``IDLE_DECAY_SECONDS`` the controller steps
    the level down by one toward the Owner base (never below it). A bucket
    with running tasks is busy, not idle, and is skipped (long runs can
    exceed the decay window without a completion). Read-only when nothing
    qualifies; never touches running tasks.
    """
    try:
        from hermes_cli import elastic_concurrency as _elastic

        busy: set = set()
        if conn is not None:
            try:
                rows = conn.execute(
                    "SELECT assignee, COUNT(*) FROM tasks WHERE status = 'running' "
                    "AND assignee IS NOT NULL GROUP BY assignee"
                ).fetchall()
                ledger = _b05_read_ledger()
                for row in rows:
                    try:
                        if int(row[1]) <= 0:
                            continue
                    except (TypeError, ValueError):
                        continue
                    key = _elastic.group_key_for_profile(ledger, str(row[0]))
                    if key:
                        busy.add(key)
            except Exception:
                busy = set()
        return _elastic.decay_idle(now=now, busy_keys=busy) or {}
    except Exception:
        return {}


def _b05_exact_channel_record(
    ledger: "Optional[dict]", pool_id: str, now: "Optional[float]" = None
) -> "Optional[dict]":
    """Exact per-channel projection for one pool ID from the real ledger.

    Derived from exactly one matching pool in the real resource ledger. The
    ledger's own ``updated_at`` is carried verbatim as the source observation
    time; this never stamps a fresh time or rewrites the ledger. A red,
    cooling, zero or malformed pool is an affirmative zero. An absent ledger
    or ambiguous/missing pool produces no record so the consumer stays GRAY
    instead of borrowing the global shared ``pool_slots`` total.
    """
    if not isinstance(ledger, dict):
        return None
    pools = ledger.get("pools")
    if not isinstance(pools, list) or not pools:
        return None
    matches = [
        pool for pool in pools
        if isinstance(pool, dict) and pool.get("id") == pool_id
    ]
    if len(matches) != 1:
        return None
    pool = matches[0]
    now = time.time() if now is None else now
    status = str(pool.get("status") or "").strip().lower()
    until = pool.get("cooldown_until")
    numeric_until = (
        isinstance(until, (int, float)) and not isinstance(until, bool)
    )
    cooling = numeric_until and float(until) > now
    try:
        concurrency = int(pool.get("concurrency") or 0)
    except (TypeError, ValueError, OverflowError):
        concurrency = 0
    concurrency = max(0, concurrency)
    # Profile-level quota cooldowns and free-window expiry are part of the
    # same authoritative ledger. A green pool with an active profile quota
    # wall (e.g. upstream HTTP 429) or an expired free campaign has ZERO
    # effective construction capacity; retired providers likewise stay zero.
    provider = str(pool.get("provider") or "").strip().lower()
    retired = provider in B05_RETIRED_BUILD0_PROVIDERS or bool(pool.get("retired"))
    profile_names = []
    single = pool.get("profile")
    if isinstance(single, str) and single.strip():
        profile_names.append(single.strip())
    for name in pool.get("profiles") or []:
        if isinstance(name, str) and name.strip() and name.strip() not in profile_names:
            profile_names.append(name.strip())
    from hermes_cli.resource_eligibility import (
        declared_pool_skus,
        usable_pool_skus,
    )

    quota_cooldowns = ledger.get("profileQuotaCooldowns")
    quota_cooldowns = quota_cooldowns if isinstance(quota_cooldowns, dict) else {}
    profile_cooling = False
    for name in profile_names:
        row = quota_cooldowns.get(name)
        if not isinstance(row, dict):
            continue
        until_value = row.get("until")
        if (isinstance(until_value, (int, float))
                and not isinstance(until_value, bool)
                and float(until_value) > now):
            profile_cooling = True
            break
    declared_skus = declared_pool_skus(pool)
    usable_skus = usable_pool_skus(ledger, pool, now)
    # A declared SKU catalog with zero usable entries (all cooling/disabled)
    # is zero effective capacity, even while the Owner status stays green.
    all_skus_cooling = bool(declared_skus) and not usable_skus
    window = pool.get("free_window_ends_at")
    window_expired = False
    if isinstance(window, str) and window.strip():
        try:
            from datetime import datetime as _dt, timezone as _tz
            instant = _dt.fromisoformat(window.replace("Z", "+00:00"))
            if instant.tzinfo is None:
                instant = instant.replace(tzinfo=_tz.utc)
            window_expired = instant.timestamp() <= now
        except (ValueError, OverflowError, OSError):
            window_expired = True
    # Resource lifecycle is part of the same ledger fact (install-tree
    # protection): DRAINED/DETACHED/unknown pools take no new work, so their
    # projected effective capacity is zero even while the Owner status stays
    # green. Evaluated on every read.
    from hermes_cli.resource_eligibility import pool_lifecycle_state

    lifecycle = pool_lifecycle_state(pool)
    lifecycle_active = lifecycle == "ACTIVE"
    effective = (
        concurrency
        if status == "green" and not cooling and not profile_cooling
        and not retired and not window_expired and not all_skus_cooling
        and lifecycle_active
        else 0
    )
    observed_at = ledger.get("updated_at")
    if not isinstance(observed_at, str):
        observed_at = None
    qualification = "ELIGIBLE"
    if status != "green":
        qualification = "POOL_NOT_GREEN"
    elif not lifecycle_active:
        qualification = f"LIFECYCLE_{lifecycle}"
    elif cooling:
        qualification = "POOL_COOLING"
    elif profile_cooling:
        qualification = "PROFILE_COOLING"
    elif retired:
        qualification = "RESOURCE_RETIRED"
    elif window_expired:
        qualification = "ENTITLEMENT_EXPIRED"
    elif all_skus_cooling:
        qualification = "ALL_SKUS_COOLING"
    elif concurrency <= 0:
        qualification = "NO_CAPACITY"
    # Backward-compatible exact shape for pools without a declared SKU
    # catalog; dynamic catalog pools carry the additional qualification facts.
    record = {
        "id": pool_id,
        "effective": effective,
        "concurrency": concurrency,
        "status": status or "unknown",
        "cooldown_until": float(until) if numeric_until else None,
        "source": B05_LEDGER_FILENAME,
        "source_observed_at": observed_at,
    }
    if declared_skus:
        record.update({
            "light": "GREEN" if effective > 0 else "RED",
            "qualified": effective > 0,
            "qualification": qualification,
            "usableSkus": usable_skus,
            "declaredSkus": declared_skus,
        })
    if not lifecycle_active:
        record["unavailableReason"] = f"lifecycle={lifecycle.lower()}"
    return record


def _b05_shared_group_context(
    ledger: "Optional[dict]", now: float
) -> "dict[str, dict]":
    """Per-pool shared-account bucket context for channel projections.

    A shared ``quotaPoolId`` group is ONE account bucket: the dispatcher sizes
    it with a single limit (min across members, overlaid with the closed-loop
    elastic level) and refuses the whole group while any member is red,
    cooling or lifecycle-inactive. Channel projections must present that same
    truth instead of inventing N independent seats.
    """
    try:
        from hermes_cli import kanban_db as _kb
    except Exception:
        return {}
    pools = ledger.get("pools") if isinstance(ledger, dict) else None
    if not isinstance(pools, list):
        return {}
    try:
        groups = _kb._b05_pool_entries(pools)
    except Exception:
        return {}
    out: "dict[str, dict]" = {}
    for group in groups:
        members = [
            p for p in group.get("pools", [])
            if isinstance(p, dict) and isinstance(p.get("id"), str) and p.get("id")
        ]
        ids = [p["id"] for p in members]
        if len(ids) < 2 or any(pid in out for pid in ids):
            continue  # single-member groups keep the legacy exact record shape
        try:
            reason, limit = _kb._b05_pool_group_assessment(group, now, ledger=ledger)
        except Exception:
            reason, limit = "group_assessment_error", 0
        try:
            key = _kb._b05_pool_identity(members[0], 0)
        except Exception:
            key = None
        primary = str(group.get("id") or ids[0])
        if primary not in ids:
            primary = ids[0]
        try:
            limit_int = max(0, int(limit))
        except (TypeError, ValueError, OverflowError):
            limit_int = 0
        info = {
            "key": key,
            "members": ids,
            "primary": primary,
            "reason": reason,
            "limit": limit_int,
        }
        for pid in ids:
            out[pid] = info
    return out


def _b05_apply_shared_group_context(record: dict, info: dict) -> None:
    """Overlay shared-bucket truth onto one exact channel record (in place).

    Every member carries ``quotaGroup`` / ``quotaGroupMembers`` /
    ``quotaGroupPrimary`` / ``quotaGroupLimit``. Exactly ONE member (the group
    primary) carries the bucket ``effective``; peers project 0 with
    ``SHARED_GROUP_PEER`` so summing channel ``effective`` across the ledger
    can never double count one account's quota.
    """
    reason = info.get("reason")
    limit = int(info.get("limit") or 0)
    record["quotaGroup"] = info.get("key")
    record["quotaGroupMembers"] = list(info.get("members") or [])
    record["quotaGroupPrimary"] = info.get("primary")
    record["quotaGroupLimit"] = limit
    # Bucket-level availability, identical on every member, so a lane reader
    # can ask "can my shared bucket take work?" without summing peers.
    record["quotaGroupEffective"] = 0 if (reason is not None or limit <= 0) else limit
    if reason is not None or limit <= 0:
        record["effective"] = 0
        record["unavailableReason"] = reason or "zero_group_limit"
        record["qualification"] = "SHARED_GROUP_UNAVAILABLE"
        if "light" in record:
            record["light"] = "RED"
            record["qualified"] = False
        return
    if info.get("primary") == record.get("id"):
        # The group's bucket limit (already overlaid with the closed-loop
        # elastic level) is what the dispatcher grants, so an individually
        # eligible primary projects that limit, never its smaller declared
        # per-pool concurrency.
        try:
            own = int(record.get("effective") or 0)
        except (TypeError, ValueError, OverflowError):
            own = 0
        record["effective"] = limit if own > 0 else 0
        if record["effective"] <= 0 and record.get("qualification") in (None, "ELIGIBLE"):
            record["qualification"] = "SHARED_GROUP_MEMBER_INELIGIBLE"
    else:
        record["effective"] = 0
        record["qualification"] = "SHARED_GROUP_PEER"
    if "light" in record:
        record["light"] = "GREEN" if record["effective"] > 0 else "RED"
        record["qualified"] = record["effective"] > 0


def _b05_apply_free_first_hold(rows: "list[dict]", ranks: "dict[str, int]") -> None:
    """Free-first projection: while ANY healthy L1 free channel projects
    capacity, L2/L3 paid channels project zero (HELD_BY_FREE_FIRST).

    Mirrors ``kanban_db._prefer_l1_free_capacity`` so the published snapshot
    never advertises a paid seat the dispatcher is actually holding back.
    Mutates ``rows`` in place; a paid channel is released again only when
    no L1 free pool projects capacity (all cooling / red / detached).
    """
    if not rows:
        return
    if not any(
        int(row.get("effective") or 0) > 0 and int(ranks.get(row.get("id"), 0)) == 0
        for row in rows
    ):
        return
    for row in rows:
        if int(ranks.get(row.get("id"), 0)) > 0 and int(row.get("effective") or 0) > 0:
            row["effective"] = 0
            row["light"] = "RED"
            row["qualified"] = False
            row["qualification"] = "HELD_BY_FREE_FIRST"
            row["unavailableReason"] = "L1_FREE_POOL_HEALTHY"


def _b05_apply_elastic_channel_limit(
    record: dict, ledger: "Optional[dict]", pool: dict
) -> None:
    """Overlay the closed-loop elastic level on a single-member L1 channel.

    The dispatcher grants the controller level through the group assessment;
    a plain exact record only knows the static ``concurrency``. Without this
    overlay capacity.json advertises the base (e.g. 2) while the dispatcher
    really grants the probed level (e.g. 3). Applied only when the ledger
    carries an explicit controller entry whose configured base matches the
    pool, so a stateless ledger keeps the historical exact record shape.
    """
    try:
        from hermes_cli import kanban_db as _kb
        from hermes_cli import elastic_concurrency as _elastic

        if not isinstance(record, dict) or not isinstance(pool, dict):
            return
        if _kb._b05_pool_tier_rank(pool) != 0:
            return
        try:
            base = int(record.get("concurrency") or 0)
        except (TypeError, ValueError, OverflowError):
            return
        if base <= 0:
            return
        key = _kb._b05_pool_identity(pool, 0)
        if not key:
            return
        state = ledger.get(_elastic.ROOT_KEY) if isinstance(ledger, dict) else None
        entry = state.get(key) if isinstance(state, dict) else None
        if not isinstance(entry, dict) or entry.get("base_concurrency") != base:
            return
        limit = _elastic.group_limit(ledger, key, base)
        if limit <= 0:
            return
        record["elasticBase"] = base
        record["elasticLimit"] = limit
        record["elasticDirection"] = (
            "raised" if limit > base else ("lowered" if limit < base else "base")
        )
        if int(record.get("effective") or 0) > 0:
            record["effective"] = limit
            if "light" in record:
                record["light"] = "GREEN"
                record["qualified"] = True
    except Exception:
        return


def _b05_exact_channel_projections(
    ledger: "Optional[dict]", now: "Optional[float]" = None
) -> "list[dict]":
    """Publish exact per-channel capacity records for every pool in the ledger.

    The single resource ledger is the authoritative dynamic directory: new
    legal providers appear automatically, while duplicate or malformed pool
    IDs stay out (fail-closed) instead of borrowing a shared capacity total.
    """
    pools = ledger.get("pools") if isinstance(ledger, dict) else None
    if not isinstance(pools, list) or not pools:
        return []
    candidates = sorted(
        (pool for pool in pools
         if isinstance(pool, dict) and isinstance(pool.get("id"), str) and pool.get("id")),
        key=lambda pool: pool["id"],
    )
    current = time.time() if now is None else now
    group_ctx = _b05_shared_group_context(ledger, current)
    rows = []
    seen = set()
    ranks: "dict[str, int]" = {}
    try:
        from hermes_cli import kanban_db as _kb
        for pool in candidates:
            ranks[pool["id"]] = _kb._b05_pool_tier_rank(pool)
    except Exception:
        ranks = {}
    for pool in candidates:
        pool_id = pool["id"]
        if pool_id in seen:
            continue
        seen.add(pool_id)
        record = _b05_exact_channel_record(ledger, pool_id, now=now)
        if record is None:
            continue
        info = group_ctx.get(pool_id)
        if info is not None:
            _b05_apply_shared_group_context(record, info)
        else:
            _b05_apply_elastic_channel_limit(record, ledger, pool)
        rows.append(record)
    _b05_apply_free_first_hold(rows, ranks)
    return rows


def _b05_opencode_free_channel(
    ledger: "Optional[dict]", now: "Optional[float]" = None
) -> "Optional[dict]":
    """Backward-compatible exact per-channel projection for OpenCode Free."""
    return _b05_exact_channel_record(ledger, B05_OPENCODE_FREE_POOL_ID, now=now)


def _b05_pressure_thresholds() -> dict:
    """Approved host-pressure thresholds, or ``{}`` when none are approved.

    The candidate ships with the gates DISABLED by default: without an
    Owner-approved threshold set there is nothing to enforce, so the new
    gates stay inert and only observation data is published. An authorized
    deployment supplies thresholds through this resolver (env/config) —
    never by editing code — and every gate they enable is MIN-only.
    """
    raw = os.environ.get("AROVA_B05_HOST_PRESSURE", "")
    try:
        data = json.loads(raw) if raw else {}
    except (ValueError, TypeError):
        return {}
    if not isinstance(data, dict):
        return {}
    return data


def _b05_parse_macos_swapusage(text: str) -> "Optional[dict]":
    """Parse ``sysctl -n vm.swapusage`` into an ADVISORY-only observation.

    macOS swap "used" includes compressed/inactive pages, so it is NOT the
    Linux ``Swap: used/total`` figure and must never feed the swap shrink
    gate. It is published alongside the real UNKNOWN gate value so an
    operator can see swap activity instead of a silent null.
    """
    import re as _re

    match = _re.search(
        r"total\s*=\s*([0-9]+(?:\.[0-9]+)?)M\s+used\s*=\s*([0-9]+(?:\.[0-9]+)?)M"
        r"\s+free\s*=\s*([0-9]+(?:\.[0-9]+)?)M",
        text or "",
    )
    if match is None:
        return None
    try:
        total = float(match.group(1))
        used = float(match.group(2))
        free = float(match.group(3))
    except ValueError:
        return None
    if total <= 0:
        return None
    return {
        "source": "sysctl vm.swapusage",
        "total_mb": round(total, 1),
        "used_mb": round(used, 1),
        "free_mb": round(free, 1),
        "used_percent": round(used / total * 100.0, 1),
        "advisory": True,
        "gate_eligible": False,
        "reason": "macOS swap used includes compressed/inactive pages; not comparable to Linux swap pressure",
    }


def _b05_read_host_pressure() -> dict:
    """Read real host disk/memory pressure with bounded, fail-UNKNOWN reads.

    Reuses the module's own bounded-failure style (never let a capacity read
    kill the dispatcher): every source is read via ``subprocess`` with an
    explicit timeout, each result carries its observed time and source, and
    any unreadable or anomalous source lands as ``UNKNOWN`` instead of being
    guessed. ``free --si`` is tried first; when it is unavailable
    (non-Linux), ``vm_stat`` + ``sysctl`` cover the same facts on macOS.
    """
    pressure: dict = {
        "ts": time.time(),
        "sources": {},
        "disk": {"status": "UNKNOWN"},
        "memory": {
            "status": "UNKNOWN",
            "available_percent": None,
            "used_percent": None,
            "swap_used_percent": None,
        },
    }
    free_not_found = False
    try:
        result = subprocess.run(
            ["free", "--si"], capture_output=True, text=True, timeout=3,
        )
        if result.returncode != 0:
            raise OSError("free exited %d" % result.returncode)
        out = result.stdout
        pressure["sources"]["free"] = time.time()
        lines = [ln for ln in out.splitlines() if ln.strip()]
        mem = next((ln for ln in lines if ln.startswith("Mem:")), None)
        swap = next((ln for ln in lines if ln.startswith("Swap:")), None)
        if mem is not None:
            tokens = mem.split()
            # free --si columns: total used free shared buff/cache available
            avail_idx = 6 if len(tokens) >= 7 else 3
            if len(tokens) > avail_idx and float(tokens[1]) > 0:
                pressure["memory"]["available_percent"] = round(
                    float(tokens[avail_idx]) / float(tokens[1]) * 100.0, 1
                )
                pressure["memory"]["used_percent"] = round(
                    100.0 - float(tokens[avail_idx]) / float(tokens[1]) * 100.0, 1
                )
            # swap columns: total used free (Swap: label at stokens[0])
            if swap is not None:
                stokens = swap.split()
                # A present-but-unused swap is an observation (0.0%), not
                # UNKNOWN; UNKNOWN stays reserved for a missing Swap line.
                if len(stokens) >= 4 and float(stokens[1]) > 0:
                    pressure["memory"]["swap_used_percent"] = round(
                        float(stokens[2]) / float(stokens[1]) * 100.0, 1
                    )
            pressure["memory"]["status"] = "OK"
    except FileNotFoundError:
        free_not_found = True
        pressure["sources"]["free"] = "UNKNOWN"
    except (OSError, ValueError, IndexError):
        pressure["sources"]["free"] = "UNKNOWN"
    if pressure["memory"]["available_percent"] is None and free_not_found:
        # Non-Linux fallback: prefer the OS-reported system-wide memory free
        # percentage (macOS `memory_pressure -Q`), then vm_stat free+inactive
        # +purgeable pages. Counting only "Pages free" on macOS measures
        # immediate wire-free pages (~0.2%) instead of reclaimable memory
        # (~71%) and falsely caps real parallel capacity to one worker.
        # Never override a Linux host's bad free output with macOS data.
        try:
            mp = subprocess.run(
                ["memory_pressure", "-Q"], capture_output=True, text=True, timeout=3,
            )
            if mp.returncode == 0:
                import re as _re
                match = _re.search(r"memory free percentage:\s*([0-9]+(?:\.[0-9]+)?)%", mp.stdout)
                if match:
                    avail_pct = float(match.group(1))
                    pressure["memory"]["available_percent"] = round(avail_pct, 1)
                    pressure["memory"]["used_percent"] = round(100.0 - avail_pct, 1)
                    pressure["memory"]["status"] = "OK"
                    pressure["sources"]["memory_pressure"] = time.time()
        except (OSError, ValueError, IndexError):
            pressure["sources"]["memory_pressure"] = "UNKNOWN"
        if pressure["memory"]["available_percent"] is None:
            try:
                page_out = subprocess.run(
                    ["pagesize"], capture_output=True, text=True, timeout=3,
                ).stdout.strip()
                page_size = int(page_out) if page_out else 4096
                vmstat = subprocess.run(
                    ["vm_stat"], capture_output=True, text=True, timeout=3,
                ).stdout
                pressure["sources"]["vm_stat"] = time.time()
                pages = {}
                for line in vmstat.splitlines():
                    for key in ("Pages free", "Pages inactive", "Pages purgeable"):
                        if key in line:
                            try:
                                pages[key] = int(line.split(":")[1].strip().rstrip(".").strip())
                            except (ValueError, IndexError):
                                pass
                sysctl = subprocess.run(
                    ["sysctl", "-n", "hw.memsize"], capture_output=True, text=True,
                    timeout=3,
                ).stdout.strip()
                total = int(sysctl) if sysctl else 0
                if pages and total > 0:
                    avail = sum(pages.values()) * page_size
                    pressure["memory"]["available_percent"] = round(
                        avail / total * 100.0, 1
                    )
                    pressure["memory"]["used_percent"] = round(
                        100.0 - avail / total * 100.0, 1
                    )
                    pressure["memory"]["status"] = "OK"
            except (OSError, ValueError, IndexError):
                pressure["sources"]["vm_stat"] = "UNKNOWN"
        # Swap stays UNKNOWN for gating on macOS: vm.swapusage "used" includes
        # compressed/inactive pages and is not comparable to Linux swap
        # pressure. It is still read and published as an explicit advisory
        # so the missing gate input is visible instead of a silent null.
        try:
            swap_out = subprocess.run(
                ["sysctl", "-n", "vm.swapusage"], capture_output=True, text=True,
                timeout=3,
            )
            if swap_out.returncode != 0:
                raise OSError("sysctl exited %d" % swap_out.returncode)
            parsed_swap = _b05_parse_macos_swapusage(swap_out.stdout)
            pressure["sources"]["vm.swapusage"] = time.time()
            if parsed_swap is not None:
                pressure["memory"]["swap_macos_advisory"] = parsed_swap
        except (OSError, ValueError, IndexError):
            pressure["sources"]["vm.swapusage"] = "UNKNOWN"
    try:
        result = subprocess.run(
            ["df", "-kP", "/"], capture_output=True, text=True, timeout=3,
        )
        if result.returncode != 0:
            raise OSError("df exited %d" % result.returncode)
        out = result.stdout
        pressure["sources"]["df"] = time.time()
        lines = [ln for ln in out.splitlines() if ln.strip()]
        if len(lines) >= 2:
            parts = lines[1].split()
            if len(parts) >= 5 and int(parts[1]) > 0:
                available = int(parts[3])
                total = int(parts[1])
                pressure["disk"] = {
                    "status": "OK",
                    "available_percent": round(available / total * 100.0, 1),
                    "used_percent": round(100.0 - available / total * 100.0, 1),
                    "available_ratio": round(available / total, 4),
                }
    except (OSError, ValueError, IndexError):
        pressure["sources"]["df"] = "UNKNOWN"
    return pressure


def _b05_host_headroom(limit: int, *, pressure: "Optional[dict]" = None) -> int:
    """Shrink ``limit`` when the machine is already loaded.

    CPU load average first (the original, always-on rule), then disk and
    memory pressure gates. The pressure gates are strict MIN reductions: an
    approved threshold may only cut concurrency below what CPU headroom
    already allows — never raise it — and recovery follows the same rule on
    the next tick, so healthy workers are never force-stopped here. With no
    approved thresholds the new gates stay inert and only observation data
    is published. Degrades to ``limit`` when the load average is unavailable
    (or all pressure sources read UNKNOWN).
    """
    try:
        load1 = os.getloadavg()[0]
    except (OSError, AttributeError):
        return limit
    cores = os.cpu_count() or 4
    effective = limit
    if load1 >= cores * 1.5:
        effective = max(1, effective // 2)
    elif load1 >= cores:
        effective = max(1, effective - 1)
    thresholds = _b05_pressure_thresholds()
    if not thresholds:
        return effective
    if pressure is None:
        pressure = _b05_read_host_pressure()
    # MIN-only: pressure can shrink, never grow, the CPU-derived value.
    disk = pressure.get("disk") or {}
    if disk.get("status") == "OK":
        avail = disk.get("available_percent")
        low = thresholds.get("disk_available_percent_low")
        mid = thresholds.get("disk_available_percent_mid")
        if avail is not None:
            if low is not None and avail < float(low):
                effective = min(effective, max(1, effective // 2))
            elif mid is not None and avail < float(mid):
                effective = min(effective, max(1, effective - 1))
    mem = pressure.get("memory") or {}
    swap_high = thresholds.get("swap_used_percent_high")
    swap_used = mem.get("swap_used_percent")
    if swap_high is not None and swap_used is not None:
        if swap_used > float(swap_high):
            effective = min(effective, max(1, effective // 2))
    return effective


def _b05_queue_depth(conn: sqlite3.Connection) -> "Optional[int]":
    """Spawnable work actually waiting: ready + review, unclaimed.

    Returns ``None`` when the count could not be read. A failed read must not
    be reported as a confident ``0``: the published capacity file is what a
    dashboard shows as backlog, so "could not read" and "nothing waiting" have
    to stay distinguishable. Workers write to this DB while the dispatcher
    reads it, so a transient ``database is locked`` is a real possibility.
    """
    last_exc: "Optional[BaseException]" = None
    for attempt in range(2):
        try:
            row = conn.execute(
                "SELECT COUNT(*) FROM tasks WHERE status IN ('ready','review') "
                "AND claim_lock IS NULL"
            ).fetchone()
            return int(row[0]) if row else 0
        except sqlite3.Error as exc:  # locked / busy / transient
            last_exc = exc
            if attempt == 0:
                time.sleep(0.05)
    logger.warning(
        "kanban dispatcher: queue depth unreadable (%s: %s); publishing null "
        "instead of a false zero",
        type(last_exc).__name__,
        last_exc,
    )
    return None


def _b05_pressure_confirmation(
    pressure: dict, previous: "Optional[dict]", thresholds: dict
) -> "tuple[dict, dict]":
    """Two-sample confirmation for the built-in marginal pressure tiers.

    A single marginal reading — disk or memory availability in the 5..10%
    band (built-in -1 tier), or swap used in the 60..85% band — flips
    capacity for just one tick when the metric dithers around the line
    (the observed case: disk at 9.8% <-> 10.2%). Such a reading is held for
    one tick and applies only when the previous tick's real observation was
    also in that band. Severe tiers (disk/memory < 5%, swap > 85%) and any
    Owner-configured threshold are never delayed; recovery is immediate;
    with no previous observation the shrink applies at once (conservative).

    Returns ``(view, notes)``. ``view`` is a bounded copy safe to pass to
    the reduction helpers; the published ``host_pressure`` stays untouched.
    """
    view = dict(pressure)
    notes: dict = {}
    prev = previous if isinstance(previous, dict) else {}
    prev_disk = prev.get("disk") if isinstance(prev.get("disk"), dict) else {}
    prev_mem = prev.get("memory") if isinstance(prev.get("memory"), dict) else {}

    def _num(value: Any) -> "Optional[float]":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        return float(value)

    disk = pressure.get("disk")
    if (
        isinstance(disk, dict)
        and thresholds.get("disk_available_percent_low") is None
        and thresholds.get("disk_available_percent_mid") is None
    ):
        avail = _num(disk.get("available_percent")) if disk.get("status") == "OK" else None
        prev_avail = (
            _num(prev_disk.get("available_percent"))
            if prev_disk.get("status") == "OK" else None
        )
        if avail is not None and 5.0 <= avail < 10.0:
            if prev_avail is not None and prev_avail >= 10.0:
                held = dict(disk)
                held["status"] = "UNKNOWN"
                held["available_percent"] = None
                view["disk"] = held
                notes["disk"] = {
                    "state": "confirming", "observed": avail,
                    "previous": prev_avail, "threshold": 10.0,
                }
            else:
                notes["disk"] = {"state": "low", "observed": avail}

    mem = pressure.get("memory")
    if isinstance(mem, dict):
        mem_view = dict(mem)
        changed = False
        prev_swap = _num(prev_mem.get("swap_used_percent"))
        if mem.get("status") == "OK":
            avail = _num(mem.get("available_percent"))
            if avail is None:
                avail = _num(mem.get("free_percent"))
            prev_avail = _num(prev_mem.get("available_percent"))
            if prev_avail is None:
                prev_avail = _num(prev_mem.get("free_percent"))
            if (
                avail is not None
                and 5.0 <= avail < 10.0
                and prev_avail is not None
                and prev_avail >= 10.0
            ):
                mem_view["status"] = "UNKNOWN"
                mem_view["available_percent"] = None
                mem_view["free_percent"] = None
                changed = True
                notes["memory"] = {
                    "state": "confirming", "observed": avail,
                    "previous": prev_avail, "threshold": 10.0,
                }
            elif avail is not None and 5.0 <= avail < 10.0:
                notes["memory"] = {"state": "low", "observed": avail}
        swap = _num(mem.get("swap_used_percent"))
        if (
            thresholds.get("swap_used_percent_high") is None
            and swap is not None
            and 60.0 < swap <= 85.0
            and prev_swap is not None
            and prev_swap <= 60.0
        ):
            mem_view["swap_used_percent"] = None
            changed = True
            notes["swap"] = {
                "state": "confirming", "observed": swap,
                "previous": prev_swap, "threshold": 60.0,
            }
        elif swap is not None and 60.0 < swap <= 85.0:
            notes["swap"] = {"state": "high", "observed": swap}
        if changed:
            view["memory"] = mem_view
    return view, notes


def _b05_default_pressure_reduction(
    limit: int, *, pressure: dict, thresholds: dict
) -> int:
    """Apply conservative built-in host-pressure MIN reductions.

    Explicit Owner thresholds (already enforced by ``_b05_host_headroom``)
    take precedence for the dimension they configure; unconfigured disk,
    memory and swap dimensions still scale down under real pressure and
    recover on a later tick when observations improve. UNKNOWN values never
    manufacture a reduction or an expansion.
    """
    if limit <= 0:
        return 0
    effective = int(limit)
    disk = pressure.get("disk") or {}
    if (
        disk.get("status") == "OK"
        and thresholds.get("disk_available_percent_low") is None
        and thresholds.get("disk_available_percent_mid") is None
    ):
        avail = disk.get("available_percent")
        if avail is not None:
            if avail < 5.0:
                effective = min(effective, max(1, effective // 2))
            elif avail < 10.0:
                effective = min(effective, max(1, effective - 1))
    mem = pressure.get("memory") or {}
    avail = mem.get("available_percent")
    if avail is None:
        avail = mem.get("free_percent")
    if avail is not None and mem.get("status") == "OK":
        if avail < 2.0:
            effective = min(effective, max(1, effective // 4))
        elif avail < 5.0:
            effective = min(effective, max(1, effective // 2))
        elif avail < 10.0:
            effective = min(effective, max(1, effective - 1))
    if thresholds.get("swap_used_percent_high") is None:
        swap = mem.get("swap_used_percent")
        if swap is not None:
            if swap > 85.0:
                effective = min(effective, max(1, effective // 2))
            elif swap > 60.0:
                effective = min(effective, max(1, effective - 1))
    return max(1, effective)


def _b05_dispatch_capacity(
    conn: sqlite3.Connection,
    *,
    ceiling: "Optional[int]" = None,
    board: "Optional[str]" = None,
    pressure: "Optional[dict]" = None,
    thresholds: "Optional[dict]" = None,
    isolation_capacity: "Optional[int]" = None,
    write_domain_capacity: "Optional[int]" = None,
    elastic: "Optional[bool]" = None,
    allow_elastic_probe: bool = True,
) -> "tuple[Optional[int], dict]":
    """Effective spawn slots for this tick, plus a machine-readable rationale.

    Two compatible modes share the existing function/entry point:

    * Legacy explicit-ceiling mode (``ceiling`` is an int and ``elastic`` is
      not True): preserves the historical ceiling-bounded behavior used by
      older callers/tests, including the contract STALE ``dispatch_basis``.
    * Elastic dynamic mode (the Gateway dispatcher calls it with
      ``ELASTIC_DYNAMIC`` policy): computes capacity from the current
      green/free resource pool slots, queue+running demand, declared
      isolation capacity and distinct write domains. Legacy configured
      ``max_spawn``/``max_spawn_ceiling`` numbers are NOT a fixed cap.
      UNKNOWN or STALE evidence holds new spawns instead of expanding from
      stale facts; a STALE ledger can still qualify a pool only through the
      contract's fresh independent completed-Run evidence (``_b05_pool_slots``
      with ``conn``), and reports that basis field-by-field.
    """
    elastic_mode = bool(elastic) if elastic is not None else ceiling is None
    detail: dict = {"schema": B05_CAPACITY_SCHEMA, "ts": time.time()}
    if board is not None:
        detail["board"] = board

    if elastic_mode:
        detail["capacity_policy"] = "ELASTIC_DYNAMIC"
        detail["ceiling"] = None
        try:
            from hermes_cli import kanban_db as _kb

            ledger = _b05_read_ledger()
            ledger_freshness = _kb._b05_ledger_freshness(ledger)
            if ledger is None:
                detail.update({
                    "status": "NO_LEDGER",
                    "ledger_status": "missing_or_invalid",
                    "ledger_freshness": ledger_freshness,
                    "effective": 0,
                    "dispatch_hold": True,
                    "hold_reason": "resource ledger missing/unreadable",
                })
                return 0, detail
            ledger_problem = _kb._b05_ledger_validation_error(ledger)
            if ledger_problem is not None:
                detail.update({
                    "status": "NO_LEDGER",
                    "ledger_status": ledger_problem,
                    "ledger_freshness": ledger_freshness,
                    "effective": 0,
                    "dispatch_hold": True,
                    "hold_reason": f"resource ledger invalid: {ledger_problem}",
                })
                return 0, detail
            if _kb._b05_ledger_identity_conflicts(ledger):
                detail.update({
                    "status": "NO_LEDGER",
                    "ledger_status": "identity_conflict",
                    "ledger_freshness": ledger_freshness,
                    "effective": 0,
                    "dispatch_hold": True,
                    "hold_reason": "resource ledger identity conflict",
                })
                return 0, detail
            # Idle decay of raised levels: a level probed up in an earlier
            # time window must not be spent blindly after hours of silence.
            # Runs before the slot math (even when the queue is empty, where
            # the probe tick below never fires) and is skipped on read-only
            # capacity reads (CLI dry-run passes allow_elastic_probe=False).
            elastic_decayed: dict = {}
            if allow_elastic_probe:
                try:
                    elastic_decayed = _b05_elastic_decay_tick(conn=conn)
                    if elastic_decayed:
                        refreshed = _b05_read_ledger()
                        if refreshed is not None:
                            ledger = refreshed
                            ledger_freshness = _kb._b05_ledger_freshness(ledger)
                except Exception:
                    elastic_decayed = {}

            slots = _b05_strict_pool_slots(ledger, conn=conn)
            if slots is None:
                detail.update({
                    "status": "NO_LEDGER",
                    "ledger_status": "invalid",
                    "ledger_freshness": ledger_freshness,
                    "effective": 0,
                    "dispatch_hold": True,
                })
                return 0, detail

            fresh_status = str(ledger_freshness.get("status") or "UNKNOWN")
            stale_basis = None
            if fresh_status == "STALE":
                # Contract STALE fail-closed readback: say exactly why
                # dispatch may continue (or holds) instead of wrapping stale
                # ledger facts in a fresh capacity timestamp.
                basis_profiles: list[dict] = []
                for pool in ledger.get("pools", []):
                    if not isinstance(pool, dict):
                        continue
                    if str(pool.get("status") or "").strip().lower() != "green":
                        continue
                    for profile in pool.get("profiles") or []:
                        if not isinstance(profile, str) or not profile.strip():
                            continue
                        name = profile.strip()
                        if any(entry["profile"] == name for entry in basis_profiles):
                            continue
                        latest = _kb._b05_fresh_run_evidence(conn, name)
                        basis_profiles.append({
                            "profile": name,
                            "qualified": latest is not None,
                            "observed_at": (
                                time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(latest))
                                if latest is not None else None
                            ),
                            "age_seconds": (
                                round(max(0.0, time.time() - latest), 3)
                                if latest is not None else None
                            ),
                        })
                stale_basis = {
                    "source": "task_runs.independent_completed_run",
                    "window_seconds": _kb._b05_run_evidence_seconds(),
                    "stale_dispatch": (
                        "independent_evidence"
                        if any(entry["qualified"] for entry in basis_profiles)
                        else "unqualified"
                    ),
                    "profiles": basis_profiles,
                }
                detail["dispatch_basis"] = stale_basis
                if slots <= 0 or stale_basis["stale_dispatch"] != "independent_evidence":
                    detail.update({
                        "status": "STALE_HOLD",
                        "ledger_status": "VALID",
                        "ledger_freshness": ledger_freshness,
                        "pool_slots": slots,
                        "effective": 0,
                        "dispatch_hold": True,
                        "hold_reason": "resource evidence STALE; no qualified independent Run evidence",
                    })
                    return 0, detail
            elif fresh_status != "FRESH":
                detail.update({
                    "status": "UNKNOWN_HOLD",
                    "ledger_status": "VALID",
                    "ledger_freshness": ledger_freshness,
                    "pool_slots": slots,
                    "effective": 0,
                    "dispatch_hold": True,
                    "hold_reason": f"resource evidence {fresh_status}; no expansion",
                })
                return 0, detail

            queue = _b05_queue_depth(conn)
            running = _b05_running_count(conn)
            if queue is None or running is None:
                try:
                    from hermes_cli import kanban_db as _kb2
                    fresh = _kb2.connect(board=board or "default")
                    try:
                        if queue is None:
                            queue = _b05_queue_depth(fresh)
                        if running is None:
                            running = _b05_running_count(fresh)
                    finally:
                        try:
                            fresh.close()
                        except Exception:
                            pass
                except Exception:
                    pass
            if pressure is None:
                pressure = _b05_read_host_pressure()
            if thresholds is None:
                thresholds = _b05_pressure_thresholds()
            # The previous tick's real observation rides in the ledger; it is
            # used only to confirm a marginal reading for one tick, never as a
            # substitute for the current sample.
            pressure_confirmation: dict = {}
            pressure_view = pressure
            try:
                previous_observation = (
                    ledger.get("hostResourceObservation")
                    if isinstance(ledger, dict) else None
                )
                pressure_view, pressure_confirmation = _b05_pressure_confirmation(
                    pressure if isinstance(pressure, dict) else {},
                    previous_observation,
                    thresholds,
                )
            except Exception:
                pressure_confirmation = {}
                pressure_view = pressure
            if isolation_capacity is None:
                isolation_capacity = _b05_declared_capacity(
                    ledger, ("isolationCapacity", "isolation_capacity")
                )
            if write_domain_capacity is None:
                write_domain_capacity = _b05_write_domain_capacity(conn)
            demand = (
                max(0, int(queue)) + max(0, int(running))
                if queue is not None and running is not None
                else None
            )

            def _capped(slot_value: int) -> int:
                value = max(0, int(slot_value))
                if demand is not None:
                    value = min(value, demand)
                if isolation_capacity is not None:
                    value = min(value, max(0, int(isolation_capacity)))
                if write_domain_capacity is not None:
                    value = min(value, max(0, int(write_domain_capacity)))
                return value

            def _with_pressure(capped: int) -> int:
                if queue is None or running is None:
                    # Cannot verify waiting work or active sessions: do not expand.
                    return 0
                if capped <= 0:
                    return 0
                # Owner-configured thresholds take precedence per dimension;
                # unconfigured disk/memory/swap dimensions still get
                # conservative built-in MIN reductions and recover on a later
                # tick when observations improve.
                headroom = _b05_host_headroom(capped, pressure=pressure_view)
                return _b05_default_pressure_reduction(
                    headroom, pressure=pressure_view, thresholds=thresholds
                )

            pre_pressure = _capped(slots)
            effective = _with_pressure(pre_pressure)
            if queue is None or running is None:
                detail["dispatch_hold"] = True

            # Elastic +1 probe runs only AFTER every real cap is known, and
            # only when one more slot would actually become spawnable this
            # tick. Probing earlier burned the clean-evidence counter and
            # raised the level even while write-domain / host-pressure /
            # demand caps made an extra worker impossible.
            elastic_promoted: dict = {}
            try:
                if (
                    allow_elastic_probe
                    and effective > 0
                    and _with_pressure(_capped(slots + 1)) > effective
                ):
                    elastic_promoted = _b05_elastic_probe_tick(conn, ledger)
                    if elastic_promoted:
                        refreshed = _b05_read_ledger()
                        if refreshed is not None:
                            ledger = refreshed
                            new_slots = _b05_strict_pool_slots(ledger, conn=conn)
                            if new_slots is not None:
                                slots = new_slots
                                pre_pressure = _capped(slots)
                                effective = _with_pressure(pre_pressure)
            except Exception:
                elastic_promoted = {}

            pressure_applied = bool(
                queue is not None and running is not None
                and effective < pre_pressure
            )
            candidates = [
                ("pool_slots", slots),
                ("demand", demand),
                ("isolation_capacity", isolation_capacity),
                ("write_domain_capacity", write_domain_capacity),
            ]
            present = [
                (name, int(value)) for name, value in candidates
                if value is not None
            ]
            binding_cap = None
            if queue is None or running is None:
                binding_cap = "demand_unknown"
            elif present:
                min_value = min(value for _, value in present)
                binding_cap = next(
                    name for name, value in present if value == min_value
                )
                if pressure_applied:
                    binding_cap = "host_pressure"
            pressure = pressure if isinstance(pressure, dict) else {}
            sources = pressure.get("sources")
            sources = sources if isinstance(sources, dict) else {}
            pressure_sources_missing = sorted(
                str(name) for name, value in sources.items()
                if value == "UNKNOWN"
            )

            detail.update({
                "ledger_status": "VALID",
                "ledger_freshness": ledger_freshness,
                "facts_freshness": _kb._b05_ledger_facts_freshness(
                    ledger, now=time.time()
                ),
                "pool_slots": slots,
                "queue_depth": queue,
                "running_count": running,
                "demand_slots": demand,
                "isolation_capacity": isolation_capacity,
                "write_domain_capacity": write_domain_capacity,
                "binding_cap": binding_cap,
                "pressure_applied": pressure_applied,
                "pressure_confirmation": pressure_confirmation,
                "host_pressure_sources_missing": pressure_sources_missing,
                "host_pressure": pressure,
                "channels": _b05_exact_channel_projections(ledger),
                "elastic_controller": _b05_elastic_controller_info(ledger),
                "elastic_concurrency": _b05_elastic_snapshot(ledger),
                "elastic_probe": elastic_promoted,
                "elastic_decay": elastic_decayed,
                "effective": max(0, int(effective)),
                "status": "OK" if queue is not None and running is not None else "OK_QUEUE_UNKNOWN",
            })
            return detail["effective"], detail
        except Exception as exc:  # never let capacity math kill the dispatcher
            detail.update({
                "status": "ERROR",
                "error": str(exc)[:200],
                "effective": 0,
                "dispatch_hold": True,
            })
            return 0, detail

    # Legacy explicit-ceiling path (kept for existing callers/tests).
    try:
        from hermes_cli import kanban_db as _kb

        ledger = _b05_read_ledger()
        ledger_freshness = _kb._b05_ledger_freshness(ledger)
        if ledger is None:
            detail["status"] = "NO_LEDGER"
            detail["ledger_status"] = "missing_or_invalid"
            detail["ledger_freshness"] = ledger_freshness
            return None, detail
        ledger_problem = _kb._b05_ledger_validation_error(ledger)
        if ledger_problem is not None:
            detail["status"] = "NO_LEDGER"
            detail["ledger_status"] = ledger_problem
            detail["ledger_freshness"] = ledger_freshness
            return None, detail
        slots = _b05_pool_slots(ledger, conn=conn)
        if slots is None:
            detail["status"] = "NO_LEDGER"
            detail["ledger_status"] = (
                "identity_conflict"
                if _kb._b05_ledger_identity_conflicts(ledger)
                else "invalid"
            )
            detail["ledger_freshness"] = ledger_freshness
            return None, detail
        queue = _b05_queue_depth(conn)
        if queue is None:
            # The dispatcher runs each board tick in a worker thread
            # (asyncio.to_thread). A connection created on another thread
            # raises sqlite3.ProgrammingError on use, which used to be
            # swallowed as a confident 0. Re-open on THIS thread and retry
            # once so the dashboard sees the real queue; if that also fails,
            # keep null + OK_QUEUE_UNKNOWN rather than inventing a number.
            try:
                from hermes_cli import kanban_db as _kb

                fresh = _kb.connect(board=board or "default")
                try:
                    queue = _b05_queue_depth(fresh)
                finally:
                    try:
                        fresh.close()
                    except Exception:
                        pass
            except Exception:
                pass
        pressure = _b05_read_host_pressure() if pressure is None else pressure
        detail.update(
            {
                "ledger_status": "VALID",
                "ledger_freshness": ledger_freshness,
                "pool_slots": slots,
                "queue_depth": queue,
                "ceiling": ceiling,
                "host_pressure": pressure,
                "channels": _b05_exact_channel_projections(ledger),
            }
        )
        if ledger_freshness["status"] == "STALE":
            # Contract STALE fail-closed readback: say exactly why dispatch
            # continues (or stops) instead of wrapping stale ledger facts in
            # a fresh capacity timestamp. Field-level timeliness only.
            basis_profiles: list[dict] = []
            for pool in ledger.get("pools", []):
                if not isinstance(pool, dict):
                    continue
                if str(pool.get("status") or "").strip().lower() != "green":
                    continue
                for profile in pool.get("profiles") or []:
                    if not isinstance(profile, str) or not profile.strip():
                        continue
                    name = profile.strip()
                    if any(entry["profile"] == name for entry in basis_profiles):
                        continue
                    latest = _kb._b05_fresh_run_evidence(conn, name)
                    basis_profiles.append(
                        {
                            "profile": name,
                            "qualified": latest is not None,
                            "observed_at": (
                                time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(latest))
                                if latest is not None
                                else None
                            ),
                            "age_seconds": (
                                round(max(0.0, time.time() - latest), 3)
                                if latest is not None
                                else None
                            ),
                        }
                    )
            detail["dispatch_basis"] = {
                "source": "task_runs.independent_completed_run",
                "window_seconds": _kb._b05_run_evidence_seconds(),
                "stale_dispatch": (
                    "independent_evidence"
                    if any(entry["qualified"] for entry in basis_profiles)
                    else "unqualified"
                ),
                "profiles": basis_profiles,
            }
        # The cap is a concurrency ceiling, not a per-tick budget: dispatch_once
        # already subtracts tasks that are running. Sizing it by the queue would
        # make the dispatcher refuse to refill a slot that just freed up on a
        # tick where the queue happened to be read before the next task landed.
        effective = min(int(ceiling), int(slots))
        if effective > 0:
            effective = _b05_host_headroom(effective, pressure=pressure)
        detail["effective"] = max(0, int(effective))
        # Concurrency is still trustworthy when only the queue read failed, but
        # the reader must be able to see that the backlog number is unknown
        # rather than treating null/0 as "nothing waiting".
        detail["status"] = "OK" if queue is not None else "OK_QUEUE_UNKNOWN"
        return detail["effective"], detail
    except Exception as exc:  # never let capacity math kill the dispatcher
        detail["status"] = "ERROR"
        detail["error"] = str(exc)[:200]
        return None, detail


def _b05_dispatch_cap(
    effective: "Optional[int]",
    max_spawn: "Optional[int]",
    ceiling: int,
) -> "tuple[int, str]":
    """Legacy explicit-ceiling helper retained for offline regression tests.

    The live Gateway dispatcher does NOT call this: it uses
    ``_b05_dispatch_capacity(..., elastic=True)`` and never substitutes a
    fixed max_spawn/ceiling number for real resource evidence.
    """
    if (
        isinstance(effective, int)
        and not isinstance(effective, bool)
        and effective > 0
    ):
        return effective, "LEDGER_CAPACITY"
    ceiling_cap = max(0, int(ceiling))
    if isinstance(max_spawn, int) and not isinstance(max_spawn, bool):
        fallback = min(max(0, int(max_spawn)), ceiling_cap)
    else:
        fallback = ceiling_cap
    if effective is None:
        return fallback, "FAIL_CLOSED_LEDGER_UNVERIFIED"
    return fallback, "FAIL_CLOSED_ZERO_LEDGER_SLOTS"


def _b05_publish_capacity(detail: dict) -> None:
    """Mirror the enforced capacity to disk for the dashboard (best effort)."""
    try:
        path = _b05_kanban_dir() / B05_CAPACITY_FILENAME
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(detail, sort_keys=True), encoding="utf-8")
        tmp.replace(path)
    except Exception:
        pass


_B05_WATCH_WRITE_STATE: dict = {"last_ok": None, "last_reason": None}


def _b05_persist_resource_watch(
    detail: dict, *, writer_module: "Optional[Any]" = None
) -> "Optional[dict]":
    """Persist the tick's real Resource Watch observation (best effort).

    The tick has already derived real capacity from real evidence; this hands
    the same observation to the ONE ledger writer in ``hermes_cli.kanban_db``
    so ``resource-state.json`` stays a genuinely fresh observation instead of
    an ageing Owner policy edit. ``writer_module`` exists only for tests (the
    tick keeps using the lazily imported module, which is what production
    resolves). Failures never break dispatch: a precise ``reason`` is logged
    once per state change and stays visible through the ``ledger_freshness``
    projection the consumers already read.
    """
    if writer_module is None:
        try:
            from hermes_cli import kanban_db as writer_module  # type: ignore[no-redef]
        except Exception:
            return None
    writer = getattr(writer_module, "persist_resource_watch_snapshot", None)
    if not callable(writer):
        return None
    try:
        result = writer(detail)
    except Exception:
        logger.exception("resource watch: unexpected snapshot persist failure")
        return None
    if isinstance(result, dict) and result.get("written"):
        if _B05_WATCH_WRITE_STATE.get("last_ok") is not True:
            logger.info(
                "resource watch: observation persisted into %s (observedAt=%s, hash=%s)",
                B05_LEDGER_FILENAME, result.get("observedAt"),
                str(result.get("snapshotHash"))[:12],
            )
        _B05_WATCH_WRITE_STATE["last_ok"] = True
        _B05_WATCH_WRITE_STATE["last_reason"] = None
    else:
        reason = (
            result.get("reason") if isinstance(result, dict) else "unexpected_result"
        )
        if _B05_WATCH_WRITE_STATE.get("last_ok") is not False or \
                _B05_WATCH_WRITE_STATE.get("last_reason") != reason:
            logger.warning(
                "resource watch: snapshot not persisted (%s); dispatch unaffected",
                reason,
            )
        _B05_WATCH_WRITE_STATE["last_ok"] = False
        _B05_WATCH_WRITE_STATE["last_reason"] = reason
    return result


def _acquire_singleton_lock(lock_path) -> "tuple[Optional[object], str]":
    """Take an exclusive, non-blocking advisory lock for the sole dispatcher.

    Only one gateway process machine-wide may run the embedded kanban
    dispatcher: concurrent dispatchers double the reclaim frequency (each
    runs its own ``release_stale_claims`` → promote → dispatch loop), double
    claim-attempt events in the event log, and — with ``wal_autocheckpoint=0`` —
    concurrent manual WAL checkpoints can corrupt index pages. The
    ``dispatch_in_gateway`` config flag is the primary control; this lock is the
    backstop that survives config drift and same-profile restart races.

    Delegates to :func:`gateway.status._try_acquire_file_lock` (``fcntl`` on
    POSIX, ``msvcrt`` on Windows) so the guard is cross-platform.

    Returns ``(handle, "held")`` on success — the caller keeps the file handle
    for the process lifetime and **must** release it via
    :func:`_release_singleton_lock` when done. ``(None, "contended")`` when
    another process holds the lock (caller must NOT dispatch). ``(None,
    "unavailable")`` when locking cannot be performed (non-POSIX filesystem
    without flock, or the status.py helpers are unimportable) — caller falls
    back to config-only control.
    """
    try:
        from gateway.status import _try_acquire_file_lock  # deferred; same package
    except ImportError:
        return None, "unavailable"
    try:
        Path(lock_path).parent.mkdir(parents=True, exist_ok=True)
        handle = open(str(lock_path), "a+", encoding="utf-8")
    except OSError:
        return None, "unavailable"
    if not _try_acquire_file_lock(handle):
        handle.close()
        return None, "contended"
    return handle, "held"


def _release_singleton_lock(handle) -> None:
    """Release a dispatcher singleton lock acquired via :func:`_acquire_singleton_lock`."""
    if handle is None:
        return
    try:
        from gateway.status import _release_file_lock
        _release_file_lock(handle)
    except Exception:
        pass
    try:
        handle.close()
    except Exception:
        pass


class GatewayKanbanWatchersMixin:
    """Kanban watcher / notifier / dispatcher loops for GatewayRunner."""

    async def _kanban_notifier_watcher(self, interval: float = 5.0) -> None:
        """Poll ``kanban_notify_subs`` and deliver terminal events to users.

        For each subscription row, fetches ``task_events`` newer than the
        stored cursor with kind in the terminal set (``completed``,
        ``blocked``, ``gave_up``, ``crashed``, ``timed_out``). Sends one
        message per new event to ``(platform, chat_id, thread_id)``,
        then advances the cursor. When a task reaches a terminal state
        (``completed`` / ``archived``), the subscription is removed.

        Runs in the gateway event loop; all SQLite work is pushed to a
        thread via ``asyncio.to_thread`` so the loop never blocks on the
        WAL lock. Failures in one tick don't stop subsequent ticks.

        **Multi-board:** iterates every board discovered on disk per
        tick. Subscriptions live inside each board's own DB and cannot
        cross boards, so delivery semantics are unchanged — this is
        purely a fan-out of the single-DB poll.
        """
        # Gate: only the dispatch-owning gateway opens kanban DBs for notifier polling.
        # Non-dispatch gateways have no subscriptions to deliver — all kanban state lives
        # in the dispatch owner's per-board DBs. This prevents N-gateway -shm contention.
        # TODO: gate per-board when per-board dispatcher_owner tracking lands.
        try:
            from hermes_cli.config import load_config as _load_config
        except Exception:
            logger.warning("kanban notifier: config loader unavailable; disabled")
            return
        env_override = os.environ.get("HERMES_KANBAN_DISPATCH_IN_GATEWAY", "").strip().lower()
        if env_override in {"0", "false", "no", "off"}:
            logger.info("kanban notifier: disabled via HERMES_KANBAN_DISPATCH_IN_GATEWAY env")
            return
        try:
            cfg = _load_config()
        except Exception as exc:
            logger.warning("kanban notifier: cannot load config (%s); disabled", exc)
            return
        kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
        if not kanban_cfg.get("dispatch_in_gateway", True):
            logger.info(
                "kanban notifier: disabled via config kanban.dispatch_in_gateway=false"
            )
            return
        from gateway.config import Platform as _Platform
        try:
            from hermes_cli import kanban_db as _kb
        except Exception:
            logger.warning("kanban notifier: kanban_db not importable; notifier disabled")
            return

        TERMINAL_KINDS = (
            "completed", "blocked", "gave_up", "crashed", "timed_out",
            "investigation_requested",
        )
        # Subscriptions are removed only when the task reaches a truly final
        # status (done / archived). We used to also unsub on any terminal
        # event kind (gave_up / crashed / timed_out / blocked), but that
        # silently dropped the user out of the loop whenever the dispatcher
        # respawned the task: a worker that crashes, gets reclaimed, runs
        # again, and crashes a second time would only notify on the first
        # crash because the subscription was deleted after the first event.
        # Same shape as the reblock-after-unblock cycle that PR #22941
        # fixed for `blocked`. Keeping the subscription alive until the
        # task is genuinely done lets the cursor (advanced atomically by
        # claim_unseen_events_for_sub) handle dedup, and any retry-loop
        # event reaches the user.
        # Per-subscription send-failure counter. Adapter.send raising
        # means the chat is dead (deleted, bot kicked, etc.) — after N
        # consecutive send failures the sub is dropped so we don't spin
        # against a dead chat every 5 seconds forever.
        MAX_SEND_FAILURES = 3
        sub_fail_counts: dict[tuple, int] = getattr(
            self, "_kanban_sub_fail_counts", {}
        )
        self._kanban_sub_fail_counts = sub_fail_counts
        notifier_profile = getattr(self, "_kanban_notifier_profile", None)
        if not notifier_profile:
            notifier_profile = self._active_profile_name()
            self._kanban_notifier_profile = notifier_profile

        # Initial delay so the gateway can finish wiring adapters.
        await asyncio.sleep(5)

        while self._running:
            try:
                def _collect():
                    deliveries: list[dict] = []
                    active_platforms = {
                        getattr(platform, "value", str(platform)).lower()
                        for platform in self.adapters.keys()
                    }
                    if not active_platforms:
                        logger.debug("kanban notifier: no connected adapters; skipping tick")
                        return deliveries

                    # Enumerate every board on disk, but poll each resolved DB
                    # path once. Multiple slugs can point at the same DB when
                    # HERMES_KANBAN_DB pins the board path; without this guard
                    # one gateway could collect the same subscription/event
                    # more than once before advancing the cursor.
                    try:
                        boards = _kb.list_boards(include_archived=False)
                    except Exception:
                        boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
                    seen_db_paths: set[str] = set()
                    for board_meta in boards:
                        slug = board_meta.get("slug") or _kb.DEFAULT_BOARD
                        db_path = board_meta.get("db_path")
                        try:
                            resolved_db_path = str(Path(db_path).expanduser().resolve()) if db_path else str(_kb.kanban_db_path(slug).resolve())
                        except Exception:
                            resolved_db_path = f"slug:{slug}"
                        if resolved_db_path in seen_db_paths:
                            logger.debug(
                                "kanban notifier: skipping duplicate board slug %s for DB %s",
                                slug, resolved_db_path,
                            )
                            continue
                        seen_db_paths.add(resolved_db_path)
                        try:
                            conn = _kb.connect(board=slug)
                        except Exception as exc:
                            logger.debug("kanban notifier: cannot open board %s: %s", slug, exc)
                            continue
                        try:
                            # `connect()` runs the schema + idempotent migration
                            # on first open per process, so an explicit
                            # `init_db()` here would be redundant. Worse:
                            # `init_db()` deliberately busts the per-process
                            # cache and re-runs the migration on a *second*
                            # connection, which races the first and used to
                            # log a benign but noisy `duplicate column name`
                            # traceback (and intermittent "database is locked"
                            # — issue #21378) on every gateway start against
                            # a legacy DB. `_add_column_if_missing` now
                            # tolerates that race, but we still skip the
                            # redundant call to avoid the wasted work.
                            subs = _kb.list_notify_subs(conn)
                            if not subs:
                                logger.debug("kanban notifier: board %s has no subscriptions", slug)
                            for sub in subs:
                                owner_profile = sub.get("notifier_profile") or None
                                if owner_profile and owner_profile != notifier_profile:
                                    logger.debug(
                                        "kanban notifier: subscription for %s owned by profile %s; current profile %s skipping",
                                        sub.get("task_id"), owner_profile, notifier_profile,
                                    )
                                    continue
                                platform = (sub.get("platform") or "").lower()
                                if platform not in active_platforms:
                                    logger.debug(
                                        "kanban notifier: subscription for %s on %s skipped; adapter not connected",
                                        sub.get("task_id"), platform or "<missing>",
                                    )
                                    continue
                                old_cursor, cursor, events = _kb.claim_unseen_events_for_sub(
                                    conn,
                                    task_id=sub["task_id"],
                                    platform=sub["platform"],
                                    chat_id=sub["chat_id"],
                                    thread_id=sub.get("thread_id") or "",
                                    kinds=TERMINAL_KINDS,
                                )
                                if not events:
                                    continue
                                task = _kb.get_task(conn, sub["task_id"])
                                logger.debug(
                                    "kanban notifier: claimed %d event(s) for %s on board %s cursor %s→%s",
                                    len(events), sub["task_id"], slug, old_cursor, cursor,
                                )
                                deliveries.append({
                                    "sub": sub,
                                    "old_cursor": old_cursor,
                                    "cursor": cursor,
                                    "events": events,
                                    "task": task,
                                    "board": slug,
                                })
                        finally:
                            conn.close()
                    return deliveries

                deliveries = await asyncio.to_thread(_collect)
                for d in deliveries:
                    sub = d["sub"]
                    task = d["task"]
                    board_slug = d.get("board")
                    platform_str = (sub["platform"] or "").lower()
                    try:
                        plat = _Platform(platform_str)
                    except ValueError:
                        # Unknown platform string; skip and advance cursor so
                        # we don't replay forever.
                        await asyncio.to_thread(
                            self._kanban_advance, sub, d["cursor"], board_slug,
                        )
                        continue
                    adapter = self.adapters.get(plat)
                    if adapter is None:
                        logger.debug(
                            "kanban notifier: adapter %s disconnected before delivery for %s; rewinding claim",
                            platform_str, sub["task_id"],
                        )
                        await asyncio.to_thread(
                            self._kanban_rewind,
                            sub,
                            d["cursor"],
                            d.get("old_cursor", 0),
                            board_slug,
                        )
                        continue
                    title = (task.title if task else sub["task_id"])[:120]
                    for ev in d["events"]:
                        kind = ev.kind
                        # Identity prefix: attribute terminal pings to the
                        # worker that did the work. Makes fleets (where one
                        # chat subscribes to many tasks) legible at a glance.
                        who = (task.assignee if task and task.assignee else None)
                        tag = f"@{who} " if who else ""
                        if kind == "completed":
                            # Prefer the run's summary (the worker's
                            # intentional human-facing handoff, carried
                            # in the event payload), then fall back to
                            # task.result for legacy rows written before
                            # runs shipped.
                            handoff = ""
                            payload_summary = None
                            if ev.payload and ev.payload.get("summary"):
                                payload_summary = str(ev.payload["summary"])
                            if payload_summary:
                                lines = payload_summary.strip().splitlines()
                                h = lines[0][:200] if lines else payload_summary[:200]
                                handoff = f"\n{h}"
                            elif task and task.result:
                                lines = task.result.strip().splitlines()
                                r = lines[0][:160] if lines else task.result[:160]
                                handoff = f"\n{r}"
                            msg = (
                                f"✔ {tag}Kanban {sub['task_id']} done"
                                f" — {title}{handoff}"
                            )
                        elif kind == "blocked":
                            reason = ""
                            if ev.payload and ev.payload.get("reason"):
                                reason = f": {str(ev.payload['reason'])[:160]}"
                            msg = f"⏸ {tag}Kanban {sub['task_id']} blocked{reason}"
                        elif kind == "gave_up":
                            err = ""
                            if ev.payload and ev.payload.get("error"):
                                err = f"\n{str(ev.payload['error'])[:200]}"
                            msg = (
                                f"✖ {tag}Kanban {sub['task_id']} gave up "
                                f"after repeated spawn failures{err}"
                            )
                        elif kind == "crashed":
                            msg = (
                                f"✖ {tag}Kanban {sub['task_id']} worker crashed "
                                f"(pid gone); dispatcher will retry"
                            )
                        elif kind == "timed_out":
                            limit = 0
                            if ev.payload and ev.payload.get("limit_seconds"):
                                limit = int(ev.payload["limit_seconds"])
                            msg = (
                                f"⏱ {tag}Kanban {sub['task_id']} timed out "
                                f"(max_runtime={limit}s); will retry"
                            )
                        elif kind == "investigation_requested":
                            klass = ""
                            action = ""
                            if ev.payload:
                                klass = str(ev.payload.get("class") or "")
                                action = str(ev.payload.get("nextAction") or "")
                            msg = (
                                f"❓ {tag}Kanban {sub['task_id']} unknown exception"
                                f" — Hermes Bot investigation requested"
                                f" ({klass or 'UNKNOWN'}"
                                f"{': ' + action if action else ''})"
                            )
                        else:
                            continue
                        metadata: dict[str, Any] = {}
                        if sub.get("thread_id"):
                            metadata["thread_id"] = sub["thread_id"]
                        sub_key = (
                            sub["task_id"], sub["platform"],
                            sub["chat_id"], sub.get("thread_id") or "",
                        )
                        try:
                            await adapter.send(
                                sub["chat_id"], msg, metadata=metadata,
                            )
                            logger.debug(
                                "kanban notifier: delivered %s event for %s to %s/%s on board %s",
                                kind, sub["task_id"], platform_str, sub["chat_id"], board_slug,
                            )
                            # After delivering the text notification, surface
                            # any artifact paths the worker referenced in
                            # ``kanban_complete(summary=..., artifacts=[...])``
                            # (or the legacy ``result`` field) as native
                            # uploads. ``extract_local_files`` finds bare
                            # absolute paths in the summary;
                            # ``send_document`` / ``send_image_file`` uploads
                            # them. Only fires on the ``completed`` event so
                            # we never spam attachments on retries.
                            if kind == "completed":
                                try:
                                    await self._deliver_kanban_artifacts(
                                        adapter=adapter,
                                        chat_id=sub["chat_id"],
                                        metadata=metadata,
                                        event_payload=getattr(ev, "payload", None),
                                        task=task,
                                    )
                                except Exception as art_exc:
                                    logger.debug(
                                        "kanban notifier: artifact delivery for %s failed: %s",
                                        sub["task_id"], art_exc,
                                    )
                            # Reset the failure counter on success.
                            sub_fail_counts.pop(sub_key, None)
                        except Exception as exc:
                            fails = sub_fail_counts.get(sub_key, 0) + 1
                            sub_fail_counts[sub_key] = fails
                            logger.warning(
                                "kanban notifier: send failed for %s on %s "
                                "(attempt %d/%d): %s",
                                sub["task_id"], platform_str, fails,
                                MAX_SEND_FAILURES, exc,
                            )
                            if fails >= MAX_SEND_FAILURES:
                                logger.warning(
                                    "kanban notifier: dropping subscription "
                                    "%s on %s after %d consecutive send failures",
                                    sub["task_id"], platform_str, fails,
                                )
                                await asyncio.to_thread(self._kanban_unsub, sub, board_slug)
                                sub_fail_counts.pop(sub_key, None)
                            else:
                                await asyncio.to_thread(
                                    self._kanban_rewind,
                                    sub,
                                    d["cursor"],
                                    d.get("old_cursor", 0),
                                    board_slug,
                                )
                            # Rewind the pre-send claim on transient failure so
                            # a later tick can retry. After too many failures,
                            # dropping the subscription is the terminal action.
                            break
                    else:
                        # All events delivered; advance cursor. The cursor
                        # is the dedup mechanism — it prevents re-delivery
                        # of the same event on subsequent ticks.
                        await asyncio.to_thread(
                            self._kanban_advance, sub, d["cursor"], board_slug,
                        )
                        # Unsubscribe only when the task has reached a truly
                        # final status (done / archived). For blocked /
                        # gave_up / crashed / timed_out the subscription is
                        # kept alive so the user gets notified again if the
                        # dispatcher respawns the task and it cycles into the
                        # same state. See the longer comment on TERMINAL_KINDS
                        # above for the failure mode this prevents.
                        task_terminal = task and task.status in {"done", "archived"}
                        if task_terminal:
                            await asyncio.to_thread(
                                self._kanban_unsub, sub, board_slug,
                            )
            except Exception as exc:
                logger.warning("kanban notifier tick failed: %s", exc)
            # Sleep with cancellation checks.
            for _ in range(int(max(1, interval))):
                if not self._running:
                    return
                await asyncio.sleep(1)

    def _kanban_advance(
        self, sub: dict, cursor: int, board: Optional[str] = None,
    ) -> None:
        """Sync helper: advance a subscription's cursor. Runs in to_thread.

        ``board`` scopes the DB connection to the board that owns this
        subscription. Unsub cursors in one board can't touch another's.
        """
        from hermes_cli import kanban_db as _kb
        conn = _kb.connect(board=board)
        try:
            _kb.advance_notify_cursor(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                new_cursor=cursor,
            )
        finally:
            conn.close()

    def _kanban_unsub(self, sub: dict, board: Optional[str] = None) -> None:
        from hermes_cli import kanban_db as _kb
        conn = _kb.connect(board=board)
        try:
            _kb.remove_notify_sub(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
            )
        finally:
            conn.close()

    def _kanban_rewind(
        self,
        sub: dict,
        claimed_cursor: int,
        old_cursor: int,
        board: Optional[str] = None,
    ) -> None:
        """Sync helper: undo a claimed notification cursor after send failure."""
        from hermes_cli import kanban_db as _kb
        conn = _kb.connect(board=board)
        try:
            _kb.rewind_notify_cursor(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                claimed_cursor=claimed_cursor,
                old_cursor=old_cursor,
            )
        finally:
            conn.close()

    async def _deliver_kanban_artifacts(
        self,
        *,
        adapter,
        chat_id: str,
        metadata: dict,
        event_payload: Optional[dict],
        task,
    ) -> None:
        """Upload artifact files referenced by a completed kanban task.

        Workers passing ``kanban_complete(artifacts=[...])`` ship absolute
        file paths through the completion event so downstream humans get
        the deliverable as a native upload instead of a path printed in
        chat.

        Sources scanned, in priority order:
          1. ``event_payload['artifacts']`` (explicit list — preferred)
          2. ``event_payload['summary']`` (truncated first line)
          3. ``task.result`` (legacy fallback)

        Files are deduplicated, missing files are silently skipped (the
        path may have been mentioned for reference only), and delivery
        errors are logged but do not break the notifier loop.
        """
        from pathlib import Path as _Path

        candidates: list[str] = []
        seen: set[str] = set()

        def _add(path: str) -> None:
            if not path:
                return
            expanded = os.path.expanduser(path)
            if expanded in seen:
                return
            if not os.path.isfile(expanded):
                return
            seen.add(expanded)
            candidates.append(expanded)

        # 1. Explicit artifacts list in payload.
        if isinstance(event_payload, dict):
            raw = event_payload.get("artifacts")
            if isinstance(raw, (list, tuple)):
                for item in raw:
                    if isinstance(item, str):
                        _add(item)

            # 2. Paths embedded in the payload summary.
            summary = event_payload.get("summary")
            if isinstance(summary, str) and summary:
                paths, _ = adapter.extract_local_files(summary)
                for p in paths:
                    _add(p)

        # 3. Legacy: paths embedded in task.result.
        if task is not None and getattr(task, "result", None):
            result_text = str(task.result)
            paths, _ = adapter.extract_local_files(result_text)
            for p in paths:
                _add(p)

        if not candidates:
            return

        from gateway.platforms.base import BasePlatformAdapter
        candidates = BasePlatformAdapter.filter_local_delivery_paths(candidates)
        if not candidates:
            return

        _IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
        _VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".3gp"}

        from urllib.parse import quote as _quote

        # Partition images so they ride a single send_multiple_images call
        # on platforms that support batch image uploads (Signal/Slack RPCs).
        image_paths = [p for p in candidates if _Path(p).suffix.lower() in _IMAGE_EXTS]
        other_paths = [p for p in candidates if _Path(p).suffix.lower() not in _IMAGE_EXTS]

        if image_paths:
            try:
                batch = [(f"file://{_quote(p)}", "") for p in image_paths]
                await adapter.send_multiple_images(
                    chat_id=chat_id, images=batch, metadata=metadata,
                )
            except Exception as exc:
                logger.warning(
                    "kanban notifier: image batch upload failed: %s", exc,
                )

        for path in other_paths:
            ext = _Path(path).suffix.lower()
            try:
                if ext in _VIDEO_EXTS:
                    await adapter.send_video(
                        chat_id=chat_id, video_path=path, metadata=metadata,
                    )
                else:
                    await adapter.send_document(
                        chat_id=chat_id, file_path=path, metadata=metadata,
                    )
            except Exception as exc:
                logger.warning(
                    "kanban notifier: artifact upload (%s) failed: %s",
                    path, exc,
                )

    async def _kanban_dispatcher_watcher(self) -> None:
        """Embedded kanban dispatcher — one tick every `dispatch_interval_seconds`.

        Gated by `kanban.dispatch_in_gateway` in config.yaml (default True).
        When true, the gateway hosts the single dispatcher for this profile:
        no separate `hermes kanban daemon` process needed. When false, the
        loop exits immediately and an external daemon is expected.

        Each tick calls :func:`kanban_db.dispatch_once` inside
        ``asyncio.to_thread`` so the SQLite WAL lock never blocks the
        event loop. Failures in one tick don't stop subsequent ticks —
        same pattern as `_kanban_notifier_watcher`.

        Shutdown: the loop checks ``self._running`` between ticks; gateway
        stop() flips it to False and cancels pending tasks, and the
        in-flight ``to_thread`` returns on its own after the current
        ``dispatch_once`` call finishes (typically <1ms on an idle board).
        """
        # Read config once at boot. If the user flips the flag later, they
        # restart the gateway; same pattern as every other background
        # watcher here. Honours HERMES_KANBAN_DISPATCH_IN_GATEWAY env var
        # as an escape hatch (false-y value disables without editing YAML).
        try:
            from hermes_cli.config import load_config as _load_config
        except Exception:
            logger.warning("kanban dispatcher: config loader unavailable; disabled")
            return
        env_override = os.environ.get("HERMES_KANBAN_DISPATCH_IN_GATEWAY", "").strip().lower()
        if env_override in {"0", "false", "no", "off"}:
            logger.info("kanban dispatcher: disabled via HERMES_KANBAN_DISPATCH_IN_GATEWAY env")
            return

        try:
            cfg = _load_config()
        except Exception as exc:
            logger.warning("kanban dispatcher: cannot load config (%s); disabled", exc)
            return
        kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
        # A profile-scoped gateway (e.g. --profile qiniu-conatus holding the
        # singleton dispatcher lock) sets HERMES_HOME to its own profile dir,
        # whose config.yaml has no kanban.default_assignees. Reading the host-
        # global ~/.hermes/config.yaml kanban section (the same single source
        # used for kanban_home() and the resource ledger) prevents unassigned
        # ready orders from being marked skipped_unassigned while real pool
        # capacity sits idle. Never invents a fixed pool or seat count.
        if not kanban_cfg.get("default_assignees") and not kanban_cfg.get("default_assignee"):
            try:
                import yaml as _yaml
                _global_path = Path.home() / ".hermes" / "config.yaml"
                _global_cfg = _yaml.safe_load(_global_path.read_text(encoding="utf-8")) or {}
                _global_kanban = _global_cfg.get("kanban", {}) if isinstance(_global_cfg, dict) else {}
                if isinstance(_global_kanban, dict) and (
                    _global_kanban.get("default_assignees") or _global_kanban.get("default_assignee")
                ):
                    kanban_cfg = _global_kanban
                    logger.info(
                        "kanban dispatcher: using host-global kanban config from %s "
                        "for default_assignees (profile-scoped HOME has none)",
                        _global_path,
                    )
            except Exception:
                pass
        if not kanban_cfg.get("dispatch_in_gateway", True):
            logger.info(
                "kanban dispatcher: disabled via config kanban.dispatch_in_gateway=false"
            )
            return

        try:
            from hermes_cli import kanban_db as _kb
        except Exception:
            logger.warning("kanban dispatcher: kanban_db not importable; dispatcher disabled")
            return

        # Read-only startup attestation. Never replace runtime code at launch.
        try:
            import hashlib as _hashlib
            from pathlib import Path as _Path
            _actual = _hashlib.sha256(_Path(_kb.__file__).read_bytes()).hexdigest()
            _expected = (_Path.home() / ".hermes/patches/native-publish-v3.3/runtime.sha256").read_text().strip()
            if _actual != _expected:
                logger.error("native publication runtime drift expected=%s actual=%s", _expected, _actual)
            else:
                logger.info("native publication runtime verified sha256=%s", _actual)
        except (OSError, AttributeError, TypeError, ValueError):
            logger.warning("native publication runtime fingerprint unavailable")

        # Single-dispatcher backstop. dispatch_in_gateway defaults to true, so a
        # new profile gateway (or a same-profile restart race) can silently
        # start a second dispatcher; concurrent dispatchers double reclaim
        # frequency, double claim-attempt events, and — with
        # wal_autocheckpoint=0 — concurrent manual WAL checkpoints can corrupt
        # index pages. The lock lives at the machine-global kanban root
        # (shared across profiles by design), so it serialises ALL gateways.
        self._kanban_dispatcher_lock_handle = None
        _lock_path = _kb.kanban_home() / "kanban" / ".dispatcher.lock"
        _lock_handle, _lock_state = _acquire_singleton_lock(_lock_path)
        if _lock_state == "contended":
            logger.info(
                "kanban dispatcher: another gateway already holds the dispatcher "
                "lock (%s); this gateway will NOT dispatch.", _lock_path,
            )
            return
        if _lock_state == "held":
            self._kanban_dispatcher_lock_handle = _lock_handle  # hold for process lifetime
            logger.info("kanban dispatcher: holding singleton dispatcher lock (%s)", _lock_path)
        else:
            logger.warning(
                "kanban dispatcher: advisory lock unavailable at %s; proceeding "
                "on config control alone.", _lock_path,
            )

        try:
            interval = float(kanban_cfg.get("dispatch_interval_seconds", 60) or 60)
        except (ValueError, TypeError):
            logger.warning(
                "kanban dispatcher: invalid dispatch_interval_seconds=%r, using default 60",
                kanban_cfg.get("dispatch_interval_seconds"),
            )
            interval = 60.0
        interval = max(interval, 1.0)  # sanity floor — tighter than this is a footgun

        # Legacy max_spawn/max_spawn_ceiling values are READ ONLY for
        # diagnostics. Elastic capacity is computed each tick from real
        # resource-pool slots, queue+running demand, host headroom, isolation
        # capacity and distinct write domains; no fixed configured number caps it.
        max_spawn = kanban_cfg.get("max_spawn", None)
        if max_spawn is not None:
            logger.info(
                "kanban dispatcher: legacy max_spawn=%r observed; ignored as a permanent cap",
                max_spawn,
            )

        # No fixed seat ceiling and no global WIP gate. Legacy max_spawn,
        # max_spawn_ceiling and max_in_progress are READ ONLY diagnostics;
        # every tick capacity is derived from real green resource-pool slots,
        # queue+running demand, host headroom, isolation capacity and distinct
        # write domains. This removes the last config-driven arbitrary serial
        # limits while keeping real supplier/host/write-domain protections.
        for legacy_key in ("max_spawn_ceiling", "max_in_progress"):
            legacy_value = kanban_cfg.get(legacy_key, None)
            if legacy_value is not None:
                logger.info(
                    "kanban dispatcher: legacy %s=%r observed; ignored as a "
                    "permanent cap",
                    legacy_key,
                    legacy_value,
                )
        b05_ceiling = None
        max_in_progress = None

        raw_failure_limit = kanban_cfg.get("failure_limit", _kb.DEFAULT_FAILURE_LIMIT)
        try:
            failure_limit = int(raw_failure_limit)
        except (TypeError, ValueError):
            logger.warning(
                "kanban dispatcher: invalid kanban.failure_limit=%r; using default %d",
                raw_failure_limit,
                _kb.DEFAULT_FAILURE_LIMIT,
            )
            failure_limit = _kb.DEFAULT_FAILURE_LIMIT
        if failure_limit < 1:
            logger.warning(
                "kanban dispatcher: kanban.failure_limit=%r is below 1; using default %d",
                raw_failure_limit,
                _kb.DEFAULT_FAILURE_LIMIT,
            )
            failure_limit = _kb.DEFAULT_FAILURE_LIMIT

        # Read stale_timeout_seconds — 0 disables stale detection.
        raw_stale = kanban_cfg.get("dispatch_stale_timeout_seconds", 0)
        try:
            stale_timeout_seconds = int(raw_stale or 0)
        except (TypeError, ValueError):
            logger.warning(
                "kanban dispatcher: invalid kanban.dispatch_stale_timeout_seconds=%r; "
                "disabling stale detection",
                raw_stale,
            )
            stale_timeout_seconds = 0

        # Read kanban.default_assignee(s) — fallback profile(s) for tasks
        # created without an explicit assignee. A list distributes work across
        # profiles with available per-profile capacity (multi-model slots).
        _da = kanban_cfg.get("default_assignees", kanban_cfg.get("default_assignee"))
        if isinstance(_da, (list, tuple)):
            default_assignee = [str(x).strip() for x in _da if str(x).strip()] or None
        else:
            default_assignee = (str(_da).strip() if _da else "") or None
        if default_assignee:
            logger.info(
                "kanban dispatcher: default_assignee=%r (unassigned ready tasks "
                "will route to this profile/pool)",
                default_assignee,
            )

        # Legacy kanban.max_in_progress_per_profile is READ ONLY for
        # diagnostics and is NOT enforced: one model/profile may run multiple
        # independent Worker/Session slots in parallel, governed by the
        # real shared-resource pool capacity rather than a fixed per-profile cap.
        raw_per_profile = kanban_cfg.get("max_in_progress_per_profile", None)
        max_in_progress_per_profile = None
        if raw_per_profile is not None:
            try:
                _legacy_per_profile_cap = int(raw_per_profile)
            except (TypeError, ValueError):
                logger.warning(
                    "kanban dispatcher: invalid legacy kanban.max_in_progress_per_profile=%r; ignoring",
                    raw_per_profile,
                )
            else:
                if _legacy_per_profile_cap < 1:
                    logger.warning(
                        "kanban dispatcher: legacy kanban.max_in_progress_per_profile=%r is below 1; ignoring",
                        raw_per_profile,
                    )
                else:
                    logger.info(
                        "kanban dispatcher: legacy max_in_progress_per_profile=%d observed; "
                        "ignored — same-model/same-profile parallel sessions are allowed",
                        _legacy_per_profile_cap,
                    )

        # Initial delay so the gateway finishes wiring adapters before the
        # dispatcher spawns workers (those workers may hit gateway notify
        # subscriptions etc.). Matches the notifier watcher's delay.
        await asyncio.sleep(5)

        # Health telemetry mirrored from `_cmd_daemon`: warn when ready
        # queue is non-empty but spawns are 0 for N consecutive ticks —
        # usually means broken PATH, missing venv, or credential loss.
        HEALTH_WINDOW = 6
        bad_ticks = 0
        last_warn_at = 0
        last_capacity_info_at = 0
        # Avoid hot-looping corrupt-looking board DBs, but do not suppress
        # same-fingerprint retries forever: transient WAL/open races can
        # surface as "database disk image is malformed" for one tick.
        CORRUPT_BOARD_RETRY_AFTER_SECONDS = 300
        disabled_corrupt_boards: dict[
            str, tuple[tuple[str, int | None, int | None], float]
        ] = {}

        def _board_db_fingerprint(slug: str) -> tuple[str, int | None, int | None]:
            path = _kb.kanban_db_path(slug)
            try:
                resolved = str(path.expanduser().resolve())
            except Exception:
                resolved = str(path)
            try:
                stat = path.stat()
            except OSError:
                return (resolved, None, None)
            return (resolved, stat.st_mtime_ns, stat.st_size)

        def _is_corrupt_board_db_error(exc: Exception) -> bool:
            corrupt_guard_error = getattr(_kb, "KanbanDbCorruptError", None)
            if corrupt_guard_error is not None and isinstance(exc, corrupt_guard_error):
                return True
            if not isinstance(exc, sqlite3.DatabaseError):
                return False
            msg = str(exc).lower()
            return (
                "file is not a database" in msg
                or "database disk image is malformed" in msg
            )

        _last_dispatch_cap: "Optional[int]" = None
        # A1/A2 (2026-12-31): sticky per-tick capacity picture for health
        # telemetry. ``_last_capacity_closed`` records that this tick's
        # effective spawn capacity was deliberately zero (all pools
        # cooling/empty, or a fail-closed ledger hold) — zero spawn is then
        # the designed behavior, not a dispatcher health failure.
        _last_capacity_closed: bool = False
        _last_capacity_note: str = ""

        def _b05_capacity_note(
            detail: "Optional[dict]", cap: int, mode: str
        ) -> str:
            """Compact one-line decline summary from the tick's own detail."""
            if not isinstance(detail, dict):
                return f"mode={mode} slots={cap}"
            binding = detail.get("binding_cap")
            parts: "list[str]" = [f"mode={mode}", f"slots={cap}"]
            if isinstance(binding, dict):
                for key in ("pool_slots", "demand", "isolation_capacity",
                            "write_domain_capacity"):
                    if binding.get(key) is not None:
                        parts.append(f"{key}={binding.get(key)}")
                if binding.get("demand_unknown"):
                    parts.append("demand_unknown=True")
            hold = detail.get("dispatch_hold")
            if hold:
                hold_reason = (
                    hold.get("reason") if isinstance(hold, dict) else hold
                )
                parts.append(f"hold={hold_reason}")
            elastic = detail.get("elastic_concurrency")
            if isinstance(elastic, dict) and elastic:
                bucket_bits = []
                for key, state in sorted(elastic.items())[:4]:
                    if isinstance(state, dict):
                        bucket_bits.append(
                            f"{key}:{state.get('limit', '?')}"
                            + (
                                f"/wall={state.get('last_wall')}"
                                if state.get("last_wall")
                                else ""
                            )
                        )
                if bucket_bits:
                    parts.append("elastic=[" + ",".join(bucket_bits) + "]")
            return " ".join(parts)

        def _tick_once_for_board(slug: str) -> "Optional[object]":
            """Run one dispatch_once for a specific board.

            Runs in a worker thread via `asyncio.to_thread`. `board=slug`
            is passed through `dispatch_once` so `resolve_workspace` and
            `_default_spawn` see the right paths. The per-board DB is
            opened explicitly so concurrent boards never share a
            connection handle or accidentally claim across each other.
            """
            nonlocal _last_dispatch_cap
            nonlocal _last_capacity_closed, _last_capacity_note
            conn = None
            fingerprint = _board_db_fingerprint(slug)
            disabled_entry = disabled_corrupt_boards.get(slug)
            if disabled_entry is not None:
                disabled_fingerprint, disabled_at = disabled_entry
                age = time.monotonic() - disabled_at
                if (
                    disabled_fingerprint == fingerprint
                    and age < CORRUPT_BOARD_RETRY_AFTER_SECONDS
                ):
                    return None
                if disabled_fingerprint == fingerprint:
                    logger.info(
                        "kanban dispatcher: board %s database fingerprint unchanged "
                        "after %.0fs quarantine; retrying dispatch",
                        slug,
                        age,
                    )
                else:
                    logger.info(
                        "kanban dispatcher: board %s database changed; retrying dispatch",
                        slug,
                    )
                disabled_corrupt_boards.pop(slug, None)
            try:
                conn = _kb.connect(board=slug)
                # `connect()` runs the schema + idempotent migration on
                # first open per process; the previous explicit
                # `init_db()` call here busted the per-process cache and
                # re-ran the migration on a second connection, racing
                # the first. See the matching comment in
                # `_kanban_notifier_watcher` and issue #21378.
                # Capacity is re-derived every tick from the fresh resource
                # ledger, queue+running demand, host CPU/memory/swap/disk
                # headroom, declared isolation capacity and distinct write
                # domains. Legacy config max_spawn/max_spawn_ceiling numbers are
                # NOT a fixed cap; UNKNOWN/STALE evidence holds spawns.
                _b05_effective, _b05_detail = _b05_dispatch_capacity(
                    conn, ceiling=None, board=slug, elastic=True
                )
                if _b05_detail.get("dispatch_hold"):
                    _b05_dispatch_max_spawn = 0
                    _b05_dispatch_mode = "FAIL_CLOSED_LEDGER_HOLD"
                else:
                    _b05_dispatch_max_spawn = max(0, int(_b05_effective or 0))
                    _b05_dispatch_mode = (
                        "ELASTIC_CAPACITY" if _b05_dispatch_max_spawn > 0
                        else "ELASTIC_ZERO_SLOTS"
                    )
                _last_dispatch_cap = _b05_dispatch_max_spawn
                _last_capacity_closed = _b05_dispatch_max_spawn <= 0
                _last_capacity_note = _b05_capacity_note(
                    _b05_detail, _b05_dispatch_max_spawn, _b05_dispatch_mode
                )
                _b05_detail["dispatch_mode"] = _b05_dispatch_mode
                _b05_detail["dispatch_max_spawn"] = _b05_dispatch_max_spawn
                _b05_detail["configured_legacy_max_spawn"] = max_spawn
                _b05_detail["configured_legacy_max_spawn_ceiling"] = kanban_cfg.get("max_spawn_ceiling")
                _b05_detail["legacy_per_profile_cap_applied"] = False
                _b05_publish_capacity(_b05_detail)
                _b05_persist_resource_watch(_b05_detail)
                return _kb.dispatch_once(
                    conn,
                    board=slug,
                    max_spawn=_b05_dispatch_max_spawn,
                    max_in_progress=max_in_progress,
                    failure_limit=failure_limit,
                    stale_timeout_seconds=stale_timeout_seconds,
                    default_assignee=default_assignee,
                    max_in_progress_per_profile=None,
                    exclusive_write_domains=True,
                )
            except sqlite3.DatabaseError as exc:
                if _is_corrupt_board_db_error(exc):
                    disabled_corrupt_boards[slug] = (fingerprint, time.monotonic())
                    logger.error(
                        "kanban dispatcher: board %s database %s is not a valid "
                        "SQLite database; pausing dispatch for this board until "
                        "the file changes, the gateway restarts, or the "
                        "quarantine timer expires. Move or restore the file, "
                        "then run `hermes kanban init` if you need a fresh board.",
                        slug,
                        fingerprint[0],
                    )
                    return None
                logger.exception("kanban dispatcher: tick failed on board %s", slug)
                return None
            except Exception as exc:
                if _is_corrupt_board_db_error(exc):
                    disabled_corrupt_boards[slug] = (fingerprint, time.monotonic())
                    logger.error(
                        "kanban dispatcher: board %s database %s is not a valid "
                        "SQLite database; pausing dispatch for this board until "
                        "the file changes, the gateway restarts, or the "
                        "quarantine timer expires. Move or restore the file, "
                        "then run `hermes kanban init` if you need a fresh board.",
                        slug,
                        fingerprint[0],
                    )
                    return None
                logger.exception("kanban dispatcher: tick failed on board %s", slug)
                return None
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        def _tick_once() -> "list[tuple[str, Optional[object]]]":
            """Run one dispatch_once per board. Returns (slug, result) pairs.

            Enumerating boards on every tick keeps the dispatcher honest
            when users create a new board mid-run: no restart required,
            the next tick picks it up automatically.
            """
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            out: list[tuple[str, "Optional[object]"]] = []
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                out.append((slug, _tick_once_for_board(slug)))
            return out

        def _ready_nonempty() -> bool:
            """Cheap probe: is there at least one ready+assigned+unclaimed
            task on ANY board whose assignee maps to a real Hermes profile
            (i.e. one the dispatcher would actually spawn for)?

            Tasks assigned to control-plane lanes (e.g. ``orion-cc``,
            ``orion-research``) are pulled by terminals via
            ``claim_task`` directly and never spawnable, so a queue full
            of those is "correctly idle", not "stuck". Filtering them out
            here keeps the stuck-warn fire only on real failures (broken
            PATH, missing venv, credential loss for a real Hermes profile).
            """
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                conn = None
                try:
                    conn = _kb.connect(board=slug)
                    if _kb.has_spawnable_ready(conn):
                        return True
                    if _kb.has_spawnable_review(conn):
                        return True
                except Exception:
                    continue
                finally:
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass
            return False

        def _at_spawn_ceiling() -> bool:
            """True when this tick legitimately spawns 0 workers.

            Two healthy zero-spawn shapes, both must NOT count as "stuck":

            * capacity closed (``cap == 0``): every pool is cooling, empty
              or the ledger gate failed closed — waiting is the designed
              behavior. (A2 fix 2026-12-31: the old ``cap > 0`` guard
              skipped this case entirely, so a fully-cooled resource
              ledger looked like a stuck dispatcher — 310 consecutive
              false "stuck" warnings 06:07–11:34 while one long worker
              held the only real slot and every pool was cooling/empty.)
            * at cap (``running >= cap``): slots are full of healthy work.
            """
            cap = (
                _last_dispatch_cap
                if isinstance(_last_dispatch_cap, int) and _last_dispatch_cap >= 0
                else None
            )
            if cap is None:
                return False
            if cap <= 0:
                return True
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                conn = None
                try:
                    conn = _kb.connect(board=slug)
                    running = int(conn.execute(
                        "SELECT COUNT(*) FROM tasks WHERE status = 'running'"
                    ).fetchone()[0])
                    if running >= cap:
                        return True
                except Exception:
                    continue
                finally:
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass
            return False

        # Auto-decompose: turn fresh triage tasks into ready workgraphs
        # before the dispatcher fans out workers. Gated by
        # ``kanban.auto_decompose`` (default True). Capped by
        # ``kanban.auto_decompose_per_tick`` (default 3) so a bulk-load
        # of triage tasks doesn't burst-spend the aux LLM in one tick;
        # remainder defers to subsequent ticks.
        #
        # The flag is re-read from config EVERY tick (#49638) rather than
        # captured once at boot. Auto-decompose is a safety toggle: a user who
        # sees it fan out and run tasks they didn't intend reaches for
        # ``kanban.auto_decompose: false`` to STOP it — and that must take
        # effect on the next tick, not require a gateway restart. (Reported:
        # auto-decompose created and launched destructive tasks while the user
        # was still typing the task description, and the flag "couldn't be
        # disabled" because the gateway had captured its boot-time value.)
        def _read_auto_decompose_settings() -> tuple[bool, int]:
            """Re-resolve (enabled, per_tick) from current config each tick."""
            return _resolve_auto_decompose_settings(_load_config)

        def _auto_decompose_tick(auto_decompose_per_tick: int) -> int:
            """Run the auto-decomposer for up to N triage tasks across all
            boards. Returns the number of triage tasks that were
            successfully decomposed or specified this tick.
            """
            try:
                from hermes_cli import kanban_decompose as _decomp
            except Exception as exc:  # pragma: no cover
                logger.warning(
                    "kanban auto-decompose: import failed (%s); skipping", exc,
                )
                return 0
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            attempted = 0
            successes = 0
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                if slug == _kb.DEFAULT_BOARD:
                    continue
                if attempted >= auto_decompose_per_tick:
                    break
                # Pin this board for the duration of the call — same
                # pattern as the dashboard specify endpoint. The
                # decomposer module connects with no board kwarg and
                # relies on the env var.
                prev_env = os.environ.get("HERMES_KANBAN_BOARD")
                try:
                    os.environ["HERMES_KANBAN_BOARD"] = slug
                    try:
                        triage_ids = _decomp.list_triage_ids()
                    except Exception as exc:
                        logger.debug(
                            "kanban auto-decompose: list_triage_ids failed on board %s (%s)",
                            slug, exc,
                        )
                        triage_ids = []
                    for tid in triage_ids:
                        if attempted >= auto_decompose_per_tick:
                            break
                        attempted += 1
                        try:
                            outcome = _decomp.decompose_task(
                                tid, author="auto-decomposer",
                            )
                        except Exception:
                            logger.exception(
                                "kanban auto-decompose: decompose_task crashed on %s",
                                tid,
                            )
                            continue
                        if outcome.ok:
                            successes += 1
                            if outcome.fanout and outcome.child_ids:
                                logger.info(
                                    "kanban auto-decompose [%s]: %s → %d children",
                                    slug, tid, len(outcome.child_ids),
                                )
                            else:
                                logger.info(
                                    "kanban auto-decompose [%s]: %s → single task (no fanout)",
                                    slug, tid,
                                )
                        else:
                            # Common no-op reasons (no aux client configured) shouldn't
                            # spam logs every tick. Log at debug.
                            logger.debug(
                                "kanban auto-decompose [%s]: %s skipped: %s",
                                slug, tid, outcome.reason,
                            )
                finally:
                    if prev_env is None:
                        os.environ.pop("HERMES_KANBAN_BOARD", None)
                    else:
                        os.environ["HERMES_KANBAN_BOARD"] = prev_env
            return successes

        logger.info(
            "kanban dispatcher: embedded in gateway (interval=%.1fs)", interval
        )
        while self._running:
            try:
                # Reap zombie children before per-board work so a board DB
                # failure cannot block cleanup of unrelated workers.
                pids = await asyncio.to_thread(_kb.reap_worker_zombies)
                if pids:
                    logger.info(
                        "kanban dispatcher: reaped %d zombie worker(s), pids=%s",
                        len(pids),
                        pids,
                    )
            except Exception:
                logger.exception("kanban dispatcher: zombie reaper failed")

            try:
                # Re-read the auto-decompose toggle live each tick so a user
                # flipping kanban.auto_decompose=false to STOP runaway fan-out
                # takes effect on the next tick, not on gateway restart (#49638).
                _ad_enabled, _ad_per_tick = _read_auto_decompose_settings()
                if _ad_enabled:
                    await asyncio.to_thread(_auto_decompose_tick, _ad_per_tick)
                results = await asyncio.to_thread(_tick_once)
                any_spawned = False
                for slug, res in (results or []):
                    if res is not None and getattr(res, "spawned", None):
                        any_spawned = True
                        # Quiet by default — only log when something actually
                        # happened, so an idle gateway stays silent.
                        logger.info(
                            "kanban dispatcher [%s]: spawned=%d reclaimed=%d "
                            "crashed=%d timed_out=%d promoted=%d auto_blocked=%d",
                            slug,
                            len(res.spawned),
                            res.reclaimed,
                            len(res.crashed) if hasattr(res.crashed, "__len__") else 0,
                            len(res.timed_out) if hasattr(res.timed_out, "__len__") else 0,
                            res.promoted,
                            len(res.auto_blocked) if hasattr(res.auto_blocked, "__len__") else 0,
                        )
                # Health telemetry (aggregate across boards). A queue waiting
                # for a free slot at the concurrency cap is healthy, not stuck;
                # the same holds when elastic capacity is deliberately closed
                # (all pools cooling/empty or a fail-closed ledger hold).
                ready_pending = await asyncio.to_thread(_ready_nonempty)
                at_ceiling = await asyncio.to_thread(_at_spawn_ceiling)
                if ready_pending and not any_spawned:
                    if at_ceiling:
                        bad_ticks = 0
                        # A1: make the wait observable without crying stuck.
                        now_i = int(time.time())
                        if now_i - last_capacity_info_at >= 300:
                            logger.info(
                                "kanban dispatcher: ready queue waiting while "
                                "spawn capacity is closed or full (by design): %s",
                                _last_capacity_note or "capacity=0",
                            )
                            last_capacity_info_at = now_i
                    else:
                        bad_ticks += 1
                else:
                    bad_ticks = 0
                if bad_ticks >= HEALTH_WINDOW:
                    now = int(time.time())
                    if now - last_warn_at >= 300:
                        logger.warning(
                            "kanban dispatcher stuck: ready queue non-empty for "
                            "%d consecutive ticks but 0 workers spawned despite "
                            "open capacity. Check profile health (venv, PATH, "
                            "credentials) and `hermes kanban list --status "
                            "ready`. Capacity note: %s",
                            bad_ticks,
                            _last_capacity_note or "n/a",
                        )
                        last_warn_at = now
            except asyncio.CancelledError:
                logger.debug("kanban dispatcher: cancelled")
                _release_singleton_lock(self._kanban_dispatcher_lock_handle)
                self._kanban_dispatcher_lock_handle = None
                raise
            except Exception:
                logger.exception("kanban dispatcher: unexpected watcher error")

            # Sleep in 1s slices so shutdown is snappy — otherwise a stop()
            # waits up to `interval` seconds for the current sleep to finish.
            slept = 0.0
            while slept < interval and self._running:
                await asyncio.sleep(min(1.0, interval - slept))
                slept += 1.0

        _release_singleton_lock(self._kanban_dispatcher_lock_handle)
        self._kanban_dispatcher_lock_handle = None
