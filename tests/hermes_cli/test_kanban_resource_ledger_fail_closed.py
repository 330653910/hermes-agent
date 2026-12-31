"""Fail-closed regression for the B0.5 resource ledger and native dispatcher.

Every test isolates Hermes home, kanban DB and workspace under ``tmp_path`` so
production records/ledgers are never read or written. The acceptance matrix
covers fresh/missing/corrupt/unreadable/expired/empty ledgers, explicit RED and
429 cooldown pools, cooldown recovery, independent resources, shared-account
deduplication, FREE_ONLY non-rerouting and native concurrency limits.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from gateway import kanban_watchers as kw
from hermes_cli import kanban_db as kb


def _iso(offset_seconds: int = 0) -> str:
    stamp = datetime.fromtimestamp(time.time() + offset_seconds, tz=timezone.utc)
    return stamp.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "kanban").mkdir(parents=True)
    (home / "workspaces").mkdir()
    for key in (
        "HERMES_KANBAN_DB",
        "HERMES_KANBAN_BOARD",
        "HERMES_KANBAN_TASK",
        "HERMES_KANBAN_CLAIM_LOCK",
        "HERMES_KANBAN_RUN_ID",
        "AROVA_B05_MANAGED_PROFILES",
        "AROVA_B05_LEDGER_MANAGED_PROFILES",
        "AROVA_B05_LEDGER_FRESHNESS_SECONDS",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_DB", str(home / "kanban" / "kanban.db"))
    monkeypatch.setenv("HERMES_KANBAN_WORKSPACES_ROOT", str(home / "workspaces"))
    monkeypatch.setattr("hermes_cli.profiles.profile_exists", lambda name: True)
    # Capacity tests must not depend on host load average; host-pressure is
    # covered by the existing watcher tests.
    monkeypatch.setattr(kw, "_b05_host_headroom", lambda limit, **kwargs: limit)
    conn = kb.connect()
    yield conn, home, monkeypatch
    conn.close()


def _green(pool_id, profiles, concurrency=2, cooldown_until=None, **extra):
    return {
        "id": pool_id,
        "status": "green",
        "profiles": list(profiles),
        "concurrency": concurrency,
        "cooldown_until": cooldown_until,
        **extra,
    }


def _red(pool_id, profiles, **extra):
    return {
        "id": pool_id,
        "status": "red",
        "profiles": list(profiles),
        "concurrency": 0,
        "cooldown_until": None,
        **extra,
    }


def _write_ledger(home, pools, *, updated_at=None, cooldowns=None):
    path = home / "kanban" / "resource-state.json"
    ledger = {
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "updated_at": _iso() if updated_at is None else updated_at,
        "pools": pools,
    }
    if cooldowns is not None:
        ledger["profileQuotaCooldowns"] = cooldowns
    path.write_text(json.dumps(ledger, ensure_ascii=False), encoding="utf-8")
    return path, ledger


def _ready_task(conn, assignee, title=None):
    tid = kb.create_task(
        conn,
        title=title or f"ready-{assignee}",
        assignee=assignee,
        created_by="test",
    )
    conn.execute(
        "UPDATE tasks SET status='ready', claim_lock=NULL, claim_expires=NULL "
        "WHERE id=?",
        (tid,),
    )
    conn.commit()
    return tid


def _spawn_recorder(monkeypatch):
    calls = []

    def spawn(task, workspace, **kwargs):
        calls.append((task.id, task.assignee))
        return None

    return calls, spawn


def test_fresh_ledger_capacity_and_dispatch(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _green("opencode:free", ["b05-iceman-worker"], 2),
            _green("siliconflow:account-xing-4.1-preview", ["siliconflow-xing"], 4),
        ],
    )
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=10)
    assert effective == 6
    assert detail["status"] == "OK"
    assert detail["ledger_status"] == "VALID"
    assert detail["ledger_freshness"]["status"] == "FRESH"
    assert detail["pool_slots"] == 6
    assert detail["effective"] == 6

    tid = _ready_task(conn, "b05-iceman-worker")
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=effective)
    assert calls == [(tid, "b05-iceman-worker")]
    assert result.skipped_pool_blocked == []


@pytest.mark.parametrize(
    "failure_kind, expected_reason",
    [("missing", "missing"), ("corrupt_json", "corrupt_json")],
)
def test_untrusted_ledger_blocks_managed_not_independent(
    isolated, failure_kind, expected_reason
):
    conn, home, monkeypatch = isolated
    path = home / "kanban" / "resource-state.json"
    if failure_kind == "corrupt_json":
        path.write_text("{not valid json", encoding="utf-8")
    managed_id = _ready_task(conn, "b05-iceman-worker", title=f"managed-{failure_kind}")
    independent_id = _ready_task(
        conn, "independent-healthy", title=f"independent-{failure_kind}"
    )
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

    assert calls == [(independent_id, "independent-healthy")]
    blocked = {row[0]: row for row in result.skipped_pool_blocked}
    assert managed_id in blocked
    assert "resource ledger untrusted" in blocked[managed_id][2]
    assert expected_reason in blocked[managed_id][2]
    assert conn.execute(
        "SELECT status FROM tasks WHERE id=?", (managed_id,)
    ).fetchone()[0] == "ready"

    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective is None
    assert detail["status"] == "NO_LEDGER"
    assert detail["ledger_status"] == "missing_or_invalid"


def test_unreadable_ledger_blocks_managed(isolated):
    conn, home, monkeypatch = isolated
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        pytest.skip("root bypasses chmod 000")
    path, _ = _write_ledger(
        home, [_green("opencode:free", ["b05-iceman-worker"], 2)]
    )
    os.chmod(path, 0)
    try:
        managed_id = _ready_task(conn, "b05-iceman-worker")
        independent_id = _ready_task(conn, "independent-healthy")
        calls, spawn = _spawn_recorder(monkeypatch)

        result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

        assert calls == [(independent_id, "independent-healthy")]
        reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
        assert managed_id in reasons
        assert "unreadable" in reasons[managed_id]
        assert kw._b05_dispatch_capacity(conn, ceiling=2)[0] is None
    finally:
        os.chmod(path, 0o600)


def test_stale_ledger_fails_closed_without_independent_evidence(isolated):
    """Contract GOAL/PASS: STALE/UNKNOWN must fail closed.

    Supersedes the candidate's advisory-STALE policy (Foreman certification
    2026-12-17 23:58 +08, PR #2108 / Run 1760): a structurally valid but
    expired ledger cannot qualify resources by itself. Without a fresh
    independent completed-Run record for the profile, managed dispatch stops
    until the ledger is refreshed through the legal maintenance entry. The
    red light stays red and the readback says why, never a fresh wrapper
    around stale facts.
    """
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _green("opencode:free", ["b05-iceman-worker"], 2),
            _green("siliconflow:account-xing-4.1-preview", ["siliconflow-xing"], 4),
            _red("teleai:account-shared", ["teleaixing4-0-29b-a4b"]),
        ],
        updated_at=_iso(-3600),
    )
    # Create the RED-pool card first so it is examined before the green
    # cards; this pins the guard, not luck.
    red_id = _ready_task(conn, "teleaixing4-0-29b-a4b")
    opencode_id = _ready_task(conn, "b05-iceman-worker")
    siliconflow_id = _ready_task(conn, "siliconflow-xing")
    independent_id = _ready_task(conn, "independent-healthy")
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    # No completed Run evidence on the board: a stale ledger qualifies nobody.
    assert calls == [(independent_id, "independent-healthy")]
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert opencode_id in reasons
    assert "resource ledger stale unqualified" in reasons[opencode_id]
    assert siliconflow_id in reasons
    assert "resource ledger stale unqualified" in reasons[siliconflow_id]
    assert red_id in reasons
    assert "status=red" in reasons[red_id]
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective == 0
    assert detail["status"] == "OK"
    assert detail["ledger_status"] == "VALID"
    assert detail["ledger_freshness"]["status"] == "STALE"
    assert detail["ledger_freshness"]["age_seconds"] > 300
    assert detail["pool_slots"] == 0
    assert detail["dispatch_basis"]["stale_dispatch"] == "unqualified"


def test_stale_ledger_continues_on_fresh_independent_run_evidence(isolated):
    """Normal production backed by fresh independent evidence is not halted.

    A natural Run that actually completed on the profile within the evidence
    window is the independent qualification the contract's STALE rule
    admits: the resource is provably serving work right now, so dispatch
    continues while the readback still shows the ledger as STALE.
    """
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [_green("opencode:free", ["b05-iceman-worker"], 2)],
        updated_at=_iso(-3600),
    )
    opencode_id = _ready_task(conn, "b05-iceman-worker")
    # Evidence is read per profile (not per task): a completed Run row for a
    # synthetic probe task keeps the respawn guard (1h success window) out of
    # the way while still proving the resource served work.
    conn.execute(
        "INSERT INTO task_runs (task_id, profile, status, outcome, "
        "started_at, ended_at) VALUES ('evidence-probe', "
        "'b05-iceman-worker', 'done', 'completed', ?, ?)",
        (int(time.time() - 600), int(time.time() - 300)),
    )
    conn.commit()
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    assert calls == [(opencode_id, "b05-iceman-worker")]
    assert result.skipped_pool_blocked == []
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective == 2
    assert detail["status"] == "OK"
    assert detail["ledger_status"] == "VALID"
    assert detail["ledger_freshness"]["status"] == "STALE"
    assert detail["pool_slots"] == 2
    basis = detail["dispatch_basis"]
    assert basis["stale_dispatch"] == "independent_evidence"
    assert basis["source"] == "task_runs.independent_completed_run"
    matching = [
        p for p in basis["profiles"] if p["profile"] == "b05-iceman-worker"
    ]
    assert matching and matching[0]["qualified"] is True
    assert matching[0]["observed_at"] is not None


def test_stale_ledger_with_unreadable_board_fails_closed(isolated, monkeypatch):
    """A board read failure is "no independent evidence", never a green light."""
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [_green("opencode:free", ["b05-iceman-worker"], 2)],
        updated_at=_iso(-3600),
    )
    opencode_id = _ready_task(conn, "b05-iceman-worker")

    class BrokenBoard:
        def execute(self, sql, params=()):
            raise sqlite3.OperationalError("board unavailable")

    assert kb._b05_fresh_run_evidence(BrokenBoard(), "b05-iceman-worker") is None
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert opencode_id in reasons
    assert "resource ledger stale unqualified" in reasons[opencode_id]
    assert kw._b05_dispatch_capacity(conn, ceiling=2)[0] == 0


def test_run_evidence_future_timestamp_is_rejected(isolated):
    """A future Run completion cannot mint qualification (skew-aligned)."""
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [_green("opencode:free", ["b05-iceman-worker"], 2)],
        updated_at=_iso(-3600),
    )
    opencode_id = _ready_task(conn, "b05-iceman-worker")
    conn.execute(
        "INSERT INTO task_runs (task_id, profile, status, outcome, "
        "started_at, ended_at) VALUES ('evidence-probe-future', "
        "'b05-iceman-worker', 'done', 'completed', ?, ?)",
        (int(time.time() + 1800), int(time.time() + 3600)),
    )
    conn.commit()
    assert kb._b05_fresh_run_evidence(conn, "b05-iceman-worker") is None
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert opencode_id in reasons
    assert "resource ledger stale unqualified" in reasons[opencode_id]


def test_run_evidence_env_override_capped(isolated, monkeypatch):
    """The evidence window override is capped: it cannot go back in time."""
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [_green("opencode:free", ["b05-iceman-worker"], 2)],
        updated_at=_iso(-3600),
    )
    monkeypatch.setenv("AROVA_B05_RUN_EVIDENCE_SECONDS", "999999999")
    assert kb._b05_run_evidence_seconds() <= 604800.0


def test_stale_ledger_with_expired_run_evidence_fails_closed(isolated):
    """Run evidence older than the window is no qualification either."""
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [_green("opencode:free", ["b05-iceman-worker"], 2)],
        updated_at=_iso(-3600),
    )
    opencode_id = _ready_task(conn, "b05-iceman-worker")
    conn.execute(
        "INSERT INTO task_runs (task_id, profile, status, outcome, "
        "started_at, ended_at) VALUES ('evidence-probe-old', "
        "'b05-iceman-worker', 'done', 'completed', ?, ?)",
        (int(time.time() - 90000), int(time.time() - 86401)),
    )
    conn.commit()
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert opencode_id in reasons
    assert "resource ledger stale unqualified" in reasons[opencode_id]
    assert kw._b05_dispatch_capacity(conn, ceiling=2)[0] == 0


def test_empty_pools_fails_closed_for_managed_only(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(home, [])
    managed_id = _ready_task(conn, "b05-iceman-worker")
    independent_id = _ready_task(conn, "independent-healthy")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

    assert calls == [(independent_id, "independent-healthy")]
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert managed_id in reasons
    assert "empty_pools" in reasons[managed_id]
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective is None
    assert detail["ledger_status"] == "empty_pools"


def test_red_pool_excludes_only_its_profiles(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _red("teleai:account-shared", ["teleaixing4-0-29b-a4b"]),
            _green("opencode:free", ["b05-iceman-worker"], 2),
        ],
    )
    red_id = _ready_task(conn, "teleaixing4-0-29b-a4b")
    green_id = _ready_task(conn, "b05-iceman-worker")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=4)

    assert calls == [(green_id, "b05-iceman-worker")]
    reasons = {row[0]: row for row in result.skipped_pool_blocked}
    assert red_id in reasons
    assert "status=red" in reasons[red_id][2]
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=10)
    assert effective == 2
    assert detail["pool_slots"] == 2


def test_pool_cooldown_excludes_and_expiry_rejoins(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _green(
                "cool-pool",
                ["cooldown-worker"],
                2,
                cooldown_until=time.time() + 60,
            )
        ],
    )
    tid = _ready_task(conn, "cooldown-worker")
    calls, spawn = _spawn_recorder(monkeypatch)

    first = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    assert calls == []
    assert any(row[0] == tid for row in first.skipped_pool_blocked)
    assert "cooldown_active" in next(
        row[2] for row in first.skipped_pool_blocked if row[0] == tid
    )
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective == 0
    assert detail["status"] == "OK"

    # Same ledger, cooldown window expired: eligibility is re-evaluated.
    _write_ledger(
        home,
        [
            _green(
                "cool-pool",
                ["cooldown-worker"],
                2,
                cooldown_until=time.time() - 5,
            )
        ],
    )
    calls, spawn = _spawn_recorder(monkeypatch)
    second = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    assert calls == [(tid, "cooldown-worker")]
    assert second.skipped_pool_blocked == []
    assert kw._b05_dispatch_capacity(conn, ceiling=2)[0] == 2


def test_429_cooldown_write_and_dispatcher_read_share_ledger(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(home, [_green("green-pool", ["cooldown-worker"], 2)])
    tid = _ready_task(conn, "cooldown-worker")

    assert kb.record_provider_quota_wall(
        "cooldown-worker", "HTTP 429 Too Many Requests", cooldown_seconds=60
    )
    ledger = json.loads((home / "kanban" / "resource-state.json").read_text())
    assert "cooldown-worker" in ledger["profileQuotaCooldowns"]
    assert ledger["pools"][0]["id"] == "green-pool"

    calls, spawn = _spawn_recorder(monkeypatch)
    first = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    assert calls == []
    assert any(
        row[0] == tid and "profile quota cooldown" in row[2]
        for row in first.skipped_pool_blocked
    )

    # Expire the same ledger cooldown; dispatcher reads the same source and
    # re-admits the profile without a second ledger or cooldown store.
    ledger["profileQuotaCooldowns"]["cooldown-worker"]["until"] = time.time() - 1
    ledger["updated_at"] = _iso()
    (home / "kanban" / "resource-state.json").write_text(
        json.dumps(ledger), encoding="utf-8"
    )
    calls, spawn = _spawn_recorder(monkeypatch)
    second = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    assert calls == [(tid, "cooldown-worker")]
    assert second.skipped_pool_blocked == []


def test_shared_account_and_duplicate_pool_records_not_double_counted(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _green(
                "shared-a",
                ["shared-a"],
                4,
                account="acct-shared",
            ),
            _green(
                "shared-b",
                ["shared-b"],
                4,
                account="acct-shared",
            ),
        ],
    )
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=10)
    assert detail["pool_slots"] == 4
    assert effective == 4

    # Duplicate records for the same pool id are also counted once.
    _write_ledger(
        home,
        [
            _green("opencode:free", ["b05-iceman-worker"], 4),
            _green("opencode:free", ["b05-iceman-worker"], 4),
        ],
    )
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=10)
    assert detail["pool_slots"] == 4
    assert effective == 4

    # resource_id != quotaPoolId: two DIFFERENT model resources on ONE account
    # quota collapse to the group minimum; the resource id is not an identity.
    _write_ledger(
        home,
        [
            _green(
                "pool-1", ["shared-a"], 4,
                quotaPoolId="quota-shared", resource_id="resource-x",
            ),
            _green(
                "pool-2", ["shared-b"], 2,
                quotaPoolId="quota-shared", resource_id="resource-y",
            ),
        ],
    )
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=10)
    assert detail["pool_slots"] == 2
    assert effective == 2


def test_shared_account_conflicting_status_fails_closed(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _green("shared-a", ["shared-a"], 4, account="acct-shared"),
            _red("shared-b", ["shared-b"], account="acct-shared"),
        ],
    )
    task_a = _ready_task(conn, "shared-a")
    task_b = _ready_task(conn, "shared-b")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=4)

    assert calls == []
    skipped = {row[0] for row in result.skipped_pool_blocked}
    assert {task_a, task_b} <= skipped
    assert kw._b05_dispatch_capacity(conn, ceiling=4)[0] == 0

    # Identity conflict: one resource_id claimed by TWO quotaPoolIds. The
    # affected profiles fail closed; an unrelated green profile is untouched.
    conn.execute(
        "UPDATE tasks SET status='done' WHERE id IN (?, ?)", (task_a, task_b)
    )
    conn.commit()
    _write_ledger(
        home,
        [
            _green(
                "pool-a", ["conflict-a"], 2,
                quotaPoolId="quota-1", resource_id="resource-shared",
            ),
            _green(
                "pool-b", ["conflict-b"], 2,
                quotaPoolId="quota-2", resource_id="resource-shared",
            ),
            _green(
                "pool-c", ["independent-healthy"], 2,
                quotaPoolId="quota-3", resource_id="resource-other",
            ),
        ],
    )
    task_c = _ready_task(conn, "conflict-a", title="conflict-a")
    task_d = _ready_task(conn, "conflict-b", title="conflict-b")
    task_e = _ready_task(conn, "independent-healthy", title="independent-conflict")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=4)

    assert calls == [(task_e, "independent-healthy")]
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert {task_c, task_d} <= set(reasons)
    assert "identity conflict" in reasons[task_c]
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=4)
    assert effective is None
    assert detail["ledger_status"] == "identity_conflict"


def test_gateway_never_bypasses_unverified_or_zero_ledger_via_old_max_spawn(isolated):
    conn, home, monkeypatch = isolated
    tid = _ready_task(conn, "b05-iceman-worker")

    _write_ledger(home, [_red("opencode:free", ["b05-iceman-worker"])])
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective == 0
    cap, mode = kw._b05_dispatch_cap(effective, max_spawn=2, ceiling=2)
    assert cap == 2 and mode == "FAIL_CLOSED_ZERO_LEDGER_SLOTS"
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=cap)
    assert calls == []
    assert any(row[0] == tid for row in result.skipped_pool_blocked)

    (home / "kanban" / "resource-state.json").write_text("{broken", encoding="utf-8")
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective is None
    assert detail["status"] == "NO_LEDGER"
    cap, mode = kw._b05_dispatch_cap(effective, max_spawn=2, ceiling=2)
    assert cap == 2 and mode == "FAIL_CLOSED_LEDGER_UNVERIFIED"
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=cap)
    assert calls == []
    assert any(row[0] == tid for row in result.skipped_pool_blocked)


def test_free_only_profile_not_rerouted_or_model_inferred(isolated):
    conn, home, monkeypatch = isolated
    ledger = {
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "updated_at": _iso(),
        "pools": [
            _red("opencode:free", ["b05-iceman-worker"]),
            {
                **_green("siliconflow:account-xing-4.1-preview", ["siliconflow-xing"], 4),
                "status": "red",
                "concurrency": 0,
            },
        ],
    }
    (home / "kanban" / "resource-state.json").write_text(
        json.dumps(ledger), encoding="utf-8"
    )
    tid = _ready_task(conn, "b05-iceman-worker")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(
        conn,
        spawn_fn=spawn,
        max_spawn=2,
        default_assignee=["b05-iceman-worker", "siliconflow-xing"],
    )

    assert calls == []
    assert result.spilled == []
    row = conn.execute("SELECT assignee, status FROM tasks WHERE id=?", (tid,)).fetchone()
    assert row["assignee"] == "b05-iceman-worker"
    assert row["status"] == "ready"
    assert any(row[0] == tid for row in result.skipped_pool_blocked)
    channel = kw._b05_opencode_free_channel(ledger)
    assert channel is not None
    assert "model" not in channel and "actualModel" not in channel
    assert channel["effective"] == 0


def test_missing_timestamp_and_managed_profile_env_extension_fail_closed(isolated):
    conn, home, monkeypatch = isolated
    path = home / "kanban" / "resource-state.json"
    path.write_text(
        json.dumps(
            {
                "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
                "pools": [_green("env-pool", ["synthetic-managed"], 2)],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("AROVA_B05_MANAGED_PROFILES", "synthetic-managed")
    managed_id = _ready_task(conn, "synthetic-managed")
    independent_id = _ready_task(conn, "independent-healthy")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

    assert calls == [(independent_id, "independent-healthy")]
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert managed_id in reasons
    assert "invalid_or_missing_updated_at" in reasons[managed_id]
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective is None
    assert detail["ledger_status"] == "invalid_or_missing_updated_at"


def test_native_concurrency_respects_effective_cap_and_release_continuation(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(home, [_green("opencode:free", ["b05-iceman-worker"], 1)])
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    cap, mode = kw._b05_dispatch_cap(effective, max_spawn=2, ceiling=2)
    assert effective == 1
    assert cap == 1 and mode == "LEDGER_CAPACITY"

    first_id = _ready_task(conn, "b05-iceman-worker", title="cap-1")
    second_id = _ready_task(conn, "b05-iceman-worker", title="cap-2")
    calls, spawn = _spawn_recorder(monkeypatch)
    first = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=cap)
    assert len(calls) == 1
    spawned_id = calls[0][0]
    waiting_id = second_id if spawned_id == first_id else first_id
    assert conn.execute(
        "SELECT status FROM tasks WHERE id=?", (waiting_id,)
    ).fetchone()[0] == "ready"

    calls2, spawn2 = _spawn_recorder(monkeypatch)
    kb.dispatch_once(conn, spawn_fn=spawn2, max_spawn=cap)
    assert calls2 == []

    kb.complete_task(conn, spawned_id, result="released")
    calls3, spawn3 = _spawn_recorder(monkeypatch)
    kb.dispatch_once(conn, spawn_fn=spawn3, max_spawn=cap)
    assert calls3 == [(waiting_id, "b05-iceman-worker")]


# --- F1: half-invalid ledger / ungranted managed profile -------------------


def test_half_invalid_pool_entry_blocks_managed_not_independent(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _green("opencode:free", ["b05-iceman-worker"], 2),
            {
                "id": "broken-pool",
                "status": "green",
                "concurrency": "not-a-number",
                "profiles": ["broken-profile"],
            },
        ],
    )
    managed_id = _ready_task(conn, "b05-iceman-worker")
    independent_id = _ready_task(conn, "independent-healthy")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

    assert calls == [(independent_id, "independent-healthy")]
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert managed_id in reasons
    assert "invalid_pool_concurrency" in reasons[managed_id]
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective is None
    assert detail["ledger_status"] == "invalid_pool_concurrency"


def test_managed_profile_not_granted_by_any_green_pool_is_blocked(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(home, [_green("other-pool", ["other-profile"], 2)])
    managed_id = _ready_task(conn, "b05-iceman-worker")
    independent_id = _ready_task(conn, "independent-healthy")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

    assert calls == [(independent_id, "independent-healthy")]
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert managed_id in reasons
    assert "not granted by any valid green resource pool" in reasons[managed_id]


# --- F2: explicit assignment keeps its resource contract -------------------


def test_explicit_assignee_outside_default_pool_is_not_reassigned(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _red("solo-pool", ["solo-worker"]),
            _green("default-a", ["pool-a"], 2),
            _green("default-b", ["pool-b"], 2),
        ],
    )
    tid = _ready_task(conn, "solo-worker")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(
        conn,
        spawn_fn=spawn,
        max_spawn=2,
        default_assignee=["pool-a", "pool-b"],
    )

    assert calls == []
    assert result.spilled == []
    row = conn.execute(
        "SELECT assignee, status FROM tasks WHERE id=?", (tid,)
    ).fetchone()
    assert row["assignee"] == "solo-worker"
    assert row["status"] == "ready"
    assert any(row_[0] == tid for row_ in result.skipped_pool_blocked)


# --- F3/F4: resource vs quota identity, no synthetic index identity -------


def test_quota_and_account_aliases_normalize_and_quota_wins(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _green("p1", ["a"], 4, quotaPoolId="q-shared"),
            _green("p2", ["b"], 2, quota_pool_id="q-shared"),
        ],
    )
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=10)
    assert detail["pool_slots"] == 2
    assert effective == 2

    _write_ledger(
        home,
        [
            _green("p1", ["a"], 3, account="acct"),
            _green("p2", ["b"], 5, account_id="acct"),
        ],
    )
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=10)
    assert detail["pool_slots"] == 3
    assert effective == 3

    # Explicit quota identity wins over account identity when both exist.
    _write_ledger(
        home,
        [
            _green("p1", ["a"], 4, quotaPoolId="q1", account="acct-1"),
            _green("p2", ["b"], 2, quotaPoolId="q1", account="acct-2"),
        ],
    )
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=10)
    assert detail["pool_slots"] == 2
    assert effective == 2

    # resource_id is never a quota identity: id is used, and no id means no
    # identity at all (never index:N).
    assert kb._b05_pool_identity(
        {"id": "pool-1", "resource_id": "resource-1"}, 0
    ) == "id:pool-1"
    assert kb._b05_pool_identity({"resource_id": "resource-1"}, 7) is None


def test_pool_without_stable_identity_is_rejected_never_index_synthesized(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            {
                "status": "green",
                "cooldown_until": None,
                "concurrency": 3,
                "profiles": ["b05-iceman-worker"],
            }
        ],
    )
    managed_id = _ready_task(conn, "b05-iceman-worker")
    independent_id = _ready_task(conn, "independent-healthy")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

    assert calls == [(independent_id, "independent-healthy")]
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert managed_id in reasons
    assert "pool_identity_missing" in reasons[managed_id]
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective is None
    assert detail["ledger_status"] == "pool_identity_missing"


# --- F5: per-pool concurrency, fully cooling pool contributes zero --------


def test_per_pool_concurrency_is_enforced_independently(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [
            _green("pool-a", ["worker-a"], 2),
            _green("pool-b", ["worker-b"], 4),
        ],
    )
    limits = kb._b05_pool_dispatch_limits(conn)
    assert limits["worker-a"]["cap"] == 2
    assert limits["worker-b"]["cap"] == 4
    for i in range(6):
        _ready_task(conn, "worker-b", title=f"pool-b-{i}")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=6)

    assert len(calls) == 4
    assert all(assignee == "worker-b" for _tid, assignee in calls)
    assert len(result.skipped_pool_blocked) == 2
    assert all(
        "pool pool-b concurrency cap 4 reached" in row[2]
        for row in result.skipped_pool_blocked
    )


def test_fully_cooling_pool_contributes_no_capacity_and_blocks(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [_green("cool-pool", ["cool-worker"], 2)],
        cooldowns={
            "cool-worker": {"until": time.time() + 600, "reason": "429 wall"}
        },
    )
    tid = _ready_task(conn, "cool-worker")
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert detail["pool_slots"] == 0
    assert effective == 0
    calls, spawn = _spawn_recorder(monkeypatch)
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)
    assert calls == []
    assert any(row[0] == tid for row in result.skipped_pool_blocked)


# --- F6: malformed profile quota cooldowns fail closed --------------------


@pytest.mark.parametrize(
    "cooldowns",
    [
        ["not-a-dict"],
        {"b05-iceman-worker": {"reason": "missing until"}},
        {"b05-iceman-worker": {"until": "later"}},
        {"b05-iceman-worker": {"until": True}},
        {"b05-iceman-worker": {"until": float("nan")}},
    ],
)
def test_malformed_profile_quota_cooldowns_fail_closed(isolated, cooldowns):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [_green("opencode:free", ["b05-iceman-worker"], 2)],
        cooldowns=cooldowns,
    )
    managed_id = _ready_task(conn, "b05-iceman-worker")
    independent_id = _ready_task(conn, "independent-healthy")
    calls, spawn = _spawn_recorder(monkeypatch)

    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

    assert calls == [(independent_id, "independent-healthy")]
    reasons = {row[0]: row[2] for row in result.skipped_pool_blocked}
    assert managed_id in reasons
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective is None
    assert str(detail["ledger_status"]).startswith(
        "invalid_profile_quota_cooldown"
    )


def test_expired_profile_quota_cooldown_recovers(isolated):
    conn, home, monkeypatch = isolated
    _write_ledger(
        home,
        [_green("opencode:free", ["b05-iceman-worker"], 2)],
        cooldowns={
            "b05-iceman-worker": {
                "until": time.time() - 1,
                "reason": "expired 429 wall",
            }
        },
    )
    tid = _ready_task(conn, "b05-iceman-worker")
    calls, spawn = _spawn_recorder(monkeypatch)

    kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=2)

    assert calls == [(tid, "b05-iceman-worker")]
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=2)
    assert effective == 2
    assert detail["ledger_status"] == "VALID"
