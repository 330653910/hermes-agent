"""Reconciled B0.5 elastic live overlay tests (contract §3 preserved)."""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, timezone

import pytest

from gateway import kanban_watchers as kw
from hermes_cli import kanban_db as kb


def _iso(offset_seconds: int = 0) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def _healthy_pressure():
    now = time.time()
    return {
        "ts": now,
        "sources": {"free": now, "df": now},
        "disk": {
            "status": "OK",
            "available_percent": 100.0,
            "used_percent": 0.0,
            "available_ratio": 1.0,
        },
        "memory": {
            "status": "OK",
            "available_percent": 50.0,
            "used_percent": 50.0,
            "free_percent": 50.0,
            "swap_used_percent": 0.0,
        },
    }


def _pool(pool_id, profiles, concurrency, *, status="green", cooldown_until=None, **extra):
    return {
        "id": pool_id,
        "provider": "opencode-acp",
        "status": status,
        "profiles": list(profiles),
        "concurrency": concurrency,
        "cooldown_until": cooldown_until,
        "skus": ["opencode/subq-savant-1.4-free"],
        "entitlement": "FREE_QUOTA_NO_INCREMENTAL_CASH",
        **extra,
    }


def _write_ledger(home, pools, *, updated_at=None, **extra):
    path = home / "kanban" / "resource-state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    ledger = {
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "updated_at": _iso() if updated_at is None else updated_at,
        "pools": pools,
        **extra,
    }
    path.write_text(json.dumps(ledger, ensure_ascii=False), encoding="utf-8")
    return path


def _make_ready(
    conn, assignee, title, *, workspace_kind="scratch", workspace_path=None,
    model_override=None,
):
    tid = kb.create_task(
        conn,
        title=title,
        assignee=assignee,
        created_by="reconciled-elastic-test",
        workspace_kind=workspace_kind,
        workspace_path=workspace_path,
        model_override=model_override,
    )
    conn.execute(
        "UPDATE tasks SET status='ready', claim_lock=NULL, claim_expires=NULL WHERE id=?",
        (tid,),
    )
    conn.commit()
    return tid


def _recorder():
    calls = []

    def spawn(task, workspace, **kwargs):
        calls.append({"task_id": task.id, "assignee": task.assignee, "workspace": workspace})
        return 72000 + len(calls)

    return calls, spawn


@pytest.fixture
def env(tmp_path, monkeypatch):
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
        "AROVA_B05_HOST_PRESSURE",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_DB", str(home / "kanban" / "kanban.db"))
    monkeypatch.setenv("HERMES_KANBAN_WORKSPACES_ROOT", str(home / "workspaces"))
    monkeypatch.setattr("hermes_cli.profiles.profile_exists", lambda name: True)
    monkeypatch.setattr(os, "getloadavg", lambda: (0.01, 0.01, 0.01), raising=False)
    conn = kb.connect()
    yield conn, home, monkeypatch
    conn.close()


def test_elastic_two_same_profile_tasks_overlap(env):
    conn, home, _ = env
    _write_ledger(home, [_pool("opencode:free", ["b05-iceman-worker"], 2)])
    sku = "opencode/subq-savant-1.4-free"
    t1 = _make_ready(conn, "b05-iceman-worker", "same-1", model_override=sku)
    t2 = _make_ready(conn, "b05-iceman-worker", "same-2", model_override=sku)
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective == 2
    assert detail["capacity_policy"] == "ELASTIC_DYNAMIC"
    assert detail["ceiling"] is None
    assert detail["pool_slots"] == 2
    assert detail["queue_depth"] == 2
    assert detail["running_count"] == 0
    assert detail["demand_slots"] == 2
    calls, spawn = _recorder()
    result = kb.dispatch_once(
        conn, spawn_fn=spawn, max_spawn=effective, max_in_progress_per_profile=None
    )
    assert len(calls) == 2 and {c["task_id"] for c in calls} == {t1, t2}
    assert {c["assignee"] for c in calls} == {"b05-iceman-worker"}
    assert len(result.spawned) == 2
    rows = conn.execute(
        "SELECT id, status, model_override, worker_pid, current_run_id FROM tasks "
        "WHERE id IN (?, ?)", (t1, t2),
    ).fetchall()
    assert {r["status"] for r in rows} == {"running"}
    assert {r["model_override"] for r in rows} == {sku}
    assert len({r["worker_pid"] for r in rows}) == 2
    assert len({r["current_run_id"] for r in rows}) == 2


def test_elastic_third_task_waits_and_auto_continues_after_release(env):
    conn, home, _ = env
    _write_ledger(home, [_pool("opencode:free", ["b05-iceman-worker"], 2)])
    tids = [_make_ready(conn, "b05-iceman-worker", f"q-{i}") for i in range(3)]
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective == 2 and detail["pool_slots"] == 2
    calls1, spawn1 = _recorder()
    r1 = kb.dispatch_once(conn, spawn_fn=spawn1, max_spawn=effective)
    assert len(calls1) == 2 and len(r1.spawned) == 2
    running_ids = {c["task_id"] for c in calls1}
    waiting = set(tids) - running_ids
    assert len(waiting) == 1
    waiting_id = next(iter(waiting))
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (waiting_id,)).fetchone()[0] == "ready"

    # Persistent wait: next tick at dynamic boundary spawns nothing.
    effective2, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective2 == 2
    calls2, spawn2 = _recorder()
    kb.dispatch_once(conn, spawn_fn=spawn2, max_spawn=effective2)
    assert calls2 == []
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (waiting_id,)).fetchone()[0] == "ready"

    # Release one slot by completing one running task: next tick continues waiting task.
    released = sorted(running_ids)[0]
    kb.complete_task(conn, released, result="released-in-test")
    effective3, detail3 = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective3 == 2
    calls3, spawn3 = _recorder()
    r3 = kb.dispatch_once(conn, spawn_fn=spawn3, max_spawn=effective3)
    assert [c["task_id"] for c in calls3] == [waiting_id]
    assert len(r3.spawned) == 1
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (waiting_id,)).fetchone()[0] == "running"


def test_elastic_stale_without_independent_evidence_fails_closed(env):
    conn, home, _ = env
    _write_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 2)],
        updated_at=_iso(-100000),
    )
    _make_ready(conn, "b05-iceman-worker", "stale-unqualified")
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective == 0
    assert detail["status"] == "STALE_HOLD"
    assert detail["dispatch_hold"] is True
    assert detail["ledger_freshness"]["status"] == "STALE"
    assert detail["dispatch_basis"]["stale_dispatch"] == "unqualified"
    calls, spawn = _recorder()
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=0)
    assert calls == [] and result.spawned == []


def test_elastic_stale_with_fresh_independent_run_evidence_qualifies(env):
    conn, home, _ = env
    _write_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 2)],
        updated_at=_iso(-100000),
    )
    _make_ready(conn, "b05-iceman-worker", "stale-qualified-1")
    _make_ready(conn, "b05-iceman-worker", "stale-qualified-2")
    now = int(time.time())
    conn.execute(
        "INSERT INTO task_runs (task_id, profile, status, outcome, started_at, ended_at) "
        "VALUES (?, ?, 'done', 'completed', ?, ?)",
        ("t_evidence_x", "b05-iceman-worker", now - 10, now),
    )
    conn.commit()
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective == 2
    assert detail["ledger_freshness"]["status"] == "STALE"
    assert detail["dispatch_basis"]["stale_dispatch"] == "independent_evidence"
    assert any(
        row["profile"] == "b05-iceman-worker" and row["qualified"] is True
        for row in detail["dispatch_basis"]["profiles"]
    )
    calls, spawn = _recorder()
    kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=effective)
    assert len(calls) == 2


def test_elastic_unknown_or_corrupt_ledger_fails_closed(env):
    conn, home, _ = env
    _make_ready(conn, "b05-iceman-worker", "unknown")
    ledger_path = home / "kanban" / "resource-state.json"
    # missing updated_at -> invalid_or_missing_updated_at
    ledger_path.write_text(json.dumps({
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "pools": [_pool("opencode:free", ["b05-iceman-worker"], 2)],
    }), encoding="utf-8")
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=None, board="default")
    assert effective == 0 and detail["dispatch_hold"] is True
    assert detail["ledger_status"] == "invalid_or_missing_updated_at"
    # future timestamp -> fail closed
    _write_ledger(home, [_pool("opencode:free", ["b05-iceman-worker"], 2)], updated_at=_iso(3600))
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=None, board="default")
    assert effective == 0 and detail["dispatch_hold"] is True
    assert detail["ledger_status"] == "future_updated_at"
    # corrupt JSON -> fail closed
    ledger_path.write_text("{not-json", encoding="utf-8")
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=None, board="default")
    assert effective == 0 and detail["dispatch_hold"] is True
    # missing ledger -> fail closed
    ledger_path.unlink()
    effective, detail = kw._b05_dispatch_capacity(conn, ceiling=None, board="default")
    assert effective == 0 and detail["dispatch_hold"] is True
    assert detail["status"] == "NO_LEDGER"


def test_elastic_paid_or_overage_pool_excluded_no_paid_fallback(env):
    conn, home, _ = env
    _write_ledger(home, [
        _pool("opencode:free", ["b05-iceman-worker"], 2),
        _pool("paid:pool", ["paid-worker"], 4, paid_fallback=True),
        _pool("overage:pool", ["overage-worker"], 4, billing_policy="PAID_OVERAGE"),
    ])
    free_task = _make_ready(conn, "b05-iceman-worker", "free-task")
    paid_task = _make_ready(conn, "paid-worker", "paid-task")
    overage_task = _make_ready(conn, "overage-worker", "overage-task")
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["pool_slots"] == 2
    assert effective == 2
    calls, spawn = _recorder()
    kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=effective)
    assert [c["task_id"] for c in calls] == [free_task]
    status = {r["id"]: r["status"] for r in conn.execute(
        "SELECT id, status FROM tasks WHERE id IN (?, ?, ?)",
        (free_task, paid_task, overage_task),
    )}
    assert status[free_task] == "running"
    assert status[paid_task] == "ready"
    assert status[overage_task] == "ready"


def test_elastic_isolation_capacity_caps_dynamic_capacity(env):
    conn, home, _ = env
    _write_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 6)],
        isolationCapacity=2,
    )
    for i in range(4):
        _make_ready(conn, "b05-iceman-worker", f"iso-{i}")
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["pool_slots"] == 6
    assert detail["isolation_capacity"] == 2
    assert effective == 2


def test_elastic_legacy_caps_not_enforced(env):
    conn, home, _ = env
    _write_ledger(home, [_pool("opencode:free", ["b05-iceman-worker"], 6)])
    for i in range(5):
        _make_ready(conn, "b05-iceman-worker", f"legacy-{i}")
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=2, board="default", pressure=_healthy_pressure(), elastic=True
    )
    assert effective == 5
    assert detail["ceiling"] is None
    assert detail["capacity_policy"] == "ELASTIC_DYNAMIC"


def test_elastic_distinct_write_domains_and_duplicate_writer_blocked(env, tmp_path):
    conn, home, _ = env
    _write_ledger(home, [_pool("opencode:free", ["b05-iceman-worker"], 4)])
    shared = tmp_path / "shared-dir"
    shared.mkdir()
    other = tmp_path / "other-dir"
    other.mkdir()
    t1 = _make_ready(conn, "b05-iceman-worker", "shared-1",
                     workspace_kind="dir", workspace_path=str(shared))
    t2 = _make_ready(conn, "b05-iceman-worker", "shared-2",
                     workspace_kind="dir", workspace_path=str(shared))
    t3 = _make_ready(conn, "b05-iceman-worker", "unique-3",
                     workspace_kind="dir", workspace_path=str(other))
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["write_domain_capacity"] == 2
    assert effective == 2
    calls, spawn = _recorder()
    result = kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=effective)
    assert len(calls) == 2
    assert t3 in {c["task_id"] for c in calls}
    assert len(result.skipped_write_domain_conflict) == 1
    assert {t1, t2} - {c["task_id"] for c in calls} == {result.skipped_write_domain_conflict[0][0]}


def test_elastic_pressure_thresholds_only_shrink_and_recover(env, monkeypatch):
    conn, home, _ = env
    _write_ledger(home, [_pool("opencode:free", ["b05-iceman-worker"], 6)])
    for i in range(4):
        _make_ready(conn, "b05-iceman-worker", f"pressure-{i}")
    base, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert base == 4 and "dispatch_hold" not in detail
    # Unconfigured memory still scales down conservatively under REAL
    # pressure (built-in MIN reduction) and recovers on a later tick when
    # observations improve; UNKNOWN values never manufacture a reduction.
    low, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default",
        pressure={**_healthy_pressure(), "memory": {"status": "OK", "available_percent": 0.3, "used_percent": 99.7}},
    )
    assert low == 1
    # UNKNOWN memory never manufactures a reduction.
    unknown, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default",
        pressure={**_healthy_pressure(), "memory": {"status": "UNKNOWN", "available_percent": None}},
    )
    assert unknown == 4
    # Explicit Owner-approved threshold shrinks (MIN-only) and recovers next read.
    monkeypatch.setenv(
        "AROVA_B05_HOST_PRESSURE",
        json.dumps({"disk_available_percent_mid": 20.0, "swap_used_percent_high": 80.0}),
    )
    pressured = {
        **_healthy_pressure(),
        "disk": {"status": "OK", "available_percent": 10.0, "used_percent": 90.0},
        "memory": {"status": "OK", "available_percent": 1.0, "used_percent": 99.0, "swap_used_percent": 90.0},
    }
    shrunk, detail_shrunk = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=pressured
    )
    assert shrunk == 1
    assert detail_shrunk.get("dispatch_hold") is not True
    recovered, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert recovered == 4
