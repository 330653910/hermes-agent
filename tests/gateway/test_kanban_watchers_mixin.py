"""Tests for the extracted GatewayKanbanWatchersMixin (god-file Phase 3).

The kanban watcher loops were lifted out of gateway/run.py into a mixin that
GatewayRunner inherits. These tests confirm the mixin exposes the methods and
that GatewayRunner picks them up via the MRO (behavior-neutral relocation).
"""

from __future__ import annotations

import inspect

from gateway.kanban_watchers import GatewayKanbanWatchersMixin

KANBAN_METHODS = [
    "_kanban_notifier_watcher",
    "_kanban_dispatcher_watcher",
    "_kanban_advance",
    "_kanban_unsub",
    "_kanban_rewind",
    "_deliver_kanban_artifacts",
]


def test_mixin_defines_kanban_methods():
    for m in KANBAN_METHODS:
        assert hasattr(GatewayKanbanWatchersMixin, m), f"mixin missing {m}"


def test_gateway_runner_inherits_mixin():
    # Import here so a heavy gateway import only happens if the first test passed.
    from gateway.run import GatewayRunner

    assert issubclass(GatewayRunner, GatewayKanbanWatchersMixin)
    # Each kanban method resolves to the mixin's implementation via the MRO.
    for m in KANBAN_METHODS:
        owner = next(c for c in GatewayRunner.__mro__ if m in c.__dict__)
        assert owner is GatewayKanbanWatchersMixin, (
            f"{m} resolved to {owner.__name__}, expected the mixin"
        )


def test_watcher_loops_are_coroutines():
    # The two long-running watchers are async loops.
    assert inspect.iscoroutinefunction(GatewayKanbanWatchersMixin._kanban_notifier_watcher)
    assert inspect.iscoroutinefunction(GatewayKanbanWatchersMixin._kanban_dispatcher_watcher)


def test_singleton_dispatcher_lock_is_exclusive(tmp_path):
    """Only one holder of the dispatcher lock at a time — the backstop that
    stops concurrent dispatchers double reclaiming and corrupting shared
    kanban SQLite index pages under wal_autocheckpoint=0."""
    import os

    from gateway.kanban_watchers import _acquire_singleton_lock, _release_singleton_lock

    lock = tmp_path / "kanban" / ".dispatcher.lock"

    h1, st1 = _acquire_singleton_lock(lock)
    assert st1 == "held" and h1 is not None

    # A second acquire while the first is held must be refused, not granted.
    h2, st2 = _acquire_singleton_lock(lock)
    assert st2 == "contended" and h2 is None

    # Releasing the first lets a fresh acquire succeed (lock is reusable).
    _release_singleton_lock(h1)
    h3, st3 = _acquire_singleton_lock(lock)
    assert st3 == "held" and h3 is not None
    _release_singleton_lock(h3)


# ---------------------------------------------------------------------------
# B0.5 native host pressure capacity guard (candidate delta tests)
# ---------------------------------------------------------------------------
import os

import pytest

from gateway import kanban_watchers as kw


class _OkResult:
    def __init__(self, stdout: str, rc: int = 0):
        self.stdout = stdout
        self.returncode = rc


def _ok(stdout: str, rc: int = 0) -> _OkResult:
    return _OkResult(stdout, rc)


def _install_probes(monkeypatch, scripts):
    """Patch kanban_watchers.subprocess.run with scripted host-command results.

    ``scripts`` maps (argv0, argv1) tuples to (stdout, rc). Unmapped commands
    fall back to the real subprocess so unprobed paths behave like a live host.
    """

    real_run = kw.subprocess.run

    def fake_run(cmd, **kwargs):
        key = tuple(str(c) for c in cmd[:2])
        if key in scripts:
            result = scripts[key]
            if isinstance(result, _OkResult):
                out, rc = result.stdout, result.returncode
            else:
                out, rc = result
            return _ok(out, rc)
        return real_run(cmd, **kwargs)

    monkeypatch.setattr(kw.subprocess, "run", fake_run)


def _free_stdout(available_mb, total_mb, swap_used_mb=0, swap_total_mb=8192):
    used = total_mb - available_mb
    return (
        "               total        used        free      shared  buff/cache   available\n"
        f"Mem:  {total_mb:>10} {used:>10} {800:>8} {2000:>8} {1200:>8} {available_mb:>10}\n"
        f"Swap: {swap_total_mb:>10} {swap_used_mb:>10} {swap_total_mb - swap_used_mb:>10}\n"
    )


def _df_root_stdout(available_blocks, total_blocks):
    used = total_blocks - available_blocks
    return (
        "Filesystem     1024-blocks  Used Available Capacity Mounted on\n"
        f"/dev/disk3s1s1 {total_blocks:>11} {used:>10} {available_blocks:>10}    66%   /\n"
    )


class _FakeConn:
    """Minimal sqlite stub: queue depth reads as 1 unclaimed ready task."""

    def execute(self, *a, **k):
        class _Row:
            def __getitem__(self, i):
                return 1

        class _Cursor:
            def fetchone(self):
                return _Row()

        return _Cursor()

    def close(self):
        pass


def _pressure_probes(disk_avail_frac):
    return {
        ("free", "--si"): (_free_stdout(available_mb=4096, total_mb=16384), 0),
        ("df", "-kP"): (
            _df_root_stdout(int(500_000_000 * disk_avail_frac), 500_000_000),
            0,
        ),
    }


# --- 1. normal host: pressure observed, gates inert without thresholds -----


def test_pressure_reader_observes_normal_host(monkeypatch):
    _install_probes(
        monkeypatch,
        _pressure_probes(disk_avail_frac=1.0),
    )
    pressure = kw._b05_read_host_pressure()
    assert pressure["memory"]["available_percent"] == 25.0
    assert pressure["memory"]["swap_used_percent"] == 0.0
    assert pressure["disk"]["available_percent"] == 100.0
    assert pressure["sources"]["free"] != "UNKNOWN"
    assert pressure["sources"]["df"] != "UNKNOWN"
    assert pressure["ts"] > 0


def test_no_thresholds_gates_are_inert(monkeypatch):
    monkeypatch.delenv("AROVA_B05_HOST_PRESSURE", raising=False)
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=0.002))
    # Even with a disk at 0.2% available: no approved threshold -> no shrink.
    assert kw._b05_host_headroom(6) == 6


# --- 2. low-space / high-pressure: gates shrink via MIN -------------------


def test_low_disk_pressure_shrinks_with_approved_threshold(monkeypatch):
    monkeypatch.setenv(
        "AROVA_B05_HOST_PRESSURE",
        '{"disk_available_percent_low": 5.0, "disk_available_percent_mid": 10.0}',
    )
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=0.002))
    # disk available = 0.2% < low(5) -> effective 6 -> 3
    assert kw._b05_host_headroom(6) == 3
    # A floor of 1 must never go below 1.
    assert kw._b05_host_headroom(1) == 1


def test_pressure_shrink_is_below_cpu_derived_value(monkeypatch):
    monkeypatch.setenv("AROVA_B05_HOST_PRESSURE", '{"disk_available_percent_low": 5.0}')
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=0.002))
    cores = os.cpu_count() or 4
    monkeypatch.setattr(os, "getloadavg", lambda: (cores * 1.6,), raising=False)
    # CPU already cut 6 -> 3; pressure cuts further, never raises.
    assert kw._b05_host_headroom(6) == 1
    # Sanity: with pressure NOT cutting, CPU-only value stays 3.
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=0.9))
    assert kw._b05_host_headroom(6) == 3


def test_swap_high_pressure_shrinks(monkeypatch):
    monkeypatch.setenv("AROVA_B05_HOST_PRESSURE", '{"swap_used_percent_high": 50.0}')
    _install_probes(
        monkeypatch,
        {
            ("free", "--si"): (
                _free_stdout(available_mb=8192, total_mb=16384, swap_used_mb=6144),
                0,
            ),
            ("df", "-kP"): (_df_root_stdout(50_000_000, 500_000_000), 0),
        },
    )
    # swap 75% > 50 -> 6 -> 3
    assert kw._b05_host_headroom(6) == 3


# --- 3. missing / anomalous sources read UNKNOWN ---------------------------


def test_missing_sources_read_unknown(monkeypatch):
    _install_probes(
        monkeypatch,
        {
            ("free", "--si"): _ok("", 1),
            ("df", "-kP"): _ok("", 1),
        },
    )
    pressure = kw._b05_read_host_pressure()
    assert pressure["memory"]["available_percent"] is None
    assert pressure["disk"]["status"] == "UNKNOWN"
    assert pressure["sources"]["free"] == "UNKNOWN"
    assert pressure["sources"]["df"] == "UNKNOWN"
    # Unknown pressure must degrade to the CPU-only result.
    cores = os.cpu_count() or 4
    monkeypatch.setattr(os, "getloadavg", lambda: (cores * 1.6,), raising=False)
    assert kw._b05_host_headroom(6) == 3


def test_malformed_threshold_config_ignores_gates(monkeypatch):
    monkeypatch.setenv("AROVA_B05_HOST_PRESSURE", "{not json")
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=0.002))
    assert kw._b05_host_headroom(6) == 6


# --- 4. recovery follows existing tick; CPU regression ---------------------


def test_recovery_restores_concurrency(monkeypatch):
    monkeypatch.setenv("AROVA_B05_HOST_PRESSURE", '{"disk_available_percent_low": 5.0}')
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=0.002))
    assert kw._b05_host_headroom(6) == 3
    # Pressure clears on a later tick (same reader, healthier disk): recovery.
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=0.9))
    assert kw._b05_host_headroom(6) == 6


def test_cpu_rule_regression_unchanged(monkeypatch):
    monkeypatch.delenv("AROVA_B05_HOST_PRESSURE", raising=False)
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=1.0))
    cores = os.cpu_count() or 4
    monkeypatch.setattr(os, "getloadavg", lambda: (cores * 1.6,), raising=False)
    assert kw._b05_host_headroom(6) == 3
    monkeypatch.setattr(os, "getloadavg", lambda: (cores * 1.1,), raising=False)
    assert kw._b05_host_headroom(6) == 5
    monkeypatch.setattr(os, "getloadavg", lambda: (0.1,), raising=False)
    assert kw._b05_host_headroom(6) == 6


def test_dispatch_capacity_publishes_pressure_fields(monkeypatch, tmp_path):
    from datetime import datetime, timezone

    monkeypatch.delenv("AROVA_B05_HOST_PRESSURE", raising=False)
    monkeypatch.setattr(kw, "_b05_kanban_dir", lambda: tmp_path)
    fresh_updated_at = (
        datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    )
    monkeypatch.setattr(
        kw,
        "_b05_read_ledger",
        lambda: {
            "updated_at": fresh_updated_at,
            "pools": [
                {
                    "id": "test-pool",
                    "status": "green",
                    "cooldown_until": 0,
                    "concurrency": 6,
                }
            ],
        },
    )
    _install_probes(monkeypatch, _pressure_probes(disk_avail_frac=1.0))
    effective, detail = kw._b05_dispatch_capacity(_FakeConn(), ceiling=12)
    assert detail["host_pressure"]["memory"]["available_percent"] == 25.0
    assert detail["host_pressure"]["disk"]["available_percent"] == 100.0
    assert detail["pool_slots"] == 6
    assert detail["ceiling"] == 12
    assert effective == 6
PYEOF_MARK = None

# ---------------------------------------------------------------------------
# B0.5-F2 same-model/same-profile elastic capacity (candidate delta tests)
# ---------------------------------------------------------------------------
import json
import time
from datetime import datetime, timedelta, timezone

from hermes_cli import kanban_db as kb


def _elastic_iso(offset_seconds: int = 0) -> str:
    stamp = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return stamp.strftime("%Y-%m-%dT%H:%M:%SZ")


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


def _pressure(disk_avail=100.0, mem_avail=50.0, swap_used=0.0):
    data = _healthy_pressure()
    data["disk"]["available_percent"] = disk_avail
    data["disk"]["used_percent"] = 100.0 - disk_avail
    data["memory"]["available_percent"] = mem_avail
    data["memory"]["free_percent"] = mem_avail
    data["memory"]["used_percent"] = 100.0 - mem_avail
    data["memory"]["swap_used_percent"] = swap_used
    return data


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


def _write_elastic_ledger(home, pools, *, updated_at=None, **extra):
    path = home / "kanban" / "resource-state.json"
    ledger = {
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "updated_at": _elastic_iso() if updated_at is None else updated_at,
        "pools": pools,
        **extra,
    }
    path.write_text(json.dumps(ledger, ensure_ascii=False), encoding="utf-8")
    return path


def _make_ready(conn, assignee, title, *, model_override=None, workspace_kind="scratch", workspace_path=None):
    from hermes_cli import kanban_db as kb

    tid = kb.create_task(
        conn,
        title=title,
        assignee=assignee,
        created_by="test",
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


def _recorder(return_pid=False):
    calls = []

    def spawn(task, workspace, **kwargs):
        calls.append({
            "task_id": task.id,
            "assignee": task.assignee,
            "workspace": workspace,
        })
        if return_pid:
            return 71000 + len(calls)
        return None

    return calls, spawn


@pytest.fixture
def elastic_env(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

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
    monkeypatch.delenv("AROVA_B05_HOST_PRESSURE", raising=False)
    # Deterministic idle CPU unless a test raises the load average itself.
    monkeypatch.setattr(os, "getloadavg", lambda: (0.01, 0.01, 0.01), raising=False)
    conn = kb.connect()
    yield conn, home, monkeypatch
    conn.close()


# --- same exact model/profile: multiple independent workers ----------------

def test_elastic_same_exact_model_profile_two_workers_overlap(elastic_env):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 2)],
    )
    sku = "opencode/subq-savant-1.4-free"
    tid1 = _make_ready(conn, "b05-iceman-worker", "same-sku-1", model_override=sku)
    tid2 = _make_ready(conn, "b05-iceman-worker", "same-sku-2", model_override=sku)

    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective == 2
    assert detail["capacity_policy"] == "ELASTIC_DYNAMIC"
    assert detail["ceiling"] is None
    assert detail["ceiling"] != 2
    assert detail["pool_slots"] == 2
    assert detail["queue_depth"] == 2
    assert detail["running_count"] == 0
    assert detail["demand_slots"] == 2

    calls, spawn = _recorder(return_pid=True)
    result = kb.dispatch_once(
        conn,
        spawn_fn=spawn,
        max_spawn=effective,
        max_in_progress_per_profile=None,
    )
    assert len(calls) == 2
    assert result.spawned and len(result.spawned) == 2
    assert {c["task_id"] for c in calls} == {tid1, tid2}
    assert {c["assignee"] for c in calls} == {"b05-iceman-worker"}
    rows = conn.execute(
        "SELECT id, status, assignee, claim_lock, worker_pid, current_run_id, "
        "claim_expires, model_override FROM tasks WHERE id IN (?, ?)",
        (tid1, tid2),
    ).fetchall()
    assert {r["status"] for r in rows} == {"running"}
    assert {r["assignee"] for r in rows} == {"b05-iceman-worker"}
    assert {r["model_override"] for r in rows} == {sku}
    assert len({r["id"] for r in rows}) == 2
    assert len({r["worker_pid"] for r in rows}) == 2
    assert len({r["current_run_id"] for r in rows}) == 2
    assert all(r["claim_lock"] for r in rows)
    assert all(r["claim_expires"] for r in rows)
    run_rows = conn.execute(
        "SELECT id, task_id, status, claim_lock, claim_expires FROM task_runs "
        "WHERE task_id IN (?, ?) AND status='running'",
        (tid1, tid2),
    ).fetchall()
    assert len(run_rows) == 2
    assert len({r["task_id"] for r in run_rows}) == 2


# --- 50 / 100 independent tasks, dynamic queue-shaped budget ----------------

@pytest.mark.parametrize("count", [50, 100])
def test_elastic_50_and_100_same_model_tasks(elastic_env, count):
    conn, home, monkeypatch = elastic_env
    # Pool declares large real capacity; queue depth is the only reason the
    # effective budget equals the queued work count. 50/100 are examples, not
    # a new fixed ceiling (pool_slots is deliberately higher than both).
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 200)],
    )
    sku = "opencode/subq-savant-1.4-free"
    tids = [
        _make_ready(
            conn, "b05-iceman-worker", f"elastic-{count}-{i}",
            model_override=sku,
        )
        for i in range(count)
    ]
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["pool_slots"] == 200
    assert detail["queue_depth"] == count
    assert detail["demand_slots"] == count
    assert effective == count
    assert detail["ceiling"] is None

    calls, spawn = _recorder(return_pid=True)
    result = kb.dispatch_once(
        conn, spawn_fn=spawn, max_spawn=effective, max_in_progress_per_profile=None
    )
    assert len(calls) == count
    assert len(result.spawned) == count
    assert {c["assignee"] for c in calls} == {"b05-iceman-worker"}
    assert {c["task_id"] for c in calls} == set(tids)
    rows = conn.execute(
        "SELECT id, status, worker_pid, current_run_id FROM tasks "
        "WHERE id IN (%s)" % ",".join("?" for _ in tids),
        tids,
    ).fetchall()
    assert len(rows) == count
    assert {r["status"] for r in rows} == {"running"}
    assert len({r["worker_pid"] for r in rows}) == count
    assert len({r["current_run_id"] for r in rows}) == count


# --- dynamic boundary persistent READY + automatic slot continuation ------

def test_elastic_queue_waits_at_dynamic_boundary_and_release_continues(elastic_env):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 3)],
    )
    tids = [_make_ready(conn, "b05-iceman-worker", f"bounded-{i}") for i in range(5)]
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective == 3 and effective > 2  # beyond the retired global-2 limit
    assert detail["queue_depth"] == 5

    calls1, spawn1 = _recorder(return_pid=False)
    kb.dispatch_once(conn, spawn_fn=spawn1, max_spawn=effective)
    assert len(calls1) == 3
    running_ids = {c["task_id"] for c in calls1}
    waiting_ids = set(tids) - running_ids
    assert len(waiting_ids) == 2
    statuses = {
        r["id"]: r["status"]
        for r in conn.execute(
            "SELECT id, status FROM tasks WHERE id IN (?, ?, ?, ?, ?)", tids
        )
    }
    assert {statuses[i] for i in waiting_ids} == {"ready"}

    # Next tick still at boundary: waiting tasks stay READY, nothing double-claims.
    effective2, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective2 == 3
    calls2, spawn2 = _recorder(return_pid=False)
    kb.dispatch_once(conn, spawn_fn=spawn2, max_spawn=effective2)
    assert calls2 == []

    # Finish one worker; the freed slot continues the next READY task.
    import random as _random
    released_id = sorted(running_ids)[0]
    kb.complete_task(conn, released_id, result="released")
    effective3, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert effective3 == 3
    calls3, spawn3 = _recorder(return_pid=False)
    kb.dispatch_once(conn, spawn_fn=spawn3, max_spawn=effective3)
    assert len(calls3) == 1
    assert calls3[0]["task_id"] in waiting_ids
    assert calls3[0]["task_id"] not in running_ids


# --- shared quota, 429 cooldown isolation and recovery ---------------------

def test_elastic_shared_quota_and_429_only_freeze_shared_pool(elastic_env):
    conn, home, monkeypatch = elastic_env
    # Two records on one account quota collapse to min(8,3)=3, never 11.
    # A separate account contributes 4. Total fresh capacity = 7.
    _write_elastic_ledger(
        home,
        [
            _pool("pool-shared-a", ["shared-a"], 8, quotaPoolId="quota-shared"),
            _pool("pool-shared-b", ["shared-b"], 3, quotaPoolId="quota-shared"),
            _pool("pool-independent", ["independent"], 4, quotaPoolId="quota-other"),
        ],
    )
    task_a = _make_ready(conn, "shared-a", "shared-a")
    task_b = _make_ready(conn, "shared-b", "shared-b")
    task_c = _make_ready(conn, "independent", "independent")
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["pool_slots"] == 7
    assert effective == 3  # min(pool_slots=7, queued+running demand=3)

    # 429/cooling on ONE record of the shared quota freezes that whole quota
    # group (both profiles), while the independent pool still runs.
    _write_elastic_ledger(
        home,
        [
            _pool("pool-shared-a", ["shared-a"], 8, quotaPoolId="quota-shared",
                  cooldown_until=time.time() + 120),
            _pool("pool-shared-b", ["shared-b"], 3, quotaPoolId="quota-shared"),
            _pool("pool-independent", ["independent"], 4, quotaPoolId="quota-other"),
        ],
    )
    effective_cool, detail_cool = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail_cool["pool_slots"] == 4
    # Capacity is resource-bound (4), while dispatch_once only spawns the
    # eligible independent task; the shared-quota tasks stay READY.
    assert effective_cool == 3
    calls, spawn = _recorder(return_pid=False)
    kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=effective_cool)
    assert calls == [{"task_id": task_c, "assignee": "independent", "workspace": calls[0]["workspace"]}]
    statuses = {
        r["id"]: r["status"]
        for r in conn.execute("SELECT id, status FROM tasks WHERE id IN (?, ?, ?)", (task_a, task_b, task_c))
    }
    assert statuses[task_a] == "ready" and statuses[task_b] == "ready"
    assert statuses[task_c] == "running"

    # Expire the cooldown: the shared quota rejoins candidate capacity.
    _write_elastic_ledger(
        home,
        [
            _pool("pool-shared-a", ["shared-a"], 8, quotaPoolId="quota-shared",
                  cooldown_until=time.time() - 5),
            _pool("pool-shared-b", ["shared-b"], 3, quotaPoolId="quota-shared"),
            _pool("pool-independent", ["independent"], 4, quotaPoolId="quota-other"),
        ],
    )
    effective_recover, detail_recover = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail_recover["pool_slots"] == 7
    assert effective_recover == 3


# --- independent models run together --------------------------------------

def test_elastic_multiple_independent_models_spawn_concurrently(elastic_env):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [
            _pool("pool-model-a", ["model-a"], 3, quotaPoolId="acct-a"),
            _pool("pool-model-b", ["model-b"], 2, quotaPoolId="acct-b"),
        ],
    )
    a_ids = [_make_ready(conn, "model-a", f"a-{i}") for i in range(3)]
    b_ids = [_make_ready(conn, "model-b", f"b-{i}") for i in range(2)]
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["pool_slots"] == 5
    assert effective == 5
    calls, spawn = _recorder(return_pid=False)
    kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=effective)
    assert len(calls) == 5
    assert {c["task_id"] for c in calls} == set(a_ids + b_ids)
    assert {c["assignee"] for c in calls} == {"model-a", "model-b"}


# --- host pressure downshift / recovery, CPU + memory/disk/swap ------------

def test_elastic_host_pressure_downshifts_then_recovers(elastic_env):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 8)],
    )
    for i in range(8):
        _make_ready(conn, "b05-iceman-worker", f"pressure-{i}")

    healthy, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_pressure()
    )
    assert healthy == 8

    # Disk pressure alone halves the limit (8 -> 4).
    disk_low, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_pressure(disk_avail=2.0)
    )
    assert disk_low == 4

    # Memory + swap pressure stack down to the safe floor of 1.
    severe, detail_severe = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default",
        pressure=_pressure(disk_avail=2.0, mem_avail=1.0, swap_used=90.0),
    )
    assert severe == 1
    assert detail_severe["host_pressure"]["memory"]["available_percent"] == 1.0

    # CPU load pressure through the existing headroom rule (cores*1.6 -> half).
    cores = os.cpu_count() or 4
    monkeypatch.setattr(os, "getloadavg", lambda: (cores * 1.6, 0, 0), raising=False)
    cpu_low, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_pressure()
    )
    assert cpu_low == 4

    # Recovery on a later tick restores full dynamic capacity (no restart).
    monkeypatch.setattr(os, "getloadavg", lambda: (0.01, 0.01, 0.01), raising=False)
    recovered, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_pressure()
    )
    assert recovered == 8


# --- UNKNOWN / STALE evidence never counts as available capacity -----------

def test_elastic_unknown_and_stale_evidence_hold_instead_of_expanding(elastic_env):
    conn, home, monkeypatch = elastic_env
    for i in range(4):
        _make_ready(conn, "b05-iceman-worker", f"evidence-{i}")

    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 100)],
        updated_at=_elastic_iso(),
    )
    fresh, fresh_detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert fresh == 4
    assert fresh_detail["ledger_freshness"]["status"] == "FRESH"

    # 1-hour-old evidence is STALE -> hold at zero expansion.
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 100)],
        updated_at=_elastic_iso(-3600),
    )
    stale, stale_detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert stale == 0
    assert stale_detail["status"] == "STALE_HOLD"
    assert stale_detail["ledger_freshness"]["status"] == "STALE"
    assert stale_detail["dispatch_hold"] is True

    # Missing timestamp (unknown evidence) -> fail closed, no expansion.
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 100)],
    )
    path = home / "kanban" / "resource-state.json"
    ledger = json.loads(path.read_text())
    ledger.pop("updated_at")
    path.write_text(json.dumps(ledger), encoding="utf-8")
    unknown, unknown_detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert unknown == 0
    assert unknown_detail["dispatch_hold"] is True
    assert unknown_detail["ledger_status"] == "invalid_or_missing_updated_at"

    # Corrupt evidence -> fail closed too.
    path.write_text("{broken", encoding="utf-8")
    corrupt, corrupt_detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert corrupt == 0 and corrupt_detail["dispatch_hold"] is True


# --- paid fallback is never counted ----------------------------------------

def test_elastic_paid_or_overage_pool_is_excluded_no_paid_fallback(elastic_env):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [
            _pool("paid-pool", ["paid-worker"], 10, paid_fallback=True),
            _pool("overage-pool", ["overage-worker"], 10, overageEnabled=True),
            _pool("free-pool", ["free-worker"], 2, quotaPoolId="quota-free"),
        ],
    )
    paid_task = _make_ready(conn, "paid-worker", "paid")
    overage_task = _make_ready(conn, "overage-worker", "overage")
    free_task = _make_ready(conn, "free-worker", "free")
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["pool_slots"] == 2
    assert effective == 2
    calls, spawn = _recorder(return_pid=False)
    kb.dispatch_once(conn, spawn_fn=spawn, max_spawn=effective)
    assert len(calls) == 1
    assert calls[0]["task_id"] == free_task
    statuses = {
        r["id"]: r["status"]
        for r in conn.execute(
            "SELECT id, status FROM tasks WHERE id IN (?, ?, ?)",
            (paid_task, overage_task, free_task),
        )
    }
    assert statuses[paid_task] == "ready"
    assert statuses[overage_task] == "ready"
    assert statuses[free_task] == "running"


# --- isolation / write-domain caps and no duplicate concurrent writes ------

def test_elastic_isolation_capacity_is_a_min_component(elastic_env):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 10)],
        isolationCapacity=3,
    )
    for i in range(10):
        _make_ready(conn, "b05-iceman-worker", f"isolation-{i}")
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["pool_slots"] == 10
    assert detail["isolation_capacity"] == 3
    assert effective == 3


def test_elastic_write_domain_conflict_blocks_duplicate_writer(elastic_env, tmp_path):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 8)],
    )
    shared = tmp_path / "shared-write-domain"
    unique = tmp_path / "unique-write-domain"
    t1 = _make_ready(
        conn, "b05-iceman-worker", "shared-1",
        workspace_kind="dir", workspace_path=str(shared),
    )
    t2 = _make_ready(
        conn, "b05-iceman-worker", "shared-2",
        workspace_kind="dir", workspace_path=str(shared),
    )
    t3 = _make_ready(
        conn, "b05-iceman-worker", "unique",
        workspace_kind="dir", workspace_path=str(unique),
    )
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    assert detail["write_domain_capacity"] == 2
    assert effective == 2

    calls1, spawn1 = _recorder(return_pid=False)
    result1 = kb.dispatch_once(conn, spawn_fn=spawn1, max_spawn=effective)
    assert len(calls1) == 2
    assert t3 in {c["task_id"] for c in calls1}
    assert len(result1.skipped_write_domain_conflict) == 1
    spawned_shared = ({c["task_id"] for c in calls1} & {t1, t2}).pop()
    waiting_shared = t2 if spawned_shared == t1 else t1
    assert conn.execute(
        "SELECT status FROM tasks WHERE id=?", (waiting_shared,)
    ).fetchone()[0] == "ready"

    # While the first worker owns the shared dir, the other shared task cannot
    # be spawned; completing it releases the write domain for continuation.
    kb.complete_task(conn, spawned_shared, result="done")
    effective2, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    calls2, spawn2 = _recorder(return_pid=False)
    kb.dispatch_once(conn, spawn_fn=spawn2, max_spawn=effective2)
    assert [c["task_id"] for c in calls2] == [waiting_shared]
    rows = conn.execute(
        "SELECT id, status FROM tasks WHERE status='running'"
    ).fetchall()
    assert {r["id"] for r in rows} == {t3, waiting_shared}


# --- legacy fixed numbers cannot cap elastic capacity -----------------------

def test_elastic_legacy_max_spawn_and_ceiling_are_not_caps(elastic_env):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 16)],
    )
    for i in range(6):
        _make_ready(conn, "b05-iceman-worker", f"legacy-cap-{i}")
    # Production config still carries max_in_progress_per_profile=1,
    # max_spawn=2 and max_spawn_ceiling=2. The elastic path must ignore the
    # legacy numbers, even when a caller passes the old ceiling explicitly.
    effective_default, _ = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", pressure=_healthy_pressure()
    )
    effective_legacy, detail_legacy = kw._b05_dispatch_capacity(
        conn, ceiling=2, board="default", pressure=_healthy_pressure(), elastic=True
    )
    assert effective_default == 6
    assert effective_legacy == 6
    assert effective_legacy > 2
    assert detail_legacy["ceiling"] is None
    assert detail_legacy["capacity_policy"] == "ELASTIC_DYNAMIC"


# --- duplicate Claim: one task, one owner ----------------------------------

def test_elastic_duplicate_claim_is_rejected(elastic_env):
    conn, home, monkeypatch = elastic_env
    _write_elastic_ledger(
        home,
        [_pool("opencode:free", ["b05-iceman-worker"], 4)],
    )
    tid = _make_ready(conn, "b05-iceman-worker", "duplicate-claim")
    other = kb.connect()
    try:
        first = kb.claim_task(conn, tid)
        assert first is not None and first.id == tid
        # A second dispatcher connection cannot claim the same task again.
        second = kb.claim_task(other, tid)
        assert second is None
        calls, spawn = _recorder(return_pid=False)
        result = kb.dispatch_once(
            other, spawn_fn=spawn, max_spawn=4, max_in_progress_per_profile=None,
        )
        assert calls == []
        assert result.spawned == []
        # The single owner finishes normally; the task is never re-claimed.
        kb.complete_task(conn, tid, result="done")
        calls2, spawn2 = _recorder(return_pid=False)
        kb.dispatch_once(
            other, spawn_fn=spawn2, max_spawn=4, max_in_progress_per_profile=None,
        )
        assert calls2 == []
    finally:
        other.close()
