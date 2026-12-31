"""Regression tests for pool spillover in the kanban dispatcher.

Scenario this fixes (observed in production 2026-12-04): the board had 4
ready tasks, all explicitly assigned to two profiles, with
``kanban.max_in_progress_per_profile = 1`` and both of those profiles
already running one task each. Three other pool profiles sat idle. The
dispatcher therefore reported "ready queue non-empty for 11 consecutive
ticks but 0 workers spawned" while there was spare capacity.

A task whose assignee is a member of ``kanban.default_assignees`` is
interchangeable work; when that member is at its per-profile cap the
dispatcher should hand the task to an idle pool member instead of
parking it forever.

Tasks assigned to a profile *outside* the pool must never be moved —
their profile is part of the task contract.
"""
from __future__ import annotations

import os
import sys
import tempfile

import pytest


@pytest.fixture()
def isolated_kanban_home(monkeypatch):
    """Fresh HERMES_HOME with kanban DB and three worker profiles."""
    test_home = tempfile.mkdtemp(prefix="kanban_pool_spillover_test_")
    for prof in ("alpha", "beta", "gamma", "solo", "default"):
        os.makedirs(os.path.join(test_home, "profiles", prof), exist_ok=True)
    monkeypatch.setenv("HERMES_HOME", test_home)
    for mod in list(sys.modules.keys()):
        if mod.startswith("hermes_cli") or mod.startswith("hermes_state") or mod == "hermes_constants":
            del sys.modules[mod]
    from hermes_cli import kanban_db
    yield kanban_db


def _fake_spawn(*args, **kwargs):
    return 12345


def _seed(kb, assignee: str, n: int):
    with kb.connect_closing() as conn:
        kb.create_board(slug="default", name="Test")
        for i in range(n):
            kb.create_task(conn, title=f"{assignee}-{i}", assignee=assignee)


def test_capped_assignee_spills_to_idle_pool_member(isolated_kanban_home):
    """cap=1, 3 tasks on alpha, pool alpha/beta/gamma -> one each."""
    kb = isolated_kanban_home
    _seed(kb, "alpha", 3)
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn,
            spawn_fn=_fake_spawn,
            max_in_progress_per_profile=1,
            default_assignee=["alpha", "beta", "gamma"],
        )
    spawned_assignees = sorted(s[1] for s in res.spawned)
    assert spawned_assignees == ["alpha", "beta", "gamma"], res.spawned
    assert len(res.spilled) == 2, res.spilled
    assert {s[1] for s in res.spilled} == {"alpha"}
    assert {s[2] for s in res.spilled} == {"beta", "gamma"}


def test_spillover_persists_new_assignee_and_event(isolated_kanban_home):
    """The reassignment is durable and auditable, not just in-memory."""
    kb = isolated_kanban_home
    _seed(kb, "alpha", 2)
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn,
            spawn_fn=_fake_spawn,
            max_in_progress_per_profile=1,
            default_assignee=["alpha", "beta"],
        )
    assert len(res.spilled) == 1
    task_id, src, dst = res.spilled[0]
    assert src == "alpha" and dst == "beta"
    with kb.connect_closing() as conn:
        row = conn.execute(
            "SELECT assignee FROM tasks WHERE id = ?", (task_id,)
        ).fetchone()
        assert row["assignee"] == dst
        events = conn.execute(
            "SELECT kind, payload FROM task_events WHERE task_id = ? "
            "AND kind = 'reassigned' ORDER BY id DESC LIMIT 1", (task_id,)
        ).fetchone()
        assert events is not None, "no reassigned event recorded"
        assert "kanban.pool_spillover" in (events["payload"] or "")


def test_no_spillover_when_pool_is_saturated(isolated_kanban_home):
    """Every pool member busy -> still capped, and reported as such."""
    kb = isolated_kanban_home
    _seed(kb, "alpha", 3)
    with kb.connect_closing() as conn:
        # beta/gamma already running one task each (seeded directly: a
        # running row models a live worker without needing a real spawn).
        kb.create_task(conn, title="beta-live", assignee="beta")
        kb.create_task(conn, title="gamma-live", assignee="gamma")
        conn.execute("UPDATE tasks SET status='running' WHERE title IN ('beta-live','gamma-live')")
        conn.commit()
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn,
            spawn_fn=_fake_spawn,
            max_in_progress_per_profile=1,
            default_assignee=["alpha", "beta", "gamma"],
        )
    assert len(res.spawned) == 1
    assert res.spilled == []
    assert len(res.skipped_per_profile_capped) == 2
    assert res.skipped_per_profile_capped[0][1] == "alpha"


def test_assignee_outside_pool_is_never_moved(isolated_kanban_home):
    """'solo' is not in the pool: its task keeps its owner and waits."""
    kb = isolated_kanban_home
    _seed(kb, "solo", 2)
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn,
            spawn_fn=_fake_spawn,
            max_in_progress_per_profile=1,
            default_assignee=["alpha", "beta"],
        )
    assert len(res.spawned) == 1
    assert res.spilled == []
    assert len(res.skipped_per_profile_capped) == 1
    assert res.skipped_per_profile_capped[0][1] == "solo"


def test_single_profile_pool_disables_spillover(isolated_kanban_home):
    """A one-profile pool has nowhere to spill; behaviour is unchanged."""
    kb = isolated_kanban_home
    _seed(kb, "alpha", 2)
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn,
            spawn_fn=_fake_spawn,
            max_in_progress_per_profile=1,
            default_assignee=["alpha"],
        )
    assert len(res.spawned) == 1
    assert res.spilled == []
    assert len(res.skipped_per_profile_capped) == 1



def test_ghost_profile_in_pool_never_receives_unassigned_task(isolated_kanban_home):
    """Regression: a test-fixture profile name leaked into the production
    default pool (observed 2026-12-04 17:09:24, alpha/beta/gamma assigned
    to real business cards) must NEVER receive an unassigned task.

    ``profile_exists`` filters the pool at resolve time; a ghost member is
    dropped and the task routes only to profiles that exist on disk.
    """
    kb = isolated_kanban_home
    with kb.connect_closing() as conn:
        kb.create_board(slug="default", name="Test")
        task_id = kb.create_task(conn, title="unassigned-real-business")
    # "ghost-from-test" does NOT exist under the isolated HOME.
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn,
            spawn_fn=_fake_spawn,
            max_in_progress_per_profile=1,
            default_assignee=["ghost-from-test", "alpha"],
        )
    spawned_assignees = [s[1] for s in res.spawned]
    assert "ghost-from-test" not in spawned_assignees, res.spawned
    assert spawned_assignees == ["alpha"], res.spawned
    with kb.connect_closing() as conn:
        row = conn.execute(
            "SELECT assignee FROM tasks WHERE id = ?", (task_id,)
        ).fetchone()
        assert row["assignee"] == "alpha"
        events = conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? "
            "AND kind = 'assigned'", (task_id,)
        ).fetchall()
        for ev in events:
            assert "ghost-from-test" not in (ev["payload"] or "")


def test_ghost_profile_in_pool_is_never_a_spillover_target(isolated_kanban_home):
    """A ghost pool member must not become a spillover destination either.

    With a polluted pool [alpha, ghost], filtering leaves a single real
    member, so spillover is disabled and the capped task waits rather than
    being handed to a profile that cannot spawn.
    """
    kb = isolated_kanban_home
    _seed(kb, "alpha", 2)
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn,
            spawn_fn=_fake_spawn,
            max_in_progress_per_profile=1,
            default_assignee=["alpha", "ghost-from-test"],
        )
    assert len(res.spawned) == 1
    assert res.spilled == [], res.spilled
    assert all(s[2] != "ghost-from-test" for s in res.spilled)

@pytest.mark.parametrize("blocked,full,target,pin", [
    (["alpha"], ["beta"], "gamma", None),
    ([], ["alpha"], "beta", None),
    (["alpha"], ["beta","gamma"], None, None),
    (["alpha"], [], None, "fixed"),
    ([], ["alpha"], None, "fixed"),
    (["alpha","beta","gamma"], [], None, None),
])
def test_free_failover(isolated_kanban_home, monkeypatch, blocked, full, target, pin):
    kb = isolated_kanban_home
    names = ["alpha","beta","gamma"]
    _seed(kb, "alpha", 1)
    limits = {k:dict(pool_id=k,cap=1,available=int(k not in full)) for k in names}
    monkeypatch.setattr(kb, "_b05_pool_dispatch_limits",lambda conn:limits)
    monkeypatch.setattr(kb, "_b05_blocked_profile_reasons",lambda **kw:dict.fromkeys(blocked,"cooling"))
    with kb.connect_closing() as conn:
        conn.execute("UPDATE tasks SET model_override=?", (pin,))
        conn.commit()
        result = kb.dispatch_once(conn,spawn_fn=_fake_spawn,default_assignee=names)
        assert [r[1] for r in result.spawned] == ([target] if target else [])
        assert conn.execute("SELECT assignee FROM tasks").fetchone()[0] == (target or "alpha")


def test_pinned_retry(isolated_kanban_home, monkeypatch):
    kb = isolated_kanban_home
    _seed(kb, "alpha", 1)
    monkeypatch.setattr(kb, "read_board_metadata", lambda board: {"default_assignees":["alpha","beta"]})
    monkeypatch.setattr(kb, "_blocked_causes", lambda conn, tid: ["worker ended its turn without kanban_complete/kanban_block; retry"])
    with kb.connect_closing() as conn:
        conn.execute("UPDATE tasks SET status='blocked', model_override='fixed'")
        conn.commit()
        assert kb.reconcile_retryable_blocks(conn,retry_cap=2)[0][2] == "alpha"


@pytest.mark.parametrize("shared,pin,expected", [(True,None,0),(False,None,1),(False,"fixed",0)])
def test_rate_handoff_only_to_independent_pool(isolated_kanban_home, monkeypatch, tmp_path, shared, pin, expected):
    import json, time
    kb = isolated_kanban_home
    _seed(kb, "beta", 1)
    path = tmp_path / "ledger.json"
    pools = [dict(id=k,profiles=[k],account_id="alpha" if shared else k,
                  billing_lane="FREE_ONLY",status="green",concurrency=1) for k in ("alpha","beta")]
    path.write_text(json.dumps(dict(pools=pools,updated_at=time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()))))
    monkeypatch.setattr(kb,"_ledger_path",lambda:path)
    with kb.connect_closing() as conn:
        tid = conn.execute("SELECT id FROM tasks").fetchone()[0]
        conn.execute("UPDATE tasks SET model_override=?", (pin,))
        conn.execute("INSERT INTO task_runs(task_id,profile,status,started_at,ended_at,outcome) "
                     "VALUES(?, 'alpha','released',?,?,'rate_limited')",(tid,int(time.time())-5,int(time.time())))
        conn.commit()
        assert kb.check_respawn_guard(conn,tid) == "rate_limit_cooldown"
        res = kb.dispatch_once(conn,spawn_fn=_fake_spawn,default_assignee=["alpha","beta"])
        assert len(res.spawned) == expected, res
