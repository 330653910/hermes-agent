"""Tests for in-lifecycle reopen of a done task after failed acceptance.

A delivered card may fail real DOT/functional acceptance after it was
closed. Recovery must resume the SAME card (identity, artefacts, run
history, links) instead of minting a duplicate order or editing state
with raw SQL. These tests bind to ``reopen_task_rework`` in production.

Since the DOT execution-entry gate, every reopen requires a REPAIR
verdict backed by a recorded DOT event plus a trusted, bounded
authorization issued by a real native order. The helpers below build a
minimal legal evidence chain; negative-path tests override fields to
break exactly one link.
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb

GAP_KEY = "gap:reopen-rework-test"
CONTRACT_PATH = "hermes_cli/kanban_db.py"
CONTRACT_BODY = f"contract gap {GAP_KEY} paths {CONTRACT_PATH}"


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    db_path = kb.kanban_db_path(board="default")
    kb._INITIALIZED_PATHS.discard(str(db_path.resolve()))
    kb.init_db()
    return home


@pytest.fixture
def conn(kanban_home):
    with kb.connect() as c:
        yield c


def _delivered_task(conn, *, result="delivered artefact", assignee="worker-a"):
    """Build a done card with a completed run and a child link."""
    tid = kb.create_task(conn, title="delivered", assignee=assignee)
    child = kb.create_task(conn, title="repair-child", assignee=assignee)
    conn.execute(
        "INSERT INTO task_links (parent_id, child_id) VALUES (?, ?)",
        (tid, child),
    )
    conn.execute(
        "UPDATE tasks SET status='done', result=? WHERE id=?",
        (result, tid),
    )
    # Ensure at least one completed run exists deterministically.
    kb._synthesize_ended_run(conn, tid, outcome="completed", summary=result)
    conn.commit()
    return tid, child


def _make_evidence(tid: str) -> dict:
    return {
        "verdict": "REPAIR",
        "defect": "DECLARED_PATH_NOT_IN_COMMIT",
        "source_task": tid,
        "gap_key": GAP_KEY,
        "allowed_paths": [CONTRACT_PATH],
        "base_sha": "0123456789abcdef0123456789abcdef01234567",
        "dot_run_id": None,
    }


def _make_authorization(order_id: str) -> dict:
    return {
        "actor": "foreman-gpt",
        "granted_by": "foreman-gpt",
        "scope": "dot-rework",
        "allowed_paths": [CONTRACT_PATH],
        "expires_at_ms": int(time.time() * 1000) + 3_600_000,
        "source_order": order_id,
    }


def _seed_rework_authorization(conn, tid):
    """Seed a full legal DOT evidence chain for ``tid``.

    The card body names the gap key and write-domain path; a recorded
    ``dot_repair_verdict`` event backs the verdict; a terminal native
    order carries the same gap key and grants the mandate.
    """
    conn.execute(
        "UPDATE tasks SET body=? WHERE id=?", (CONTRACT_BODY, tid)
    )
    conn.execute(
        "INSERT INTO task_events (task_id, run_id, kind, payload, created_at) "
        "VALUES (?, NULL, 'dot_repair_verdict', ?, strftime('%s','now'))",
        (
            tid,
            json.dumps(
                {
                    "gap_key": GAP_KEY,
                    "source_task": tid,
                    "verdict": "REPAIR",
                    "defect": "DECLARED_PATH_NOT_IN_COMMIT",
                }
            ),
        ),
    )
    order = kb.create_task(conn, title="rework mandate", assignee="foreman-gpt")
    conn.execute(
        "UPDATE tasks SET status='done', body=? WHERE id=?",
        (f"mandate {GAP_KEY} path {CONTRACT_PATH}", order),
    )
    conn.commit()
    return _make_evidence(tid), _make_authorization(order)


def _reopen(conn, tid, *, seed=True, **kw):
    """Call ``reopen_task_rework`` with a legal evidence chain by default."""
    if seed:
        dot_evidence, authorization = _seed_rework_authorization(conn, tid)
    else:
        dot_evidence = kw.pop("dot_evidence")
        authorization = kw.pop("authorization")
    return kb.reopen_task_rework(
        conn, tid, dot_evidence=dot_evidence, authorization=authorization, **kw
    )


def test_reopen_preserves_identity_artefacts_and_links(conn):
    tid, child = _delivered_task(conn)
    before = kb.get_task(conn, tid)
    before_runs = conn.execute(
        "SELECT COUNT(*) n FROM task_runs WHERE task_id=?", (tid,)
    ).fetchone()["n"]

    ok, err = _reopen(
        conn, tid, actor="reviewer", reason="DOT: declared path not in commit"
    )
    assert ok and err is None, err

    after = kb.get_task(conn, tid)
    assert after.id == before.id
    assert after.assignee == before.assignee
    assert after.result == before.result
    assert after.idempotency_key == before.idempotency_key
    assert after.status == "ready"
    assert after.current_run_id is None
    assert after.consecutive_failures == 0

    link = conn.execute(
        "SELECT 1 FROM task_links WHERE parent_id=? AND child_id=?",
        (tid, child),
    ).fetchone()
    assert link is not None, "task link was lost on reopen"

    runs = conn.execute(
        "SELECT outcome, COUNT(*) n FROM task_runs WHERE task_id=? GROUP BY outcome",
        (tid,),
    ).fetchall()
    outcomes = {r["outcome"]: r["n"] for r in runs}
    assert outcomes.get("completed", 0) >= 1, "prior completed run was destroyed"
    assert outcomes.get("reopened", 0) == 1, "no reopen boundary run"
    total = sum(outcomes.values())
    assert total == before_runs + 1


def test_reopen_emits_audit_event_with_provenance(conn):
    tid, _ = _delivered_task(conn)
    _reopen(conn, tid, actor="reviewer", reason="acceptance failed")
    ev = conn.execute(
        "SELECT payload FROM task_events "
        "WHERE task_id=? AND kind='reopened_for_rework'",
        (tid,),
    ).fetchone()
    assert ev is not None
    p = json.loads(ev["payload"])
    assert p["actor"] == "reviewer"
    assert p["reason"] == "acceptance failed"
    assert p["rework_depth"] == 1
    assert p["preserved_result"] is True


def test_reopen_boundary_run_metadata_is_auditable(conn):
    tid, _ = _delivered_task(conn)
    _reopen(conn, tid, actor="a", reason="r1")
    run = conn.execute(
        "SELECT outcome, metadata FROM task_runs "
        "WHERE task_id=? AND outcome='reopened'",
        (tid,),
    ).fetchone()
    assert run is not None
    m = json.loads(run["metadata"])
    assert m["actor"] == "a"
    assert m["reason"] == "r1"
    assert m["rework_depth"] == 1


def test_reopen_refuses_non_done_task(conn):
    tid = kb.create_task(conn, title="still-ready", assignee="w")
    ok, err = _reopen(conn, tid, actor="a", reason="r")
    assert ok is False and "only applies to 'done'" in err
    assert kb.get_task(conn, tid).status == "ready"


def test_reopen_refuses_empty_result(conn):
    tid, _ = _delivered_task(conn, result="")
    ok, err = _reopen(conn, tid, actor="a", reason="r")
    assert ok is False and "no delivered result" in err
    assert kb.get_task(conn, tid).status == "done"


def test_reopen_refuses_empty_reason(conn):
    tid, _ = _delivered_task(conn)
    ok, err = _reopen(conn, tid, actor="a", reason="   ")
    assert ok is False and "requires a non-empty reason" in err


def test_reopen_refuses_missing_dot_evidence(conn):
    tid, _ = _delivered_task(conn)
    ok, err = kb.reopen_task_rework(
        conn, tid, actor="a", reason="r",
        dot_evidence=None, authorization={"actor": "foreman-gpt"},
    )
    assert ok is False and "DOT_REPAIR evidence" in err


def test_reopen_refuses_unbacked_verdict(conn):
    tid, _ = _delivered_task(conn)
    # Body carries the gap key but NO dot_repair_verdict event exists:
    # a caller-supplied object alone must not be accepted.
    conn.execute("UPDATE tasks SET body=? WHERE id=?", (CONTRACT_BODY, tid))
    order = kb.create_task(conn, title="mandate", assignee="foreman-gpt")
    conn.execute(
        "UPDATE tasks SET status='done', body=? WHERE id=?",
        (f"mandate {GAP_KEY}", order),
    )
    conn.commit()
    ok, err = kb.reopen_task_rework(
        conn, tid, actor="a", reason="r",
        dot_evidence=_make_evidence(tid),
        authorization=_make_authorization(order),
    )
    assert ok is False and "not backed by a real recorded DOT" in err


def test_reopen_dry_run_does_not_mutate(conn):
    tid, _ = _delivered_task(conn)
    ok, err = _reopen(conn, tid, actor="a", reason="r", dry_run=True)
    assert ok and err is None
    assert kb.get_task(conn, tid).status == "done"
    assert conn.execute(
        "SELECT COUNT(*) n FROM task_events WHERE task_id=? AND kind='reopened_for_rework'",
        (tid,),
    ).fetchone()["n"] == 0


def test_reopen_depth_limit_blocks_second_cycle(conn):
    tid, _ = _delivered_task(conn)
    for i in range(3):
        ok, err = _reopen(
            conn, tid, actor="a", reason=f"cycle {i}", max_rework_depth=3
        )
        assert ok, err
        # Re-close to simulate the card being delivered again.
        conn.execute(
            "UPDATE tasks SET status='done', result=? WHERE id=?",
            (f"re-delivered {i}", tid),
        )
        conn.commit()
    ok, err = _reopen(conn, tid, actor="a", reason="4th cycle", max_rework_depth=3)
    assert ok is False and "rework depth" in err
    assert kb.get_task(conn, tid).status == "done"


def test_reopen_refuses_empty_actor(conn):
    tid, _ = _delivered_task(conn)
    ok, err = _reopen(conn, tid, actor="  ", reason="r")
    assert ok is False and "non-empty actor" in err


def test_reopen_refuses_inflight_run_unknown_effect(conn):
    tid, _ = _delivered_task(conn)
    # A live run appeared after delivery: unknown effect must block reopen.
    conn.execute(
        """INSERT INTO task_runs (task_id, status, outcome, started_at)
             VALUES (?, 'running', NULL, strftime('%s','now'))""",
        (tid,),
    )
    conn.commit()
    ok, err = _reopen(conn, tid, actor="a", reason="r")
    assert ok is False and "in-flight run" in err
    assert kb.get_task(conn, tid).status == "done"


def test_reopen_refuses_wrong_write_domain(conn):
    tid, _ = _delivered_task(conn)
    ok, err = _reopen(
        conn, tid, actor="a", reason="r",
        allowed_write_domain="scripts/other-unrelated.ts",
    )
    assert ok is False and "cross-domain reopen" in err


def test_reopen_accepts_matching_write_domain(conn):
    tid, _ = _delivered_task(conn)
    ev, au = _seed_rework_authorization(conn, tid)
    # Body must name the domain AND the gap key / write-domain path so the
    # DOT evidence chain verifies before the write-domain guard runs.
    conn.execute(
        "UPDATE tasks SET body=? WHERE id=?",
        (f"contract: scripts/x.ts {CONTRACT_BODY}", tid),
    )
    conn.commit()
    ok, err = kb.reopen_task_rework(
        conn, tid, actor="a", reason="r",
        dot_evidence=ev, authorization=au,
        allowed_write_domain="scripts/x.ts",
    )
    assert ok and err is None, err


def test_reopen_refuses_unsatisfied_parent(conn):
    tid, _ = _delivered_task(conn)
    parent = kb.create_task(conn, title="parent-not-done", assignee="w")
    conn.execute(
        "INSERT INTO task_links (parent_id, child_id) VALUES (?, ?)",
        (parent, tid),
    )
    conn.commit()
    ok, err = _reopen(conn, tid, actor="a", reason="r")
    assert ok is False and "unsatisfied parent dependencies" in err
