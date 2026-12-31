"""AROVA-POOL-OBSERVATION-STAMP-V1 — automated pool observation stamps.

Audit finding: pool-level ``observed_at`` in the resource ledger had NO
automated writer in the entire codebase — the freshness report's
``pools_without_observed_at`` / ``oldest_pool_observation_age_seconds``
depended on ad-hoc manual ledger edits while demonstrably alive pools
(e.g. the busiest free lane) reported ``observed_at=None`` forever.

Fix: the dispatcher's real observations stamp the pool —
  * successful spawn  → pool proved usable right now,
  * recorded wall hit → pool state actively checked.
Both are throttled (10 minutes) to avoid a ledger write storm.
"""

import json

import pytest

import hermes_cli.kanban_db as kb


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    """Isolated HERMES_HOME with an empty kanban DB."""
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    from pathlib import Path

    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def _seed_ledger(home, pools):
    path = home / "kanban" / "resource-state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    ledger = {
        "schema": "AROVA-RESOURCE-LEDGER-V1",
        "updated_at": "2026-12-31T00:00:00Z",
        "pools": pools,
    }
    path.write_text(json.dumps(ledger), encoding="utf-8")
    return path


def _pools(home):
    return json.loads(
        (home / "kanban" / "resource-state.json").read_text()
    )["pools"]


def test_stamp_marks_owning_pools(kanban_home):
    _seed_ledger(kanban_home, [
        {"id": "p-a", "profiles": ["prof-1"], "status": "green"},
        {"id": "p-b", "profiles": ["other"], "status": "red"},
        {"id": "p-c", "profiles": ["prof-1", "prof-2"], "status": "green"},
    ])
    assert kb.stamp_pool_observation("prof-1") is True
    by_id = {p["id"]: p for p in _pools(kanban_home)}
    assert by_id["p-a"].get("observed_at")
    assert by_id["p-c"].get("observed_at")
    assert not by_id["p-b"].get("observed_at")


def test_stamp_throttles_within_window(kanban_home):
    _seed_ledger(kanban_home, [{"id": "p-a", "profiles": ["prof-1"]}])
    assert kb.stamp_pool_observation("prof-1") is True
    first = _pools(kanban_home)[0]["observed_at"]
    assert kb.stamp_pool_observation("prof-1") is False  # throttled
    assert _pools(kanban_home)[0]["observed_at"] == first


def test_stamp_unknown_profile_is_noop(kanban_home):
    _seed_ledger(kanban_home, [{"id": "p-a", "profiles": ["other"]}])
    assert kb.stamp_pool_observation("ghost") is False


def test_quota_wall_stamps_pool(kanban_home):
    _seed_ledger(kanban_home, [
        {"id": "p-a", "profiles": ["wallprof"], "status": "green"},
    ])
    assert kb.record_provider_quota_wall("wallprof", detail="HTTP 429") is True
    by_pool = _pools(kanban_home)[0]
    assert by_pool.get("observed_at")
    cd = json.loads(
        (kanban_home / "kanban" / "resource-state.json").read_text()
    ).get("profileQuotaCooldowns", {})
    assert "wallprof" in cd


def test_detect_crashed_workers_stamps_via_wall_recording(
    kanban_home, monkeypatch
):
    """End-to-end: EX_TEMPFAIL requeue → ledger wall → pool stamp."""
    _seed_ledger(kanban_home, [
        {"id": "p-a", "profiles": ["wall-profile-a"], "status": "green"},
    ])
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: False)
    monkeypatch.setattr(
        kb, "_classify_worker_exit", lambda _pid: ("rate_limited", 78)
    )
    with kb.connect() as conn:
        tid = kb.create_task(conn, title="wall-card", assignee="wall-profile-a")
        host = kb._claimer_id().split(":", 1)[0]
        conn.execute(
            "UPDATE tasks SET status='running', worker_pid=?, claim_lock=? "
            "WHERE id=?",
            (90123, f"{host}:w1", tid),
        )
        conn.commit()
        assert kb.detect_crashed_workers(conn) == []
    pool = _pools(kanban_home)[0]
    assert pool.get("observed_at")
