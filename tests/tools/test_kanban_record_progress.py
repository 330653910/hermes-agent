"""Tests for the kanban_record_progress tool (B0.5-F3 in-flight receipt).

The tool is the worker-facing entry for the in-flight material receipt: it
must persist a structured receipt on the *current* run only, and refuse
without one. The DB-level contract lives in
``tests/hermes_cli/test_native_material_receipt.py``; this file covers only
the thin tool layer (env identity, ownership, JSON shape).
"""
from __future__ import annotations

import json


def _worker_env(monkeypatch, tmp_path):
    """Simulate a dispatcher-spawned worker with an isolated DB + real run."""
    home = tmp_path / ".hermes"
    home.mkdir()
    kanban_dir = home / "kanban"
    kanban_dir.mkdir()
    worktrees = home / "worktrees"
    worktrees.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    # HERMES_KANBAN_DB is the highest-priority path override: pin it so a
    # dispatcher-inherited production pin can never leak into this test.
    monkeypatch.setenv("HERMES_KANBAN_DB", str(kanban_dir / "kanban.db"))
    monkeypatch.setenv("HERMES_KANBAN_WORKSPACES_ROOT", str(worktrees))
    monkeypatch.setenv("HERMES_PROFILE", "test-worker")
    monkeypatch.delenv("HERMES_SESSION_ID", raising=False)
    from pathlib import Path as _Path
    monkeypatch.setattr(_Path, "home", lambda: tmp_path)

    from hermes_cli import kanban_db as kb
    kb._INITIALIZED_PATHS.clear()
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="worker-test", assignee="test-worker")
        kb.claim_task(conn, tid)
        run_id = kb._current_run_id(conn, tid)
    finally:
        conn.close()
    monkeypatch.setenv("HERMES_KANBAN_TASK", tid)
    monkeypatch.setenv("HERMES_KANBAN_RUN_ID", str(run_id))
    return tid, run_id


GOOD = {"implemented": "tool entry", "artifact_refs": "patches/x.patch"}


def test_record_progress_persists_receipt_on_current_run(monkeypatch, tmp_path):
    tid, run_id = _worker_env(monkeypatch, tmp_path)
    from tools import kanban_tools as kt
    from hermes_cli import kanban_db as kb

    out = kt._handle_record_progress({"materials": GOOD})
    payload = json.loads(out)
    assert payload.get("ok") is True, out
    assert payload.get("run_id") == run_id
    conn = kb.connect()
    try:
        body = conn.execute(
            "SELECT body FROM tasks WHERE id = ?", (tid,)
        ).fetchone()["body"]
        assert "material_section " in body
        assert "implemented=tool entry" in body
        event = conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? "
            "AND kind = 'material_progress' ORDER BY id DESC LIMIT 1",
            (tid,),
        ).fetchone()
        assert event is not None
        assert json.loads(event["payload"])["run_id"] == run_id
    finally:
        conn.close()


def test_record_progress_is_idempotent_for_same_receipt(monkeypatch, tmp_path):
    _worker_env(monkeypatch, tmp_path)
    from tools import kanban_tools as kt

    assert json.loads(kt._handle_record_progress({"materials": GOOD}))["ok"] is True
    assert json.loads(kt._handle_record_progress({"materials": GOOD}))["ok"] is True


def test_record_progress_refuses_without_active_run(monkeypatch, tmp_path):
    _worker_env(monkeypatch, tmp_path)
    monkeypatch.delenv("HERMES_KANBAN_RUN_ID")
    from tools import kanban_tools as kt

    payload = json.loads(kt._handle_record_progress({"materials": GOOD}))
    assert "error" in payload
    assert "no active run" in payload["error"]


def test_record_progress_refuses_foreign_task(monkeypatch, tmp_path):
    _worker_env(monkeypatch, tmp_path)
    from tools import kanban_tools as kt

    payload = json.loads(
        kt._handle_record_progress({"task_id": "t_foreign", "materials": GOOD})
    )
    assert "error" in payload
    assert "refusing to mutate" in payload["error"]


def test_record_progress_rejects_bad_materials(monkeypatch, tmp_path):
    _worker_env(monkeypatch, tmp_path)
    from tools import kanban_tools as kt

    payload = json.loads(kt._handle_record_progress({"materials": "nope"}))
    assert "error" in payload
    assert "materials must be an object" in payload["error"]
