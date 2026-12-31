"""Tests for the worker→gateway spawn guard (2026-12-04 incident).

A construction worker ran ``hermes gateway run --replace`` as a self-test.
The flag replaced the live gateway and every in-flight order failed. The
guard makes the refusal mechanical: worker lineage (env stamp, worker pid
in the process ancestry, kanban workspace cwd) aborts the start with
EX_CONFIG(78) before any lock, pid file or socket is touched.
"""
from __future__ import annotations

import os
import sys

import pytest


@pytest.fixture()
def guard(monkeypatch, tmp_path):
    for mod in list(sys.modules.keys()):
        if mod.startswith("hermes_cli.worker_guard"):
            del sys.modules[mod]
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.delenv("HERMES_GATEWAY_SUPERVISOR", raising=False)
    monkeypatch.delenv("HERMES_GATEWAY_GUARD_DISABLE", raising=False)
    for marker in (
        "HERMES_KANBAN_TASK",
        "HERMES_KANBAN_RUN_ID",
        "HERMES_KANBAN_CLAIM_LOCK",
        "HERMES_WORKER_SANDBOX",
    ):
        monkeypatch.delenv(marker, raising=False)
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "missing.db"))
    monkeypatch.chdir(tmp_path)
    from hermes_cli import worker_guard

    return worker_guard


def test_refuses_with_worker_env_marker(guard):
    os.environ["HERMES_KANBAN_TASK"] = "t_deadbeef"
    os.environ["HERMES_WORKER_SANDBOX"] = "1"
    with pytest.raises(SystemExit) as exc:
        guard.guard_production_gateway(replace=True)
    assert exc.value.code == guard.GUARD_EXIT_CODE


def test_refusal_is_written_to_audit_log(guard, tmp_path):
    os.environ["HERMES_KANBAN_TASK"] = "t_deadbeef"
    with pytest.raises(SystemExit):
        guard.guard_production_gateway(replace=True)
    log = tmp_path / "logs" / "gateway-guard.log"
    assert log.exists()
    body = log.read_text(encoding="utf-8")
    assert "GATEWAY_WORKER_SPAWN_DENIED" in body
    assert "t_deadbeef" in body


def test_supervisor_start_is_allowed_and_logged(guard, tmp_path):
    os.environ["HERMES_GATEWAY_SUPERVISOR"] = "1"
    os.environ["HERMES_KANBAN_TASK"] = "t_deadbeef"  # supervisor wins
    guard.guard_production_gateway(replace=True)
    body = (tmp_path / "logs" / "gateway-guard.log").read_text(encoding="utf-8")
    assert "GATEWAY_SUPERVISOR_START" in body


def test_clean_shell_is_allowed(guard):
    guard.guard_production_gateway(replace=False)


def test_explicit_disable_is_honoured(guard):
    os.environ["HERMES_KANBAN_TASK"] = "t_deadbeef"
    os.environ["HERMES_GATEWAY_GUARD_DISABLE"] = "1"
    guard.guard_production_gateway(replace=True)


def test_worker_pid_in_ancestry_is_refused(guard, tmp_path, monkeypatch):
    """Ancestry is checked against the live worker pids in the board DB.

    ``ps`` is unavailable inside some sandboxes, so the ppid walk is
    stubbed here; the DB matching logic itself is the thing under test.
    """
    os.environ.pop("HERMES_KANBAN_TASK", None)
    db = tmp_path / "kanban.db"
    import sqlite3

    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE task_runs (status TEXT, worker_pid INTEGER)"
    )
    conn.execute("INSERT INTO task_runs VALUES ('running', ?)", (os.getppid(),))
    conn.commit()
    conn.close()
    os.environ["HERMES_KANBAN_DB"] = str(db)

    calls = {"n": 0}

    def fake_parent(pid):
        calls["n"] += 1
        return os.getppid() if calls["n"] == 1 else 1

    monkeypatch.setattr(guard, "_parent_pid", fake_parent)
    os.environ["HERMES_KANBAN_DB"] = str(db)
    with pytest.raises(SystemExit) as exc:
        guard.guard_production_gateway(replace=True)
    assert exc.value.code == guard.GUARD_EXIT_CODE
