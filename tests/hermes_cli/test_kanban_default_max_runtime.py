"""Default max-runtime bound for running tasks without an explicit limit.

A3 (2026-12-31): ``enforce_max_runtime`` previously only enforced the
per-task ``max_runtime_seconds``, so a wedged worker could hold a scarce
dispatch slot indefinitely (a real 6h+ Run on 2026-12-31 starved the
dispatcher of its only healthy pool). These tests pin the new default
bound: 4h, env-overridable, ``0`` disables it, explicit per-task values
always win, and timed-out tasks drop back to ``ready`` (the same
lossless-continuation contract as explicit limits).
"""

from __future__ import annotations

import time

import pytest

from hermes_cli import kanban_db as kb

DEFAULT_LIMIT_SECONDS = 14400
ENV_VAR = "AROVA_KANBAN_DEFAULT_MAX_RUNTIME_SECONDS"


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "kanban").mkdir(parents=True)
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.delenv(ENV_VAR, raising=False)
    return home


def _running_unlimited_task(conn, host, *, age_seconds):
    task = kb.create_task(conn, title="unlimited", assignee="a")
    kb.claim_task(conn, task, claimer=f"{host}:w")
    started = int(time.time()) - age_seconds
    run_id = kb.latest_run(conn, task).id
    conn.execute(
        "UPDATE tasks SET started_at = ?, worker_pid = ? WHERE id = ?",
        (started, 999999, task),
    )
    conn.execute(
        "UPDATE task_runs SET started_at = ?, worker_pid = ? WHERE id = ?",
        (started, 999999, run_id),
    )
    return task


def test_default_bound_times_out_unlimited_task(kanban_home, monkeypatch):
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: False)
    with kb.connect() as conn:
        host = kb._claimer_id().split(":", 1)[0]
        task = _running_unlimited_task(
            conn, host, age_seconds=DEFAULT_LIMIT_SECONDS + 60
        )
        timed_out = kb.enforce_max_runtime(
            conn, signal_fn=lambda _pid, _sig: None
        )
        assert timed_out == [task]
        assert kb.get_task(conn, task).status == "ready"


def test_default_bound_spares_fresh_unlimited_task(kanban_home, monkeypatch):
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: False)
    with kb.connect() as conn:
        host = kb._claimer_id().split(":", 1)[0]
        task = _running_unlimited_task(conn, host, age_seconds=60)
        timed_out = kb.enforce_max_runtime(
            conn, signal_fn=lambda _pid, _sig: None
        )
        assert timed_out == []
        assert kb.get_task(conn, task).status == "running"


def test_env_zero_disables_default_bound(kanban_home, monkeypatch):
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: False)
    monkeypatch.setenv(ENV_VAR, "0")
    with kb.connect() as conn:
        host = kb._claimer_id().split(":", 1)[0]
        task = _running_unlimited_task(
            conn, host, age_seconds=DEFAULT_LIMIT_SECONDS + 3600
        )
        timed_out = kb.enforce_max_runtime(
            conn, signal_fn=lambda _pid, _sig: None
        )
        assert timed_out == []
        assert kb.get_task(conn, task).status == "running"


def test_env_override_shrinks_default_bound(kanban_home, monkeypatch):
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: False)
    monkeypatch.setenv(ENV_VAR, "30")
    with kb.connect() as conn:
        host = kb._claimer_id().split(":", 1)[0]
        task = _running_unlimited_task(conn, host, age_seconds=60)
        timed_out = kb.enforce_max_runtime(
            conn, signal_fn=lambda _pid, _sig: None
        )
        assert timed_out == [task]
        assert kb.get_task(conn, task).status == "ready"


def test_explicit_per_task_limit_still_wins(kanban_home, monkeypatch):
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: False)
    with kb.connect() as conn:
        host = kb._claimer_id().split(":", 1)[0]
        task = kb.create_task(
            conn, title="explicit", assignee="a", max_runtime_seconds=10
        )
        kb.claim_task(conn, task, claimer=f"{host}:w")
        started = int(time.time()) - 20
        run_id = kb.latest_run(conn, task).id
        conn.execute(
            "UPDATE tasks SET started_at = ?, worker_pid = ? WHERE id = ?",
            (started, 999999, task),
        )
        conn.execute(
            "UPDATE task_runs SET started_at = ?, worker_pid = ? WHERE id = ?",
            (started, 999999, run_id),
        )
        timed_out = kb.enforce_max_runtime(
            conn, signal_fn=lambda _pid, _sig: None
        )
        assert timed_out == [task]
        assert kb.get_task(conn, task).status == "ready"
