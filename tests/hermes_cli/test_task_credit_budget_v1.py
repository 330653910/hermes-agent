"""Positive/negative tests for task-level hard credit budget protection.

Covers contract parsing, worst-case pre-call reservation, actual deduction
reconciliation, retry/concurrency persistence, CodeBuddy log deduplication,
dispatcher spawn gate, and ACP client pre-request fail-closed behavior.
"""

from __future__ import annotations

import json
import os
from datetime import datetime
import subprocess
import time
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import task_credit_budget as tcb


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def test_parse_task_credit_cap():
    assert tcb.parse_task_credit_cap("credit_cap=10\n") == (10.0, 1.0)
    assert tcb.parse_task_credit_cap("credit_cap=7.5 credit_worst_case_per_call=0.75") == (7.5, 0.75)
    assert tcb.parse_task_credit_cap("no cap here") == (None, 1.0)
    with pytest.raises(tcb.TaskCreditCapError):
        tcb.parse_task_credit_cap("credit_cap=0")


def test_reserve_call_hard_cap_positive_and_negative(tmp_path):
    state = tmp_path / "budget.json"
    for _ in range(10):
        s = tcb.reserve_call(cap=10.0, worst_case=1.0, state_path=state)
        assert s["calls"] >= 1
    final = tcb.read_state(state)
    assert final["calls"] == 10
    assert final["reserved"] == 10.0
    with pytest.raises(tcb.TaskCreditCapError, match="TASK_CREDIT_CAP_REACHED"):
        tcb.reserve_call(cap=10.0, worst_case=1.0, state_path=state)
    assert tcb.read_state(state)["calls"] == 10


def test_reserve_call_actual_deduction_blocks_before_dispatch(tmp_path):
    state = tmp_path / "budget.json"
    tcb._write_state(state, {
        "cap": 10.0, "worst_case_per_call": 1.0, "max_calls": 10,
        "calls": 2, "reserved": 2.0, "actual": 9.5,
    })
    with pytest.raises(tcb.TaskCreditCapError, match="TASK_CREDIT_CAP_REACHED"):
        tcb.reserve_call(cap=10.0, worst_case=1.0, state_path=state)
    assert tcb.read_state(state)["calls"] == 2


def test_read_actual_credits_dedupes_and_filters_cwd(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    day = tmp_path / ".codebuddy" / "logs" / "2026-12-28"
    day.mkdir(parents=True)
    (day / "task_a__1111.log").write_text(
        "[12/28/2026, 8:39:34 PM] [SessionManager][credit] Credit received: rootRequestId=req1, source=raw_model_stream_event, credit=0.11\n"
        "[12/28/2026, 8:39:34 PM] [SessionManager][credit] Credit received: rootRequestId=req1, source=response_done, credit=0.11\n"
        "[12/28/2026, 8:39:35 PM] [SessionManager][credit] Credit received: rootRequestId=req2, source=response_done, credit=0.5\n",
        encoding="utf-8",
    )
    (day / "task_b__2222.log").write_text(
        "[12/28/2026, 8:39:36 PM] [SessionManager][credit] Credit received: rootRequestId=req3, source=response_done, credit=9.0\n",
        encoding="utf-8",
    )
    assert tcb.read_actual_credits(cwd="/some/worktree/task_a") == pytest.approx(0.61)
    assert tcb.read_actual_credits(cwd="/some/worktree/task_b") == pytest.approx(9.0)


def test_dispatcher_spawn_sets_budget_env_and_blocks_exhausted(kanban_home, tmp_path, monkeypatch):
    primary = tmp_path / "primary"
    primary.mkdir()
    subprocess.run(["git", "init", "-q", str(primary)], check=True)
    subprocess.run(["git", "-C", str(primary), "config", "user.email", "t@e.invalid"], check=True)
    subprocess.run(["git", "-C", str(primary), "config", "user.name", "T"], check=True)
    (primary / "README.md").write_text("x\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(primary), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(primary), "commit", "-q", "-m", "init"], check=True)

    captured = {}

    def fake_popen(cmd, **kwargs):
        captured["env"] = kwargs["env"]
        import types
        return types.SimpleNamespace(pid=999999)

    with kb.connect() as conn:
        t = kb.create_task(
            conn,
            title="capped",
            workspace_kind="worktree",
            workspace_path=str(primary),
            assignee="shared",
            body="WHO: test\nGOAL: test\nPASS: test\ncredit_cap=10\n",
        )
        task = kb.get_task(conn, t)
        workspace = kb.resolve_workspace(task)
        import subprocess as sp
        monkeypatch.setattr(sp, "Popen", fake_popen)
        kb._default_spawn(task, str(workspace), board="default")
        assert captured["env"]["HERMES_TASK_CREDIT_CAP"] == "10.0"
        assert captured["env"]["HERMES_TASK_CREDIT_BUDGET_FILE"].endswith(f"{t}.json")
        # Simulate exhausted persisted budget for a retry / concurrent attempt.
        state_path = Path(captured["env"]["HERMES_TASK_CREDIT_BUDGET_FILE"])
        tcb._write_state(state_path, {
            "cap": 10.0, "worst_case_per_call": 1.0, "max_calls": 10,
            "calls": 10, "reserved": 10.0, "actual": 7.0,
        })
        with pytest.raises(RuntimeError, match="TASK_CREDIT_CAP_EXHAUSTED"):
            kb._default_spawn(task, str(workspace), board="default")


def test_acp_client_fails_closed_before_subprocess_when_cap_exhausted(monkeypatch, tmp_path):
    from agent import copilot_acp_client as cac

    state = tmp_path / "budget.json"
    tcb._write_state(state, {
        "cap": 2.0, "worst_case_per_call": 1.0, "max_calls": 2,
        "calls": 2, "reserved": 2.0, "actual": 1.5,
    })
    monkeypatch.setenv("HERMES_TASK_CREDIT_CAP", "2")
    monkeypatch.setenv("HERMES_TASK_CREDIT_BUDGET_FILE", str(state))
    monkeypatch.setenv("HERMES_TASK_START_TS", str(time.time()))
    client = cac.CopilotACPClient(base_url="acp://copilot", default_model="hy4.1-flash")
    # If the budget hook did not fail closed, this would try to spawn codebuddy.
    monkeypatch.setattr(cac.subprocess, "Popen", lambda *a, **k: pytest.fail("ACP subprocess must not launch"))
    with pytest.raises(tcb.TaskCreditCapError, match="TASK_CREDIT_CAP_REACHED"):
        client._run_prompt(" Reply with exactly: OK ", timeout_seconds=5, model="hy4.1-flash")


def test_round_cap_covers_cross_profile_concurrency_and_retries(kanban_home, tmp_path):
    decl = tcb.round_cap_state_path()
    decl.parent.mkdir(parents=True, exist_ok=True)
    decl.write_text(json.dumps({
        "schema": "AROVA-ROUND-CREDIT-CAP-V1", "cap": 20.0,
        "worst_case_per_call": 1.0, "started_at": time.time(),
        "expires_at": time.time() + 3600, "label": "owner-l2-round",
    }), encoding="utf-8")
    assert tcb.check_round_cap_available() is True
    for _ in range(20):
        assert tcb.reserve_round_call()["calls"] >= 1
    assert tcb.check_round_cap_available() is False
    with pytest.raises(tcb.TaskCreditCapError, match="TASK_CREDIT_CAP_REACHED"):
        tcb.reserve_round_call()
    # Spawning another CodeBuddy/copilot-acp task must also be refused before
    # launch: that is the only path that can consume the paid round credits.
    with kb.connect() as conn:
        other = kb.create_task(
            conn, title="other-round-task", workspace_kind="dir",
            workspace_path=str(tmp_path), assignee="tencent-hy41-flash-paid",
            body="GOAL: x\n",
        )
        task = kb.get_task(conn, other)
    with pytest.raises(RuntimeError, match="ROUND_CREDIT_CAP_EXHAUSTED"):
        kb._default_spawn(task, str(tmp_path), board="default")
    # Free lanes (OpenCode/xfyun and the x0.00 hy4.1-flash SKU) cannot consume
    # those paid credits: the exhausted paid round cap must not serialize them.
    with kb.connect() as conn:
        free = kb.create_task(
            conn, title="free-round-task", workspace_kind="dir",
            workspace_path=str(tmp_path), assignee="b05-iceman-worker",
            body="GOAL: x\nbilling_policy=FREE_ONLY\n",
        )
        free_task = kb.get_task(conn, free)
    # The pre-spawn paid cap gate must NOT reject either free lane.
    import unittest.mock as _mock
    for profile in ("b05-iceman-worker", "tencent-hy41-flash"):
        with kb.connect() as conn:
            free = kb.create_task(
                conn, title=f"free-round-task-{profile}", workspace_kind="dir",
                workspace_path=str(tmp_path), assignee=profile,
                body="GOAL: x\nbilling_policy=FREE_ONLY\n",
            )
            free_task = kb.get_task(conn, free)
        with _mock.patch.object(kb.subprocess, "Popen", side_effect=RuntimeError("POPEN_REACHED")):
            with pytest.raises(RuntimeError) as exc:
                kb._default_spawn(free_task, str(tmp_path), board="default")
        assert "ROUND_CREDIT_CAP_EXHAUSTED" not in str(exc.value)


def test_round_cap_blocks_acp_before_subprocess(monkeypatch, tmp_path):
    from agent import copilot_acp_client as cac

    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    decl = tcb.round_cap_state_path()
    decl.parent.mkdir(parents=True, exist_ok=True)
    tcb._write_state(decl, {
        "schema": "AROVA-ROUND-CREDIT-CAP-V1", "cap": 20.0,
        "worst_case_per_call": 1.0, "started_at": time.time(),
        "expires_at": time.time() + 3600,
    })
    tcb._write_state(tcb.round_budget_state_path(), {
        "cap": 20.0, "worst_case_per_call": 1.0, "max_calls": 20,
        "calls": 20, "reserved": 20.0, "actual": 12.0,
    })
    client = cac.CopilotACPClient(base_url="acp://copilot", default_model="hy4.1-flash-paid")
    monkeypatch.setattr(cac.subprocess, "Popen", lambda *a, **k: pytest.fail("ACP subprocess must not launch"))
    with pytest.raises(tcb.TaskCreditCapError, match="TASK_CREDIT_CAP_REACHED"):
        client._run_prompt(" Reply with exactly: OK ", timeout_seconds=5, model="hy4.1-flash-paid")


def test_round_cap_does_not_block_free_hy41_sku(monkeypatch, tmp_path):
    from agent import copilot_acp_client as cac

    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    decl = tcb.round_cap_state_path()
    decl.parent.mkdir(parents=True, exist_ok=True)
    tcb._write_state(decl, {
        "schema": "AROVA-ROUND-CREDIT-CAP-V1", "cap": 20.0,
        "worst_case_per_call": 1.0, "started_at": time.time(),
        "expires_at": time.time() + 3600,
    })
    tcb._write_state(tcb.round_budget_state_path(), {
        "cap": 20.0, "worst_case_per_call": 1.0, "max_calls": 20,
        "calls": 20, "reserved": 20.0, "actual": 12.0,
    })
    client = cac.CopilotACPClient(base_url="acp://copilot", default_model="hy4.1-flash")
    def _boom(*args, **kwargs):
        raise RuntimeError("POPEN_REACHED")
    monkeypatch.setattr(cac.subprocess, "Popen", _boom)
    with pytest.raises(RuntimeError) as exc:
        client._run_prompt(" Reply with exactly: OK ", timeout_seconds=5, model="hy4.1-flash")
    assert "TASK_CREDIT_CAP_REACHED" not in str(exc.value)


def test_read_actual_credits_filters_by_line_timestamp(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    day = tmp_path / ".codebuddy" / "logs" / time.strftime("%Y-%m-%d")
    day.mkdir(parents=True)
    window_start = time.time() - 600
    old_ts = datetime.fromtimestamp(window_start - 3600).strftime("%m/%d/%Y, %I:%M:%S %p.000")
    new_ts = datetime.fromtimestamp(time.time() - 60).strftime("%m/%d/%Y, %I:%M:%S %p.000")
    (day / "task_a__1111.log").write_text(
        f"[{old_ts}] [SessionManager][credit] Credit received: rootRequestId=old, source=response_done, credit=14.88\n"
        f"[{new_ts}] [SessionManager][credit] Credit received: rootRequestId=new, source=response_done, credit=0.5\n",
        encoding="utf-8",
    )
    assert tcb.read_actual_credits(cwd="/some/worktree/task_a", since_ts=window_start) == pytest.approx(0.5)


def test_spawn_budget_state_is_shared_across_profiles(kanban_home, tmp_path, monkeypatch):
    primary = tmp_path / "primary"
    primary.mkdir()
    subprocess.run(["git", "init", "-q", str(primary)], check=True)
    subprocess.run(["git", "-C", str(primary), "config", "user.email", "t@e.invalid"], check=True)
    subprocess.run(["git", "-C", str(primary), "config", "user.name", "T"], check=True)
    (primary / "README.md").write_text("x\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(primary), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(primary), "commit", "-q", "-m", "init"], check=True)
    captured = {}

    def fake_popen(cmd, **kwargs):
        captured["env"] = kwargs["env"]
        import types
        return types.SimpleNamespace(pid=999999)

    with kb.connect() as conn:
        t = kb.create_task(
            conn, title="capped", workspace_kind="worktree",
            workspace_path=str(primary), assignee="shared",
            body="WHO: test\nGOAL: test\nPASS: test\ncredit_cap=20\n",
        )
        task = kb.get_task(conn, t)
        import subprocess as sp
        monkeypatch.setattr(sp, "Popen", fake_popen)
        kb._default_spawn(task, str(primary), board="default")
        state_path = Path(captured["env"]["HERMES_TASK_CREDIT_BUDGET_FILE"])
        # Root-scoped state is shared across L1/L2 profiles rather than split.
        assert state_path == tcb.budget_state_path(None, t)
        assert state_path != tcb.budget_state_path(
            kanban_home / "profiles" / "tencent-hy41-flash-paid", t
        )
        tcb._write_state(state_path, {
            "cap": 20.0, "worst_case_per_call": 1.0, "max_calls": 20,
            "calls": 20, "reserved": 20.0, "actual": 15.0,
        })
        with pytest.raises(RuntimeError, match="TASK_CREDIT_CAP_EXHAUSTED"):
            kb._default_spawn(task, str(primary), board="default")
