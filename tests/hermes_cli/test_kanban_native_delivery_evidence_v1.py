"""By-design structured delivery evidence at the native completion gate.

One capture produces a canonical machine-readable receipt, a durable
acceptance audit payload and closing-run metadata. Bare PASS / short SHA /
worker self-report never become complete delivery evidence.
"""
from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_delivery as delivery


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


def _git(root, *args):
    return subprocess.run(
        ["git", "-C", str(root), *args], check=True,
        capture_output=True, text=True,
    ).stdout.strip()


def test_extract_test_tally_is_strict_and_runner_bound():
    py_ok = "Ran 12 tests in 0.04s\n\nOK\n"
    assert delivery.extract_test_tally(["python3", "t.py"], py_ok)["tally"] == "12/12"
    assert delivery.extract_test_tally(["python3", "t.py"], "12 passed in 0.1s")["tally"] == "12/12"
    assert delivery.extract_test_tally(["python3", "t.py"], "Ran 12 tests\n\nFAILED (failures=1)") is None
    assert delivery.extract_test_tally(["python3", "t.py"], "PASS 12/12") is None
    node_ok = "ℹ tests 7\nℹ pass 7\nℹ fail 0\n"
    assert delivery.extract_test_tally(["node", "--test", "a.test.mjs"], node_ok)["tally"] == "7/7"
    assert delivery.extract_test_tally(["node", "--test", "a.test.mjs"], "ℹ tests 7\nℹ pass 6\nℹ fail 1\n") is None
    vitest_ok = " Test Files  2 passed (2)\n      Tests  18 passed (18)\n"
    assert delivery.extract_test_tally(["vitest", "run"], vitest_ok)["tally"] == "18/18"
    assert delivery.extract_test_tally(["vitest", "run"], "PASS 18/18") is None


def test_canonical_delivery_receipt_fail_closed_and_complete():
    sha = "a" * 40
    acceptance = {
        "gate": "passed",
        "command": ["python3", "test_ok.py"],
        "commands": [["python3", "test_ok.py"]],
        "tests": {"status": "passed", "commands": [["python3", "test_ok.py"]]},
        "publish": {"publish": "MAIN", "status": "published", "sha": sha,
                    "published_at": "2026-12-29T15:00:00+08:00"},
        "tested_main_commit": sha,
        "tested_native_task": "t_abcdef12",
        "test_tally": {"passed": 12, "failed": 0, "total": 12,
                       "tally": "12/12", "exit_code": 0, "source": "unittest.Ran+OK"},
    }
    body = (
        "order_id=b0-direct-cafe1234\noutcome_ref=B0.5-F5\n"
        "gap_key=delivery-evidence-consumer-consistency-v1\n"
        "contract_hash=abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789\n"
        "milestone=B0.5-F5\nPASS: python3 test_ok.py\n"
    )
    receipt = kb._canonical_delivery_receipt(acceptance, "t_abcdef12", 2627, body)
    assert receipt == (
        f"publish_ref=refs/heads/main|publish_commit={sha}"
        "|publish_at=2026-12-29T15:00:00+08:00|test=PASS:12/12"
        "|order_id=b0-direct-cafe1234|run_id=2627"
        "|evidence_source=native.acceptance_passed.run_2627"
    )
    evidence = kb._delivery_evidence_record(acceptance, "t_abcdef12", 2627, body,
                                            {"changed_files": ["a.py"], "remaining_gap": "NONE"})
    assert evidence["schema"] == "AROVA-NATIVE-DELIVERY-EVIDENCE-V1"
    assert evidence["task_id"] == "t_abcdef12" and evidence["run_id"] == 2627
    assert evidence["order_id"] == "b0-direct-cafe1234" and evidence["outcome_ref"] == "B0.5-F5"
    assert evidence["gap_key"] == "delivery-evidence-consumer-consistency-v1"
    assert evidence["contract_version"] == "abcdef0123456789" * 4
    assert evidence["milestone"] == "B0.5-F5"
    assert evidence["publish_commit"] == sha and evidence["ancestry"] == "ANCESTOR"
    assert evidence["test_command"] == "python3 test_ok.py"
    assert evidence["exit_code"] == 0 and evidence["test_tally"] == "12/12"
    assert evidence["passed"] == 12 and evidence["failed"] == 0 and evidence["total"] == 12
    assert evidence["changed_paths"] == ["a.py"] and evidence["remaining_gap"] == "NONE"

    # Negative: no tally -> explicit gate provenance, never invented count.
    no_tally = {**acceptance, "test_tally": None}
    assert "test=PASS:GATE_RUN_2627" in kb._canonical_delivery_receipt(no_tally, "t_abcdef12", 2627, body)
    assert kb._delivery_evidence_record(no_tally, "t_abcdef12", 2627, body, None)["test_tally"] == "UNKNOWN"
    # Negative: mismatch identity, short SHA, bare self-report, partial tally.
    assert kb._canonical_delivery_receipt(acceptance, "t_other1234", 2627, body) is None
    assert kb._canonical_delivery_receipt({**acceptance, "test_tally": {**acceptance["test_tally"], "tally": "11/12", "passed": 11}},
                                          "t_abcdef12", 2627, body) is None
    assert kb._canonical_delivery_receipt({**acceptance, "tested_main_commit": "a" * 12},
                                          "t_abcdef12", 2627, body) is None
    assert kb._canonical_delivery_receipt({**acceptance, "gate": "no_declared_test"},
                                          "t_abcdef12", 2627, body) is None


def test_complete_task_persists_one_canonical_evidence_capture(conn, tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "init", "-q", "--bare", str(remote)], check=True)
    root = tmp_path / "ws"
    subprocess.run(["git", "clone", "-q", str(remote), str(root)], check=True)
    _git(root, "config", "user.email", "evidence@example.test")
    _git(root, "config", "user.name", "evidence-test")
    (root / "test_ok.py").write_text("import unittest\nclass T(unittest.TestCase):\n    def test_one(self):\n        self.assertTrue(True)\n")
    _git(root, "add", "-A")
    _git(root, "-c", "commit.gpgsign=false", "commit", "-q", "-m", "baseline")
    tid = kb.create_task(
        conn, title="canonical delivery", assignee="worker-a",
        body=("order_id=b0-direct-canonical1\noutcome_ref=B0.5-F5\n"
              "PASS: python3 test_ok.py\nallowed_paths=test_ok.py\npublish=MAIN\n"),
        workspace_kind="worktree", workspace_path=str(root),
    )
    sha = _git(root, "rev-parse", "HEAD")
    _git(root, "-c", "commit.gpgsign=false", "commit", "-q", "--amend",
         "-m", f"delivery\n\nB05-Task: {tid}\n")
    sha = _git(root, "rev-parse", "HEAD")
    _git(root, "push", "-q", "origin", "HEAD:refs/heads/main")
    _git(root, "update-ref", "refs/remotes/origin/main", sha)
    monkeypatch.setattr(delivery, "_runtime_cache_state", lambda argv, r: {"runtime": "stub"})
    monkeypatch.setattr(delivery, "run_declared_tests",
                        lambda w, argv, **kw: (True, "passed", "Ran 1 test in 0.01s\n\nOK\n"))
    claimed = kb.claim_task(conn, tid)
    assert kb.complete_task(
        conn, tid, result="worker prose", expected_run_id=claimed.current_run_id,
        metadata={"changed_files": ["test_ok.py"], "remaining_gap": "NONE"},
    )
    row = conn.execute("SELECT result, body FROM tasks WHERE id=?", (tid,)).fetchone()
    assert f"publish_commit={sha}" in row["result"]
    assert "test=PASS:1/1" in row["result"]
    assert f"run_id={claimed.current_run_id}" in row["result"]
    assert "evidence_source=native.acceptance_passed.run_" in row["result"]
    assert row["result"].startswith("worker prose\n")
    ev = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind='acceptance_passed'", (tid,)
    ).fetchone()
    assert ev is not None
    payload = json.loads(ev["payload"])
    assert payload["delivery_evidence"]["test_tally"] == "1/1"
    assert payload["delivery_evidence"]["publish_commit"] == sha
    assert payload["delivery_evidence"]["order_id"] == "b0-direct-canonical1"
    run = conn.execute("SELECT metadata FROM task_runs WHERE id=?", (claimed.current_run_id,)).fetchone()
    assert json.loads(run["metadata"])["delivery_evidence"]["test_tally"] == "1/1"
