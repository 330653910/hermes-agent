"""Delivery acceptance, workspace protection and clock-free retry policy.

Three pieces of the B0.5 construction chain are now native:

* a card may not close unless its own contract's declared test really ran
  and passed in the card's workspace (``kanban_delivery``),
* a task worktree is locked against ``git worktree prune`` and re-registered
  in place when its admin dir is already gone — without touching the files,
* honestly-blocked cards return to the queue by cause and hard cap, never by
  an elapsed-time window that resets the counter.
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


# --- contract -> command ---------------------------------------------------


def test_python_test_declared_in_pass_is_used():
    body = (
        "GOAL: fix the readback\n"
        "PASS: python3 scripts/test_heartbeat_readback.py；真实读回通过\n"
        "allowed_paths=scripts/arova-x.mjs,scripts/test_heartbeat_readback.py\n"
    )
    assert delivery.declared_test_argv(body) == [
        "python3", "scripts/test_heartbeat_readback.py"
    ]


def test_node_test_declared_in_pass_is_used():
    body = (
        "PASS: node --experimental-strip-types --test scripts/a.test.mjs\n"
        "allowed_paths=scripts/a.mjs,scripts/a.test.mjs\n"
    )
    assert delivery.declared_test_argv(body) == [
        "node", "--experimental-strip-types", "--test", "scripts/a.test.mjs"
    ]


def test_read_only_contract_declares_no_test():
    body = (
        "GOAL: 只读核收 blocked reason\n"
        "PASS: 归因核实且设计态阻塞被正确识别，不解除该阻塞。\n"
        "allowed_paths=integrations/hermes-agent/\n"
    )
    assert delivery.declared_test_argv(body) is None


def test_traversal_and_unsafe_tokens_are_refused():
    body = "PASS: python3 ../../etc/test_pass.py\n"
    assert delivery.declared_test_argv(body) is None


def test_passing_run_requires_reported_tests():
    assert delivery.observed_passing_run(
        ["python3"], "Ran 3 tests in 0.1s\n\nOK\n"
    )
    assert not delivery.observed_passing_run(["python3"], "Ran 0 tests in 0.0s\n\nOK\n")
    assert not delivery.observed_passing_run(["python3"], "2 failed, 3 passed in 0.1s")
    assert delivery.observed_passing_run(
        ["node", "--test"], "\u2139 tests 4\n\u2139 pass 4\n\u2139 fail 0\n"
    )
    assert not delivery.observed_passing_run(
        ["node", "--test"], "\u2139 tests 1\n\u2139 pass 0\n\u2139 fail 1\n"
    )
    # A PASS requires a complete, internally consistent Node summary.
    assert delivery.observed_passing_run(
        ["/opt/homebrew/bin/node", "--test"],
        "\u2139 tests 4\n\u2139 pass 4\n\u2139 fail 0\n"
        "\u2139 cancelled 0\n\u2139 skipped 0\n\u2139 todo 0\n",
    )
    assert not delivery.observed_passing_run(
        ["node", "--test"], "\u2139 pass 4\n\u2139 fail 0\n"
    )
    assert not delivery.observed_passing_run(
        ["node", "--test"], "\u2139 tests 5\n\u2139 pass 4\n\u2139 fail 0\n"
    )
    assert not delivery.observed_passing_run(
        ["node", "--test"], "\u2139 tests 4\n\u2139 pass 4\n\u2139 fail 0\n"
        "\u2139 skipped 1\n"
    )
    assert not delivery.observed_passing_run(
        ["node", "--test"], "\u2139 tests 4\n\u2139 tests 5\n"
        "\u2139 pass 4\n\u2139 fail 0\n"
    )


def test_run_declared_tests_executes_in_workspace(tmp_path):
    ws = tmp_path / "ws"
    (ws / "scripts").mkdir(parents=True)
    (ws / "scripts" / "test_ok.py").write_text(
        "import unittest\n\n"
        "class T(unittest.TestCase):\n"
        "    def test_one(self):\n"
        "        self.assertTrue(True)\n",
        encoding="utf-8",
    )
    ok, code, out = delivery.run_declared_tests(
        ws, ["python3", "scripts/test_ok.py"], timeout_seconds=120
    )
    assert ok, out
    assert code == "passed"

    (ws / "scripts" / "test_bad.py").write_text(
        "import unittest\n\n"
        "class T(unittest.TestCase):\n"
        "    def test_one(self):\n"
        "        self.assertEqual(1, 2)\n",
        encoding="utf-8",
    )
    ok, code, out = delivery.run_declared_tests(
        ws, ["python3", "scripts/test_bad.py"], timeout_seconds=120
    )
    assert not ok
    assert code == "tests_failed"


def test_completion_is_refused_when_declared_test_fails(conn, tmp_path, monkeypatch):
    ws = tmp_path / "ws2"
    ws.mkdir()
    (ws / "test_bad.py").write_text(
        "import unittest\n\n"
        "class T(unittest.TestCase):\n"
        "    def test_one(self):\n"
        "        raise AssertionError('boom')\n",
        encoding="utf-8",
    )
    tid = kb.create_task(
        conn, title="gated", assignee="worker-a",
        body="PASS: python3 test_bad.py\nallowed_paths=test_bad.py\n",
        workspace_kind="dir", workspace_path=str(ws),
    )
    claimed = kb.claim_task(conn, tid)
    assert claimed is not None
    with pytest.raises(kb.DeliveryEvidenceError):
        kb.complete_task(
            conn, tid, result="done", expected_run_id=claimed.current_run_id
        )
    row = conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()
    assert row["status"] == "running"  # nothing was mutated
    kinds = [
        r["kind"] for r in conn.execute(
            "SELECT kind FROM task_events WHERE task_id = ?", (tid,)
        ).fetchall()
    ]
    assert "completion_blocked_acceptance" in kinds


def test_completion_passes_when_declared_test_passes(conn, tmp_path):
    ws = tmp_path / "ws3"
    ws.mkdir()
    (ws / "test_ok.py").write_text(
        "import unittest\n\n"
        "class T(unittest.TestCase):\n"
        "    def test_one(self):\n"
        "        self.assertTrue(True)\n",
        encoding="utf-8",
    )
    tid = kb.create_task(
        conn, title="passes", assignee="worker-a",
        body="PASS: python3 test_ok.py\nallowed_paths=test_ok.py\n",
        workspace_kind="dir", workspace_path=str(ws),
    )
    claimed = kb.claim_task(conn, tid)
    assert kb.complete_task(
        conn, tid, result="done", expected_run_id=claimed.current_run_id
    )
    row = conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()
    assert row["status"] == "done"


# --- worktree protection ---------------------------------------------------


def _git(cwd: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "-C", str(cwd), *args], capture_output=True, text=True, check=False
    )


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-q")
    _git(root, "config", "user.email", "t@example.com")
    _git(root, "config", "user.name", "t")
    (root / "README.md").write_text("x\n", encoding="utf-8")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "init")
    return root


def test_worktree_is_locked_after_creation(repo, tmp_path):
    target = repo / ".worktrees" / "t_lock"
    kb._ensure_git_worktree(repo, target, "wt/t_lock")
    listing = _git(repo, "worktree", "list", "--porcelain").stdout
    assert "locked" in listing
    # prune (even --force-less global prune) must keep the registration
    _git(repo, "worktree", "prune")
    assert _git(target, "rev-parse", "--git-common-dir").returncode == 0


def test_orphaned_worktree_is_healed_without_touching_files(repo, tmp_path):
    target = repo / ".worktrees" / "t_heal"
    kb._ensure_git_worktree(repo, target, "wt/t_heal")
    keep = target / "delivered.txt"
    keep.write_text("work product\n", encoding="utf-8")
    # Simulate the historical failure: a global prune removed the admin dir.
    _git(repo, "worktree", "unlock", str(target))
    admin = repo / ".git" / "worktrees" / "t_heal"
    for child in sorted(admin.rglob("*"), reverse=True):
        if child.is_file():
            child.unlink()
    for child in sorted(admin.rglob("*"), reverse=True):
        if child.is_dir():
            child.rmdir()
    admin.rmdir()
    assert _git(target, "rev-parse", "--git-common-dir").returncode != 0

    kb._ensure_git_worktree(repo, target, "wt/t_heal")

    assert keep.read_text(encoding="utf-8") == "work product\n"
    assert _git(target, "rev-parse", "--git-common-dir").returncode == 0
    assert "locked" in _git(repo, "worktree", "list", "--porcelain").stdout


# --- clock-free retry policy ----------------------------------------------


def _blocked_task(conn, reason, *, title="blocked card"):
    tid = kb.create_task(conn, title=title, assignee="worker-a")
    kb.claim_task(conn, tid)
    kb.block_task(conn, tid, reason=reason)
    return tid


def test_retryable_block_returns_to_queue_once(conn):
    tid = _blocked_task(
        conn, "worker ended its turn without kanban_complete/kanban_block; x"
    )
    retried = kb.reconcile_retryable_blocks(conn, retry_cap=2)
    assert [r[0] for r in retried] == [tid]
    row = conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()
    assert row["status"] in ("todo", "ready")
    attempts = conn.execute(
        "SELECT COUNT(*) FROM task_events WHERE task_id = ? AND kind = 'retry_scheduled'",
        (tid,),
    ).fetchone()[0]
    assert attempts == 1


def test_same_cause_twice_stops_instead_of_looping(conn):
    tid = _blocked_task(
        conn, "worker ended its turn without kanban_complete/kanban_block; x"
    )
    kb.reconcile_retryable_blocks(conn, retry_cap=5)
    # same cause again after the retry: this must NOT be retried a second time
    conn.execute("UPDATE tasks SET status = 'blocked' WHERE id = ?", (tid,))
    kb._append_event(conn, tid, "blocked", {"reason": (
        "worker ended its turn without kanban_complete/kanban_block; x"
    )})
    with kb.write_txn(conn):
        pass
    retried = kb.reconcile_retryable_blocks(conn, retry_cap=5)
    assert retried == []
    kinds = [
        r["kind"] for r in conn.execute(
            "SELECT kind FROM task_events WHERE task_id = ?", (tid,)
        ).fetchall()
    ]
    assert "retry_cap_exhausted" in kinds


def test_retry_cap_is_hard_not_time_based(conn):
    tid = _blocked_task(conn, "Iteration budget exhausted (300/300)")
    kb.reconcile_retryable_blocks(conn, retry_cap=1)
    conn.execute("UPDATE tasks SET status = 'blocked' WHERE id = ?", (tid,))
    kb._append_event(conn, tid, "blocked", {"reason": "Iteration budget exhausted (300/300)"})
    retried = kb.reconcile_retryable_blocks(conn, retry_cap=1)
    assert retried == []


def test_contract_defect_blocks_are_not_retried(conn):
    tid = _blocked_task(
        conn, "PASS cannot be verified: referenced task t_b02a2ee7 does not exist"
    )
    assert kb.reconcile_retryable_blocks(conn, retry_cap=5) == []
    row = conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()
    assert row["status"] == "blocked"


def test_retry_keeps_card_queued_and_records_target_executor(conn):
    tid = _blocked_task(
        conn, "worker ended its turn without kanban_complete/kanban_block; y",
        title="rotate",
    )
    retried = kb.reconcile_retryable_blocks(conn, retry_cap=2)
    assert retried and retried[0][0] == tid
    row = conn.execute("SELECT assignee FROM tasks WHERE id = ?", (tid,)).fetchone()
    assert row["assignee"]
    payload = json.loads(
        conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? "
            "AND kind = 'retry_scheduled'", (tid,)
        ).fetchone()["payload"]
    )
    assert payload["attempt"] == 1 and payload["cap"] == 2


def test_executor_rotation_skips_the_current_one(monkeypatch):
    monkeypatch.setattr(
        "hermes_cli.profiles.profile_exists", lambda name: name in ("worker-a", "worker-b")
    )
    assert kb._next_executor("worker-a", ["worker-a", "worker-b"]) == "worker-b"
    assert kb._next_executor("worker-a", ["worker-a"]) is None


# --- publish evidence ------------------------------------------------------


def test_publish_requirement_parsed_from_contract():
    assert delivery.publish_requirement("BOUNDARY: 0\npublish=MAIN\n") == "MAIN"
    assert delivery.publish_requirement("publish: pr\n") == "PR"
    assert delivery.publish_requirement("BOUNDARY: 只读\n") is None


def test_publish_main_is_refused_when_commit_never_left_the_workspace(repo, tmp_path):
    target = repo / ".worktrees" / "t_pub"
    kb._ensure_git_worktree(repo, target, "wt/t_pub")
    (target / "x.txt").write_text("delivered\n", encoding="utf-8")
    _git(target, "add", "-A")
    _git(target, "commit", "-q", "-m", "deliver")
    # No origin/main ref in this fixture: we cannot tell, so the gate must not
    # invent a verdict.
    result = delivery.check_publish(str(target), "MAIN")
    assert result["status"] == "skipped_no_origin_main"


def test_publish_main_passes_when_contained(repo, tmp_path):
    target = repo / ".worktrees" / "t_pub2"
    kb._ensure_git_worktree(repo, target, "wt/t_pub2")
    head = _git(target, "rev-parse", "HEAD").stdout.strip()
    _git(repo, "update-ref", "refs/remotes/origin/main", head)
    assert delivery.check_publish(str(target), "MAIN")["status"] == "published"


def test_completion_is_refused_when_required_publish_is_missing(conn, repo, tmp_path):
    target = repo / ".worktrees" / "t_pub3"
    kb._ensure_git_worktree(repo, target, "wt/t_pub3")
    _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    (target / "y.txt").write_text("unpublished\n", encoding="utf-8")
    _git(target, "add", "-A")
    _git(target, "commit", "-q", "-m", "unpublished delivery")
    tid = kb.create_task(
        conn, title="publish gated", assignee="worker-a",
        body="BOUNDARY: publish=MAIN\n",
        workspace_kind="dir", workspace_path=str(target),
    )
    claimed = kb.claim_task(conn, tid)
    with pytest.raises(kb.DeliveryEvidenceError) as err:
        kb.complete_task(
            conn, tid, result="done", expected_run_id=claimed.current_run_id
        )
    assert err.value.code == "not_published"
    row = conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()
    assert row["status"] == "running"


def test_passing_gate_leaves_an_audit_event(conn, tmp_path):
    ws = tmp_path / "ws4"
    ws.mkdir()
    (ws / "test_ok.py").write_text(
        "import unittest\n\n"
        "class T(unittest.TestCase):\n"
        "    def test_one(self):\n"
        "        self.assertTrue(True)\n",
        encoding="utf-8",
    )
    tid = kb.create_task(
        conn, title="audited", assignee="worker-a",
        body="PASS: python3 test_ok.py\n",
        workspace_kind="dir", workspace_path=str(ws),
    )
    claimed = kb.claim_task(conn, tid)
    assert kb.complete_task(
        conn, tid, result="done", expected_run_id=claimed.current_run_id
    )
    kinds = [
        r["kind"] for r in conn.execute(
            "SELECT kind FROM task_events WHERE task_id = ?", (tid,)
        ).fetchall()
    ]
    assert "acceptance_passed" in kinds

# --- exact, short-lived passing-evidence reuse (no persistent state) -------


def _evidence_repo(tmp_path, *, test_path="tests/test_ok.py"):
    root = tmp_path / "evidence-repo"
    root.mkdir()
    _git(root, "init", "-q")
    _git(root, "config", "user.email", "evidence@example.test")
    _git(root, "config", "user.name", "evidence-test")
    test_file = root / test_path
    test_file.parent.mkdir(parents=True, exist_ok=True)
    test_file.write_text(
        "import unittest\n\n"
        "class T(unittest.TestCase):\n"
        "    def test_one(self):\n"
        "        self.assertTrue(True)\n",
        encoding="utf-8",
    )
    (root / "README.md").write_text("baseline\n", encoding="utf-8")
    _git(root, "add", "-A")
    _git(root, "-c", "commit.gpgsign=false", "commit", "-q", "-m", "baseline")
    return root


def _stub_evidence_runtime(monkeypatch, state=None):
    current = state if state is not None else {"runtime": "python-3.11", "deps": "lock-1"}
    monkeypatch.setattr(delivery, "_runtime_cache_state", lambda argv, root: dict(current))
    return current


def _stub_passing_runner(monkeypatch):
    calls = []

    def run(workspace, argv, *, timeout_seconds=300):
        calls.append((str(workspace), tuple(argv), timeout_seconds))
        return True, "passed", "Ran 1 test in 0.01s\n\nOK\n"

    monkeypatch.setattr(delivery, "run_declared_tests", run)
    return calls


def test_evidence_cache_reuses_exact_matching_pass(tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path)
    _stub_evidence_runtime(monkeypatch)
    calls = _stub_passing_runner(monkeypatch)
    body = "\n".join((
        "GOAL: regression",
        "PASS: python3 tests/test_ok.py",
        "allowed_paths=tests/test_ok.py",
    ))

    first = delivery.evaluate_completion(body, str(root))
    second = delivery.evaluate_completion(body, str(root))

    assert first["gate"] == second["gate"] == "passed"
    assert first["evidence_reused"] is False
    assert second["evidence_reused"] is True
    assert len(calls) == 1


def test_evidence_cache_invalidates_on_worktree_change(tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path)
    _stub_evidence_runtime(monkeypatch)
    calls = _stub_passing_runner(monkeypatch)
    body = "\n".join((
        "PASS: python3 tests/test_ok.py",
        "allowed_paths=tests/test_ok.py",
    ))

    delivery.evaluate_completion(body, str(root))
    (root / "README.md").write_text("changed source state\n", encoding="utf-8")
    second = delivery.evaluate_completion(body, str(root))

    assert second["evidence_reused"] is False
    assert len(calls) == 2


def test_evidence_cache_invalidates_on_runtime_dependency_change(tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path)
    runtime = {"runtime": "python-3.11", "deps": "lock-1"}
    _stub_evidence_runtime(monkeypatch, runtime)
    calls = _stub_passing_runner(monkeypatch)
    body = "\n".join((
        "PASS: python3 tests/test_ok.py",
        "allowed_paths=tests/test_ok.py",
    ))

    delivery.evaluate_completion(body, str(root))
    runtime["deps"] = "lock-2"
    second = delivery.evaluate_completion(body, str(root))

    assert second["evidence_reused"] is False
    assert len(calls) == 2


def test_evidence_cache_never_reuses_dynamic_integration_scope(tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path, test_path="tests/integration/test_live_api.py")
    _stub_evidence_runtime(monkeypatch)
    calls = _stub_passing_runner(monkeypatch)
    body = "\n".join((
        "PASS: python3 tests/integration/test_live_api.py",
        "allowed_paths=tests/integration/test_live_api.py",
    ))

    first = delivery.evaluate_completion(body, str(root))
    second = delivery.evaluate_completion(body, str(root))

    assert first["evidence_reused"] is False
    assert second["evidence_reused"] is False
    assert len(calls) == 2


def test_evidence_cache_expires(tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path)
    _stub_evidence_runtime(monkeypatch)
    calls = _stub_passing_runner(monkeypatch)
    body = "\n".join((
        "PASS: python3 tests/test_ok.py",
        "allowed_paths=tests/test_ok.py",
    ))
    monkeypatch.setattr(delivery, "_EVIDENCE_CACHE_TTL_SECONDS", 60)

    delivery.evaluate_completion(body, str(root))
    argv = delivery.declared_test_argv(body)
    key = delivery._passing_evidence_key(body, str(root), argv, 300)
    assert key is not None
    delivery._EVIDENCE_CACHE[key] = delivery.time.monotonic() - 61
    second = delivery.evaluate_completion(body, str(root))

    assert second["evidence_reused"] is False
    assert len(calls) == 2

def test_evidence_cache_invalidates_on_contract_change(tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path)
    _stub_evidence_runtime(monkeypatch)
    calls = _stub_passing_runner(monkeypatch)
    body_a = "\n".join((
        "GOAL: regression A",
        "PASS: python3 tests/test_ok.py",
        "allowed_paths=tests/test_ok.py",
    ))
    body_b = "\n".join((
        "GOAL: regression B",
        "PASS: python3 tests/test_ok.py",
        "allowed_paths=tests/test_ok.py",
    ))

    delivery.evaluate_completion(body_a, str(root))
    second = delivery.evaluate_completion(body_b, str(root))

    assert second["evidence_reused"] is False
    assert len(calls) == 2


def test_evidence_cache_invalidates_on_new_head(tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path)
    _stub_evidence_runtime(monkeypatch)
    calls = _stub_passing_runner(monkeypatch)
    body = "\n".join((
        "PASS: python3 tests/test_ok.py",
        "allowed_paths=tests/test_ok.py",
    ))

    delivery.evaluate_completion(body, str(root))
    (root / "README.md").write_text("new committed baseline\n", encoding="utf-8")
    _git(root, "add", "-A")
    _git(root, "-c", "commit.gpgsign=false", "commit", "-q", "-m", "new head")
    second = delivery.evaluate_completion(body, str(root))

    assert second["evidence_reused"] is False
    assert len(calls) == 2


def test_evidence_cache_never_stores_failed_test(tmp_path, monkeypatch):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path)
    _stub_evidence_runtime(monkeypatch)
    calls = []

    def fail(workspace, argv, *, timeout_seconds=300):
        calls.append(tuple(argv))
        return False, "tests_failed", "one assertion failed"

    monkeypatch.setattr(delivery, "run_declared_tests", fail)
    body = "\n".join((
        "PASS: python3 tests/test_ok.py",
        "allowed_paths=tests/test_ok.py",
    ))

    for _ in range(2):
        try:
            delivery.evaluate_completion(body, str(root))
        except delivery.DeliveryEvidenceError as error:
            assert error.code == "tests_failed"
        else:
            raise AssertionError("failed tests must keep completion blocked")

    assert len(calls) == 2

def test_evidence_cache_disables_for_sensitive_file_paths(tmp_path):
    delivery._EVIDENCE_CACHE.clear()
    root = _evidence_repo(tmp_path)
    # The content is deliberately never read; filename alone disables caching.
    (root / "secret.key").write_text("dummy-only", encoding="utf-8")
    assert delivery._workspace_cache_state(root) is None


def test_deployment_dir_task_resolves_only_trusted_source_root(tmp_path, monkeypatch):
    workspace = tmp_path / "deployment-workspace"
    workspace.mkdir()
    source = tmp_path / "trusted-source"
    test_file = source / "scripts" / "test_deploy.test.mjs"
    test_file.parent.mkdir(parents=True)
    test_file.write_text(
        "import test from 'node:test';\n"
        "test('deployment source test', () => {});\n",
        encoding="utf-8",
    )
    _git(source, "init", "-q")
    _git(source, "config", "user.email", "deploy@example.test")
    _git(source, "config", "user.name", "deploy")
    _git(source, "add", "-A")
    _git(source, "-c", "commit.gpgsign=false", "commit", "-q", "-m", "source")
    monkeypatch.setattr(delivery, "_trusted_source_roots", lambda: [source])

    body = (
        "PASS: node --experimental-strip-types --test scripts/test_deploy.test.mjs\n"
        "allowed_paths=scripts/test_deploy.test.mjs\n"
    )
    assert delivery.deployment_source_root(body, str(workspace)) == source.resolve()
    assert delivery.deployment_source_root(body, str(source)) is None


def test_deployment_completion_records_source_and_uses_it_for_test(tmp_path, monkeypatch):
    workspace = tmp_path / "deployment-workspace"
    workspace.mkdir()
    source = tmp_path / "trusted-source"
    test_file = source / "scripts" / "test_deploy.test.mjs"
    test_file.parent.mkdir(parents=True)
    test_file.write_text(
        "import test from 'node:test';\n"
        "test('deployment source test', () => {});\n",
        encoding="utf-8",
    )
    _git(source, "init", "-q")
    _git(source, "config", "user.email", "deploy@example.test")
    _git(source, "config", "user.name", "deploy")
    _git(source, "add", "-A")
    _git(source, "-c", "commit.gpgsign=false", "commit", "-q", "-m", "source")
    monkeypatch.setattr(delivery, "_trusted_source_roots", lambda: [source])
    monkeypatch.setattr(delivery, "_passing_evidence_key", lambda *args: None)
    calls = []

    def fake_run(root, argv, *, timeout_seconds=300):
        calls.append((Path(root).resolve(), list(argv)))
        return True, "passed", "node tests passed"

    monkeypatch.setattr(delivery, "run_declared_tests", fake_run)
    body = (
        "PASS: node --experimental-strip-types --test scripts/test_deploy.test.mjs\n"
        "allowed_paths=scripts/test_deploy.test.mjs\n"
    )

    result = delivery.evaluate_completion(body, str(workspace))
    expected_sha = _git(source, "rev-parse", "HEAD").stdout.strip()

    assert result["gate"] == "passed"
    assert result["deployment_source"] == str(source.resolve())
    assert result["source_sha"] == expected_sha
    assert calls == [(
        source.resolve(),
        ["node", "--experimental-strip-types", "--test", "scripts/test_deploy.test.mjs"],
    )]

