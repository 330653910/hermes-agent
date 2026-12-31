"""Native publish stage: publish verified MAIN artifacts, then requalify.

A native direct order that passed code+tests but stopped at its own
MAIN publication gate used to have no terminal path once the live gateway
dispatcher replaced the node dispatcher that called the authorized publisher.
These tests exercise the native publish stage against temporary Git repos
and a stub authorized publisher that reports an equivalent published commit.
The completion gate itself is not stubbed.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb

ORDER = "b0-direct-" + "a" * 32
TASK = "t_stage001"
ALLOWED = "docs/note.md"

STUB_PUBLISHER = r"""
import { execFileSync } from 'node:child_process';
export function publishB05Artifact(payload) {
  execFileSync('/usr/bin/git', ['-C', payload.workspace, 'fetch', '--no-tags', 'origin', 'main'], { timeout: 20000 });
  const sha = execFileSync('/usr/bin/git', ['-C', payload.workspace, 'rev-parse', 'refs/remotes/origin/main'], { encoding: 'utf8' }).trim();
  return { schema: 'AROVA-B05-PUBLISH-V0', taskId: payload.taskId, taskKey: payload.taskKey,
           commit: sha, ref: 'refs/heads/main', reused: false };
}
"""


REFUSING_STUB = r"""
import { appendFileSync } from 'node:fs';
export function publishB05Artifact(payload) {
  appendFileSync(process.env.STAGE_CALL_LOG, payload.taskId + '\n');
  const error = new Error('prior delivery is not current');
  error.code = 'PUBLISH_PRIOR_DELIVERY_NOT_CURRENT';
  throw error;
}
"""


def git(cwd, *args):
    return subprocess.check_output(["/usr/bin/git", "-C", str(cwd), *args], text=True).strip()


def git_ok(cwd, *args):
    return subprocess.run(["/usr/bin/git", "-C", str(cwd), *args], capture_output=True, text=True)


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    db_path = kb.kanban_db_path(board="default")
    kb._INITIALIZED_PATHS.discard(str(db_path.resolve()))
    kb.init_db()
    (home / "arova-native-direct-intake" / "hold-receipts").mkdir(parents=True)
    return home


@pytest.fixture
def conn(kanban_home):
    with kb.connect() as c:
        yield c


@pytest.fixture
def stage_env(tmp_path, monkeypatch):
    root = tmp_path / "native-orders"
    root.mkdir()
    monkeypatch.setattr(kb, "NATIVE_ORDER_WORKSPACE_ROOT", str(root))
    monkeypatch.setattr(kb, "_NATIVE_ORDER_WORKSPACE_REL", str(root))
    monkeypatch.delenv("HERMES_NATIVE_PUBLISH_STAGE", raising=False)
    monkeypatch.setattr(kb, "_NATIVE_PUBLISH_REFUSALS", {})
    return root


@pytest.fixture
def repo(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.name", "fixture")
    git(repo, "config", "user.email", "fixture@example.invalid")
    (repo / "scripts").mkdir()
    (repo / "scripts" / "arova-b05-publish-v0.mjs").write_text(STUB_PUBLISHER)
    (repo / "scripts" / "note.test.mjs").write_text(
        "import test from 'node:test';\n"
        "import assert from 'node:assert/strict';\n"
        "import { readFileSync } from 'node:fs';\n"
        "test('note artifact', () => {\n"
        "  assert.equal(readFileSync('docs/note.md', 'utf8'), 'artifact 0\\n');\n"
        "});\n"
    )
    (repo / "scripts" / "fail.test.mjs").write_text(
        "import test from 'node:test';\n"
        "import assert from 'node:assert/strict';\n"
        "test('always fails', () => { assert.equal(1, 0); });\n"
    )
    (repo / "docs").mkdir()
    (repo / "docs" / "note.md").write_text("base\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "base")
    origin = tmp_path / "origin.git"
    subprocess.check_call(["/usr/bin/git", "init", "-q", "--bare", str(origin)])
    git(repo, "remote", "add", "origin", str(origin))
    git(repo, "push", "-q", "-u", "origin", "main")
    return repo


def make_body(ws, base, *, publish="MAIN"):
    return "\n".join([
        "GOAL: publish stage fixture",
        "PASS: node --test scripts/note.test.mjs",
        "allowed_paths=" + ALLOWED,
        "publish=" + publish,
        "data_scope=ORDINARY_NON_SENSITIVE",
        "order_id=" + ORDER,
        "base_sha=" + base,
        "workspace=" + str(ws),
        "task_key=publish-stage-test-v1",
        "authorization_ref=#568/1",
    ])


def create_worktree(repo, stage_env, commits=1, dirty=False):
    base = git(repo, "rev-parse", "HEAD")
    ws = stage_env / ORDER
    git(repo, "worktree", "add", "-q", "-b", "direct-order-" + ORDER, str(ws))
    for index in range(commits):
        (ws / ALLOWED).write_text("artifact %d\n" % index)
        git(ws, "add", ALLOWED)
        msg = "docs: update note %d\n\nB05-Task: %s\n" % (index, TASK)
        git(ws, "commit", "-qm", msg)
    if dirty:
        (ws / "scratch.tmp").write_text("junk\n")
    return ws, base


def publish_equivalent_on_main(repo, content="artifact 0\n"):
    """Simulate the authorized publisher's equivalent main commit."""
    subject = "feat(b0.5): publish-stage-test-v1 [B05 %s]" % TASK
    message = "\n".join([
        subject, "",
        "Native order: " + TASK,
        "Order id: " + ORDER,
        "B05-Task: " + TASK, "",
        "Verified in the task-scoped workspace by the B0.5 dispatcher, then published",
        "to main by the same native consumer. Artifact bytes are the tested bytes.",
    ]) + "\n"
    (repo / ALLOWED).write_text(content)
    git(repo, "add", ALLOWED)
    git(repo, "commit", "-qm", message)
    published = git(repo, "rev-parse", "HEAD")
    git(repo, "push", "-q", "origin", "main")
    return published


def seed_blocked(conn, ws, base, *, reason=None, title="Native order publish fixture", body=None):
    task_id = kb.create_task(
        conn, id=TASK, title=title, body=body or make_body(ws, base),
        assignee="worker-a", workspace_kind="dir", workspace_path=str(ws),
        status="blocked", max_retries=2,
    )
    reason = reason or (
        "MAIN publish not executed: no authorized dispatcher/formal publisher entry "
        "available to worker (manual git merge/rebase/push forbidden)."
    )
    with kb.write_txn(conn):
        conn.execute("UPDATE tasks SET status='blocked', workspace_kind='dir', workspace_path=? WHERE id=?",
                     (str(ws), task_id))
        cur = conn.execute(
            "INSERT INTO task_runs (task_id, profile, status, outcome, started_at, ended_at) "
            "VALUES (?, 'worker-a', 'blocked', 'blocked', ?, ?)",
            (task_id, 1000, 1010),
        )
        run_id = cur.lastrowid
        kb._append_event(conn, task_id, "claimed",
                         {"lock": "fixture", "expires": 9999999999, "run_id": run_id}, run_id=run_id)
        kb._append_event(conn, task_id, "completion_blocked_acceptance",
                         {"code": "not_published", "body_sha256": "x"}, run_id=run_id)
        kb._append_event(conn, task_id, "blocked", {"reason": reason}, run_id=run_id)
        kb._append_event(conn, task_id, "exception_classified", {
            "exceptionGroup": "DEFECT_PUBLISH_WORKTREE", "causeKnown": True,
            "effectKnown": True, "needsReconciliation": False,
        })
    return task_id, run_id


def test_stage_publishes_requalifies_and_claim_gets_receipt_handoff(
        conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    published = publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    task_id, run_id = seed_blocked(conn, ws, base)

    requalified = kb._native_publish_requalified_stage(conn, limit=1)
    assert requalified == [task_id]

    row = conn.execute("SELECT status, claim_lock, worker_pid FROM tasks WHERE id=?", (task_id,)).fetchone()
    assert row["status"] == "ready" and row["claim_lock"] is None and row["worker_pid"] is None
    event = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind='publish_requalified' "
        "ORDER BY id DESC LIMIT 1", (task_id,)).fetchone()
    payload = json.loads(event["payload"])
    head = git(ws, "rev-parse", "HEAD")
    assert payload["head"] == head and payload["published_head"] == published
    assert payload["prior_run"] == run_id and payload["order"] == ORDER
    assert payload["base"] == base and payload["actor"] == "native-gateway-tick"

    # Normalized to one canonical task commit on the recorded base.
    assert git(ws, "show", "-s", "--format=%P", head) == base
    msg = git(ws, "show", "-s", "--format=%B", head)
    assert msg.splitlines().count("B05-Task: " + TASK) == 1
    assert "Native order: " + TASK in msg and "Order id: " + ORDER in msg
    assert (ws / ALLOWED).read_text() == "artifact 0\n"
    assert git(ws, "status", "--porcelain") == ""
    assert git(ws, "rev-parse", "refs/b05/preserve/" + TASK + "-pre-normalize")

    claimed = kb.claim_task(conn, task_id, ttl_seconds=60, claimer="fixture")
    assert claimed is not None
    assert getattr(claimed, "_receipt_only", False) is True
    claim_event = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind='claimed' ORDER BY id DESC LIMIT 1",
        (task_id,)).fetchone()
    resume = json.loads(claim_event["payload"])["publish_resume"]
    assert resume["main_delivery_verified"] is True
    assert resume["head"] == head and resume["published_head"] == published

    # A second claim cannot reuse the publication proof.
    assert kb._native_publish_requalified_proof(conn, task_id, dict(
        conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone())) is None


def test_stage_normalizes_multi_commit_artifact(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env, commits=2)
    published = publish_equivalent_on_main(repo, content="artifact 1\n")
    git(ws, "fetch", "-q", "origin", "main")
    old_head = git(ws, "rev-parse", "HEAD")
    task_id, _ = seed_blocked(conn, ws, base)

    assert kb._native_publish_requalified_stage(conn, limit=1) == [task_id]
    head = git(ws, "rev-parse", "HEAD")
    assert head != old_head
    assert git(ws, "show", "-s", "--format=%P", head) == base
    assert git(ws, "rev-parse", "refs/b05/preserve/" + TASK + "-pre-normalize") == old_head
    assert (ws / ALLOWED).read_text() == "artifact 1\n"
    assert git(ws, "rev-parse", "HEAD^{tree}") == git(ws, "rev-parse", old_head + "^{tree}")


def test_stage_skips_dirty_workspace(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env, dirty=True)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    seed_blocked(conn, ws, base)
    assert kb._native_publish_requalified_stage(conn, limit=1) == []
    row = conn.execute("SELECT status FROM tasks WHERE id=?", (TASK,)).fetchone()
    assert row["status"] == "blocked"


def test_stage_skips_unrelated_block_reason(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    seed_blocked(conn, ws, base, reason="tests failed: assertion error in note suite")
    assert kb._native_publish_requalified_stage(conn, limit=1) == []
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (TASK,)).fetchone()["status"] == "blocked"


def test_stage_skips_hold_receipt(conn, kanban_home, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    seed_blocked(conn, ws, base)
    (kanban_home / "arova-native-direct-intake" / "hold-receipts" / (TASK + ".json")).write_text("{}")
    assert kb._native_publish_requalified_stage(conn, limit=1) == []


def test_stage_refuses_unverified_publication(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    git(ws, "fetch", "-q", "origin", "main")  # origin/main == base, no task commit
    seed_blocked(conn, ws, base)
    assert kb._native_publish_requalified_stage(conn, limit=1) == []
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (TASK,)).fetchone()["status"] == "blocked"


def test_receipt_only_completion_passes_gate_without_worker(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    published = publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    task_id, run_id = seed_blocked(conn, ws, base)
    assert kb._native_publish_requalified_stage(conn, limit=1) == [task_id]
    claimed = kb.claim_task(conn, task_id, ttl_seconds=60, claimer="fixture")
    assert claimed is not None and getattr(claimed, "_receipt_only", False) is True

    kb._native_receipt_only_complete(task_id)

    row = conn.execute(
        "SELECT status, result FROM tasks WHERE id=?", (task_id,)).fetchone()
    assert row["status"] == "done"
    latest_run = conn.execute(
        "SELECT status, outcome FROM task_runs WHERE task_id=? ORDER BY id DESC LIMIT 1",
        (task_id,)).fetchone()
    assert latest_run["status"] == "done" and latest_run["outcome"] == "completed"
    kinds = [r["kind"] for r in conn.execute(
        "SELECT kind FROM task_events WHERE task_id=? ORDER BY id", (task_id,))]
    assert "acceptance_passed" in kinds and "completed" in kinds
    assert "spawned" not in kinds
    assert "publish_commit=" + published in (row["result"] or "")


def test_receipt_only_spawn_is_deterministic_runner(
        conn, stage_env, repo, monkeypatch):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    task_id, _ = seed_blocked(conn, ws, base)
    assert kb._native_publish_requalified_stage(conn, limit=1) == [task_id]
    claimed = kb.claim_task(conn, task_id, ttl_seconds=60, claimer="fixture")
    assert claimed is not None and getattr(claimed, "_receipt_only", False) is True

    captured = {}

    class FakePopen:
        def __init__(self, cmd, **kwargs):
            captured["cmd"] = list(cmd)
            captured["kwargs"] = kwargs
            self.pid = 4242

    monkeypatch.setattr(kb.subprocess, "Popen", FakePopen)
    assert kb._default_spawn(claimed, str(ws), board="default") == 4242
    cmd = captured["cmd"]
    assert cmd[0] == kb.sys.executable
    assert cmd[2] == kb._RECEIPT_COMPLETION_SCRIPT
    assert cmd[-1] == task_id and "chat" not in cmd and "-p" not in cmd
    child_env = captured["kwargs"]["env"]
    assert child_env["HERMES_KANBAN_TASK"] == task_id
    assert child_env["HERMES_KANBAN_RUN_ID"] == str(claimed.current_run_id)
    assert child_env["HERMES_KANBAN_DB"].endswith(".db")
    assert captured["kwargs"]["start_new_session"] is True


def test_receipt_only_completion_blocks_when_gate_refuses(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    body = make_body(ws, base).replace(
        "PASS: node --test scripts/note.test.mjs",
        "PASS: node --test scripts/fail.test.mjs",
    )
    task_id, _ = seed_blocked(conn, ws, base, body=body)
    assert kb._native_publish_requalified_stage(conn, limit=1) == [task_id]
    claimed = kb.claim_task(conn, task_id, ttl_seconds=60, claimer="fixture")
    assert claimed is not None and getattr(claimed, "_receipt_only", False) is True

    kb._native_receipt_only_complete(task_id)
    row = conn.execute("SELECT status FROM tasks WHERE id=?", (task_id,)).fetchone()
    assert row["status"] == "blocked"
    blocked = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind='blocked' ORDER BY id DESC LIMIT 1",
        (task_id,)).fetchone()
    assert "native receipt completion refused" in json.loads(blocked["payload"])["reason"]
    kinds = [r["kind"] for r in conn.execute(
        "SELECT kind FROM task_events WHERE task_id=? ORDER BY id", (task_id,))]
    assert "completion_blocked_acceptance" in kinds and "acceptance_passed" not in kinds


def test_stage_backs_off_after_publisher_refusal(conn, stage_env, repo, monkeypatch):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    seed_blocked(conn, ws, base)
    log = repo.parent / "stage-calls.log"
    monkeypatch.setenv("STAGE_CALL_LOG", str(log))
    (repo / "scripts" / "arova-b05-publish-v0.mjs").write_text(REFUSING_STUB)

    assert kb._native_publish_requalified_stage(conn, limit=1) == []
    assert log.read_text().splitlines() == [TASK]
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (TASK,)).fetchone()["status"] == "blocked"

    # The next tick inside the cooldown must not call the publisher again.
    assert kb._native_publish_requalified_stage(conn, limit=1) == []
    assert log.read_text().splitlines() == [TASK]

    # Once the cooldown expires the refusal is re-evaluated, not permanent.
    head = git(ws, "rev-parse", "HEAD")
    code, _ = kb._NATIVE_PUBLISH_REFUSALS[(TASK, head)]
    kb._NATIVE_PUBLISH_REFUSALS[(TASK, head)] = (code, 0.0)
    (repo / "scripts" / "arova-b05-publish-v0.mjs").write_text(STUB_PUBLISHER)
    assert kb._native_publish_requalified_stage(conn, limit=1) == [TASK]


def test_stage_can_be_disabled(conn, stage_env, repo, monkeypatch):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    seed_blocked(conn, ws, base)
    monkeypatch.setenv("HERMES_NATIVE_PUBLISH_STAGE", "off")
    assert kb._native_publish_requalified_stage(conn, limit=1) == []


def seed_crashed_after_gate(
        conn, ws, base, *, code="not_published", body=None, last_error="pid 12345 not alive",
        receipt_sha=None,
):
    """A ready card whose latest run committed, was refused by its own
    publication gate, then crashed before it could write a blocked event."""
    body = body or make_body(ws, base)
    task_id = kb.create_task(
        conn, id=TASK, title="Native order crash fixture", body=body,
        assignee="worker-a", workspace_kind="dir", workspace_path=str(ws),
        status="ready", max_retries=2,
    )
    sha = receipt_sha if receipt_sha is not None else hashlib.sha256(body.encode()).hexdigest()
    with kb.write_txn(conn):
        conn.execute(
            "UPDATE tasks SET status='ready', workspace_kind='dir', workspace_path=?, "
            "last_failure_error=?, consecutive_failures=1 WHERE id=?",
            (str(ws), last_error, task_id),
        )
        cur = conn.execute(
            "INSERT INTO task_runs (task_id, profile, status, outcome, started_at, ended_at) "
            "VALUES (?, 'worker-a', 'crashed', 'crashed', ?, ?)",
            (task_id, 1000, 1010),
        )
        run_id = cur.lastrowid
        kb._append_event(conn, task_id, "claimed",
                         {"lock": "fixture", "expires": 9999999999, "run_id": run_id}, run_id=run_id)
        kb._append_event(conn, task_id, "completion_blocked_acceptance",
                         {"code": code, "body_sha256": sha}, run_id=run_id)
        kb._append_event(conn, task_id, "crashed", {"pid": 12345, "claimer": "fixture"}, run_id=run_id)
    return task_id, run_id


def test_stage_requalifies_crash_after_not_published_gate(conn, stage_env, repo):
    """Crash between the not_published refusal and any blocked event must not
    strand a verified MAIN artifact: the same native publish stage requalifies
    it, binds prior_outcome=crashed, and the receipt-only completion runs."""
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    task_id, run_id = seed_crashed_after_gate(conn, ws, base)

    assert kb._native_publish_requalified_stage(conn, limit=1) == [task_id]
    row = conn.execute(
        "SELECT status, last_failure_error FROM tasks WHERE id=?", (task_id,)).fetchone()
    assert row["status"] == "ready" and row["last_failure_error"] is None
    payload = json.loads(conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind='publish_requalified' "
        "ORDER BY id DESC LIMIT 1", (task_id,)).fetchone()["payload"])
    assert payload["prior_run"] == run_id and payload["prior_outcome"] == "crashed"
    assert payload["head"] == git(ws, "rev-parse", "HEAD")

    claimed = kb.claim_task(conn, task_id, ttl_seconds=60, claimer="fixture")
    assert claimed is not None and getattr(claimed, "_receipt_only", False) is True
    kb._native_receipt_only_complete(task_id)
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (task_id,)).fetchone()["status"] == "done"


def test_stage_rejects_crash_with_unbound_gate_receipt(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    task_id, _ = seed_crashed_after_gate(conn, ws, base, receipt_sha="0" * 64)
    assert kb._native_publish_requalified_stage(conn, limit=1) == []
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (task_id,)).fetchone()["status"] == "ready"


def test_stage_rejects_crash_when_gate_code_is_not_not_published(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    task_id, _ = seed_crashed_after_gate(conn, ws, base, code="verification_failed")
    assert kb._native_publish_requalified_stage(conn, limit=1) == []
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (task_id,)).fetchone()["status"] == "ready"


def test_stage_rejects_crash_without_crash_failure_marker(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    task_id, _ = seed_crashed_after_gate(conn, ws, base, last_error="tests failed")
    assert kb._native_publish_requalified_stage(conn, limit=1) == []


def test_stage_rejects_crash_when_later_event_breaks_chain(conn, stage_env, repo):
    ws, base = create_worktree(repo, stage_env)
    publish_equivalent_on_main(repo)
    git(ws, "fetch", "-q", "origin", "main")
    task_id, run_id = seed_crashed_after_gate(conn, ws, base)
    with kb.write_txn(conn):
        kb._append_event(conn, task_id, "blocked", {"reason": "tests failed"}, run_id=run_id)
    assert kb._native_publish_requalified_stage(conn, limit=1) == []
    assert conn.execute("SELECT status FROM tasks WHERE id=?", (task_id,)).fetchone()["status"] == "ready"
