"""Native delivery acceptance: explicit Vitest verifier and gate isolation.

Covers the BUILD-0 regression where explicit ``vitest run`` contracts were
unparseable (falling back to ``publish_only``) and ``.ts`` test files were
blindly inferred as ``node --test`` targets.
"""
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_delivery as delivery


HERMES_ROOT = Path(__file__).resolve().parents[2]
HERMES_NODE_MODULES = HERMES_ROOT / "node_modules"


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


def _git(cwd: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "-C", str(cwd), *args],
        capture_output=True, text=True, check=False,
    )


def _vitest_workspace(tmp_path: Path, files: dict[str, str]) -> Path:
    ws = tmp_path / "vitest-ws"
    ws.mkdir()
    if (HERMES_NODE_MODULES / ".bin" / "vitest").exists():
        (ws / "node_modules").symlink_to(HERMES_NODE_MODULES)
    for relative, content in files.items():
        target = ws / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    return ws


def _python_workspace(tmp_path: Path, *, passing: bool) -> Path:
    ws = tmp_path / "py-ws"
    ws.mkdir()
    assertion = "self.assertTrue(True)" if passing else "self.assertEqual(1, 2)"
    (ws / "test_case.py").write_text(
        "import unittest\n\n"
        "class T(unittest.TestCase):\n"
        "    def test_one(self):\n"
        f"        {assertion}\n",
        encoding="utf-8",
    )
    return ws


def _git_repo(tmp_path: Path, *, passing_test: bool) -> Path:
    root = tmp_path / "repo"
    root.mkdir(parents=True)
    _git(root, "init", "-q")
    _git(root, "config", "user.email", "t@example.com")
    _git(root, "config", "user.name", "t")
    _python_workspace(root, passing=passing_test)
    # Move the python test into the repo root.
    (root / "test_case.py").write_text(
        (root / "py-ws" / "test_case.py").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (root / "py-ws" / "test_case.py").unlink()
    (root / "py-ws").rmdir()
    _git(root, "add", "-A")
    _git(root, "-c", "commit.gpgsign=false", "commit", "-q", "-m", "baseline")
    return root


# --- parsing ---------------------------------------------------------------


def test_vitest_explicit_command_is_parsed():
    body = (
        "PASS: vitest run scripts/a.test.ts scripts/b.test.ts\n"
        "allowed_paths=scripts/a.test.ts,scripts/b.test.ts\n"
    )
    assert delivery.declared_test_argv(body) == [
        "vitest", "run", "scripts/a.test.ts", "scripts/b.test.ts"
    ]


def test_vitest_safe_flags_and_multiple_commands_are_parsed():
    body = (
        "PASS: vitest run --isolate --no-file-parallelism scripts/a.test.ts；"
        "node --test scripts/b.test.mjs\n"
        "allowed_paths=scripts/a.test.ts,scripts/b.test.mjs\n"
    )
    commands = delivery.declared_test_commands(body)
    assert commands == [
        ["vitest", "run", "--isolate", "--no-file-parallelism", "scripts/a.test.ts"],
        ["node", "--experimental-strip-types", "--test", "scripts/b.test.mjs"],
    ]
    # No single argv can represent a mixed declaration.
    assert delivery.declared_test_argv(body) is None


def test_node_and_python_declarations_still_parse():
    node_body = (
        "PASS: node --experimental-strip-types --test scripts/a.test.mjs\n"
        "allowed_paths=scripts/a.test.mjs\n"
    )
    assert delivery.declared_test_argv(node_body) == [
        "node", "--experimental-strip-types", "--test", "scripts/a.test.mjs"
    ]
    py_body = (
        "PASS: python3 scripts/test_x.py\n"
        "allowed_paths=scripts/test_x.py\n"
    )
    assert delivery.declared_test_argv(py_body) == [
        "python3", "scripts/test_x.py"
    ]


def test_ts_files_are_not_inferred_as_node_tests():
    body = (
        "PASS: 离线正负测试覆盖并通过；适用 Node/Vitest/tsc 与 diff check\n"
        "allowed_paths=scripts/a.test.ts,scripts/b.test.mjs\n"
        "publish=MAIN\n"
    )
    assert delivery.declared_test_argv(body) is None
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] in ("missing_test_verifier", "unsupported_verifier")
    assert parsed["commands"] == []
    with pytest.raises(delivery.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(body, None)
    assert err.value.code in ("missing_test_verifier", "unsupported_verifier")


def test_mjs_only_contract_without_verifier_is_not_inferred():
    body = (
        "PASS: tests pass\n"
        "allowed_paths=scripts/a.test.mjs\n"
        "publish=MAIN\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_verifier"
    assert delivery.declared_test_argv(body) is None


@pytest.mark.parametrize("body", [
    "PASS: pytest tests/test_x.py\nallowed_paths=tests/test_x.py\n",
    "PASS: jest scripts/a.test.ts\nallowed_paths=scripts/a.test.ts\n",
    "PASS: npm test\n",
    "PASS: npx vitest run scripts/a.test.ts\nallowed_paths=scripts/a.test.ts\n",
    "PASS: vitest scripts/a.test.ts\nallowed_paths=scripts/a.test.ts\n",
])
def test_unsupported_verifier_blocks_instead_of_publish_only(body):
    parsed = delivery.parse_declared_tests(body + "publish=MAIN\n")
    assert parsed["error"] == "unsupported_verifier"
    assert parsed["commands"] == []
    with pytest.raises(delivery.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(body + "publish=MAIN\n", None)
    assert err.value.code == "unsupported_verifier"


def test_prose_vitest_mention_without_target_is_not_a_command():
    # Explaining which runner the project uses is prose, not a declaration.
    body = (
        "PASS: vitest is the project runner; tests are required\n"
        "allowed_paths=scripts/a.test.ts\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_verifier"
    assert parsed["commands"] == []


@pytest.mark.parametrize("command", [
    "vitest run scripts/a.test.ts; touch /tmp/pwned",
    "vitest run scripts/a.test.ts && touch /tmp/pwned",
    "vitest run scripts/a.test.ts | cat /etc/passwd",
    "vitest run $(touch /tmp/pwned) scripts/a.test.ts",
    "vitest run `touch /tmp/pwned` scripts/a.test.ts",
])
def test_shell_injection_is_rejected(command):
    body = f"PASS: {command}\nallowed_paths=scripts/a.test.ts\n"
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] in ("unsafe_command", "invalid_test_arguments")
    assert parsed["commands"] == []
    assert delivery.declared_test_argv(body) is None


@pytest.mark.parametrize("command", [
    "vitest run ../outside.test.ts",
    "vitest run /etc/passwd.test.ts",
    "vitest run scripts/../../escape.test.ts",
    "vitest run --config=/tmp/evil scripts/a.test.ts",
    "vitest run --reporter=json scripts/a.test.ts",
    "node --test ../outside.test.mjs",
    "node --test --require /tmp/evil.js scripts/a.test.mjs",
    "python3 ../outside.py",
    "python3 -c 'import os'",
])
def test_traversal_and_illegal_arguments_are_rejected(command):
    body = f"PASS: {command}\nallowed_paths=scripts/a.test.ts,scripts/a.test.mjs,tests/test_x.py\n"
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] in ("unsafe_command", "invalid_test_arguments", "missing_test_files")
    assert parsed["commands"] == []
    assert delivery.declared_test_argv(body) is None


def test_runtime_refuses_traversal_and_escaping_symlink(tmp_path):
    ws = _vitest_workspace(tmp_path, {"scripts/a.test.ts": "export {};\n"})
    ok, code, _ = delivery.run_declared_tests(
        ws, ["vitest", "run", "../escape.test.ts"], timeout_seconds=60
    )
    assert not ok and code == "tests_not_executable"
    outside = tmp_path / "outside.test.ts"
    outside.write_text("export {};\n", encoding="utf-8")
    (ws / "scripts" / "link.test.ts").symlink_to(outside)
    ok, code, _ = delivery.run_declared_tests(
        ws, ["vitest", "run", "scripts/link.test.ts"], timeout_seconds=60
    )
    assert not ok and code == "tests_not_executable"


# --- real execution --------------------------------------------------------


def test_vitest_runs_real_passing_tests(tmp_path):
    ws = _vitest_workspace(tmp_path, {
        "scripts/a.test.ts": (
            "import { describe, it, expect } from 'vitest';\n"
            "describe('a', () => { it('passes', () => { expect(2 + 2).toBe(4); }); });\n"
        ),
    })
    ok, code, out = delivery.run_declared_tests(
        ws, ["vitest", "run", "scripts/a.test.ts"], timeout_seconds=120
    )
    assert ok, out
    assert code == "passed"


def test_vitest_failure_does_not_pass(tmp_path):
    ws = _vitest_workspace(tmp_path, {
        "scripts/fail.test.ts": (
            "import { describe, it, expect } from 'vitest';\n"
            "describe('a', () => { it('fails', () => { expect(1).toBe(2); }); });\n"
        ),
    })
    ok, code, _ = delivery.run_declared_tests(
        ws, ["vitest", "run", "scripts/fail.test.ts"], timeout_seconds=120
    )
    assert not ok
    assert code == "tests_failed"


def test_vitest_skipped_only_does_not_pass(tmp_path):
    ws = _vitest_workspace(tmp_path, {
        "scripts/skip.test.ts": (
            "import { describe, it } from 'vitest';\n"
            "describe('a', () => { it.skip('skipped', () => {}); });\n"
        ),
    })
    ok, code, _ = delivery.run_declared_tests(
        ws, ["vitest", "run", "scripts/skip.test.ts"], timeout_seconds=120
    )
    assert not ok
    assert code == "tests_not_executed"


def test_vitest_zero_tests_does_not_pass(tmp_path):
    assert not delivery.observed_passing_run(
        ["vitest", "run"],
        " Test Files  no tests\n      Tests  no tests\n",
    )
    assert not delivery.observed_passing_run(
        ["vitest", "run"],
        " Test Files  0 passed (0)\n      Tests  0 passed (0)\n",
    )
    assert not delivery.observed_passing_run(
        ["vitest", "run"],
        " Test Files  1 passed (1)\n      Tests  1 passed | 1 skipped (2)\n",
    )
    ws = _vitest_workspace(tmp_path, {
        "scripts/empty.test.ts": "// no test cases\n",
    })
    ok, _code, _ = delivery.run_declared_tests(
        ws, ["vitest", "run", "scripts/empty.test.ts"], timeout_seconds=120
    )
    assert not ok


def test_node_test_runs_real_passing_test(tmp_path):
    ws = tmp_path / "node-ws"
    (ws / "scripts").mkdir(parents=True)
    (ws / "scripts" / "a.test.mjs").write_text(
        "import test from 'node:test';\n"
        "import assert from 'node:assert/strict';\n"
        "test('node ok', () => { assert.equal(1, 1); });\n",
        encoding="utf-8",
    )
    ok, code, out = delivery.run_declared_tests(
        ws,
        ["node", "--experimental-strip-types", "--test", "scripts/a.test.mjs"],
        timeout_seconds=120,
    )
    assert ok, out
    assert code == "passed"


def test_python_test_runs_real_passing_test(tmp_path):
    ws = _python_workspace(tmp_path, passing=True)
    ok, code, out = delivery.run_declared_tests(
        ws, ["python3", "test_case.py"], timeout_seconds=120
    )
    assert ok, out
    assert code == "passed"


def test_mixed_ts_and_mjs_commands_execute_separately(tmp_path, monkeypatch):
    ws = _vitest_workspace(tmp_path, {
        "scripts/a.test.ts": (
            "import { describe, it, expect } from 'vitest';\n"
            "describe('ts', () => { it('ok', () => { expect(1).toBe(1); }); });\n"
        ),
        "scripts/b.test.mjs": (
            "import test from 'node:test';\n"
            "import assert from 'node:assert/strict';\n"
            "test('mjs ok', () => { assert.equal(1, 1); });\n"
        ),
    })
    original = delivery.run_declared_tests
    calls: list[list[str]] = []

    def recording(workspace, argv, *, timeout_seconds=300):
        calls.append(list(argv))
        return original(workspace, argv, timeout_seconds=timeout_seconds)

    monkeypatch.setattr(delivery, "run_declared_tests", recording)
    body = (
        "PASS: vitest run scripts/a.test.ts；node --test scripts/b.test.mjs\n"
        "allowed_paths=scripts/a.test.ts,scripts/b.test.mjs\n"
    )
    result = delivery.evaluate_completion(body, str(ws))
    assert result["gate"] == "passed"
    assert calls == [
        ["vitest", "run", "scripts/a.test.ts"],
        ["node", "--experimental-strip-types", "--test", "scripts/b.test.mjs"],
    ]
    assert result["commands"] == calls


# --- native lifecycle / event durability / gate separation -----------------


def test_duplicate_completion_does_not_duplicate_acceptance_event(conn, tmp_path):
    ws = _python_workspace(tmp_path, passing=True)
    tid = kb.create_task(
        conn, title="dedupe", assignee="worker-a",
        body="PASS: python3 test_case.py\nallowed_paths=test_case.py\n",
        workspace_kind="dir", workspace_path=str(ws),
    )
    claimed = kb.claim_task(conn, tid)
    assert kb.complete_task(
        conn, tid, result="done", expected_run_id=claimed.current_run_id
    )
    # A repeat call is not able to mutate or duplicate the terminal event.
    kb.complete_task(conn, tid, result="done", expected_run_id=claimed.current_run_id)
    events = conn.execute(
        "SELECT kind, run_id, payload FROM task_events "
        "WHERE task_id = ? AND kind = 'acceptance_passed'",
        (tid,),
    ).fetchall()
    assert len(events) == 1
    assert events[0]["run_id"] == claimed.current_run_id
    payload = __import__("json").loads(events[0]["payload"])
    assert payload["command"] == ["python3", "test_case.py"]
    assert payload["tests"]["status"] == "passed"


def test_failed_acceptance_does_not_create_terminal_state_or_event(conn, tmp_path):
    ws = _python_workspace(tmp_path, passing=False)
    tid = kb.create_task(
        conn, title="fail-gated", assignee="worker-a",
        body="PASS: python3 test_case.py\nallowed_paths=test_case.py\n",
        workspace_kind="dir", workspace_path=str(ws),
    )
    claimed = kb.claim_task(conn, tid)
    with pytest.raises(kb.DeliveryEvidenceError) as err:
        kb.complete_task(
            conn, tid, result="done", expected_run_id=claimed.current_run_id
        )
    assert err.value.code == "tests_failed"
    row = conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()
    assert row["status"] == "running"
    kinds = [
        r["kind"] for r in conn.execute(
            "SELECT kind FROM task_events WHERE task_id = ?", (tid,)
        ).fetchall()
    ]
    assert "acceptance_passed" not in kinds
    assert "completion_blocked_acceptance" in kinds


def test_publish_and_test_gates_are_verified_separately(conn, tmp_path):
    root = _git_repo(tmp_path, passing_test=False)
    head = _git(root, "rev-parse", "HEAD").stdout.strip()
    _git(root, "update-ref", "refs/remotes/origin/main", head)
    body = (
        "PASS: python3 test_case.py\n"
        "allowed_paths=test_case.py\n"
        "publish=MAIN\n"
    )
    # Published HEAD, failing test: publish evidence cannot stand in for tests.
    with pytest.raises(kb.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(body, str(root))
    assert err.value.code == "tests_failed"

    # Passing test, unpublished HEAD: tests cannot stand in for publish evidence.
    root2 = _git_repo(tmp_path / "second", passing_test=True)
    old_head = _git(root2, "rev-parse", "HEAD").stdout.strip()
    _git(root2, "update-ref", "refs/remotes/origin/main", old_head)
    (root2 / "delivery.txt").write_text("new delivery\n", encoding="utf-8")
    _git(root2, "add", "-A")
    _git(root2, "-c", "commit.gpgsign=false", "commit", "-q", "-m",
         "deliver\n\nB05-Task: t_publishgate\n")
    with pytest.raises(kb.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(body, str(root2))
    assert err.value.code == "not_published"

    tid = kb.create_task(
        conn, title="publish-gated", assignee="worker-a",
        body=body + "task_marker=t_publishgate\n",
        workspace_kind="dir", workspace_path=str(root2),
    )
    claimed = kb.claim_task(conn, tid)
    with pytest.raises(kb.DeliveryEvidenceError):
        kb.complete_task(
            conn, tid, result="done", expected_run_id=claimed.current_run_id
        )
    assert conn.execute(
        "SELECT status FROM tasks WHERE id = ?", (tid,)
    ).fetchone()["status"] == "running"
    assert conn.execute(
        "SELECT 1 FROM task_events WHERE task_id = ? AND kind = 'acceptance_passed'",
        (tid,),
    ).fetchone() is None

    # Once the same commit is actually on origin/main, both gates pass.
    new_head = _git(root2, "rev-parse", "HEAD").stdout.strip()
    _git(root2, "update-ref", "refs/remotes/origin/main", new_head)
    result = delivery.evaluate_completion(body, str(root2))
    assert result["gate"] == "passed"
    assert result["publish"]["status"] == "published"
    assert result["tests"]["status"] == "passed"
    assert kb.complete_task(
        conn, tid, result="done", expected_run_id=claimed.current_run_id
    )
    event = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? "
        "AND kind = 'acceptance_passed'",
        (tid,),
    ).fetchone()
    assert event is not None
    payload = __import__("json").loads(event["payload"])
    assert payload["publish"]["status"] == "published"
    assert payload["tests"]["status"] == "passed"


def test_missing_origin_main_is_not_treated_as_published(conn, tmp_path):
    root = _git_repo(tmp_path, passing_test=True)
    body = (
        "PASS: python3 test_case.py\n"
        "allowed_paths=test_case.py\n"
        "publish=MAIN\n"
    )
    with pytest.raises(kb.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(body, str(root))
    assert err.value.code == "not_published"
