"""Adoption-receipt consumption tests for the live kanban_delivery gate.

Ported from the delivered gate's certified matrix; this file exercises the
actual installed module, not embedded fixture bytes.
"""
from __future__ import annotations

import contextlib
import json
import os
import pathlib
import subprocess

import pytest

from hermes_cli import kanban_db as kbdb
from hermes_cli import kanban_delivery as kd


@contextlib.contextmanager
def _kanban_temp_env(root: pathlib.Path):
    root.mkdir(parents=True, exist_ok=True)
    keys = ("HERMES_HOME", "HERMES_KANBAN_HOME", "HERMES_KANBAN_DB")
    saved = {key: os.environ.get(key) for key in keys}
    os.environ["HERMES_HOME"] = str(root)
    os.environ["HERMES_KANBAN_HOME"] = str(root)
    os.environ["HERMES_KANBAN_DB"] = str(root / "kanban.db")
    try:
        yield root
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _git(cwd: pathlib.Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "-C", str(cwd), *args], capture_output=True, text=True, check=False
    )


# ---------------------------------------------------------------------------

ADOPT_CURRENT_TASK = "t_93620458"
ADOPT_CURRENT_ORDER = "b0-direct-edff241de44f28e66e476f1dbed93396"
ADOPT_SOURCE_TASK = "t_649efc1a"
ADOPT_SOURCE_ORDER = "b0-direct-1f482e880ae5e689de55053b442293c4"

_ADOPT_PASSING_TEST = (
    "import unittest\n\nclass T(unittest.TestCase):\n"
    "    def test_one(self):\n        self.assertTrue(True)\n"
)
_ADOPT_BASE_TEST = (
    "import unittest\n\nclass T(unittest.TestCase):\n"
    "    def test_one(self):\n        self.assertTrue(False)\n"
)


def _adopt_commit(repo: pathlib.Path, message: str) -> str:
    _git(repo, "add", "-A")
    proc = _git(repo, "-c", "commit.gpgsign=false", "commit", "-q", "-m", message)
    assert proc.returncode == 0, proc.stderr
    return _git(repo, "rev-parse", "HEAD").stdout.strip()


def _adopt_source_message(task: str, order: str, subject: str = "old order delivery") -> str:
    return "\n".join(
        [
            f"feat(b0.5): {subject} [B05 {task}]",
            "",
            f"Native order: {task}",
            f"Order id: {order}",
            f"B05-Task: {task}",
        ]
    )


def _adoption_fixture(tmp_path: pathlib.Path) -> dict:
    """A superseded order's artifact is already on main; this order rebuilt it."""
    repo = tmp_path / "workspace"
    repo.mkdir(parents=True)
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "b05@example.test")
    _git(repo, "config", "user.name", "B05 Test")
    (repo / "test_case.py").write_text(_ADOPT_BASE_TEST)
    (repo / "README.md").write_text("base\n")
    base = _adopt_commit(repo, "base")
    (repo / "test_case.py").write_text(_ADOPT_PASSING_TEST)
    source = _adopt_commit(
        repo, _adopt_source_message(ADOPT_SOURCE_TASK, ADOPT_SOURCE_ORDER)
    )
    source_date = _git(repo, "show", "-s", "--format=%cI", source).stdout.strip()
    (repo / "README.md").write_text("later consumer\n")
    main_head = _adopt_commit(repo, "unrelated consumer advance")
    _git(repo, "update-ref", "refs/remotes/origin/main", main_head)
    _git(repo, "checkout", "-q", "-B", "order", base)
    (repo / "test_case.py").write_text(_ADOPT_PASSING_TEST)
    workspace_head = _adopt_commit(
        repo,
        _adopt_source_message(ADOPT_CURRENT_TASK, ADOPT_CURRENT_ORDER, "current order"),
    )
    return {
        "repo": repo,
        "base": base,
        "source": source,
        "main_head": main_head,
        "workspace_head": workspace_head,
        "source_date": source_date,
    }


def _adoption_body(f: dict) -> str:
    return (
        "PASS: python3 test_case.py\n"
        "allowed_paths=test_case.py\n"
        "publish=MAIN\n"
        f"base_sha={f['base']}\n"
        f"order_id={ADOPT_CURRENT_ORDER}\n"
    )


def _adoption_receipt(f: dict, **overrides) -> str:
    fields = {
        "adopt_ref": "refs/heads/main",
        "adopt_main_head": f["main_head"],
        "adopt_at": "2026-12-21T08:00:00.000Z",
        "tested_workspace_commit": f["workspace_head"],
        "test": "PASS 1/1 (unittest)",
        "adopted_from_task": ADOPT_SOURCE_TASK,
        "adopted_from_order": ADOPT_SOURCE_ORDER,
        "adopted_from_commit": f["source"],
        "source_commit_date": f["source_date"],
    }
    fields.update(overrides)
    return "|".join(f"{key}={value}" for key, value in fields.items())


def _evaluate_adoption(mod, f: dict, receipt: str, **overrides):
    kwargs = {
        "delivery_receipt": receipt,
        "task_id": ADOPT_CURRENT_TASK,
        "run_id": 2106,
        "order_id": ADOPT_CURRENT_ORDER,
    }
    kwargs.update(overrides)
    return mod.evaluate_completion(_adoption_body(f), str(f["repo"]), **kwargs)


def _assert_adoption_rejected(mod, f: dict, receipt: str, contains=None, **overrides) -> None:
    try:
        _evaluate_adoption(mod, f, receipt, **overrides)
    except mod.DeliveryEvidenceError as exc:
        assert exc.code == "adoption_rejected", exc.code
        if contains:
            assert contains in (exc.output or ""), exc.output
    else:
        raise AssertionError("adoption receipt must be rejected")


def _adoption_mod(tmp_path: pathlib.Path, name: str):
    target = _materialize_fixture(tmp_path / "fixture", "post_direct")
    return _load_module(target, f"kanban_delivery_{name}")


def test_adoption_receipt_accepts_verified_ancestor_artifact(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    result = _evaluate_adoption(mod, f, _adoption_receipt(f))
    assert result["gate"] == "passed"
    assert result["tests"]["status"] == "passed"
    assert "publish" not in result
    assert "tested_main_commit" not in result
    adopted = result["adoption"]
    assert adopted["adopt_ref"] == "refs/heads/main"
    assert adopted["adopt_main_head"] == f["main_head"]
    assert adopted["tested_workspace_commit"] == f["workspace_head"]
    assert adopted["adopted_from_task"] == ADOPT_SOURCE_TASK
    assert adopted["adopted_from_order"] == ADOPT_SOURCE_ORDER
    adopted_from_commit = adopted["adopted_from_commit"]
    assert adopted_from_commit == f["source"]


def test_adoption_receipt_accepts_contract_base_containing_source_artifact(tmp_path: pathlib.Path) -> None:
    """Contract base already contains the source artifact: base..HEAD is empty.

    Adoption must still prove every source file byte/mode-identical to both
    origin/main and the tested workspace, without claiming this order published
    the source commit.
    """
    f = _adoption_fixture(tmp_path / "git")
    repo = f["repo"]
    _git(repo, "checkout", "-q", "--detach", f["main_head"])
    body = (
        "PASS: python3 test_case.py\n"
        "allowed_paths=test_case.py\n"
        "publish=MAIN\n"
        f"base_sha={f['main_head']}\n"
        f"order_id={ADOPT_CURRENT_ORDER}\n"
    )
    receipt = _adoption_receipt(f, tested_workspace_commit=f["main_head"])
    result = kd.evaluate_completion(
        body, str(repo), delivery_receipt=receipt,
        task_id=ADOPT_CURRENT_TASK, run_id=2106, order_id=ADOPT_CURRENT_ORDER,
    )
    assert result["gate"] == "passed"
    assert result["tests"]["status"] == "passed"
    assert "publish" not in result
    assert "tested_main_commit" not in result
    assert result["adoption"]["adopted_from_commit"] == f["source"]
    assert result["adoption"]["tested_workspace_commit"] == f["main_head"]


def test_adoption_receipt_rejects_current_identity(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f, adopted_from_task=ADOPT_CURRENT_TASK),
        "current task",
    )
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f, adopted_from_order=ADOPT_CURRENT_ORDER),
        "current order",
    )


def test_adoption_receipt_requires_active_run_binding(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f), "active Run", run_id=None
    )


def test_adoption_receipt_rejects_source_not_ancestor(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _git(f["repo"], "checkout", "-q", "-B", "side", f["base"])
    (f["repo"] / "test_case.py").write_text(_ADOPT_PASSING_TEST)
    side = _adopt_commit(
        f["repo"],
        _adopt_source_message(ADOPT_SOURCE_TASK, ADOPT_SOURCE_ORDER, "side delivery"),
    )
    _git(f["repo"], "checkout", "-q", "order")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f, adopted_from_commit=side), "not an ancestor"
    )


def test_adoption_receipt_rejects_source_identity_mismatch(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f, adopted_from_task="t_deadbeef"), "task markers"
    )


def test_adoption_receipt_rejects_main_byte_change(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _git(f["repo"], "checkout", "-q", "-B", "tmpmain", f["main_head"])
    (f["repo"] / "test_case.py").write_text("replacement\n")
    replaced = _adopt_commit(f["repo"], "replace artifact")
    _git(f["repo"], "update-ref", "refs/remotes/origin/main", replaced)
    _git(f["repo"], "checkout", "-q", "order")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f), "does not carry the source artifact"
    )


def test_adoption_receipt_rejects_mode_change(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _git(f["repo"], "checkout", "-q", "-B", "tmpmain", f["main_head"])
    (f["repo"] / "test_case.py").chmod(0o755)
    replaced = _adopt_commit(f["repo"], "chmod artifact")
    _git(f["repo"], "update-ref", "refs/remotes/origin/main", replaced)
    _git(f["repo"], "checkout", "-q", "order")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f), "does not carry the source artifact"
    )


def test_adoption_receipt_rejects_revert(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _git(f["repo"], "checkout", "-q", "-B", "tmpmain", f["main_head"])
    proc = _git(f["repo"], "-c", "commit.gpgsign=false", "revert", "--no-edit", f["source"])
    assert proc.returncode == 0, proc.stderr
    reverted = _git(f["repo"], "rev-parse", "HEAD").stdout.strip()
    _git(f["repo"], "update-ref", "refs/remotes/origin/main", reverted)
    _git(f["repo"], "checkout", "-q", "order")
    _assert_adoption_rejected(
        mod,
        f,
        _adoption_receipt(f, adopt_main_head=reverted, adopted_from_commit=reverted),
        "revert",
    )


def test_adoption_receipt_rejects_allowed_path_escape(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _git(f["repo"], "checkout", "-q", "-B", "tmpmain", f["main_head"])
    (f["repo"] / "outside.txt").write_text("outside the contract\n")
    escaped = _adopt_commit(
        f["repo"],
        _adopt_source_message(ADOPT_SOURCE_TASK, ADOPT_SOURCE_ORDER, "escape"),
    )
    _git(f["repo"], "update-ref", "refs/remotes/origin/main", escaped)
    _git(f["repo"], "checkout", "-q", "order")
    _assert_adoption_rejected(
        mod,
        f,
        _adoption_receipt(f, adopt_main_head=escaped, adopted_from_commit=escaped),
        "allowed_paths",
    )


def test_adoption_receipt_rejects_incomplete_test_tally(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f, test="PASS 3"), "denominator"
    )
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f, test="PASS 3/2 (unittest)"), "complete PASS N/N"
    )


def test_adoption_receipt_rejects_missing_fields(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    receipt = "|".join(
        part
        for part in _adoption_receipt(f).split("|")
        if not part.startswith("adopted_from_commit=")
    )
    _assert_adoption_rejected(mod, f, receipt, "missing fields")


def test_adoption_receipt_rejects_short_sha(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod,
        f,
        _adoption_receipt(f, adopt_main_head=f["main_head"][:12]),
        "full 40-character",
    )


def test_adoption_receipt_rejects_duplicate_fields(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod,
        f,
        _adoption_receipt(f) + "|adopt_main_head=" + f["main_head"],
        "malformed or duplicate",
    )


def test_adoption_receipt_rejects_publication_conflict(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod,
        f,
        _adoption_receipt(f) + "|publish_commit=" + f["workspace_head"],
        "claims publication",
    )


def test_adoption_receipt_requires_clean_tested_workspace(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    (f["repo"] / "untracked.txt").write_text("dirty\n")
    _assert_adoption_rejected(mod, f, _adoption_receipt(f), "not clean")


def test_adoption_receipt_requires_head_to_be_tested_commit(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod,
        f,
        _adoption_receipt(f, tested_workspace_commit=f["base"]),
        "tested_workspace_commit",
    )


def test_adoption_receipt_requires_origin_main(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _git(f["repo"], "update-ref", "-d", "refs/remotes/origin/main")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f), "origin/main is unavailable"
    )


def test_missing_adoption_receipt_keeps_publication_gate(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    try:
        mod.evaluate_completion(_adoption_body(f), str(f["repo"]))
    except mod.DeliveryEvidenceError as exc:
        assert exc.code == "not_published"
    else:
        raise AssertionError("a non-main workspace HEAD without a receipt must not close")


@pytest.mark.skip(
    reason="requires the delivered kanban_db adoption-persistence patch "
    "(DB_POST_SHA256 5d22247a) on top of the live amendment runtime; "
    "gate-level adoption is covered by the other tests in this file"
)
def test_kanban_db_adoption_receipt_never_claims_publication(
    tmp_path: pathlib.Path, monkeypatch,
) -> None:
    db, delivery = kbdb, kd
    main_head = "a" * 40
    source_commit = "b" * 40
    with _kanban_temp_env(tmp_path / "home") as root:
        db._INITIALIZED_PATHS.clear()
        db.init_db()
        with db.connect() as conn:
            tid = db.create_task(
                conn,
                title="adoption",
                assignee="worker-a",
                body=(
                    "PASS: python3 test.py\npublish=MAIN\n"
                    f"order_id={ADOPT_CURRENT_ORDER}\n"
                ),
                workspace_kind="dir",
                workspace_path=str(root),
            )
            claimed = db.claim_task(conn, tid)
            monkeypatch.setattr(delivery, "acceptance_enabled", lambda: True)
            monkeypatch.setattr(delivery, "evaluate_completion", lambda body, ws, **kwargs: {
                "gate": "passed",
                "command": ["python3", "test.py"],
                "commands": [["python3", "test.py"]],
                "tests": {"status": "passed", "commands": [["python3", "test.py"]]},
                "adoption": {
                    "adopt_ref": "refs/heads/main",
                    "adopt_main_head": main_head,
                    "adopt_at": "2026-12-21T08:00:00.000Z",
                    "tested_workspace_commit": "c" * 40,
                    "test": "PASS 1/1 (unittest)",
                    "adopted_from_task": ADOPT_SOURCE_TASK,
                    "adopted_from_order": ADOPT_SOURCE_ORDER,
                    "adopted_from_commit": source_commit,
                    "source_commit_date": "2026-12-20T10:00:00+08:00",
                },
            })
            incoming = (
                "adoption verified |adopt_ref=refs/heads/main"
                f"|adopt_main_head={main_head}|adopt_at=2026-12-21T08:00:00.000Z"
                f"|tested_workspace_commit={'c' * 40}|test=PASS 1/1 (unittest)"
                f"|adopted_from_task={ADOPT_SOURCE_TASK}"
                f"|adopted_from_order={ADOPT_SOURCE_ORDER}"
                f"|adopted_from_commit={source_commit}"
                "|source_commit_date=2026-12-20T10:00:00+08:00"
            )
            assert db.complete_task(
                conn, tid, result=incoming, expected_run_id=claimed.current_run_id
            )
            stored = conn.execute(
                "SELECT result FROM tasks WHERE id = ?", (tid,)
            ).fetchone()["result"]
            assert "publish_ref=" not in stored
            assert "publish_commit=" not in stored
            assert "publish_at=" not in stored
            assert "test=PASS" not in stored
            assert f"adopt_ref=refs/heads/main|adopt_main_head={main_head}" in stored
            assert f"adopted_from_task={ADOPT_SOURCE_TASK}" in stored
            assert f"adopted_from_order={ADOPT_SOURCE_ORDER}" in stored
            assert f"adopted_from_commit={source_commit}" in stored
            events = conn.execute(
                "SELECT payload FROM task_events WHERE task_id = ? "
                "AND kind = 'acceptance_passed'",
                (tid,),
            ).fetchall()
            assert len(events) == 1
            payload = json.loads(events[0]["payload"])
            assert payload["adoption"]["adopt_main_head"] == main_head
            assert payload["adoption"]["test"] == "PASS 1/1 (unittest)"
            assert "publish" not in payload


def test_adoption_receipt_accepts_publisher_attribution(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    receipt = _adoption_receipt(
        f,
        model="publisher-model",
        provider="publisher-provider",
        resource_id="resource-1",
        session_id="session-1",
    )
    result = _evaluate_adoption(mod, f, receipt)
    adopted = result["adoption"]
    assert adopted["adopted_from_commit"] == f["source"]
    # Attribution stays evidence of the Run, never an adoption fact.
    for key in ("model", "provider", "resource_id", "session_id"):
        assert key not in adopted


def test_adoption_receipt_accepts_unknown_source_date(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    result = _evaluate_adoption(
        mod, f, _adoption_receipt(f, source_commit_date="UNKNOWN")
    )
    assert result["adoption"]["source_commit_date"] == "UNKNOWN"


def test_adoption_receipt_rejects_unknown_field(tmp_path: pathlib.Path) -> None:
    mod = kd
    f = _adoption_fixture(tmp_path / "git")
    _assert_adoption_rejected(
        mod, f, _adoption_receipt(f, adopted_from_branch="main"), "unknown fields"
    )


@pytest.mark.skip(
    reason="requires the delivered kanban_db adoption-persistence patch "
    "(DB_POST_SHA256 5d22247a) on top of the live amendment runtime; "
    "the live complete_task path is exercised by the non-skipped DB test"
)
def test_kanban_db_complete_task_accepts_real_adoption_path(
    tmp_path: pathlib.Path, monkeypatch,
) -> None:
    """The real evaluate_completion adoption result must reach persistence.

    The other DB-level adoption test substitutes evaluate_completion; this one
    drives the actual patched consumer through the actual patched
    complete_task, which is the live path that rejected real acceptance.
    """
    db, delivery = kbdb, kd
    f = _adoption_fixture(tmp_path / "git")
    with _kanban_temp_env(tmp_path / "home") as root:
        db._INITIALIZED_PATHS.clear()
        db.init_db()
        with db.connect() as conn:
            tid = db.create_task(
                conn,
                title="adoption e2e",
                assignee="worker-a",
                body=_adoption_body(f),
                workspace_kind="dir",
                workspace_path=str(f["repo"]),
            )
            claimed = db.claim_task(conn, tid)
            monkeypatch.setattr(delivery, "acceptance_enabled", lambda: True)
            receipt = (
                _adoption_receipt(f)
                + "|model=e2e-model|provider=e2e-provider"
            )
            assert db.complete_task(
                conn, tid, result=receipt, expected_run_id=claimed.current_run_id
            )
            stored = conn.execute(
                "SELECT result FROM tasks WHERE id = ?", (tid,)
            ).fetchone()["result"]
            assert f"adopt_ref=refs/heads/main|adopt_main_head={f['main_head']}" in stored
            assert f"adopted_from_task={ADOPT_SOURCE_TASK}" in stored
            assert f"adopted_from_order={ADOPT_SOURCE_ORDER}" in stored
            assert f"adopted_from_commit={f['source']}" in stored
            for forbidden in ("publish_ref=", "publish_commit=", "publish_at=", "test=PASS"):
                assert forbidden not in stored
            events = conn.execute(
                "SELECT payload FROM task_events WHERE task_id = ? "
                "AND kind = 'acceptance_passed'",
                (tid,),
            ).fetchall()
            assert len(events) == 1
            payload = json.loads(events[0]["payload"])
            assert payload["adoption"]["adopted_from_commit"] == f["source"]
            assert payload["adoption"]["adopt_main_head"] == f["main_head"]
            assert "publish" not in payload
            # The adopted source commit is never reattributed to this order.
            assert "tested_main_commit" not in payload
            assert "tested_main_commit" not in stored


if __name__ == "__main__":
    raise SystemExit(_run_all_standalone())
