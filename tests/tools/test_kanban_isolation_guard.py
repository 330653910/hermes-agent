"""Regression guards for the 2026-12-12 production kanban pollution.

A dispatched worker injected HERMES_KANBAN_DB (highest precedence in
kanban_db.kanban_db_path()) pointing at the production board.  Test fixtures
that set only HERMES_HOME followed that override into production.  These
tests prove the two canonical test entry points now pin the DB to tmp_path,
work without tests/conftest.py, fail closed, and never touch a sentinel
"production" database.  The real ~/.hermes/kanban.db is never opened here.
"""
from __future__ import annotations

import importlib.util
import os
import pathlib
import shutil
import subprocess
import sys

import pytest

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
_TARGETS = {
    "tools": _REPO_ROOT / "tests/tools/test_kanban_tools.py",
    "redaction": _REPO_ROOT / "tests/tools/test_kanban_redaction.py",
}


def _load(path: pathlib.Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def sentinel_db(tmp_path):
    """A sentinel standing in for the production DB; must never be created."""
    return tmp_path / "sentinel-production" / "kanban.db"


def _assert_never_created(db: pathlib.Path):
    assert not db.exists(), f"test wrote to sentinel production DB: {db}"


# A. Scheduler-injected production DB path is overridden by the test entry.
@pytest.mark.parametrize("target", sorted(_TARGETS))
def test_a_injected_production_db_path_is_overridden(monkeypatch, tmp_path,
                                                     sentinel_db, target):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(sentinel_db))
    mod = _load(_TARGETS[target], f"isolated_probe_{target}")
    mod._isolated_kanban_env(monkeypatch, tmp_path)
    from hermes_cli import kanban_db as kb

    resolved = pathlib.Path(kb.kanban_db_path()).resolve()
    assert resolved != sentinel_db.resolve()
    assert resolved.is_relative_to(tmp_path.resolve())
    assert pathlib.Path(os.environ["HERMES_KANBAN_DB"]).resolve() == resolved
    _assert_never_created(sentinel_db)


# B. The test entry auto-switches to a temp DB; task lives only there.
@pytest.mark.parametrize("target", sorted(_TARGETS))
def test_b_entry_switches_to_temp_db(monkeypatch, tmp_path, sentinel_db, target):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(sentinel_db))
    mod = _load(_TARGETS[target], f"entry_probe_{target}")
    _home, db = mod._isolated_kanban_env(monkeypatch, tmp_path)
    from hermes_cli import kanban_db as kb

    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="isolation-probe", assignee="test-worker")
    finally:
        conn.close()

    conn = kb.connect()
    try:
        assert kb.get_task(conn, tid) is not None
    finally:
        conn.close()
    assert db.exists()
    _assert_never_created(sentinel_db)


# C + E. Both modules, copied to an unprotected tests_tools/ directory,
# still isolate: tests pass and the sentinel stays byte-for-byte unchanged.
def test_c_e_copied_tests_tools_never_pollutes_sentinel(tmp_path, sentinel_db):
    unsafe = tmp_path / "tests_tools"
    unsafe.mkdir()
    copies = []
    for target, src in sorted(_TARGETS.items()):
        dst = unsafe / f"test_{target}_copy.py"
        shutil.copyfile(src, dst)
        copies.append(dst)

    before = sentinel_db.read_bytes() if sentinel_db.exists() else None
    env = dict(os.environ)
    env["HERMES_KANBAN_DB"] = str(sentinel_db)  # simulate injected production
    # Deliberately do NOT inject HERMES_KANBAN_RUN_ID: that would break an
    # unrelated pre-existing heartbeat test.  The pollution vector under
    # test is the DB path override only.
    for copy in copies:
        proc = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", str(copy)],
            cwd=str(_REPO_ROOT), env=env, capture_output=True, text=True,
            timeout=300,
        )
        assert proc.returncode == 0, (
            f"{copy.name} failed: {proc.stdout[-2000:]}\n{proc.stderr[-2000:]}"
        )
        assert "passed" in proc.stdout, proc.stdout[-1000:]
    after = sentinel_db.read_bytes() if sentinel_db.exists() else None
    assert before == after
    _assert_never_created(sentinel_db)


# D. Explicit child env does not inherit the production DB path.
@pytest.mark.parametrize("target", sorted(_TARGETS))
def test_d_subprocess_env_isolated(monkeypatch, tmp_path, sentinel_db, target):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(sentinel_db))
    mod = _load(_TARGETS[target], f"child_env_probe_{target}")
    mod._isolated_kanban_env(monkeypatch, tmp_path)
    child_env = mod._isolated_child_env()
    code = (
        "from pathlib import Path;"
        "from hermes_cli import kanban_db as kb;"
        "print(Path(kb.kanban_db_path()).resolve())"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code], cwd=str(_REPO_ROOT), env=child_env,
        capture_output=True, text=True, timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    child_db = pathlib.Path(proc.stdout.strip())
    assert child_db.is_relative_to(tmp_path.resolve())
    assert child_db != sentinel_db.resolve()
    _assert_never_created(sentinel_db)


# F. Fail closed before opening a DB when isolation cannot be confirmed.
@pytest.mark.parametrize("target", sorted(_TARGETS))
def test_f_fail_closed_before_db_open(monkeypatch, tmp_path, sentinel_db, target):
    mod = _load(_TARGETS[target], f"fail_closed_probe_{target}")
    from hermes_cli import kanban_db as kb

    # Force path resolution to the sentinel despite our env pin.
    monkeypatch.setattr(kb, "kanban_db_path", lambda *a, **k: sentinel_db)
    with pytest.raises(AssertionError, match="KANBAN_TEST_DB_NOT_ISOLATED"):
        mod._isolated_kanban_env(monkeypatch, tmp_path)
    _assert_never_created(sentinel_db)


# G. Explicit record check on the sentinel after in-process task creation.
def test_g_sentinel_records_unchanged(monkeypatch, tmp_path, sentinel_db):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(sentinel_db))
    mod = _load(_TARGETS["tools"], "record_probe")
    _home, db = mod._isolated_kanban_env(monkeypatch, tmp_path)
    from hermes_cli import kanban_db as kb

    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="isolation-record-probe",
                             assignee="test-worker")
        rows = conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]
    finally:
        conn.close()
    assert rows >= 1
    assert db.exists()
    _assert_never_created(sentinel_db)
