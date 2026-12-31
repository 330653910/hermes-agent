"""Regression contract for linked-worktree anchors and module shadowing.

A linked worktree passed as ``--workspace worktree:<path>`` is an anchor, not a
shared worker checkout: each task must get its own linked worktree under the
primary checkout root. Worker subprocesses must also refuse to import Python
packages from the task workspace (PYTHONSAFEPATH=1).
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    """Isolated HERMES_HOME with an empty kanban DB."""
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def _init_git_repo(repo):
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.invalid"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    (repo / "README.md").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)


def test_linked_worktree_anchor_returns_per_task_worktree(kanban_home, tmp_path):
    primary = tmp_path / "primary"
    _init_git_repo(primary)
    linked = primary / "linked-checkout"
    subprocess.run(
        ["git", "-C", str(primary), "worktree", "add", "-q", "-b", "shared-anchor", str(linked)],
        check=True,
    )
    assert kb._is_linked_worktree_checkout(linked)
    assert kb._main_repo_root_from_linked_worktree(linked) == primary.resolve()

    with kb.connect() as conn:
        t = kb.create_task(
            conn,
            title="ship from linked anchor",
            workspace_kind="worktree",
            workspace_path=str(linked),
        )
        task = kb.get_task(conn, t)
        ws = kb.resolve_workspace(task)
        # Re-resolution on the same task reuses its own worktree.
        assert kb.resolve_workspace(kb.get_task(conn, t)) == ws

    expected = primary / ".worktrees" / t
    assert ws == expected
    assert ws.exists()
    assert ws != linked
    assert kb._is_linked_worktree_checkout(ws)
    # The shared anchor checkout is untouched.
    assert (linked / "README.md").read_text(encoding="utf-8") == "base\n"


def test_persisted_own_worktree_is_reused(kanban_home, tmp_path):
    primary = tmp_path / "primary"
    _init_git_repo(primary)
    with kb.connect() as conn:
        t = kb.create_task(
            conn,
            title="owned",
            workspace_kind="worktree",
            workspace_path=str(primary),
        )
        ws = kb.resolve_workspace(kb.get_task(conn, t))
        assert ws.parent.name == ".worktrees" and ws.name == t
        # Persisted own worktree is reused verbatim on re-resolution.
        assert kb.resolve_workspace(kb.get_task(conn, t)) == ws


def test_worker_env_pins_pythonsafepath(kanban_home, tmp_path, monkeypatch):
    """Spawn env must set PYTHONSAFEPATH=1 so workspace Python packages cannot
    shadow the deployed runtime."""
    primary = tmp_path / "primary"
    _init_git_repo(primary)
    captured = {}

    def fake_popen(cmd, **kwargs):
        captured["env"] = kwargs["env"]
        captured["cwd"] = kwargs.get("cwd")
        import types
        proc = types.SimpleNamespace(pid=999999)
        return proc

    with kb.connect() as conn:
        t = kb.create_task(
            conn,
            title="spawn probe",
            workspace_kind="worktree",
            workspace_path=str(primary),
            assignee="shared",
        )
        task = kb.get_task(conn, t)
        workspace = kb.resolve_workspace(task)
        import subprocess
        monkeypatch.setattr(subprocess, "Popen", fake_popen)
        kb._default_spawn(task, str(workspace), board="default")
    assert captured["env"]["PYTHONSAFEPATH"] == "1"
    assert captured["cwd"] == str(workspace)
