"""Deterministic known-fault hints in terminal_tool result path.

Replaces blind construction-model retries on two measured production faults:
sqlite3 "no such column" and missing GNU timeout on macOS. Hints are derived
from real local schema / platform facts; unknown stays unknown.
"""
import json
import sqlite3
import sys

from tools.terminal_tool import _deterministic_fault_hint, _sqlite_schema_columns


def _make_db(tmp_path):
    db = tmp_path / "kanban.db"
    conn = sqlite3.connect(str(db))
    conn.execute("CREATE TABLE tasks (id TEXT, title TEXT, status TEXT)")
    conn.execute("CREATE TABLE task_runs (id INTEGER, task_id TEXT, outcome TEXT)")
    conn.commit()
    conn.close()
    return db


class TestDeterministicFaultHints:
    def test_sqlite_missing_column_returns_real_schema(self, tmp_path):
        db = _make_db(tmp_path)
        cmd = f"python3 -c \"import sqlite3; c=sqlite3.connect('{db}'); c.execute('SELECT updated_at FROM tasks')\""
        out = "sqlite3.OperationalError: no such column: updated_at"
        hint = _deterministic_fault_hint(cmd, out, 1, "local")
        assert hint is not None
        assert "updated_at" in hint
        assert "id, title, status" in hint
        assert "tasks" in hint

    def test_sqlite_unknown_db_or_table_never_fabricates(self, tmp_path):
        db = _make_db(tmp_path)
        out = "sqlite3.OperationalError: no such column: updated_at"
        assert _deterministic_fault_hint(
            f"sqlite3 {db} 'SELECT updated_at FROM nonexistent_table'", out, 1, "local"
        ) is None
        assert _deterministic_fault_hint(
            "python3 -c \"sqlite3.connect('/tmp/does-not-exist-xyz.db')\"", out, 1, "local"
        ) is None

    def test_sqlite_schema_columns_rejects_unsafe_identifier(self, tmp_path):
        db = _make_db(tmp_path)
        assert _sqlite_schema_columns(str(db), "tasks; DROP TABLE tasks") is None
        assert _sqlite_schema_columns(str(db), "tasks") == ["id", "title", "status"]

    def test_missing_gnu_timeout_returns_deterministic_alternative(self):
        hint = _deterministic_fault_hint(
            "timeout 10 python3 probe.py", "bash: timeout: command not found", 127, "local"
        )
        assert hint is not None
        assert "GNU 'timeout'" in hint
        assert "gtimeout" in hint

    def test_no_hint_on_unrelated_error_or_remote_backend(self, tmp_path):
        db = _make_db(tmp_path)
        cmd = f"sqlite3 {db} 'SELECT updated_at FROM tasks'"
        out = "sqlite3.OperationalError: no such column: updated_at"
        assert _deterministic_fault_hint(cmd, out, 1, "docker") is None
        assert _deterministic_fault_hint("false", "ordinary failure", 1, "local") is None
        assert _deterministic_fault_hint("echo ok", "ok", 0, "local") is None

    def test_masked_exit_code_still_hints_on_exact_fault_signature(self):
        hint = _deterministic_fault_hint(
            "timeout 10 pytest; echo EXIT=127",
            "/bin/bash: line 2: timeout: command not found\nEXIT=127",
            0,
            "local",
        )
        assert hint is not None and "gtimeout" in hint

    def test_live_terminal_tool_attaches_hint_without_altering_output(self, tmp_path):
        """Real local subprocess through terminal_tool -> hint attached, exit code intact."""
        from tools.terminal_tool import terminal_tool
        from unittest.mock import patch

        db = _make_db(tmp_path)
        cmd = (
            f"{sys.executable} -c "
            "\"import sqlite3; c=sqlite3.connect('"
            + str(db)
            + "'); c.execute('SELECT updated_at FROM tasks')\""
        )
        with patch("tools.terminal_tool._get_env_config", return_value={
            "env_type": "local", "timeout": 30, "cwd": str(tmp_path),
            "host_cwd": None, "modal_mode": "auto", "docker_image": "",
            "singularity_image": "", "modal_image": "", "daytona_image": "",
        }), patch("tools.terminal_tool._start_cleanup_thread"):
            res = json.loads(terminal_tool(command=cmd, timeout=30))

        assert res["exit_code"] == 1
        assert "no such column: updated_at" in res["output"]
        assert "hint" in res
        assert "id, title, status" in res["hint"]
