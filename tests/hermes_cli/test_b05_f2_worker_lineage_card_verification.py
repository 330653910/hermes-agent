"""B0.5-F2: created-card trust follows the order's worker lineage, not the
current assignee alone, so a successor worker can finish the same original
order without re-verifying the predecessor's identity."""
from __future__ import annotations

import json

import pytest

from hermes_cli import kanban_db as kb


@pytest.fixture
def conn(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr("pathlib.Path.home", lambda: tmp_path)
    kb.init_db()
    with kb.connect_closing() as c:
        yield c


def _setup(conn, created_by="worker-a", successor="worker-b"):
    conn.execute(
        "INSERT INTO tasks(id,title,status,body,assignee,created_at) VALUES(?,?,?,?,?,?)",
        ("t_order1", "original", "ready", "GOAL: g", "worker-a", 1),
    )
    conn.execute(
        "INSERT INTO tasks(id,title,status,body,assignee,created_by,created_at) VALUES(?,?,?,?,?,?,?)",
        ("t_child1", "predecessor card", "todo", "GOAL: child", None, created_by, 2),
    )
    conn.execute(
        "INSERT INTO task_runs(task_id,profile,status,started_at) VALUES(?,?,?,?)",
        ("t_order1", "worker-a", "done", 1),
    )
    conn.execute(
        "INSERT INTO task_events(task_id,kind,payload,created_at) VALUES(?,?,?,?)",
        ("t_order1", "assigned", json.dumps({"assignee": "worker-a"}), 1),
    )
    assert kb.assign_task(conn, "t_order1", successor) is True


def test_successor_accepts_predecessor_card(conn):
    _setup(conn, created_by="worker-a", successor="worker-b")
    verified, phantom = kb._verify_created_cards(conn, "t_order1", ["t_child1"])
    assert verified == ["t_child1"] and phantom == []


def test_unrelated_creator_stays_phantom(conn):
    _setup(conn, created_by="worker-unrelated", successor="worker-b")
    verified, phantom = kb._verify_created_cards(conn, "t_order1", ["t_child1"])
    assert verified == [] and phantom == ["t_child1"]


def test_lineage_from_assignment_event_without_run(conn):
    conn.execute(
        "INSERT INTO tasks(id,title,status,body,assignee,created_at) VALUES(?,?,?,?,?,?)",
        ("t_order2", "original", "ready", "GOAL: g", "worker-b", 1),
    )
    conn.execute(
        "INSERT INTO tasks(id,title,status,body,created_by,created_at) VALUES(?,?,?,?,?,?)",
        ("t_child2", "predecessor card", "todo", "GOAL: child", "worker-a", 2),
    )
    conn.execute(
        "INSERT INTO task_events(task_id,kind,payload,created_at) VALUES(?,?,?,?)",
        ("t_order2", "assigned", json.dumps({"assignee": "worker-a"}), 1),
    )
    verified, phantom = kb._verify_created_cards(conn, "t_order2", ["t_child2"])
    assert verified == ["t_child2"] and phantom == []
