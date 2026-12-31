"""Automatic root-cause-eliminated requalification on the native Gateway tick.

Covers the Owner-approved controlled continuation: once a verified Provider
route fix is live, every exhausted ordinary order blocked by the same cause is
requalified once through the native lifecycle, preserving retry history,
authorization, workspaces and protected holds.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    db_path = kb.kanban_db_path(board="default")
    kb._INITIALIZED_PATHS.discard(str(db_path.resolve()))
    kb.init_db()
    monkeypatch.setattr(
        kb, "_requalification_evidence",
        lambda conn, tid, *, evidence_kind, evidence_commit, diagnosis_at: {
            "kind": "ROUTE_LIVE_VALIDATION",
            "ref": "copilot-acp|codebuddy-acp|acp://copilot|test-worker",
            "verifiedAt": 123,
        },
    )
    monkeypatch.setattr(
        kb, "_verify_contract_ack",
        lambda tid, body, fields, authorization, *, legacy_single_hash=False: {
            "ack_contract_hash": "test-ack-hash",
        },
    )
    return home


def _exhausted_provider_card(conn, *, cause="PROVIDER_MISMATCH:profile=copilot-acp,ledger=codebuddy-acp",
                             authorization="owner:#568/7309189798", title="provider-blocked"):
    body = (
        "GOAL: fix root cause\n"
        "PASS: python3 scripts/test_x.py\n"
        "allowed_paths=scripts/test_x.py\n"
        "billing_policy=FREE_ONLY\n"
        "authorization_ref=" + authorization + "\n"
        "order_id=b0-direct-test0001\n"
        "task_key=test-root-cause\n"
        "write_key=construction:test_root_cause\n"
    )
    tid = kb.create_task(conn, title=title, body=body, assignee="test-worker")
    with kb.write_txn(conn):
        conn.execute(
            "UPDATE tasks SET status='blocked', consecutive_failures=2, "
            "last_failure_error=? WHERE id=?", (cause, tid),
        )
        kb._append_event(conn, tid, "gave_up", {"error": cause, "failures": 2})
        kb._append_event(conn, tid, "exception_classified", {
            "class": kb.EXCEPTION_CLASS_DEFECT,
            "causeFingerprint": "b30be72519a3bf30",
            "exceptionGroup": "DEFECT_PROVIDER_MISMATCH",
        })
    return tid


def _conn(kanban_home):
    return kb.connect()


def test_auto_requalify_preserves_counter_and_is_idempotent(kanban_home):
    with _conn(kanban_home) as conn:
        tid = _exhausted_provider_card(conn)
        out = kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2)
        assert out == [tid]
        row = conn.execute(
            "SELECT status, consecutive_failures FROM tasks WHERE id=?", (tid,)
        ).fetchone()
        assert row["status"] == "ready"
        assert row["consecutive_failures"] == 2
        ev = conn.execute(
            "SELECT payload FROM task_events WHERE task_id=? AND kind=?",
            (tid, kb.REQUALIFY_EVENT),
        ).fetchone()
        pl = json.loads(ev["payload"])
        assert pl["priorConsecutiveFailures"] == 2
        assert pl["causeFingerprint"] == "b30be72519a3bf30"
        assert pl["authorization_ref"] == "owner:#568/7309189798"
        # Replay must not requalify twice or create another card
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        assert conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id=? AND kind=?",
            (tid, kb.REQUALIFY_EVENT),
        ).fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 1


def test_protected_holds_are_never_requalified(kanban_home):
    with _conn(kanban_home) as conn:
        for marker in ("OWNER_HOLD active", "SAFETY_HOLD active", "NO_RESUME owner", "UNKNOWN_EFFECT"):
            tid = _exhausted_provider_card(
                conn, cause="PROVIDER_MISMATCH " + marker, title=marker,
            )
            assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
            row = conn.execute("SELECT status FROM tasks WHERE id=?", (tid,)).fetchone()
            assert row["status"] == "blocked"


def test_unverified_route_fix_fails_closed(kanban_home, monkeypatch):
    def deny(*args, **kwargs):
        raise kb.RequalifyError("live managed profile route validation failed")

    monkeypatch.setattr(kb, "_requalification_evidence", deny)
    with _conn(kanban_home) as conn:
        tid = _exhausted_provider_card(conn)
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        assert conn.execute("SELECT status FROM tasks WHERE id=?", (tid,)).fetchone()["status"] == "blocked"


def test_non_provider_defect_is_not_auto_requalified(kanban_home):
    with _conn(kanban_home) as conn:
        tid = _exhausted_provider_card(
            conn, cause="missing_test_verifier: PASS declares no explicit verifier",
        )
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        assert conn.execute("SELECT status FROM tasks WHERE id=?", (tid,)).fetchone()["status"] == "blocked"


def test_missing_authorization_ref_requests_evidence_without_claim(kanban_home):
    with _conn(kanban_home) as conn:
        tid = _exhausted_provider_card(conn, authorization="")
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        assert conn.execute("SELECT status FROM tasks WHERE id=?", (tid,)).fetchone()["status"] == "blocked"
        ev = conn.execute(
            "SELECT kind FROM task_events WHERE task_id=? AND kind='authorization_evidence_required'",
            (tid,),
        ).fetchone()
        assert ev is not None


def test_active_run_blocks_requalification(kanban_home):
    with _conn(kanban_home) as conn:
        tid = _exhausted_provider_card(conn)
        with kb.write_txn(conn):
            conn.execute("UPDATE tasks SET claim_lock='bogon:1' WHERE id=?", (tid,))
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        assert conn.execute("SELECT status FROM tasks WHERE id=?", (tid,)).fetchone()["status"] == "blocked"
