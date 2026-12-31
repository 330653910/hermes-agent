"""Stale verifier classification after a lawful PASS-only contract amendment.

Covers the production defect on t_9aca456d / t_c17d3fab: after Owner #568
authorized PASS-only compatibility amendments, a worker quoted the historical
``missing_test_verifier`` (and another order's exhausted retry budget) in a new
blocked reason. ``reconcile_retryable_blocks`` must re-evaluate the CURRENT
contract and root cause instead of repeating a stale DEFECT / RETRY_EXHAUSTED
classification, while keeping protected holds, independent blockers, open runs
and the retry budget fail closed.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb

AUTH = "#568/7309189798"
STALE_REASON = (
    "missing_test_verifier: contract requires tests but declares no explicit "
    "supported verifier command; extension-based runner inference is disabled"
)
QUOTED_REASON = (
    "Blocked (contract/gate mismatch, not implementation). Evidence: "
    "Run1852 blocked by missing_test_verifier; t_c2710b5c retry budget exhausted "
    "failures=2/2 gave_up. Remaining work: Foreman/Owner must amend PASS; "
    "no commit/publish performed."
)


@pytest.fixture
def conn(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "kanban").mkdir(parents=True)
    (home / "workspaces").mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    db_path = kb.kanban_db_path(board="default")
    kb._INITIALIZED_PATHS.discard(str(db_path.resolve()))
    return kb.connect(db_path)


def _contract_body(pass_text: str) -> str:
    fields = {
        "WHO": "authorized native worker",
        "GOAL": "read-only diagnosis report",
        "PASS": pass_text,
        "allowed_paths": "docs/operations/report-v1.md",
        "billing_policy": "FREE_ONLY",
        "data_scope": "ORDINARY_NON_SENSITIVE",
        "authorization_ref": AUTH,
        "outcome_ref": "RESOURCES",
        "gap_key": "stale-verifier-amendment-v1",
        "priority": "10",
        "TERMINAL PROTOCOL": "finish ONLY by calling native MCP kanban_complete/kanban_block.",
    }
    lines = [
        "task_key=stale-verifier-amendment-v1",
        "order_id=b0-direct-stale-verifier-v1",
        "write_key=construction:stale_verifier_amendment_v1",
    ]
    lines += [
        f"{key}: {value}" if key in ("WHO", "GOAL", "PASS") else f"{key}={value}"
        for key, value in fields.items()
    ]
    lines.append("contract_hash=" + "0" * 64)
    lines.append("intake_contract_hash=" + "a" * 64)
    body = "\n".join(lines) + "\n"
    return body.replace("contract_hash=" + "0" * 64, "contract_hash=" + kb.contract_fingerprint(kb.parse_contract_body(body)))


def _amended_body() -> str:
    return _contract_body(
        "Only docs/operations/report-v1.md; NO_TESTS_REQUIRED(文档或只读审查交付，无源码变更；验收命令为 git diff --check)"
    )


def _create_diagnosis_card(conn, *, reason=STALE_REASON):
    tid = kb.create_task(conn, title="stale verifier diagnosis", assignee="worker-a")
    kb.claim_task(conn, tid)
    kb.block_task(conn, tid, reason=reason)
    return tid


def _append_amendment(conn, tid, body, *, valid=True, authorization=AUTH):
    payload = {
        "schema_version": 2,
        "actor": "default",
        "authorization_ref": authorization,
        "ack_contract_hash": "a" * 64,
        "anchor_contract_hash": "0" * 64,
        "pre_contract_hash": "1" * 64,
        "post_contract_hash": (
            kb.contract_fingerprint(kb.parse_contract_body(body)) if valid else "f" * 64
        ),
        "post_body_sha256": kb._sha256_text(body) if valid else "f" * 64,
        "changed_fields": ["PASS"],
    }
    kb._append_event(conn, tid, "contract_amended", payload)


def _latest_exception(conn, tid):
    row = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? "
        "AND kind = 'exception_classified' ORDER BY id DESC LIMIT 1",
        (tid,),
    ).fetchone()
    return json.loads(row["payload"] or "{}") if row else {}


def test_canonical_recovery_cause_is_safe_transient():
    cause = kb._AMENDMENT_RECOVERY_CAUSE
    assert kb._is_retryable(cause) is True
    assert kb.classify_blocked_exception(cause)["class"] == kb.EXCEPTION_CLASS_SAFE_TRANSIENT


def test_amended_verifier_defect_reclassifies_current_root_cause(conn):
    tid = _create_diagnosis_card(conn)
    body = _amended_body()
    conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid))
    _append_amendment(conn, tid, body)
    # The worker re-blocks, quoting the pre-amendment diagnosis and another
    # order's exhausted retry budget.
    kb._append_event(conn, tid, "blocked", {"reason": QUOTED_REASON})

    retried = kb.reconcile_retryable_blocks(conn, retry_cap=2)
    assert [r[0] for r in retried] == [tid]
    assert retried[0][1] == kb._AMENDMENT_RECOVERY_CAUSE
    exc = _latest_exception(conn, tid)
    assert exc["class"] == kb.EXCEPTION_CLASS_SAFE_TRANSIENT
    assert exc["dedupeKey"] == f"{kb.EXCEPTION_CLASS_SAFE_TRANSIENT}:{exc['causeFingerprint']}"
    assert conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()[0] == "todo"


def test_protected_no_resume_hold_is_not_retried(conn):
    tid = _create_diagnosis_card(conn)
    body = _amended_body()
    conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid))
    _append_amendment(conn, tid, body)
    kb._append_event(conn, tid, "blocked", {"reason": "NO_RESUME (Owner 2026-12-09); " + QUOTED_REASON})

    assert kb.reconcile_retryable_blocks(conn, retry_cap=2) == []
    assert conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()[0] == "blocked"
    assert conn.execute(
        "SELECT COUNT(*) FROM task_events WHERE task_id = ? AND kind = 'retry_scheduled'",
        (tid,),
    ).fetchone()[0] == 0


def test_protected_exception_classification_is_not_retried(conn):
    tid = _create_diagnosis_card(conn)
    body = _amended_body()
    conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid))
    _append_amendment(conn, tid, body)
    kb._append_event(conn, tid, "blocked", {"reason": QUOTED_REASON})
    kb._append_event(conn, tid, "exception_classified", {
        "class": kb.EXCEPTION_CLASS_PROTECTED,
        "dedupeKey": "OWNER_SAFETY_NO_RESUME:test",
    })

    assert kb.reconcile_retryable_blocks(conn, retry_cap=2) == []
    assert conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()[0] == "blocked"


def test_independent_publish_blocker_is_not_retried(conn):
    tid = _create_diagnosis_card(conn)
    body = _amended_body()
    conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid))
    _append_amendment(conn, tid, body)
    kb._append_event(conn, tid, "blocked", {
        "reason": QUOTED_REASON + " publish=MAIN requires HEAD is not contained in origin/main."
    })

    assert kb.reconcile_retryable_blocks(conn, retry_cap=2) == []
    assert _latest_exception(conn, tid)["class"] != kb.EXCEPTION_CLASS_SAFE_TRANSIENT
    assert conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()[0] == "blocked"


def test_unverified_or_unauthorized_amendment_does_not_clear_stale_class(conn):
    for valid, authorization in ((False, AUTH), (True, "")):
        tid = _create_diagnosis_card(conn)
        body = _amended_body()
        conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid))
        _append_amendment(conn, tid, body, valid=valid, authorization=authorization)
        kb._append_event(conn, tid, "blocked", {"reason": QUOTED_REASON})
        assert kb.reconcile_retryable_blocks(conn, retry_cap=2) == []
        assert conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()[0] == "blocked"


def test_current_pass_still_unparseable_does_not_clear_stale_class(conn):
    tid = _create_diagnosis_card(conn)
    body = _contract_body("npx vitest run foo.test.ts")
    conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid))
    _append_amendment(conn, tid, body)
    kb._append_event(conn, tid, "blocked", {"reason": QUOTED_REASON})

    assert kb.reconcile_retryable_blocks(conn, retry_cap=2) == []
    assert _latest_exception(conn, tid)["class"] != kb.EXCEPTION_CLASS_SAFE_TRANSIENT
    assert conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()[0] == "blocked"


def test_newer_gave_up_credit_wall_is_not_masked_by_old_blocked_reason(conn):
    tid = _create_diagnosis_card(conn)
    body = _amended_body()
    conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid))
    _append_amendment(conn, tid, body)
    kb._append_event(conn, tid, "gave_up", {"failures": 2, "error": "ROUND_CREDIT_CAP_EXHAUSTED"})
    conn.execute(
        "UPDATE tasks SET consecutive_failures = 2, last_failure_error = ? WHERE id = ?",
        ("ROUND_CREDIT_CAP_EXHAUSTED", tid),
    )

    assert kb.reconcile_retryable_blocks(conn, retry_cap=2) == []
    assert conn.execute("SELECT status FROM tasks WHERE id = ?", (tid,)).fetchone()[0] == "blocked"
    exc = _latest_exception(conn, tid)
    assert exc["class"] == kb.EXCEPTION_CLASS_WAITING_RESOURCE
    assert "missing_test_verifier" not in exc["dedupeKey"]


def test_retry_budget_and_open_run_remain_hard(conn):
    tid = _create_diagnosis_card(conn)
    body = _amended_body()
    conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid))
    _append_amendment(conn, tid, body)
    kb._append_event(conn, tid, "blocked", {"reason": QUOTED_REASON})
    kb._append_event(conn, tid, "retry_scheduled", {"attempt": 1, "cap": 2})
    kb._append_event(conn, tid, "retry_scheduled", {"attempt": 2, "cap": 2})
    assert kb.reconcile_retryable_blocks(conn, retry_cap=2) == []

    tid2 = _create_diagnosis_card(conn)
    conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (body, tid2))
    _append_amendment(conn, tid2, body)
    kb._append_event(conn, tid2, "blocked", {"reason": QUOTED_REASON})
    conn.execute(
        "INSERT INTO task_runs (task_id, status, started_at) VALUES (?, 'running', 1)",
        (tid2,),
    )
    assert kb.reconcile_retryable_blocks(conn, retry_cap=2) == []
