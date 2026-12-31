"""Resource-type blockage autonomous recovery on the existing native chain.

Covers t_95d95d9b / Run2574 / event53565: HTTP 429 free-campaign walls must
not re-wake the same model, same-root-cause events must be idempotent, and
cooldown recovery / legal replacement must requalify the SAME card through
the 9fbdb9f5 native Gateway tick without a new scheduler or state ledger.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

import cli
from hermes_cli import kanban_db as kb

SAMPLE_429_A = (
    "worker ended its turn without kanban_complete/kanban_block; last message: "
    "API call failed after 1 retries: HTTP 429: Too many requests for this free "
    "model (request_id: chatcmpl-547a3420edb04e7ab17838353655a2f2)"
)
SAMPLE_429_B = (
    "worker ended its turn without kanban_complete/kanban_block; last message: "
    "API call failed after 1 retries: HTTP 429: Too many requests for this free "
    "model (request_id: chatcmpl-9d4106a85f514d3eb1d62c8a781d6efa)"
)


@pytest.fixture
def isolated_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "kanban").mkdir(parents=True)
    (home / "workspaces").mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    db_path = kb.kanban_db_path(board="default")
    kb._INITIALIZED_PATHS.discard(str(db_path.resolve()))
    kb.init_db()
    monkeypatch.setattr(
        kb, "_verify_contract_ack",
        lambda tid, body, fields, authorization, *, legacy_single_hash=False: {
            "ack_contract_hash": "test-ack-hash",
        },
    )
    return home


def _write_test_ledger(home, *, cooling=False, replacement=True):
    import datetime
    import time

    now = time.time()
    pools = [{
        "id": "qiniu:account-conatus-free", "provider": "qiniu",
        "profiles": ["qiniu-conatus"], "status": "green", "concurrency": 1,
        "cooldown_until": None, "resource_tier": "L1_FREE",
        "entitlement": "FREE_ONLY", "paid_fallback": False,
    }]
    if replacement:
        pools.append({
            "id": "opencode:free", "provider": "opencode-acp",
            "profiles": ["b05-iceman-worker"], "status": "green", "concurrency": 2,
            "cooldown_until": None, "resource_tier": "L1_FREE",
            "entitlement": "FREE_ONLY", "paid_fallback": False,
        })
    ledger = {
        "schema": "AROVA-B05-RESOURCE-STATE-V1",
        "updated_at": datetime.datetime.fromtimestamp(
            now, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "pools": pools,
    }
    if cooling:
        ledger["profileQuotaCooldowns"] = {
            "qiniu-conatus": {
                "until": now + 3600, "cooldown_seconds": 3600,
                "at": ledger["updated_at"], "failures": 1,
                "reason": "provider quota/entitlement wall",
            }
        }
    (home / "kanban" / "resource-state.json").write_text(
        json.dumps(ledger, ensure_ascii=False), encoding="utf-8"
    )


def _create_resource_wait_card(conn, *, cause=SAMPLE_429_B, assignee="qiniu-conatus",
                               authorization="owner:#568/7309189798", title="429-card"):
    body = (
        "GOAL: recover existing native evidence\n"
        "PASS: python3 scripts/test_x.py\n"
        "allowed_paths=scripts/test_x.py\n"
        "billing_policy=AUTHORIZED_SPEND\n"
        "authorization_ref=" + authorization + "\n"
        "order_id=b0-direct-test0001\n"
        "task_key=test-resource-wait\n"
        "write_key=construction:test_resource_wait\n"
    )
    tid = kb.create_task(conn, title=title, body=body, assignee=assignee)
    cls = kb.classify_blocked_exception(cause)
    with kb.write_txn(conn):
        conn.execute("UPDATE tasks SET status='blocked', last_failure_error=? WHERE id=?",
                     (cause, tid))
        kb._append_event(conn, tid, "blocked", {"reason": cause})
        kb._append_event(conn, tid, "exception_classified", {
            "class": cls["class"],
            "nextAction": cls["nextAction"],
            "causeFingerprint": cls["fingerprint"],
            "exceptionGroup": cls["exceptionGroup"],
            "causeKnown": cls["causeKnown"],
            "effectKnown": cls["effectKnown"],
            "attempts": 0,
            "retryCap": 2,
        })
    return tid, cls


def test_429_wall_is_recognized_without_hex_false_positive():
    assert cli._kanban_provider_wall(SAMPLE_429_B)
    assert cli._kanban_provider_wall(
        "429 \u60a8\u7684\u4f7f\u7528\u91cf\u5df2\u8d85\u51fa\u9891\u7387\u9650\u5236"
    )
    assert not cli._kanban_provider_wall("task complete: chatcmpl-429abc123def456")
    assert not cli._kanban_provider_wall("task complete: 3 files changed")


def test_429_wall_does_not_re_wake_model(monkeypatch, isolated_home):
    import os

    sent = {"n": 0}

    class FakeCli:
        def chat(self, _prompt):
            sent["n"] += 1
            return SAMPLE_429_B

    monkeypatch.setattr(cli, "_kanban_task_still_running", lambda tid: True)
    monkeypatch.setenv("HERMES_KANBAN_TASK", "t_95d95d9b")
    os.environ.pop(cli.KANBAN_NUDGE_COUNT_ENV, None)
    assert cli._kanban_continue_dead_end(FakeCli(), SAMPLE_429_B) == SAMPLE_429_B
    assert sent["n"] == 0
    assert os.environ.get(cli.KANBAN_NUDGE_COUNT_ENV) is None

    with kb.connect() as conn:
        tid, _ = _create_resource_wait_card(conn)
        with kb.write_txn(conn):
            cur = conn.execute(
                "INSERT INTO task_runs (task_id, profile, status, started_at) "
                "VALUES (?, 'qiniu-conatus', 'running', ?)",
                (tid, int(__import__("time").time())),
            )
            conn.execute(
                "UPDATE tasks SET status='running', claim_lock='bogon:1', current_run_id=? "
                "WHERE id=?", (cur.lastrowid, tid),
            )
    monkeypatch.setenv("HERMES_KANBAN_TASK", tid)
    os.environ.pop("HERMES_KANBAN_RUN_ID", None)
    cli._kanban_block_on_dead_end(SAMPLE_429_B)
    with kb.connect() as conn:
        row = conn.execute("SELECT status, consecutive_failures FROM tasks WHERE id=?", (tid,)).fetchone()
        run = conn.execute("SELECT status, outcome FROM task_runs WHERE task_id=?", (tid,)).fetchone()
        events = conn.execute("SELECT kind FROM task_events WHERE task_id=?", (tid,)).fetchall()
    assert row["status"] == "ready"
    assert row["consecutive_failures"] == 0
    assert run["outcome"] == "rate_limited"
    assert any(e["kind"] == "rate_limited" for e in events)


def test_same_root_cause_fingerprint_is_idempotent(isolated_home):
    a = kb.classify_blocked_exception(SAMPLE_429_A)
    b = kb.classify_blocked_exception(SAMPLE_429_B)
    assert a == b
    assert a["class"] == kb.EXCEPTION_CLASS_WAITING_RESOURCE
    assert a["exceptionGroup"] == "RESOURCE_WAITING_QUOTA"
    different = kb.classify_blocked_exception(
        SAMPLE_429_B.replace("HTTP 429", "HTTP 401")
    )
    assert different["fingerprint"] != a["fingerprint"]
    with kb.connect() as conn:
        tid, cls = _create_resource_wait_card(conn)
        dedupe = f"{cls['fingerprint']}:123456"
        assert kb._record_exception_event(conn, tid, "exception_classified", {
            "class": cls["class"], "causeFingerprint": cls["fingerprint"],
        }, dedupe) is True
        assert kb._record_exception_event(conn, tid, "exception_classified", {
            "class": cls["class"], "causeFingerprint": cls["fingerprint"],
        }, dedupe) is False
        count = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id=? AND kind='exception_classified'",
            (tid,),
        ).fetchone()[0]
        # One from card setup + one idempotent classification for the same key.
        assert count == 2


def _patch_requalification_evidence(monkeypatch, *, ok=True):
    if ok:
        monkeypatch.setattr(
            kb, "_requalification_evidence",
            lambda conn, tid, *, evidence_kind, evidence_commit, diagnosis_at: {
                "kind": "ROUTE_LIVE_VALIDATION",
                "ref": "qiniu|qiniu|https://api.qnaigc.com/v1|qiniu-conatus",
                "verifiedAt": 123,
            },
        )
    else:
        def deny(*args, **kwargs):
            raise kb.RequalifyError("live managed profile route validation failed")
        monkeypatch.setattr(kb, "_requalification_evidence", deny)


def test_original_resource_recovered_requalifies_once(isolated_home, monkeypatch):
    _write_test_ledger(isolated_home)
    _patch_requalification_evidence(monkeypatch, ok=True)
    with kb.connect() as conn:
        tid, cls = _create_resource_wait_card(conn)
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == [tid]
        row = conn.execute("SELECT status, consecutive_failures, assignee FROM tasks WHERE id=?",
                           (tid,)).fetchone()
        assert row["status"] == "ready"
        assert row["consecutive_failures"] == 0
        assert row["assignee"] == "qiniu-conatus"
        ev = conn.execute("SELECT payload FROM task_events WHERE task_id=? AND kind=?",
                          (tid, kb.REQUALIFY_EVENT)).fetchone()
        pl = json.loads(ev["payload"])
        assert pl["recoveryKind"] == "RESOURCE_WAIT"
        assert pl["causeFingerprint"] == cls["fingerprint"]
        # Replay is a no-op; no second card or event.
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 1


def test_cooling_with_qualified_replacement_switches_same_order(isolated_home, monkeypatch):
    _write_test_ledger(isolated_home, cooling=True, replacement=True)
    _patch_requalification_evidence(monkeypatch, ok=False)
    monkeypatch.setattr(kb, "_b05_blocked_profile_reasons", lambda conn=None: {"qiniu-conatus": "PROFILE_COOLING"})
    monkeypatch.setattr(kb, "_b05_pool_dispatch_limits", lambda conn: {
        "qiniu-conatus": {"pool_id": "qiniu:account-conatus-free", "available": 0},
        "b05-iceman-worker": {"pool_id": "opencode:free", "available": 2},
    })
    monkeypatch.setattr(kb, "_qualified_rotation_candidates", lambda conn, candidates: list(candidates))
    monkeypatch.setattr(kb, "get_current_board", lambda: "default")
    monkeypatch.setattr(kb, "read_board_metadata",
                        lambda board: {"default_assignees": ["qiniu-conatus", "b05-iceman-worker"]})
    import sys
    fake_mod = type("M", (), {
        "resolve_profile_route": staticmethod(lambda profile: {"eligible": True, "poolId": "opencode:free"})
    })
    monkeypatch.setitem(sys.modules, "hermes_cli.resource_eligibility", fake_mod)
    with kb.connect() as conn:
        tid, _ = _create_resource_wait_card(conn)
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == [tid]
        row = conn.execute("SELECT status, assignee FROM tasks WHERE id=?", (tid,)).fetchone()
        assert row["status"] == "ready"
        assert row["assignee"] == "b05-iceman-worker"
        reassigned = conn.execute(
            "SELECT payload FROM task_events WHERE task_id=? AND kind='reassigned'", (tid,)
        ).fetchone()
        assert json.loads(reassigned["payload"])["source"] == "kanban.resource_wait_requalification"
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []


def test_no_qualified_resource_keeps_waiting(isolated_home, monkeypatch):
    _write_test_ledger(isolated_home, cooling=True, replacement=False)
    _patch_requalification_evidence(monkeypatch, ok=False)
    monkeypatch.setattr(kb, "_b05_blocked_profile_reasons", lambda conn=None: {"qiniu-conatus": "PROFILE_COOLING"})
    monkeypatch.setattr(kb, "_b05_pool_dispatch_limits", lambda conn: {})
    monkeypatch.setattr(kb, "get_current_board", lambda: "default")
    monkeypatch.setattr(kb, "read_board_metadata",
                        lambda board: {"default_assignees": ["qiniu-conatus"]})
    with kb.connect() as conn:
        tid, _ = _create_resource_wait_card(conn)
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        row = conn.execute("SELECT status, assignee FROM tasks WHERE id=?", (tid,)).fetchone()
        assert row["status"] == "blocked"
        assert row["assignee"] == "qiniu-conatus"
        assert conn.execute("SELECT COUNT(*) FROM task_events WHERE task_id=? AND kind=?",
                            (tid, kb.REQUALIFY_EVENT)).fetchone()[0] == 0


@pytest.mark.parametrize("marker", ["OWNER_HOLD active", "SAFETY_HOLD active",
                                    "NO_RESUME owner", "UNKNOWN_EFFECT"])
def test_protected_negative_cases_never_requalify(isolated_home, monkeypatch, marker):
    _write_test_ledger(isolated_home)
    _patch_requalification_evidence(monkeypatch, ok=True)
    with kb.connect() as conn:
        tid, _ = _create_resource_wait_card(conn, cause=SAMPLE_429_B + "; " + marker)
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        assert conn.execute("SELECT status FROM tasks WHERE id=?", (tid,)).fetchone()["status"] == "blocked"


def test_active_claim_and_zero_cap_guard(isolated_home, monkeypatch):
    _write_test_ledger(isolated_home)
    _patch_requalification_evidence(monkeypatch, ok=True)
    with kb.connect() as conn:
        tid, _ = _create_resource_wait_card(conn)
        with kb.write_txn(conn):
            conn.execute("UPDATE tasks SET claim_lock='bogon:1' WHERE id=?", (tid,))
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=2) == []
        conn.execute("UPDATE tasks SET claim_lock=NULL WHERE id=?", (tid,))
        conn.commit()
        assert kb.reconcile_root_cause_eliminated_blocks(conn, retry_cap=0) == []
        assert conn.execute("SELECT status FROM tasks WHERE id=?", (tid,)).fetchone()["status"] == "blocked"
