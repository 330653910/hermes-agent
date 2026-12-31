"""Unified resource pool L1/L2/L3 tier tests (Owner 2026-12-25)."""
import pytest
from hermes_cli import kanban_db as kb


def _l1(pool_id="x:l1", quota="x:shared", profiles=None):
    return {
        "id": pool_id,
        "quotaPoolId": quota,
        "resource_tier": "L1_FREE",
        "status": "green",
        "concurrency": 1,
        "cooldown_until": None,
        "entitlement": "FREE_ONLY",
        "paid_fallback": False,
        "profiles": profiles or ["p-l1"],
    }


def _l2(pool_id="x:l2", quota="x:shared", profiles=None):
    return {
        "id": pool_id,
        "quotaPoolId": quota,
        "resource_tier": "L2_SUBSCRIPTION_PREPAID",
        "status": "green",
        "concurrency": 1,
        "cooldown_until": None,
        "entitlement": "EXISTING_CREDITS_ONLY",
        "billing_policy": "AUTHORIZED_SPEND",
        "authorization_ref": "#568/7309189798",
        "credits_only": True,
        "no_auto_topup": True,
        "paid_fallback": False,
        "profiles": profiles or ["p-l2"],
    }


def test_tier_rank_order():
    assert kb._b05_pool_tier_rank(_l1()) == 0
    assert kb._b05_pool_tier_rank(_l2()) == 1
    assert kb._b05_pool_tier_rank({"resource_tier": "L3_PAY_AS_YOU_GO"}) == 2
    assert kb._b05_pool_tier_rank({"dispatch": "INTERFACE_ONLY_DISABLED"}) == 2
    assert kb._b05_pool_tier_rank({}) == 0


def test_l1_and_l2_guards():
    assert kb._b05_pool_paid_path_violation(_l1()) is None
    assert kb._b05_pool_paid_path_violation(_l2()) is None
    l3 = _l2()
    l3["resource_tier"] = "L3_PAY_AS_YOU_GO"
    assert kb._b05_pool_paid_path_violation(l3) == "l3_pay_as_you_go_disabled"
    l2_bad = _l2()
    l2_bad["credits_only"] = False
    assert kb._b05_pool_paid_path_violation(l2_bad) == "l2_credits_only_required"
    l2_no_ref = _l2()
    l2_no_ref.pop("authorization_ref")
    assert kb._b05_pool_paid_path_violation(l2_no_ref) == "l2_authorization_ref_required"
    l1_paid = _l1()
    l1_paid["paid_fallback"] = True
    assert kb._b05_pool_paid_path_violation(l1_paid) == "paid_path_forbidden"


def test_l1_cooldown_does_not_block_l2_on_same_shared_account():
    l1 = _l1()
    l1["cooldown_until"] = 9999999999
    l2 = _l2()
    groups = kb._b05_pool_entries([l1, l2])
    assert len(groups) == 2
    assert kb._b05_pool_group_assessment(groups[0], 1000.0)[0] == "cooldown_active"
    assert kb._b05_pool_group_assessment(groups[1], 1000.0) == (None, 1)


def test_l1_recovery_returns_free_first(monkeypatch, tmp_path):
    import time
    ledger = {"schema": "AROVA-B05-RESOURCE-LEDGER-V1", "pools": [_l1(), _l2()],
              "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    path = tmp_path / "resource-state.json"
    path.write_text(__import__("json").dumps(ledger), encoding="utf-8")
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)
    import sqlite3
    conn = sqlite3.connect(str(tmp_path / "kanban.db"))
    limits = kb._b05_pool_dispatch_limits(conn)
    assert limits["p-l1"]["tier_rank"] == 0
    assert limits["p-l2"]["tier_rank"] == 1
    # L1 cooling -> only L2 available
    ledger["pools"][0]["cooldown_until"] = 9999999999
    path.write_text(__import__("json").dumps(ledger), encoding="utf-8")
    limits = kb._b05_pool_dispatch_limits(conn)
    assert "p-l1" not in limits and "p-l2" in limits
    # L1 recovers -> free-first rank wins even if L2 has zero load
    ledger["pools"][0]["cooldown_until"] = None
    path.write_text(__import__("json").dumps(ledger), encoding="utf-8")
    limits = kb._b05_pool_dispatch_limits(conn)
    assert limits["p-l1"]["tier_rank"] < limits["p-l2"]["tier_rank"]
