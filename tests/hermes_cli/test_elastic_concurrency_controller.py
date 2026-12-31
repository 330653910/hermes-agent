"""Closed-loop elastic concurrency controller tests (Owner 2026-12-31).

The shared-account concurrency ceiling is a time-varying observed limit:
start conservative, probe +1 after clean evidence, halve on an observed quota
wall, recover after cooldown, and reset on an Owner configured-base edit.
"""

import json
import sqlite3
import time

from hermes_cli import elastic_concurrency as elastic
from hermes_cli import kanban_db as kb
from gateway import kanban_watchers as kw

PROFILE_A = "p-a"
PROFILE_B = "p-b"


def _l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=1, quota="acct:shared"):
    return {
        "id": pool_id,
        "quotaPoolId": quota,
        "resource_tier": "L1_FREE",
        "status": "green",
        "concurrency": concurrency,
        "cooldown_until": None,
        "entitlement": "FREE_ONLY",
        "paid_fallback": False,
        "profiles": [profile],
    }


def _l2(pool_id="acct:paid", profile="p-paid", concurrency=1, quota="acct:shared"):
    return {
        "id": pool_id,
        "quotaPoolId": quota,
        "resource_tier": "L2_SUBSCRIPTION_PREPAID",
        "status": "green",
        "concurrency": concurrency,
        "cooldown_until": None,
        "entitlement": "EXISTING_CREDITS_ONLY",
        "billing_policy": "AUTHORIZED_SPEND",
        "authorization_ref": "#568/7309189798",
        "credits_only": True,
        "no_auto_topup": True,
        "paid_fallback": False,
        "profiles": [profile],
    }


def _ledger(pools, elastic_state=None, observed_at=None):
    ledger = {
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "updated_at": observed_at or time.strftime(
            "%Y-%m-%dT%H:%M:%SZ", time.gmtime()
        ),
        "pools": pools,
    }
    if elastic_state is not None:
        ledger["elasticConcurrency"] = elastic_state
    return ledger


def _write(path, ledger):
    path.write_text(json.dumps(ledger), encoding="utf-8")


def _read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def _tasks_conn(rows):
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE tasks (id TEXT, status TEXT, assignee TEXT, claim_lock TEXT)"
    )
    for i, (status, assignee) in enumerate(rows):
        conn.execute(
            "INSERT INTO tasks VALUES (?, ?, ?, ?)",
            (f"t_{i}", status, assignee, None),
        )
    conn.commit()
    return conn


def test_initial_limit_is_configured_base():
    ledger = _ledger([_l1()])
    key = kb._b05_pool_identity(_l1(), 0)
    assert key == "quota:acct:shared"
    assert elastic.group_limit(ledger, key, 1) == 1
    assert elastic.group_limit(None, key, 1) == 1


def test_clean_completions_gate_probe_one_step_at_a_time(tmp_path):
    path = tmp_path / "resource-state.json"
    ledger = _ledger([_l1()])
    _write(path, ledger)
    key = "quota:acct:shared"

    # No clean evidence yet -> no promotion even if asked.
    assert elastic.try_probe(key, path=path) is None

    # One real completion at limit 1 permits trying 2.
    assert elastic.note_clean_completion(PROFILE_A, path=path)["clean_completions"] == 1
    assert elastic.try_probe(key, path=path) == 2
    # Promotion resets clean evidence; level 2 now needs 2 clean completions.
    assert elastic.try_probe(key, path=path) is None
    elastic.note_clean_completion(PROFILE_A, path=path)
    assert elastic.try_probe(key, path=path) is None
    elastic.note_clean_completion(PROFILE_A, path=path)
    assert elastic.try_probe(key, path=path) == 3
    written = _read(path)
    assert written["elasticConcurrency"][key]["limit"] == 3
    assert written["elasticConcurrency"][key]["base_concurrency"] == 1
    assert elastic.group_limit(written, key, 1) == 3


def test_quota_wall_halves_and_debounces_same_incident(tmp_path):
    path = tmp_path / "resource-state.json"
    key = "quota:acct:shared"
    _write(path, _ledger([_l1()], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 4,
            "clean_required": 4,
            "clean_completions": 3,
            "wall_events": 0,
        }
    }))

    first = elastic.note_quota_wall(PROFILE_A, now=1000.0, path=path)
    assert first == {"group": key, "from": 4, "to": 2, "debounced": False}
    entry = _read(path)["elasticConcurrency"][key]
    assert entry["limit"] == 2 and entry["clean_completions"] == 0
    assert entry["wall_events"] == 1

    # Second worker of the same incident: no second halving.
    again = elastic.note_quota_wall(PROFILE_A, now=1010.0, path=path)
    assert again["debounced"] is True and again["to"] == 2
    assert _read(path)["elasticConcurrency"][key]["limit"] == 2

    # A later incident (outside debounce) shrinks again, floor 1.
    later = elastic.note_quota_wall(PROFILE_A, now=1400.0, path=path)
    assert later == {"group": key, "from": 2, "to": 1, "debounced": False}
    floor = elastic.note_quota_wall(PROFILE_A, now=2000.0, path=path)
    assert floor == {"group": key, "from": 1, "to": 1, "debounced": False}
    assert _read(path)["elasticConcurrency"][key]["limit"] == 1


def test_promotion_blocked_during_wall_debounce(tmp_path):
    path = tmp_path / "resource-state.json"
    key = "quota:acct:shared"
    _write(path, _ledger([_l1()], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 2,
            "clean_completions": 2,
            "last_wall_at": 1000.0,
            "wall_events": 1,
        }
    }))
    assert elastic.try_probe(key, now=1100.0, path=path) is None
    assert elastic.try_probe(key, now=1400.0, path=path) == 3


def test_owner_configured_base_change_resets_level():
    key = "quota:acct:shared"
    state = {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 6,
            "clean_completions": 2,
            "last_wall_at": 1000.0,
        }
    }
    ledger = _ledger([_l1(concurrency=2)], state)
    # Owner edited concurrency 1 -> 2: stale level 6 must not survive.
    assert elastic.group_limit(ledger, key, 2) == 2
    # And the next wall starts from the new base, not the stale level.
    fresh = elastic._fresh_entry(state[key], 2)
    assert fresh["limit"] == 2 and fresh["clean_completions"] == 0
    assert fresh["last_wall_at"] is None and fresh["wall_events"] == 0


def test_group_assessment_shares_controller_level_across_bucket_members():
    pools = [
        _l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=1),
        _l1(pool_id="acct:hy", profile=PROFILE_B, concurrency=1),
    ]
    key = "quota:acct:shared"
    group = kb._b05_pool_entries(pools)[0]
    assert kb._b05_pool_group_assessment(group, 1000.0, ledger=_ledger(pools)) == (None, 1)

    ledger = _ledger(pools, {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 4,
            "clean_completions": 0,
        }
    })
    # One shared bucket ceiling (4), never 4 + 4.
    assert kb._b05_pool_group_assessment(group, 1000.0, ledger=ledger) == (None, 4)

    # Without a ledger argument the static configured base still applies.
    assert kb._b05_pool_group_assessment(group, 1000.0) == (None, 1)


def test_dispatch_limits_use_controller_level_and_shared_used(monkeypatch, tmp_path):
    pools = [
        _l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=1),
        _l1(pool_id="acct:hy", profile=PROFILE_B, concurrency=1),
    ]
    key = "quota:acct:shared"
    ledger = _ledger(pools, {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 3,
            "clean_completions": 0,
        }
    })
    path = tmp_path / "resource-state.json"
    _write(path, ledger)
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)

    conn = _tasks_conn([("running", PROFILE_A), ("running", PROFILE_B)])
    limits = kb._b05_pool_dispatch_limits(conn)
    assert limits[PROFILE_A]["pool_id"] == limits[PROFILE_B]["pool_id"]
    for name in (PROFILE_A, PROFILE_B):
        assert limits[name]["cap"] == 3
        assert limits[name]["used"] == 2
        assert limits[name]["available"] == 1


def test_l2_paid_group_is_never_governed_or_probed(tmp_path):
    pools = [_l1(), _l2()]
    ledger = _ledger(pools)
    key_l1 = kb._b05_pool_identity(pools[0], 0)
    key_l2 = kb._b05_pool_identity(pools[1], 1)
    assert key_l1 == "quota:acct:shared"
    assert key_l2 == "quota:acct:shared::L2"

    path = tmp_path / "resource-state.json"
    _write(path, ledger)
    assert elastic.group_key_for_profile(ledger, "p-paid") is None
    assert elastic.note_clean_completion("p-paid", path=path) is None
    assert elastic.note_quota_wall("p-paid", path=path) is None
    written = _read(path)
    assert "elasticConcurrency" not in written

    group_l2 = [g for g in kb._b05_pool_entries(pools) if g["id"] == "acct:paid"][0]
    assert kb._b05_pool_group_assessment(group_l2, 1000.0, ledger=_ledger(pools, {
        key_l1: {"base_concurrency": 1, "limit": 9},
        key_l2: {"base_concurrency": 1, "limit": 9},
    })) == (None, 1)


def test_provider_quota_wall_and_clean_completion_hooks(monkeypatch, tmp_path):
    path = tmp_path / "resource-state.json"
    key = "quota:acct:shared"
    ledger = _ledger([_l1()], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 4,
            "clean_required": 4,
            "clean_completions": 4,
            "wall_events": 0,
        }
    })
    _write(path, ledger)
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)

    assert kb.record_provider_quota_wall(PROFILE_A, detail="HTTP 429 rate limit") is True
    written = _read(path)
    assert written["profileQuotaCooldowns"][PROFILE_A]["until"] > time.time() - 5
    assert written["elasticConcurrency"][key]["limit"] == 2
    assert written["elasticConcurrency"][key]["clean_completions"] == 0

    # A clean completion clears the cooldown AND accrues controller evidence.
    assert kb.clear_provider_quota_cooldown(PROFILE_A) is True
    assert elastic.note_clean_completion(PROFILE_A, path=path)["clean_completions"] == 1
    assert elastic.note_clean_completion(PROFILE_A, path=path)["clean_completions"] == 2
    assert elastic.try_probe(key, now=time.time() + 1000, path=path) == 3


def test_record_resource_failure_model_quota_feeds_controller(tmp_path):
    from hermes_cli import resource_eligibility as re_mod

    path = tmp_path / "resource-state.json"
    key = "quota:acct:shared"
    pool = _l1()
    pool["skus"] = ["glm-5.3-flash"]
    ledger = _ledger([pool], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 4,
            "clean_completions": 4,
        }
    })
    _write(path, ledger)
    assert re_mod.record_resource_failure(
        PROFILE_A,
        model="glm-5.3-flash",
        pool_id="acct:glm",
        scope="model",
        reason="model_quota",
        detail="HTTP 429 Too Many Requests",
        path=path,
    ) is True
    written = _read(path)
    assert "glm-5.3-flash" in written["skuCooldowns"]
    assert written["elasticConcurrency"][key]["limit"] == 2
    # A provider-auth failure is not concurrency evidence.
    assert re_mod.is_concurrency_wall_failure("provider authentication required", "401") is False
    assert re_mod.is_concurrency_wall_failure("model_quota", "HTTP 429") is True


def test_gateway_probe_tick_promotes_only_saturated_queued_clean_bucket(
    monkeypatch, tmp_path
):
    pools = [
        _l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=1),
        _l1(pool_id="acct:hy", profile=PROFILE_B, concurrency=1),
    ]
    key = "quota:acct:shared"
    now = time.time()
    ledger = _ledger(pools, observed_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)))
    path = tmp_path / "resource-state.json"
    _write(path, ledger)
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)

    # Not clean yet: saturated + queued but no evidence -> no promotion.
    conn = _tasks_conn([("running", PROFILE_A), ("ready", None)])
    assert kw._b05_elastic_probe_tick(conn, ledger, now=now) == {}

    # One clean completion at level 1 + saturated + work waiting -> +1 probe.
    elastic.note_clean_completion(PROFILE_A, path=path)
    ledger = _read(path)
    promoted = kw._b05_elastic_probe_tick(conn, ledger, now=now)
    assert promoted == {key: {"from": 1, "to": 2}}
    assert _read(path)["elasticConcurrency"][key]["limit"] == 2

    # Not saturated at level 2 (only 1 running): spare slot -> no probe even
    # with enough clean completions.
    for _ in range(3):
        elastic.note_clean_completion(PROFILE_A, path=path)
    ledger = _read(path)
    assert kw._b05_elastic_probe_tick(conn, ledger, now=now) == {}

    # Saturated with 2 running and queued work -> level 2 needs 2 clean
    # completions (the extra completions were capped at `limit` = 2).
    conn2 = _tasks_conn([
        ("running", PROFILE_A), ("running", PROFILE_B), ("ready", None),
    ])
    promoted2 = kw._b05_elastic_probe_tick(conn2, _read(path), now=now)
    assert promoted2 == {key: {"from": 2, "to": 3}}
