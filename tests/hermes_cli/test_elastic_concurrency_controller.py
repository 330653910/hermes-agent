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
    # Level AT the Owner base (4): a wall here halves (4 -> 2 -> 1, floor 1).
    _write(path, _ledger([_l1(concurrency=4)], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 4,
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


def test_quota_wall_returns_raised_level_to_base_in_one_step(tmp_path):
    """A wall at a RAISED level steps straight back to the Owner base; the
    raised part is exactly what the wall disproved (no multi-round halving
    10 -> 5 -> 2 -> 1 across separate wall incidents)."""
    path = tmp_path / "resource-state.json"
    key = "quota:acct:shared"
    _write(path, _ledger([_l1(concurrency=2)], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 10,
            "clean_required": 10,
            "clean_completions": 0,
            "last_promoted_at": 900.0,
            "wall_events": 0,
        }
    }))
    out = elastic.note_quota_wall(PROFILE_A, detail="HTTP 429", now=1000.0, path=path)
    assert out == {"group": key, "from": 10, "to": 2, "debounced": False}
    entry = _read(path)["elasticConcurrency"][key]
    assert entry["limit"] == 2 and entry["clean_completions"] == 0
    assert entry["history"][-1]["event"] == "wall_shrink"
    assert entry["history"][-1]["from"] == 10 and entry["history"][-1]["to"] == 2
    assert elastic.group_limit(_read(path), key, 2) == 2

    # Once back at the base a later separate incident halves below base.
    later = elastic.note_quota_wall(PROFILE_A, now=2000.0, path=path)
    assert later == {"group": key, "from": 2, "to": 1, "debounced": False}


def test_idle_decay_steps_raised_level_back_to_base(tmp_path):
    path = tmp_path / "resource-state.json"
    key = "quota:acct:shared"
    _write(path, _ledger([_l1(concurrency=2)], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 5,
            "clean_required": 5,
            "clean_completions": 2,
            "last_promoted_at": 1000.0,
            "wall_events": 0,
        }
    }))
    # Not idle long enough: nothing changes.
    assert elastic.decay_idle(now=1000.0 + 1799.0, path=path) is None
    assert _read(path)["elasticConcurrency"][key]["limit"] == 5

    # One idle window: one step down toward the Owner base.
    first = elastic.decay_idle(now=1000.0 + 1800.0, path=path)
    assert first == {key: {"from": 5, "to": 4}}
    entry = _read(path)["elasticConcurrency"][key]
    assert entry["limit"] == 4 and entry["clean_completions"] == 0
    assert entry["history"][-1]["event"] == "idle_decay"
    assert entry["history"][-1]["from"] == 5 and entry["history"][-1]["to"] == 4
    assert elastic.group_limit(_read(path), key, 2) == 4

    # A fresh clean completion re-proves the bucket: the decay clock resets.
    elastic.note_clean_completion(PROFILE_A, now=3000.0, path=path)
    assert elastic.decay_idle(now=3000.0 + 1799.0, path=path) is None
    assert _read(path)["elasticConcurrency"][key]["limit"] == 4

    # Repeated idle windows walk down to the base and stop there.
    assert elastic.decay_idle(now=3000.0 + 1800.0, path=path) == {key: {"from": 4, "to": 3}}
    assert elastic.decay_idle(now=3000.0 + 3600.0, path=path) == {key: {"from": 3, "to": 2}}
    assert elastic.decay_idle(now=3000.0 + 5400.0, path=path) is None
    assert _read(path)["elasticConcurrency"][key]["limit"] == 2

    # Wall-lowered levels below base are never decayed further.
    _write(path, _ledger([_l1(concurrency=2)], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 1,
            "last_wall_at": 1000.0,
        }
    }))
    assert elastic.decay_idle(now=100000.0, path=path) is None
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
    # Raised level 4 over base 1: one wall returns straight to the base.
    assert written["elasticConcurrency"][key]["limit"] == 1
    assert written["elasticConcurrency"][key]["clean_completions"] == 0

    # A clean completion clears the cooldown AND accrues controller evidence.
    assert kb.clear_provider_quota_cooldown(PROFILE_A) is True
    assert elastic.note_clean_completion(PROFILE_A, path=path)["clean_completions"] == 1
    assert elastic.try_probe(key, now=time.time() + 1000, path=path) == 2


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
    # Raised level 4 over base 1 returns to the base in one step.
    assert written["elasticConcurrency"][key]["limit"] == 1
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


def test_admin_completion_without_worker_env_is_not_clean_evidence(
    monkeypatch, tmp_path
):
    """Order closures from a bare CLI call must never look like clean capacity
    evidence; only dispatcher-spawned workers (HERMES_KANBAN_TASK == task id)
    accrue completion evidence."""
    from pathlib import Path as _Path

    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(_Path, "home", lambda: tmp_path)
    kb.init_db()
    conn = kb.connect()
    try:
        path = home / "kanban" / "resource-state.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        _write(path, _ledger([_l1()]))
        key = "quota:acct:shared"

        admin = kb.create_task(conn, title="admin close", assignee=PROFILE_A,
                               created_by="test", initial_status="running")
        monkeypatch.delenv("HERMES_KANBAN_TASK", raising=False)
        assert kb.complete_task(conn, admin, result="closed by operator") is True
        assert _read(path).get("elasticConcurrency", {}).get(key, {}).get(
            "clean_completions", 0
        ) == 0

        worker = kb.create_task(conn, title="worker run", assignee=PROFILE_A,
                                created_by="test", initial_status="running")
        monkeypatch.setenv("HERMES_KANBAN_TASK", worker)
        assert kb.complete_task(conn, worker, result="real run delivered") is True
        assert _read(path)["elasticConcurrency"][key]["clean_completions"] == 1
    finally:
        conn.close()


def test_channel_projection_shared_bucket_counted_once():
    pools = [
        _l1(pool_id="tencent:account-a", profile=PROFILE_A, concurrency=1),
        _l1(pool_id="tencent:account-b", profile=PROFILE_B, concurrency=1),
    ]
    key = "quota:acct:shared"
    ledger = _ledger(pools, {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 4,
            "clean_completions": 0,
        }
    })
    rows = kw._b05_exact_channel_projections(ledger, now=1000.0)
    assert [r["id"] for r in rows] == ["tencent:account-a", "tencent:account-b"]
    # ONE shared bucket of 4 - never 4 + 4.
    assert sum(r["effective"] for r in rows) == 4
    primary = rows[0]
    peer = rows[1]
    assert primary["effective"] == 4
    assert primary["quotaGroup"] == key
    assert primary["quotaGroupLimit"] == 4
    assert primary["quotaGroupPrimary"] == "tencent:account-a"
    assert peer["effective"] == 0
    assert peer["qualification"] == "SHARED_GROUP_PEER"
    assert peer["quotaGroupLimit"] == 4
    assert peer["quotaGroupMembers"] == ["tencent:account-a", "tencent:account-b"]

    # A cooling member blocks the whole shared bucket in the projection too.
    cooling = [dict(p) for p in pools]
    cooling[1]["cooldown_until"] = 2000.0
    rows2 = kw._b05_exact_channel_projections(_ledger(cooling), now=1000.0)
    assert [r["effective"] for r in rows2] == [0, 0]
    assert all(r["qualification"] == "SHARED_GROUP_UNAVAILABLE" for r in rows2)
    assert all(r["unavailableReason"] == "cooldown_active" for r in rows2)


def test_channel_projection_detached_lifecycle_is_zero():
    pool = {"id": "qiniu:free", "status": "green", "concurrency": 1,
            "lifecycle": "DETACHED"}
    rows = kw._b05_exact_channel_projections(_ledger([pool]), now=1000.0)
    assert len(rows) == 1
    assert rows[0]["effective"] == 0
    assert rows[0]["unavailableReason"] == "lifecycle=detached"


def test_channel_projection_holds_paid_while_free_lane_healthy():
    """Free-first snapshot: a paid L2 channel projects 0 (HELD_BY_FREE_FIRST)
    as long as any healthy L1 free channel exists; once every L1 pool is
    cooling, the paid fallback projects its declared concurrency again."""
    l1 = _l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=2)
    l2 = _l2(pool_id="acct:paid", profile="p-paid", concurrency=1)
    rows = kw._b05_exact_channel_projections(_ledger([l1, l2]), now=1000.0)
    by_id = {r["id"]: r for r in rows}
    assert by_id["acct:glm"]["effective"] == 2
    assert by_id["acct:paid"]["effective"] == 0
    assert by_id["acct:paid"]["qualification"] == "HELD_BY_FREE_FIRST"
    assert by_id["acct:paid"]["unavailableReason"] == "L1_FREE_POOL_HEALTHY"
    # Free lane broken (cooling) -> paid fallback projects again
    l1_cooling = dict(l1, cooldown_until=2000.0)
    rows = kw._b05_exact_channel_projections(_ledger([l1_cooling, l2]), now=1000.0)
    by_id = {r["id"]: r for r in rows}
    assert by_id["acct:glm"]["effective"] == 0
    assert by_id["acct:paid"]["effective"] == 1
    assert by_id["acct:paid"].get("qualification") in (None, "ELIGIBLE")


def _healthy_pressure():
    now = time.time()
    return {
        "ts": now,
        "sources": {"free": now, "df": now},
        "disk": {"status": "OK", "available_percent": 100.0, "used_percent": 0.0},
        "memory": {
            "status": "OK",
            "available_percent": 50.0,
            "used_percent": 50.0,
            "swap_used_percent": 0.0,
        },
    }


def test_dispatch_probe_waits_for_spawnable_room(monkeypatch, tmp_path):
    pools = [_l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=2)]
    key = "quota:acct:shared"
    ledger = _ledger(pools, {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 2,
            "clean_required": 2,
            "clean_completions": 2,
            "wall_events": 0,
        },
    })
    path = tmp_path / "resource-state.json"
    _write(path, ledger)
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)
    monkeypatch.setattr(kw, "_b05_read_ledger", lambda: _read(path))

    conn = _tasks_conn([
        ("running", PROFILE_A), ("running", PROFILE_A), ("ready", None),
    ])
    # write_domain_capacity=1 caps this tick at 1: a +1 probe could not spawn
    # anything, so clean evidence must stay intact and the level unchanged.
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", elastic=True,
        pressure=_healthy_pressure(), thresholds={},
        write_domain_capacity=1,
    )
    assert effective == 1
    assert detail["elastic_probe"] == {}
    assert detail["binding_cap"] == "write_domain_capacity"
    assert _read(path)["elasticConcurrency"][key]["limit"] == 2
    assert _read(path)["elasticConcurrency"][key]["clean_completions"] == 2

    # With the write-domain cap lifted, the extra slot is real: probe fires.
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", elastic=True,
        pressure=_healthy_pressure(), thresholds={},
        write_domain_capacity=4,
    )
    assert detail["elastic_probe"] == {key: {"from": 2, "to": 3}}
    assert _read(path)["elasticConcurrency"][key]["limit"] == 3
    assert effective == 3
    assert detail["binding_cap"] in ("pool_slots", "demand")


def test_controller_history_records_wall_and_probe(tmp_path):
    path = tmp_path / "resource-state.json"
    key = "quota:acct:shared"
    _write(path, _ledger([_l1()], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 1,
            "limit": 4,
            "clean_required": 4,
            "clean_completions": 4,
            "wall_events": 0,
        },
    }))

    elastic.note_quota_wall(PROFILE_A, detail="HTTP 429", now=1000.0, path=path)
    history = _read(path)["elasticConcurrency"][key]["history"]
    assert history[-1]["event"] == "wall_shrink"
    assert history[-1]["from"] == 4 and history[-1]["to"] == 1
    assert history[-1]["profile"] == PROFILE_A

    elastic.note_clean_completion(PROFILE_A, now=1100.0, path=path)
    assert elastic.try_probe(key, now=2000.0, path=path) == 2
    history = _read(path)["elasticConcurrency"][key]["history"]
    assert history[-1]["event"] == "probe_up"
    assert history[-1]["from"] == 1 and history[-1]["to"] == 2
    assert history[-1]["clean"] == 1

    # Owner base edit keeps the trail and records the reset itself.
    ledger = _read(path)
    fresh = elastic._fresh_entry(
        ledger["elasticConcurrency"][key], 3, now=2500.0
    )
    assert fresh["limit"] == 3 and fresh["base_concurrency"] == 3
    assert [e["event"] for e in fresh["history"][-2:]] == [
        "probe_up", "owner_base_reset",
    ]


def test_facts_freshness_is_not_masked_by_heartbeat():
    now = time.time()
    iso = lambda offset: time.strftime(
        "%Y-%m-%dT%H:%M:%SZ", time.gmtime(now + offset)
    )
    ledger = {
        "updated_at": iso(-5),
        "policyUpdatedAt": iso(-7200),
        "pools": [
            {"id": "a", "observed_at": iso(-7 * 86400)},
            {"id": "b"},
        ],
    }
    heartbeat = kb._b05_ledger_freshness(ledger, now=now)
    assert heartbeat["status"] == "FRESH"
    facts = kb._b05_ledger_facts_freshness(ledger, now=now)
    assert facts["status"] == "STALE"
    assert facts["age_seconds"] >= 7195
    assert facts["oldest_pool_observation_age_seconds"] >= 7 * 86400 - 5
    assert facts["pools_without_observed_at"] == 1
    assert facts["advisory"] is True
    unknown = kb._b05_ledger_facts_freshness({"pools": []}, now=now)
    assert unknown["status"] == "UNKNOWN"


def test_shared_bucket_wall_cools_sibling_l1_profiles(monkeypatch, tmp_path):
    pools = [
        _l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=1),
        _l1(pool_id="acct:hy", profile=PROFILE_B, concurrency=1),
    ]
    path = tmp_path / "resource-state.json"
    _write(path, _ledger(pools))
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)

    assert kb.record_provider_quota_wall(PROFILE_A, detail="HTTP 429") is True
    cooldowns = _read(path)["profileQuotaCooldowns"]
    assert PROFILE_A in cooldowns and PROFILE_B in cooldowns
    assert cooldowns[PROFILE_B]["shared_account_wall_from"] == PROFILE_A
    assert cooldowns[PROFILE_B]["until"] > time.time()

    assert kb.clear_provider_quota_cooldown(PROFILE_A) is True
    cooldowns = _read(path)["profileQuotaCooldowns"]
    assert PROFILE_A not in cooldowns and PROFILE_B in cooldowns


def test_shared_bucket_resource_failure_cools_sibling_profiles(tmp_path):
    from hermes_cli import resource_eligibility as re_mod

    pools = [
        _l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=1),
        _l1(pool_id="acct:hy", profile=PROFILE_B, concurrency=1),
    ]
    path = tmp_path / "resource-state.json"
    _write(path, _ledger(pools))
    assert re_mod.record_resource_failure(
        PROFILE_A,
        scope="profile",
        reason="provider_auth",
        detail="HTTP 401",
        path=path,
    ) is True
    cooldowns = _read(path)["profileQuotaCooldowns"]
    assert PROFILE_A in cooldowns and PROFILE_B in cooldowns
    assert cooldowns[PROFILE_B]["reason"] == "shared quota/entitlement wall"


def _pressure(disk=None, mem=None, swap=None):
    return {
        "ts": 1000.0,
        "sources": {"df": 1000.0, "memory_pressure": 1000.0},
        "disk": disk if disk is not None else {
            "status": "OK", "available_percent": 50.0, "used_percent": 50.0,
        },
        "memory": mem if mem is not None else {
            "status": "OK", "available_percent": 50.0, "used_percent": 50.0,
            "swap_used_percent": swap,
        },
    }


def test_pressure_confirmation_holds_single_marginal_disk_dip():
    threshold_10 = {"status": "OK", "available_percent": 9.8}  # dithers around 10%
    previous = _pressure(disk={"status": "OK", "available_percent": 10.2})
    view, notes = kw._b05_pressure_confirmation(
        _pressure(disk=threshold_10), previous, {}
    )
    assert notes["disk"]["state"] == "confirming"
    # Held: the view no longer reports the marginal reading to the reducer.
    assert kw._b05_default_pressure_reduction(4, pressure=view, thresholds={}) == 4
    # Unheld: the single dip would have shrunk by one slot.
    assert kw._b05_default_pressure_reduction(
        4, pressure=_pressure(disk=threshold_10), thresholds={}
    ) == 3
    # Two consecutive low readings confirm the shrink.
    confirmed, notes2 = kw._b05_pressure_confirmation(
        _pressure(disk=threshold_10), _pressure(disk={"status": "OK", "available_percent": 9.9}), {}
    )
    assert notes2["disk"]["state"] == "low"
    assert kw._b05_default_pressure_reduction(4, pressure=confirmed, thresholds={}) == 3
    # No previous observation behaves exactly as before (conservative shrink).
    first, notes3 = kw._b05_pressure_confirmation(_pressure(disk=threshold_10), None, {})
    assert notes3["disk"]["state"] == "low"
    assert kw._b05_default_pressure_reduction(4, pressure=first, thresholds={}) == 3


def test_pressure_confirmation_never_delays_severe_or_owner_tiers():
    severe = _pressure(
        disk={"status": "OK", "available_percent": 4.5},
        mem={"status": "OK", "available_percent": 4.0, "used_percent": 96.0},
    )
    view, notes = kw._b05_pressure_confirmation(severe, _pressure(), {})
    assert notes == {}
    # disk<5 halves 4->2, then memory<5 halves 2->1: both applied immediately.
    assert kw._b05_default_pressure_reduction(4, pressure=view, thresholds={}) == 1
    # Owner-configured disk/swap thresholds are applied untouched.
    owner = {"disk_available_percent_mid": 20.0, "swap_used_percent_high": 80.0}
    dip = _pressure(disk={"status": "OK", "available_percent": 18.0}, swap=0.0)
    view2, notes2 = kw._b05_pressure_confirmation(dip, _pressure(), owner)
    assert notes2 == {}
    assert view2["disk"]["available_percent"] == 18.0


def test_pressure_confirmation_holds_marginal_swap_and_memory_dips():
    mem = {"status": "OK", "available_percent": 8.0, "used_percent": 92.0,
           "swap_used_percent": 70.0}
    view, notes = kw._b05_pressure_confirmation(
        _pressure(mem=mem),
        _pressure(mem={"status": "OK", "available_percent": 50.0, "used_percent": 50.0,
                       "swap_used_percent": 10.0}),
        {},
    )
    assert notes["memory"]["state"] == "confirming"
    assert notes["swap"]["state"] == "confirming"
    assert kw._b05_default_pressure_reduction(4, pressure=view, thresholds={}) == 4
    # Previous tick also under pressure -> both reductions apply.
    view2, notes2 = kw._b05_pressure_confirmation(
        _pressure(mem=mem), _pressure(mem=dict(mem)), {}
    )
    assert notes2["memory"]["state"] == "low"
    assert notes2["swap"]["state"] == "high"
    assert kw._b05_default_pressure_reduction(4, pressure=view2, thresholds={}) == 2


def test_macos_swapusage_parse_is_advisory_only():
    parsed = kw._b05_parse_macos_swapusage(
        "total = 2048.00M  used = 512.00M  free = 1536.00M  (encrypted)"
    )
    assert parsed["used_percent"] == 25.0
    assert parsed["advisory"] is True and parsed["gate_eligible"] is False
    assert kw._b05_parse_macos_swapusage("") is None
    assert kw._b05_parse_macos_swapusage("total = 0.00M  used = 0.00M  free = 0.00M") is None


def test_shared_bucket_dispatch_availability_is_one_shared_counter(monkeypatch, tmp_path):
    """Two free lanes on ONE account bucket (cap 1) must consume one shared
    availability counter: decrementing after spawning via profile A leaves
    profile B with zero availability in the same tick (no 2-worker overspawn)."""
    pools = [
        _l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=1),
        _l1(pool_id="acct:dsv", profile=PROFILE_B, concurrency=1),
    ]
    ledger = _ledger(pools)
    path = tmp_path / "resource-state.json"
    _write(path, ledger)
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)

    conn = _tasks_conn([])
    limits = kb._b05_pool_dispatch_limits(conn)
    assert limits[PROFILE_A]["available"] == 1
    assert limits[PROFILE_B]["available"] == 1
    # Spawning one task through profile A decrements the bucket counter ...
    assert limits[PROFILE_A] is limits[PROFILE_B]
    limits[PROFILE_A]["available"] = max(0, limits[PROFILE_A]["available"] - 1)
    # ... and profile B sees the same bucket exhausted immediately.
    assert limits[PROFILE_B]["available"] == 0


def test_channel_projection_overlays_elastic_level_for_single_member_group():
    """capacity.json must publish the controller level the dispatcher grants,
    not the stale static pool concurrency, for a single-member L1 bucket."""
    pool = _l1(pool_id="opencode:free", profile=PROFILE_A, concurrency=2)
    pool.pop("quotaPoolId")
    key = "id:opencode:free"
    raised = _ledger([pool], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 3,
            "clean_completions": 0,
        }
    })
    rows = kw._b05_exact_channel_projections(raised, now=1000.0)
    assert len(rows) == 1
    assert rows[0]["effective"] == 3
    assert rows[0]["concurrency"] == 2
    assert rows[0]["elasticBase"] == 2
    assert rows[0]["elasticLimit"] == 3
    assert rows[0]["elasticDirection"] == "raised"

    lowered = _ledger([pool], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 1,
            "clean_completions": 0,
        }
    })
    rows = kw._b05_exact_channel_projections(lowered, now=1000.0)
    assert rows[0]["effective"] == 1
    assert rows[0]["elasticDirection"] == "lowered"


def test_dry_run_capacity_read_never_probes_or_mutates_controller(monkeypatch, tmp_path):
    pools = [_l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=2)]
    key = "quota:acct:shared"
    ledger = _ledger(pools, {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 2,
            "clean_required": 2,
            "clean_completions": 2,
            "wall_events": 0,
        },
    })
    path = tmp_path / "resource-state.json"
    _write(path, ledger)
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)
    monkeypatch.setattr(kw, "_b05_read_ledger", lambda: _read(path))

    conn = _tasks_conn([
        ("running", PROFILE_A), ("running", PROFILE_A), ("ready", None),
    ])
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", elastic=True,
        pressure=_healthy_pressure(), thresholds={},
        write_domain_capacity=4, allow_elastic_probe=False,
    )
    assert effective == 2
    assert detail["elastic_probe"] == {}
    assert _read(path)["elasticConcurrency"][key]["limit"] == 2
    assert _read(path)["elasticConcurrency"][key]["clean_completions"] == 2


def test_dispatch_capacity_decays_idle_raised_level_even_with_empty_queue(
    monkeypatch, tmp_path
):
    """A raised level left idle past IDLE_DECAY_SECONDS steps down on the next
    gateway tick even when the queue is empty (where the probe tick never
    fires); read-only capacity reads (CLI dry-run) must not decay anything."""
    pools = [_l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=2)]
    key = "quota:acct:shared"
    now = time.time()
    ledger = _ledger(pools, {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 4,
            "clean_required": 4,
            "clean_completions": 0,
            "last_promoted_at": now - elastic.IDLE_DECAY_SECONDS - 5.0,
            "wall_events": 0,
        },
    })
    path = tmp_path / "resource-state.json"
    _write(path, ledger)
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)
    monkeypatch.setattr(kw, "_b05_read_ledger", lambda: _read(path))

    conn = _tasks_conn([])  # empty queue
    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", elastic=True,
        pressure=_healthy_pressure(), thresholds={}, allow_elastic_probe=False,
    )
    assert detail["elastic_decay"] == {}
    assert _read(path)["elasticConcurrency"][key]["limit"] == 4

    effective, detail = kw._b05_dispatch_capacity(
        conn, ceiling=None, board="default", elastic=True,
        pressure=_healthy_pressure(), thresholds={},
    )
    assert detail["elastic_decay"] == {key: {"from": 4, "to": 3}}
    assert _read(path)["elasticConcurrency"][key]["limit"] == 3
    assert detail["elastic_concurrency"][key]["limit"] == 3
    assert detail["elastic_concurrency"][key]["last_decay_at"] is not None
    channel = next(c for c in detail["channels"] if c["id"] == "acct:glm")
    assert channel["elasticLimit"] == 3 and channel["effective"] == 3


def test_idle_decay_skips_bucket_with_running_work(tmp_path):
    """A bucket with work in flight is busy, not idle: a long run that has not
    completed within the decay window must not demote a raised level."""
    path = tmp_path / "resource-state.json"
    key = "quota:acct:shared"
    _write(path, _ledger([_l1(concurrency=2)], {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 3,
            "clean_required": 3,
            "clean_completions": 0,
            "last_promoted_at": 1000.0,
            "wall_events": 0,
        }
    }))
    idle_window = 1000.0 + elastic.IDLE_DECAY_SECONDS + 60.0
    # Running task on the bucket's profile -> skipped, level unchanged.
    assert elastic.decay_idle(now=idle_window, path=path, busy_keys={key}) is None
    assert _read(path)["elasticConcurrency"][key]["limit"] == 3
    # Another bucket being busy must not mask this bucket's idle decay.
    assert elastic.decay_idle(now=idle_window, path=path, busy_keys={"quota:other"}) == {
        key: {"from": 3, "to": 2}
    }
    assert _read(path)["elasticConcurrency"][key]["limit"] == 2


def test_dispatch_capacity_does_not_decay_busy_bucket(monkeypatch, tmp_path):
    pools = [_l1(pool_id="acct:glm", profile=PROFILE_A, concurrency=2)]
    key = "quota:acct:shared"
    now = time.time()
    ledger = _ledger(pools, {
        key: {
            "schema": elastic.SCHEMA,
            "base_concurrency": 2,
            "limit": 3,
            "clean_required": 3,
            "clean_completions": 0,
            "last_promoted_at": now - elastic.IDLE_DECAY_SECONDS - 60.0,
            "wall_events": 0,
        },
    })
    path = tmp_path / "resource-state.json"
    _write(path, ledger)
    monkeypatch.setattr(kb, "_ledger_path", lambda: path)
    monkeypatch.setattr(kw, "_b05_read_ledger", lambda: _read(path))

    busy = _tasks_conn([("running", PROFILE_A), ("running", PROFILE_A), ("ready", None)])
    _effective, detail = kw._b05_dispatch_capacity(
        busy, ceiling=None, board="default", elastic=True,
        pressure=_healthy_pressure(), thresholds={}, allow_elastic_probe=True,
    )
    assert detail["elastic_decay"] == {}
    assert _read(path)["elasticConcurrency"][key]["limit"] == 3

    idle = _tasks_conn([("ready", None)])
    _effective, detail = kw._b05_dispatch_capacity(
        idle, ceiling=None, board="default", elastic=True,
        pressure=_healthy_pressure(), thresholds={}, allow_elastic_probe=True,
    )
    assert detail["elastic_decay"] == {key: {"from": 3, "to": 2}}
    assert _read(path)["elasticConcurrency"][key]["limit"] == 2


def test_record_provider_quota_wall_only_shrinks_controller_on_rate_wall(
    monkeypatch, tmp_path
):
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

    # Credential wall from the native blocked path: cooldown applies, but it
    # is not concurrency evidence and must not shrink the elastic level.
    assert kb.record_provider_quota_wall(
        PROFILE_A,
        detail="native blocked-exception resource wall: invalid api key credential rejected",
    ) is True
    written = _read(path)
    assert PROFILE_A in written["profileQuotaCooldowns"]
    assert written["elasticConcurrency"][key]["limit"] == 4
    assert written["elasticConcurrency"][key]["wall_events"] == 0

    # A real rate wall still shrinks (raised level -> base in one step).
    assert kb.record_provider_quota_wall(
        PROFILE_A,
        detail="native blocked-exception resource wall: HTTP 429 rate limit exceeded",
    ) is True
    written = _read(path)
    assert written["elasticConcurrency"][key]["limit"] == 1
    assert written["elasticConcurrency"][key]["wall_events"] == 1
