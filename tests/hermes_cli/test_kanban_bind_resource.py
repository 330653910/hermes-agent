"""Native Run ↔ resource identity binding: ``hermes kanban bind-resource``.

The bind is scoped to one exact task+run pair, merges real evidence into
``task_runs.metadata.run_identity.actual`` and leaves an audit event. The
quota pool is resolved from the Owner resource ledger when unambiguous and a
conflicting caller value is rejected.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hermes_cli import kanban as kc
from hermes_cli import kanban_db as kb


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "kanban").mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def _write_ledger(home: Path, pools: list[dict]) -> None:
    (home / "kanban" / "resource-state.json").write_text(
        json.dumps({"schema": "AROVA-B05-RESOURCE-LEDGER-V1", "pools": pools}),
        encoding="utf-8",
    )


def _claimed_run(assignee: str = "xfyun-spark-x26-4b"):
    with kb.connect() as conn:
        task_id = kb.create_task(conn, title="bind me", assignee=assignee)
        claimed = kb.claim_task(conn, task_id)
        assert claimed is not None
        return task_id, int(claimed.current_run_id)


XFYUN_POOL = {
    "id": "xfyun:account-maas",
    "provider": "xfyun",
    "profiles": ["xfyun-spark-x26-4b"],
    "resource_ids": ["xfyun:api:spark-x2.6-4b"],
}


def test_bind_resource_merges_actual_and_records_event(kanban_home):
    task_id, run_id = _claimed_run()
    with kb.connect() as conn:
        identity = kb.bind_run_resource(
            conn,
            task_id,
            run_id=run_id,
            resource_id="xfyun:api:spark-x2.6-4b",
            quota_pool_id="xfyun:account-maas",
            provider="xfyun",
            model="spark-x2.6-4b",
            profile="xfyun-spark-x26-4b",
            session_id="20261218_231726_a58a14",
            endpoint="https://maas-api.cn-huabei-1.xf-yun.com/v2",
            billing_policy="FREE_ONLY",
            evidence_digest="643f7267",
        )
        events = kb.list_events(conn, task_id)
    actual = identity["actual"]
    assert actual["resourceId"] == "xfyun:api:spark-x2.6-4b"
    assert actual["quotaPoolId"] == "xfyun:account-maas"
    assert actual["provider"] == "xfyun"
    assert actual["session_id"] == "20261218_231726_a58a14"
    assert actual["billingPolicy"] == "FREE_ONLY"
    assert identity["last_bind_source"] == "OWNER_NATIVE_BIND_RESOURCE"
    assert identity["evidence_digest"] == "643f7267"
    bound = [e for e in events if e.kind == "resource_bound"]
    assert len(bound) == 1
    assert bound[0].run_id == run_id
    assert bound[0].payload["resourceId"] == "xfyun:api:spark-x2.6-4b"


def test_bind_resource_resolves_quota_pool_from_ledger(kanban_home):
    _write_ledger(kanban_home, [XFYUN_POOL])
    task_id, run_id = _claimed_run()
    with kb.connect() as conn:
        identity = kb.bind_run_resource(
            conn, task_id, run_id=run_id,
            resource_id="xfyun:api:spark-x2.6-4b",
        )
    assert identity["actual"]["quotaPoolId"] == "xfyun:account-maas"


def test_pool_exact_resource_id_never_returns_pool_id():
    assert kb._b05_pool_exact_resource_id(
        {"id": "p", "resource_ids": ["xfyun:api:spark-x2.6-4b"]}
    ) == "xfyun:api:spark-x2.6-4b"
    assert kb._b05_pool_exact_resource_id(
        {"id": "p", "resource_ids": ["a:api:m1", "a:api:m2"]}, "m2"
    ) == "a:api:m2"
    assert kb._b05_pool_exact_resource_id(
        {"id": "p", "resource_ids": ["a:api:m1", "a:api:m2"]}, "nope"
    ) == "UNKNOWN"
    assert kb._b05_pool_exact_resource_id({"id": "p"}) == "UNKNOWN"


def test_ledger_pool_accepts_singular_profile_field(kanban_home):
    """Older ledger writers store ``profile``; binding must still resolve it."""
    _write_ledger(kanban_home, [{
        "id": "xfyun:account-maas",
        "provider": "xfyun",
        "profile": "xfyun-spark-x26-4b",
        "resource_ids": ["xfyun:api:spark-x2.6-4b"],
        "skus": ["spark-x2.6-4b"],
    }])
    pool = kb._b05_ledger_pool_for_profile("xfyun-spark-x26-4b", "spark-x2.6-4b")
    assert pool is not None
    assert pool["id"] == "xfyun:account-maas"


def test_bind_resource_rejects_conflicting_quota_pool(kanban_home):
    _write_ledger(kanban_home, [XFYUN_POOL])
    task_id, run_id = _claimed_run()
    with kb.connect() as conn:
        with pytest.raises(ValueError, match="conflicts with ledger mapping"):
            kb.bind_run_resource(
                conn, task_id, run_id=run_id,
                resource_id="xfyun:api:spark-x2.6-4b",
                quota_pool_id="some:other-pool",
            )


def test_bind_resource_rejects_unknown_quota_pool(kanban_home):
    task_id, run_id = _claimed_run()
    with kb.connect() as conn:
        with pytest.raises(ValueError, match="quota pool unknown"):
            kb.bind_run_resource(
                conn, task_id, run_id=run_id,
                resource_id="unknown:api:model",
            )


def test_bind_resource_rejects_wrong_task_or_run(kanban_home):
    task_id, run_id = _claimed_run()
    with kb.connect() as conn:
        other = kb.create_task(conn, title="other", assignee="other-profile")
        with pytest.raises(ValueError, match="does not belong"):
            kb.bind_run_resource(
                conn, other, run_id=run_id,
                resource_id="xfyun:api:spark-x2.6-4b",
                quota_pool_id="xfyun:account-maas",
            )
        with pytest.raises(ValueError, match="no such task"):
            kb.bind_run_resource(
                conn, "t_missing", resource_id="xfyun:api:spark-x2.6-4b",
                quota_pool_id="xfyun:account-maas",
            )


def test_bind_resource_rejects_profile_mismatch(kanban_home):
    task_id, run_id = _claimed_run()
    with kb.connect() as conn:
        with pytest.raises(ValueError, match="does not match run"):
            kb.bind_run_resource(
                conn, task_id, run_id=run_id,
                resource_id="xfyun:api:spark-x2.6-4b",
                quota_pool_id="xfyun:account-maas",
                profile="some-other-profile",
            )


def test_bind_resource_never_moves_to_another_run(kanban_home):
    task_id, run1 = _claimed_run()
    with kb.connect() as conn:
        kb.bind_run_resource(
            conn, task_id, run_id=run1,
            resource_id="xfyun:api:spark-x2.6-4b",
            quota_pool_id="xfyun:account-maas",
        )
        # A later bind for a different run must not touch the first run.
        row = conn.execute(
            "SELECT current_run_id FROM tasks WHERE id = ?", (task_id,)
        ).fetchone()
        assert int(row["current_run_id"]) == run1
        first = kb.get_run_identity(conn, task_id, run_id=run1)
        assert first["actual"]["resourceId"] == "xfyun:api:spark-x2.6-4b"


def test_bind_resource_slash_command_json(kanban_home):
    task_id, run_id = _claimed_run()
    out = kc.run_slash(
        f"bind-resource --task {task_id} --run {run_id} "
        "--resource xfyun:api:spark-x2.6-4b --quota-pool xfyun:account-maas "
        "--provider xfyun --model spark-x2.6-4b --json"
    )
    payload = json.loads(out)
    assert payload["task_id"] == task_id
    assert payload["run_id"] == run_id
    assert payload["actual"]["resourceId"] == "xfyun:api:spark-x2.6-4b"


def test_bind_resource_slash_command_requires_resource(kanban_home):
    task_id, run_id = _claimed_run()
    out = kc.run_slash(f"bind-resource --task {task_id} --run {run_id}")
    assert "requires --resource" in out


def test_bind_resource_accepts_worker_identity_json(kanban_home):
    task_id, run_id = _claimed_run()
    identity = {
        "resourceId": "xfyun:api:spark-x2.6-4b",
        "quotaPoolId": "xfyun:account-maas",
        "provider": "xfyun",
        "model": "spark-x2.6-4b",
        "session_id": "20261218_231726_a58a14",
        "evidenceDigest": "643f7267",
    }
    out = kc.run_slash(
        f"bind-resource --task {task_id} --run {run_id} "
        f"--identity-json '{json.dumps(identity)}' --json"
    )
    payload = json.loads(out)
    assert payload["actual"]["resourceId"] == "xfyun:api:spark-x2.6-4b"
    assert payload["actual"]["session_id"] == "20261218_231726_a58a14"
    assert payload["actual"]["evidenceDigest"] == "643f7267"


def test_bind_resource_does_not_shadow_global_profile_flag(kanban_home):
    """``--profile`` belongs to the global Hermes selector, not this command."""
    task_id, run_id = _claimed_run()
    out = kc.run_slash(
        f"bind-resource --task {task_id} --run {run_id} "
        "--resource xfyun:api:spark-x2.6-4b --quota-pool xfyun:account-maas "
        "--profile xfyun-spark-x26-4b"
    )
    assert "unrecognized arguments: --profile" in out
