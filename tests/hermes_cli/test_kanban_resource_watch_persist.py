"""Resource Watch tick-snapshot persistence regression (Owner ledger).

Every test isolates Hermes home under ``tmp_path`` so the production
resource ledger is never read or written. The matrix covers: a real
observation persisted with source/hash/observedAt, the timestamp-only
refusal, recomposed-content hashing, Owner-policy preservation, fail-closed
skips on invalid/unreadable ledgers, the concurrent-modification guard, and
the gateway tick call path including failure isolation.
"""

from __future__ import annotations

import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from gateway import kanban_watchers as kw
from hermes_cli import kanban_db as kb


def _iso(offset_seconds: int = 0) -> str:
    stamp = datetime.fromtimestamp(time.time() + offset_seconds, tz=timezone.utc)
    return stamp.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "kanban").mkdir(parents=True)
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.setenv("HERMES_HOME", str(home))
    kw._B05_WATCH_WRITE_STATE.update({"last_ok": None, "last_reason": None})
    yield home
    kw._B05_WATCH_WRITE_STATE.update({"last_ok": None, "last_reason": None})


def _ledger(home: Path, *, updated_offset: int = -7200, **pool_extra) -> Path:
    path = home / "kanban" / "resource-state.json"
    ledger = {
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "updated_at": _iso(updated_offset),
        "updated_by": "owner-authorization-test",
        "toolQuotaObservedAt": "2026-12-05T16:35:53.321Z",
        "toolQuotas": [{"id": "codex", "usedPercent": 10}],
        "pools": [
            {
                "id": "opencode:free",
                "provider": "opencode",
                "status": "green",
                "concurrency": 2,
                "profiles": ["b05-iceman-worker"],
                "lifecycle": "ACTIVE",
                **pool_extra,
            }
        ],
    }
    path.write_text(json.dumps(ledger, ensure_ascii=False, indent=2) + "\n")
    return path


def _detail(now: float | None = None) -> dict:
    moment = time.time() if now is None else now
    return {
        "board": "default",
        "effective": 2,
        "pool_slots": 2,
        "dispatch_mode": "ELASTIC_CAPACITY",
        "dispatch_max_spawn": 2,
        "queue_depth": 1,
        "host_pressure": {
            "ts": moment,
            "sources": {"df": moment, "vm_stat": moment},
            "disk": {"status": "OK", "available_percent": 10.1},
            "memory": {"status": "OK", "available_percent": 20.0},
        },
        "dispatch_basis": {
            "source": "task_runs.independent_completed_run",
            "profiles": [
                {
                    "profile": "b05-iceman-worker",
                    "qualified": True,
                    "observed_at": _iso(-900),
                    "age_seconds": 900.0,
                }
            ],
            "stale_dispatch": "independent_evidence",
        },
        "channels": [
            {
                "id": "opencode:free",
                "effective": 2,
                "status": "green",
                "source": "resource-state.json",
                "source_observed_at": _iso(-7200),
            }
        ],
        "ledger_freshness": {"status": "STALE", "age_seconds": 7200.0},
    }


def _expected_hash(watch: dict) -> str:
    hashed = {k: v for k, v in watch.items() if k != "snapshotHash"}
    return hashlib.sha256(
        json.dumps(hashed, ensure_ascii=False, sort_keys=True,
                   separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def test_persist_writes_real_snapshot_with_source_hash_observedat(isolated):
    path = _ledger(isolated)
    before = json.loads(path.read_text())
    write_now = time.time() - 3600
    result = kb.persist_resource_watch_snapshot(_detail(), now=write_now)
    assert result["written"] is True
    after = json.loads(path.read_text())
    # Real observation time recorded, with the honest writer identity.
    assert after["updated_at"] == result["observedAt"]
    stamp = datetime.fromtimestamp(write_now, tz=timezone.utc)
    assert after["updated_at"] == stamp.strftime("%Y-%m-%dT%H:%M:%SZ")
    assert after["updated_by"] == "gateway-resource-watch-tick-v1"
    watch = after["resourceWatch"]
    assert watch["schema"] == "AROVA-B05-RESOURCE-WATCH-SNAPSHOT-V1"
    assert watch["observedAt"] == after["updated_at"]
    assert "gateway dispatch tick" in watch["source"]
    assert watch["hostResourceObservation"]["observedAtMs"] == int(write_now * 1000)
    assert watch["dispatchBasis"]["profiles"][0]["qualified"] is True
    assert watch["channels"][0]["id"] == "opencode:free"
    # Hash is verifiable from the persisted content itself.
    assert watch["snapshotHash"] == _expected_hash(watch)
    assert after["hostResourceObservation"] == watch["hostResourceObservation"]
    # Owner policy fields pass through untouched.
    assert after["pools"] == before["pools"]
    assert after["toolQuotas"] == before["toolQuotas"]
    assert after["toolQuotaObservedAt"] == before["toolQuotaObservedAt"]
    # The first observation write carries the Owner policy-edit time into its
    # own field instead of erasing it.
    assert after["policyUpdatedAt"] == before["updated_at"]
    assert after["policyUpdatedBy"] == before["updated_by"]
    # A rolling backup exists for recovery.
    assert (path.parent / "resource-state.json.bak-watch-tick").exists()


def test_persist_recomposes_content_not_timestamp_only(isolated):
    path = _ledger(isolated)
    first_now = time.time() - 3600.0
    second_now = time.time() - 600.0
    first = kb.persist_resource_watch_snapshot(_detail(now=first_now - 400.0), now=first_now)
    second = kb.persist_resource_watch_snapshot(_detail(now=second_now - 400.0), now=second_now)
    assert first["written"] and second["written"]
    assert first["snapshotHash"] != second["snapshotHash"]
    watch = json.loads(path.read_text())["resourceWatch"]
    assert watch["hostResourceObservation"]["ts"] == second_now - 400.0


def test_persist_refuses_without_real_observation_anchor(isolated):
    path = _ledger(isolated)
    before_bytes = path.read_bytes()
    detail = _detail()
    detail.pop("host_pressure")
    result = kb.persist_resource_watch_snapshot(detail, now=1_700_000_000.0)
    assert result == {"written": False, "reason": "no_host_pressure_observation"}
    assert path.read_bytes() == before_bytes


def test_persist_preserves_owner_policy_and_quota_fields(isolated):
    path = _ledger(
        isolated,
        lifecycle="DRAINED",
        lifecycle_reason="owner test",
        cooldown_until=1_900_000_000,
    )
    before = json.loads(path.read_text())
    before["profileQuotaCooldowns"] = {
        "b05-iceman-worker": {"until": 1_900_100_000, "failures": 1}
    }
    path.write_text(json.dumps(before, ensure_ascii=False, indent=2) + "\n")
    result = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_000.0)
    assert result["written"] is True
    after = json.loads(path.read_text())
    assert after["pools"] == before["pools"]
    assert after["profileQuotaCooldowns"] == before["profileQuotaCooldowns"]
    assert after.get("notes") == before.get("notes")
    # The carried Owner policy-edit fields survive later observation ticks.
    assert after["policyUpdatedAt"] == before["updated_at"]


def test_persist_skips_invalid_ledger_fail_closed(isolated):
    path = _ledger(isolated)
    broken = json.loads(path.read_text())
    broken["updated_at"] = _iso(+3600)  # future: integrity defect
    path.write_text(json.dumps(broken, ensure_ascii=False, indent=2) + "\n")
    before_bytes = path.read_bytes()
    result = kb.persist_resource_watch_snapshot(_detail(), now=time.time())
    assert result["written"] is False
    assert result["reason"] == "future_updated_at"
    assert path.read_bytes() == before_bytes


def test_persist_skips_unreadable_ledger(isolated):
    path = _ledger(isolated)
    path.write_bytes(b"{not json at all")
    before_bytes = path.read_bytes()
    result = kb.persist_resource_watch_snapshot(_detail(), now=time.time())
    assert result == {"written": False, "reason": "ledger_unreadable"}
    assert path.read_bytes() == before_bytes


def test_persist_skips_on_concurrent_modification(isolated):
    _ledger(isolated)
    real_path = kb._ledger_path()
    calls = {"n": 0}

    class RacyPath:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def __fspath__(self):
            return str(self._inner)

        def read_bytes(self):
            calls["n"] += 1
            data = self._inner.read_bytes()
            if calls["n"] >= 2:
                # Simulate a non-locking Owner edit that landed after the
                # in-lock read but before the replace.
                return data.replace(b'"green"', b'"yellow"')
            return data

    original = kb._ledger_path
    kb._ledger_path = lambda: RacyPath(real_path)  # type: ignore[method-assign]
    try:
        result = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_000.0)
    finally:
        kb._ledger_path = original  # type: ignore[method-assign]
    assert result == {"written": False, "reason": "concurrent_modification"}
    assert b'"green"' in real_path.read_bytes()


def test_policy_time_refreshes_on_later_owner_edit(isolated):
    path = _ledger(isolated)
    first = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_000.0)
    assert first["written"] is True
    recorded = json.loads(path.read_text())["policyUpdatedAt"]
    assert recorded == _iso(-7200)
    # A later real Owner policy edit must refresh the recorded policy time.
    current = json.loads(path.read_text())
    current["updated_at"] = "2026-12-18T09:00:00Z"
    current["updated_by"] = "owner-authorization-test-2"
    path.write_text(json.dumps(current, ensure_ascii=False, indent=2) + "\n")
    second = kb.persist_resource_watch_snapshot(_detail(), now=1_800_060_000.0)
    assert second["written"] is True
    after = json.loads(path.read_text())
    assert after["policyUpdatedAt"] == "2026-12-18T09:00:00Z"
    assert after["policyUpdatedBy"] == "owner-authorization-test-2"
    # Tick writes keep the recorded policy time unchanged.
    third = kb.persist_resource_watch_snapshot(_detail(), now=1_800_120_000.0)
    assert third["written"] is True
    after3 = json.loads(path.read_text())
    assert after3["policyUpdatedAt"] == "2026-12-18T09:00:00Z"
    assert after3["updated_by"] == "gateway-resource-watch-tick-v1"


def test_tick_helper_persists_and_isolates_failures(monkeypatch, isolated):
    recorded = {}

    def fake_writer(detail, **kwargs):
        recorded["detail"] = detail
        return {"written": True, "observedAt": "X", "snapshotHash": "H"}

    monkeypatch.setattr(kb, "persist_resource_watch_snapshot", fake_writer)
    result = kw._b05_persist_resource_watch(_detail(), writer_module=kb)
    assert result["written"] is True
    assert recorded["detail"]["host_pressure"]["disk"]["status"] == "OK"
    assert kw._B05_WATCH_WRITE_STATE["last_ok"] is True

    def boom(detail, **kwargs):
        raise RuntimeError("writer exploded")

    monkeypatch.setattr(kb, "persist_resource_watch_snapshot", boom)
    assert kw._b05_persist_resource_watch(_detail(), writer_module=kb) is None

    monkeypatch.setattr(
        kb, "persist_resource_watch_snapshot",
        lambda detail, **kwargs: {"written": False, "reason": "future_updated_at"},
    )
    result = kw._b05_persist_resource_watch(_detail(), writer_module=kb)
    assert result["written"] is False
    assert kw._B05_WATCH_WRITE_STATE["last_reason"] == "future_updated_at"


def test_tick_helper_tolerates_unavailable_writer(isolated):
    class NoWriter:
        pass  # persist_resource_watch_snapshot deliberately absent

    # An unavailable writer must degrade to a no-op instead of breaking the
    # dispatch tick.
    assert kw._b05_persist_resource_watch({}, writer_module=NoWriter()) is None


def test_watch_tick_backup_holds_previous_snapshot_bytes(isolated):
    path = _ledger(isolated)
    initial = path.read_bytes()
    first = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_000.0)
    assert first["written"] is True
    backup = isolated / "kanban" / "resource-state.json.bak-watch-tick"
    # The rolling backup still preserves the exact pre-write ledger bytes
    # (hard link to the previous inode, with a byte-copy fallback).
    assert backup.read_bytes() == initial
    first_bytes = path.read_bytes()
    second = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_060.0)
    assert second["written"] is True
    assert backup.read_bytes() == first_bytes
    assert path.read_bytes() != first_bytes


def test_persist_archives_static_discovery_out_of_tick_path(isolated):
    """B-1: the static freeOfferDiscovery section moves to the sibling
    archive on the first tick, the ledger shrinks, and a steady-state
    tick does not rewrite an unchanged archive."""
    path = _ledger(isolated)
    payload = {"offers": [{"id": f"o{i}", "note": "x" * 64} for i in range(32)]}
    current = json.loads(path.read_text())
    current["freeOfferDiscovery"] = payload
    path.write_text(json.dumps(current, ensure_ascii=False, indent=2) + "\n")

    first = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_000.0)
    assert first["written"] is True
    after = json.loads(path.read_text())
    # The per-tick rewrite path no longer carries the static section.
    assert "freeOfferDiscovery" not in after
    archive = isolated / "kanban" / "resource-discovery.json"
    assert archive.exists()
    assert json.loads(archive.read_text())["freeOfferDiscovery"] == payload

    archive_bytes = archive.read_bytes()
    second = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_060.0)
    assert second["written"] is True
    # Steady-state tick leaves the unchanged archive byte-identical.
    assert archive.read_bytes() == archive_bytes
    assert "freeOfferDiscovery" not in json.loads(path.read_text())


def test_persist_owner_discovery_edit_wins_and_rearchives(isolated):
    """B-1: a later Owner ledger edit of freeOfferDiscovery is preserved
    (never deleted) and replaces the archived copy."""
    path = _ledger(isolated)
    first = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_000.0)
    assert first["written"] is True
    archive = isolated / "kanban" / "resource-discovery.json"

    edited = {"offers": [{"id": "owner-edited"}]}
    current = json.loads(path.read_text())
    current["freeOfferDiscovery"] = edited
    path.write_text(json.dumps(current, ensure_ascii=False, indent=2) + "\n")

    second = kb.persist_resource_watch_snapshot(_detail(), now=1_800_000_060.0)
    assert second["written"] is True
    assert "freeOfferDiscovery" not in json.loads(path.read_text())
    assert json.loads(archive.read_text())["freeOfferDiscovery"] == edited
