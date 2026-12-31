"""OpenCode Free dynamic directory reconciliation on the single resource ledger."""

import json
import time

from agent import arova_opencode_free as free


def _ledger(*, skus=None, disabled=None, cooldowns=None):
    return {
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "updated_at": "2026-12-25T05:00:00Z",
        "pools": [{
            "id": free.POOL,
            "status": "green",
            "lifecycle": "ACTIVE",
            "profiles": [free.PROFILE],
            "concurrency": 2,
            "skus": list(skus or [
                "opencode/subq-savant-1.4-free",
                "opencode/iceman-free",
                "opencode/flint-v1.1-free",
                "opencode/deepseek-v4.1-flash-free",
            ]),
            "disabled_skus": dict(disabled or {
                "opencode/nemotron-3.5-lightning-free": {
                    "status": "red", "scope": "BUILD_REPAIR",
                    "reason": "Owner 2026-12-06: retired from OpenCode Free construction",
                },
            }),
        }],
        "skuCooldowns": dict(cooldowns or {}),
    }


def _write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2))


def test_delisted_sku_isolated_by_exact_scope(tmp_path):
    path = tmp_path / "resource-state.json"
    data = _ledger()
    _write(path, data)
    catalog = frozenset({
        "opencode/iceman-free", "opencode/flint-v1.1-free",
        "opencode/deepseek-v4.1-flash-free",
    })
    now = time.time()
    result = free.sync_directory(path, now=now,
                                 catalog_reader=lambda: (catalog, "a" * 64))
    assert result["changed"] is True
    assert result["delisted"] == ["opencode/subq-savant-1.4-free"]
    after = json.loads(path.read_text())
    pool = after["pools"][0]
    row = pool["disabled_skus"]["opencode/subq-savant-1.4-free"]
    assert row["reason"] == free.CATALOG_REASON
    assert row["catalog_digest"] == "a" * 64
    assert row["scope"] == "BUILD_REPAIR"
    assert pool["status"] == "green" and pool["concurrency"] == 2
    # Owner-retired entry and cooldowns are untouched.
    assert "opencode/nemotron-3.5-lightning-free" in pool["disabled_skus"]
    assert after["updated_at"] == data["updated_at"]
    # Candidates now contain only the real catalog models.
    assert set(free.candidates(after, now)) == catalog
    # Idempotent second pass.
    again = free.sync_directory(path, now=now,
                                catalog_reader=lambda: (catalog, "a" * 64))
    assert again["changed"] is False and again["delisted"] == []


def test_restored_sku_rejoins_selection_without_touching_owner_retirements(tmp_path):
    path = tmp_path / "resource-state.json"
    catalog = frozenset({
        "opencode/subq-savant-1.4-free", "opencode/iceman-free",
        "opencode/flint-v1.1-free",
    })
    _write(path, _ledger(disabled={
        "opencode/subq-savant-1.4-free": {
            "status": "red", "scope": "BUILD_REPAIR",
            "reason": free.CATALOG_REASON, "catalog_digest": "a" * 64,
        },
        "opencode/nemotron-3.5-lightning-free": {
            "status": "red", "scope": "BUILD_REPAIR",
            "reason": "Owner 2026-12-06: retired",
        },
    }))
    result = free.sync_directory(path, catalog_reader=lambda: (catalog, "b" * 64))
    assert result["changed"] is True
    assert result["restored"] == ["opencode/subq-savant-1.4-free"]
    after = json.loads(path.read_text())
    assert "opencode/subq-savant-1.4-free" not in after["pools"][0]["disabled_skus"]
    assert "opencode/nemotron-3.5-lightning-free" in after["pools"][0]["disabled_skus"]
    assert set(free.candidates(after, time.time())) == catalog


def test_empty_catalog_fails_closed_without_writes(tmp_path):
    path = tmp_path / "resource-state.json"
    data = _ledger()
    _write(path, data)
    try:
        free.sync_directory(path, catalog_reader=lambda: (frozenset(), "c" * 64))
        raise AssertionError("empty catalog must be refused")
    except RuntimeError as exc:
        assert "OPENCODE_CATALOG_EMPTY" in str(exc)
    assert json.loads(path.read_text()) == data


def test_catalog_digest_reflects_real_local_cli_when_available():
    try:
        skus, digest = free.read_catalog()
    except (OSError, RuntimeError, ValueError):
        return
    assert skus and all(free.FREE_SKU_RE.fullmatch(s) for s in skus)
    assert len(digest) == 64
