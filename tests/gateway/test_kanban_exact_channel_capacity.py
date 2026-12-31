"""Exact per-channel capacity projection from the real resource ledger."""

import time

from gateway import kanban_watchers as kw


def _ledger(pools, observed_at="2026-12-24T15:42:00Z"):
    return {"updated_at": observed_at, "pools": pools}


def test_exact_channels_publish_real_source_and_observation_time():
    now = time.time()
    ledger = _ledger([
        {"id": "opencode:free", "status": "green", "concurrency": 2},
        {"id": "siliconflow:account-xing-4.1-preview", "status": "green",
         "concurrency": 4},
        {"id": "xfyun:account-maas", "status": "green", "concurrency": 1,
         "profiles": ["xfyun-spark-x26", "xfyun-spark-x26-4b"]},
    ])
    rows = kw._b05_exact_channel_projections(ledger, now=now)
    assert [row["id"] for row in rows] == list(kw.B05_EXACT_CHANNEL_POOL_IDS)
    assert [row["effective"] for row in rows] == [2, 4, 1]
    for row in rows:
        assert row["source"] == "resource-state.json"
        assert row["source_observed_at"] == "2026-12-24T15:42:00Z"
        assert row["cooldown_until"] is None


def test_exact_channels_stay_fail_closed_for_red_cooling_and_ambiguous():
    now = time.time()
    ledger = _ledger([
        {"id": "opencode:free", "status": "green", "concurrency": 2,
         "cooldown_until": now + 600},
        {"id": "xfyun:account-maas", "status": "red", "concurrency": 1},
        {"id": "xfyun:account-maas", "status": "green", "concurrency": 1},
    ])
    rows = kw._b05_exact_channel_projections(ledger, now=now)
    assert [row["id"] for row in rows] == ["opencode:free"]
    assert rows[0]["effective"] == 0
    assert rows[0]["cooldown_until"] == now + 600
    assert kw._b05_exact_channel_projections(None) == []
    assert kw._b05_exact_channel_projections({"pools": []}) == []


def test_opencode_helper_remains_backward_compatible():
    ledger = _ledger([{"id": "opencode:free", "status": "green",
                       "concurrency": 2}])
    assert kw._b05_opencode_free_channel(ledger) == {
        "id": "opencode:free", "effective": 2, "concurrency": 2,
        "status": "green", "cooldown_until": None,
        "source": "resource-state.json",
        "source_observed_at": "2026-12-24T15:42:00Z",
    }
