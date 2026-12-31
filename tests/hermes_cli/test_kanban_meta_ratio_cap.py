"""Tests for the meta-work share cap in the kanban dispatcher.

AROVA-META-CAP-V1 (2026-12-31): the ready queue can fill with
construction-chain self-maintenance ("meta") orders — cost research,
readback audits, ledger reconciliation — while genuine product work waits.
``kanban.meta_ratio_cap`` bounds the share of in-flight workers (running +
this tick's spawns) spent on meta work:

* an idle fleet may keep exactly ONE meta worker alive (chain stays
  minimally repairable) but never regrow to a fully self-consuming fleet;
* product candidates are never blocked (fail-open classification);
* ``HERMES_KANBAN_META_RATIO_CAP=1.0`` disables the cap entirely;
* ``HERMES_KANBAN_META_RATIO_CAP=0`` forbids meta dispatch outright.
"""
from __future__ import annotations

import os
import sys
import tempfile

import pytest


@pytest.fixture()
def isolated_kanban_home(monkeypatch):
    """Fresh HERMES_HOME with a kanban DB and two worker profiles."""
    test_home = tempfile.mkdtemp(prefix="kanban_meta_cap_test_")
    for prof in ("alpha", "beta"):
        os.makedirs(os.path.join(test_home, "profiles", prof), exist_ok=True)
    monkeypatch.setenv("HERMES_HOME", test_home)
    # Tests control the cap via env; make sure ambient config/env can't leak.
    monkeypatch.delenv("HERMES_KANBAN_META_RATIO_CAP", raising=False)
    for mod in list(sys.modules.keys()):
        if (
            mod.startswith("hermes_cli")
            or mod.startswith("hermes_state")
            or mod == "hermes_constants"
        ):
            del sys.modules[mod]
    from hermes_cli import kanban_db
    yield kanban_db


def _fake_spawn(*args, **kwargs):
    return 12345


def _seed(kb, title: str, assignee: str = "alpha"):
    with kb.connect_closing() as conn:
        kb.create_board(slug="default", name="Test")
        kb.create_task(conn, title=title, assignee=assignee)


def _seed_many(kb, titles, assignee: str = "alpha"):
    with kb.connect_closing() as conn:
        kb.create_board(slug="default", name="Test")
        for t in titles:
            kb.create_task(conn, title=t, assignee=assignee)


META = "Native order token-economy-entitlement-cost-classification-v1"
META2 = "Native order ledger-readback-audit-v1"
PRODUCT = "Native order arova-build-gap-87cc1b76aefd1dd1055402676d09d752"
PRODUCT2 = "Native order product0-qifeng-hanyun-sourceasset-preservation-v1"


# ---------------------------------------------------------------------------
# Classifier + cap resolution unit tests
# ---------------------------------------------------------------------------


def test_is_meta_work_title_classification(isolated_kanban_home):
    kb = isolated_kanban_home
    assert kb.is_meta_work_title(META) is True
    assert kb.is_meta_work_title(META2) is True
    assert kb.is_meta_work_title("governance-formal-dispatcher-cost-gate-v1") is True
    assert kb.is_meta_work_title(PRODUCT) is False
    assert kb.is_meta_work_title(PRODUCT2) is False
    assert kb.is_meta_work_title(None) is False
    assert kb.is_meta_work_title("") is False


def test_meta_ratio_cap_env_override_and_bad_values(isolated_kanban_home, monkeypatch):
    kb = isolated_kanban_home
    monkeypatch.setenv("HERMES_KANBAN_META_RATIO_CAP", "0.25")
    assert kb.meta_ratio_cap() == 0.25
    monkeypatch.setenv("HERMES_KANBAN_META_RATIO_CAP", "1.5")
    assert kb.meta_ratio_cap() == 1.0  # clamped high
    monkeypatch.setenv("HERMES_KANBAN_META_RATIO_CAP", "-3")
    assert kb.meta_ratio_cap() == 0.0  # clamped low
    monkeypatch.setenv("HERMES_KANBAN_META_RATIO_CAP", "not-a-number")
    assert kb.meta_ratio_cap() == kb.DEFAULT_META_RATIO_CAP
    monkeypatch.delenv("HERMES_KANBAN_META_RATIO_CAP")
    assert kb.meta_ratio_cap() == kb.DEFAULT_META_RATIO_CAP


# ---------------------------------------------------------------------------
# Dispatch behavior
# ---------------------------------------------------------------------------


def test_idle_fleet_admits_single_meta_worker(isolated_kanban_home):
    """Idle fleet + all-meta queue: exactly one meta worker may start."""
    kb = isolated_kanban_home
    _seed_many(kb, [META, META2, "cost-research-third"])
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn, spawn_fn=_fake_spawn, max_spawn=3, default_assignee="alpha"
        )
    assert len(res.spawned) == 1, res.spawned
    assert len(res.skipped_meta_cap) == 2, res.skipped_meta_cap


def test_meta_never_exceeds_half_of_in_flight_fleet(isolated_kanban_home, monkeypatch):
    """2 running meta + cap 0.5: further meta candidates are deferred."""
    kb = isolated_kanban_home
    # Seed two running meta workers with the cap disabled so the fixture
    # state is deterministic, then exercise the cap on the next tick.
    monkeypatch.setenv("HERMES_KANBAN_META_RATIO_CAP", "1.0")
    _seed_many(kb, [META, META2])
    with kb.connect_closing() as conn:
        kb.dispatch_once(
            conn, spawn_fn=_fake_spawn, max_spawn=4, default_assignee="alpha"
        )
    monkeypatch.setenv("HERMES_KANBAN_META_RATIO_CAP", "0.5")
    _seed(kb, "ledger-readback-third-audit")
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn, spawn_fn=_fake_spawn, max_spawn=4, default_assignee="alpha"
        )
    assert res.skipped_meta_cap, res.skipped_meta_cap
    # skipped_meta_cap holds task ids; resolve titles to prove only meta
    # work was deferred.
    with kb.connect_closing() as conn:
        deferred_titles = [
            conn.execute("SELECT title FROM tasks WHERE id = ?", (tid,)).fetchone()[
                "title"
            ]
            for tid in res.skipped_meta_cap
        ]
    assert all(kb.is_meta_work_title(t) for t in deferred_titles), deferred_titles


def test_product_candidates_never_capped(isolated_kanban_home):
    """Meta share already at/above cap: product work still spawns."""
    kb = isolated_kanban_home
    # Seed one running meta worker.
    _seed(kb, META)
    with kb.connect_closing() as conn:
        kb.dispatch_once(
            conn, spawn_fn=_fake_spawn, max_spawn=4, default_assignee="alpha"
        )
    # Running meta = 1, inflight total = 1 -> meta share 100% but cap only
    # gates META candidates. Products must flow untouched.
    with kb.connect_closing() as conn:
        kb.create_task(conn, title=PRODUCT, assignee="alpha")
        kb.create_task(conn, title=PRODUCT2, assignee="alpha")
        res = kb.dispatch_once(
            conn, spawn_fn=_fake_spawn, max_spawn=4, default_assignee="alpha"
        )
    assert len(res.spawned) == 2, res.spawned
    assert res.skipped_meta_cap == []


def test_cap_zero_forbids_meta_dispatch(isolated_kanban_home, monkeypatch):
    kb = isolated_kanban_home
    monkeypatch.setenv("HERMES_KANBAN_META_RATIO_CAP", "0")
    _seed_many(kb, [META, PRODUCT])
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn, spawn_fn=_fake_spawn, max_spawn=4, default_assignee="alpha"
        )
    with kb.connect_closing() as conn:
        spawned_titles = {
            conn.execute("SELECT title FROM tasks WHERE id = ?", (s[0],)).fetchone()[
                "title"
            ]
            for s in res.spawned
        }
    assert META not in spawned_titles
    assert PRODUCT in spawned_titles
    # skipped_meta_cap records task ids; the deferred one must be the meta order.
    with kb.connect_closing() as conn:
        deferred_titles = [
            conn.execute("SELECT title FROM tasks WHERE id = ?", (tid,)).fetchone()[
                "title"
            ]
            for tid in res.skipped_meta_cap
        ]
    assert META in deferred_titles
    assert PRODUCT not in deferred_titles


def test_cap_one_disables_gate(isolated_kanban_home, monkeypatch):
    kb = isolated_kanban_home
    monkeypatch.setenv("HERMES_KANBAN_META_RATIO_CAP", "1.0")
    _seed_many(kb, [META, META2, "third-cost-research"])
    with kb.connect_closing() as conn:
        res = kb.dispatch_once(
            conn, spawn_fn=_fake_spawn, max_spawn=3, default_assignee="alpha"
        )
    assert len(res.spawned) == 3, res.spawned
    assert res.skipped_meta_cap == []
