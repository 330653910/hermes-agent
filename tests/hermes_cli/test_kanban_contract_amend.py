"""Tests for the AROVA PASS-only contract amendment (hermes_cli.kanban_db / kanban).

The fingerprint contract is AROVA's ``contractFingerprint`` from
``scripts/arova-native-direct-intake-v0.mjs``. The golden digests below were
produced by running that exact JS function under node after converting
``allowed_paths`` to the array shape the intake script actually passes (the JS
function maps over an array; a comma-joined string would throw).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from hermes_cli import kanban as kc
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc

AUTH = "native-order-t_f9990c1d/owner-approval"
ACK_SCHEMA = "AROVA-NATIVE-DIRECT-INTAKE-ACK-V1"
DEFAULT_ORDER_ID = "b0-direct-unit-test"
DEFAULT_WRITE_KEY = "construction:demo-amend-v1"
DEFAULT_INTAKE_HASH = "a" * 64


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def _contract_body(**overrides) -> str:
    fields = {
        "WHO": "b05-iceman-worker on the authorized personal Fork 330653910/hermes-agent",
        "GOAL": "implement the native PASS amendment entrance",
        "PASS": "1. amendment function 2. CLI verb",
        "allowed_paths": "b/two.py,a/one.py,b/two.py",
        "billing_policy": "FREE_ONLY",
        "data_scope": "ORDINARY_NON_SENSITIVE",
        "authorization_ref": AUTH,
        "outcome_ref": "RESOURCES",
        "gap_key": "hermes-kanban-pass-amend-cas-v1",
        "priority": "12",
        "TERMINAL PROTOCOL": "finish ONLY by calling native MCP kanban_complete/kanban_block.",
        "workspace": "/tmp/arova-contract-demo",
        "base_sha": "1" * 40,
        "source": "direct-native-intake",
        "origin": "unit-test",
        "source_actor": "unit-test",
        "execution_reuse_contract": "ISOLATED_AFTER_EFFECT_SPLIT_V1",
    }
    fields.update(overrides)
    lines = [
        "task_key=demo-amend-v1",
        f"order_id={DEFAULT_ORDER_ID}",
        f"write_key={DEFAULT_WRITE_KEY}",
    ]
    lines += [
        f"{key}: {value}" if key in ("WHO", "GOAL", "PASS") else f"{key}={value}"
        for key, value in fields.items()
    ]
    lines.append("contract_hash=" + "0" * 64)
    lines.append("intake_contract_hash=" + DEFAULT_INTAKE_HASH)
    body = "\n".join(lines) + "\n"
    # The fingerprint ignores the hash lines, so the creation anchors can be
    # computed from the placeholder body and then written in.
    return body.replace("contract_hash=" + "0" * 64, "contract_hash=" + _hash(body))


def _legacy_contract_body(**overrides) -> str:
    """Single-hash legacy body: no intake_contract_hash line (read-only)."""
    body = _contract_body(**overrides)
    return "\n".join(
        line for line in body.split("\n")
        if not line.startswith("intake_contract_hash=")
    )


def _hash(body: str) -> str:
    return kb.contract_fingerprint(kb.parse_contract_body(body))


def _ack_path(conn, order_id: str = DEFAULT_ORDER_ID) -> Path:
    return kb._contract_ack_root(conn) / f"{order_id}.json"


def _write_ack(conn, body: str, tid: str, **overrides) -> Path:
    fields = kb.parse_contract_body(body)
    order_id = kb._body_field_value(body, "order_id", required=False) or DEFAULT_ORDER_ID
    write_key = kb._body_field_value(body, "write_key", required=False) or DEFAULT_WRITE_KEY
    try:
        contract_hash = kb._body_intake_contract_hash(body)
    except kb.ContractAmendError:
        contract_hash = ""
    try:
        fingerprint = kb._body_contract_hash(body)
    except kb.ContractAmendError:
        fingerprint = ""
    ack = {
        "schema": ACK_SCHEMA,
        "status": "DISPATCHED_TO_NATIVE_POOL",
        "existing": False,
        "actor": "unit-test",
        "order_id": order_id,
        "native_task_id": tid,
        "task_key": fields.get("task_key", ""),
        "write_key": write_key,
        "contract_hash": contract_hash,
        "contract_fingerprint": fingerprint,
        "authorization_ref": fields.get("authorization_ref", ""),
        "billing_policy": fields.get("billing_policy", "FREE_ONLY"),
        "data_scope": fields.get("data_scope", "ORDINARY_NON_SENSITIVE"),
        "outcome_ref": fields.get("outcome_ref", ""),
        "gap_key": fields.get("gap_key", ""),
        "workspace": kb._body_field_value(body, "workspace", required=False),
        "base_sha": kb._body_field_value(body, "base_sha", required=False),
        "source": kb._body_field_value(body, "source", required=False),
        "origin": kb._body_field_value(body, "origin", required=False),
        "actor": kb._body_field_value(body, "source_actor", required=False),
        "execution_reuse_contract": kb._body_field_value(
            body, "execution_reuse_contract", required=False),
    }
    ack.update(overrides)
    for key in [k for k, value in ack.items() if value is _MISSING]:
        ack.pop(key)
    path = _ack_path(conn, order_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(ack, ensure_ascii=False), encoding="utf-8")
    return path


_MISSING = object()


def _order(conn, body: str | None = None, *, write_ack: bool = True,
           ack_overrides: dict | None = None, **kwargs) -> str:
    resolved_body = body if body is not None else _contract_body()
    tid = kb.create_task(
        conn, title="native order", body=resolved_body,
        assignee="b05-iceman-worker", **kwargs,
    )
    # create_task only accepts running/blocked initially; the dispatcher
    # promotes a parentless card to ready, which is the state tests exercise.
    conn.execute("UPDATE tasks SET status = 'ready' WHERE id = ? AND status = 'running'", (tid,))
    conn.commit()
    if write_ack:
        _write_ack(conn, resolved_body, tid, **(ack_overrides or {}))
    return tid


def _amend(conn, tid: str, new_pass: str, expected: str | None = None, **kwargs):
    kwargs.setdefault("authorization_ref", AUTH)
    return kb.amend_task_pass(
        conn, tid, new_pass=new_pass,
        expected_contract_hash=expected if expected is not None else _hash(kb.get_task(conn, tid).body),
        **kwargs,
    )


def _amendment_events(conn, tid: str):
    return [e for e in kb.list_events(conn, tid) if e.kind == "contract_amended"]


# ---------------------------------------------------------------------------
# Fingerprint parity with the AROVA intake script
# ---------------------------------------------------------------------------


def test_contract_fingerprint_matches_arova_intake_script():
    cases = [
        (
            {
                "task_key": "demo-full-v1",
                "GOAL": "实现一个演示目标 with unicode 中文 and symbols",
                "PASS": "1. first criterion 2. second criterion",
                "allowed_paths": "b/two.py, a/one.py,b/two.py, c three.md",
                "billing_policy": "FREE_ONLY",
                "data_scope": "ORDINARY_NON_SENSITIVE",
                "authorization_ref": "#568/7309189798",
                "WHO": "b05-iceman-worker on fork",
                "BOUNDARY": "only this repo",
                "RETURN": "branch, PR URL",
                "outcome_ref": "RESOURCES",
                "gap_key": "hermes-kanban-pass-amend-cas-v1",
                "milestone_id": "M-1",
                "publish": "MAIN",
                "priority": "12",
                "difficulty": "HIGH",
                "worker_max_turns": "10",
                "worker_timeout_ms": "60000",
            },
            "fcfb3e642832675fb07ef11472afcfe047309c14859bf3c8306f24f46a8d90aa",
        ),
        (
            {"task_key": "minimal-v0", "GOAL": "short goal", "PASS": "short pass",
             "allowed_paths": "x.py"},
            "254ed16ec74ef249fd3a830d0b0aba3a9ad7ce7a57c9451e806a67452c94f796",
        ),
        (
            {
                "task_key": "uni-v1",
                "GOAL": "emoji 🚀 and 日本語 and accents é",
                "PASS": "验证 ✅ 全部通过",
                "allowed_paths": "z/z.py,y/y.py",
                "billing_policy": "AUTHORIZED_SPEND",
                "data_scope": "SENSITIVE_OWNER_DATA",
                "authorization_ref": "#568/7278983643",
            },
            "7d582273d846141ab9e60befa8d32173956b3844f373e360c6354e4443d962ef",
        ),
        (
            {"task_key": "num-v1", "GOAL": "numeric goal", "PASS": "numeric pass",
             "allowed_paths": "a.py", "priority": "007", "worker_max_turns": "1",
             "worker_timeout_ms": "1800000"},
            "7363f8b0fae9ae0e837dc7da3487a2f7005b5e4d5711255a9f54d66b05d8b911",
        ),
        (
            {"task_key": "blank-v1", "GOAL": "goal with spaces  ",
             "PASS": "  pass with spaces", "allowed_paths": " a.py , b.py ,, ",
             "billing_policy": "", "data_scope": "", "outcome_ref": "",
             "priority": "", "difficulty": ""},
            "7cf436e93f1c6ed9f6736b7c06ae8c5f02ab1479ca74e2511b9b6611e55b35c7",
        ),
        (
            # ECMAScript trim, not Python strip: U+FEFF is whitespace for JS,
            # U+001C/U+0085 are not.
            {"task_key": "k\u001c", "GOAL": "\ufeffgoal\ufeff", "PASS": "\u0085 pass \u0085",
             "allowed_paths": "\u001c a.py \u001c,\ufeff b.py \ufeff",
             "billing_policy": "\ufeff", "data_scope": "\u0085",
             "authorization_ref": " #568/1 ", "WHO": "worker",
             "BOUNDARY": " b ", "RETURN": " r "},
            "e4ee26749840b48debd5e80bedb58584d7a6eae1da2d961b0f1fb741b43de8e8",
        ),
        (
            # JS Array.sort compares UTF-16 code units: the emoji's leading
            # surrogate (U+D83D) sorts before U+FFFF even though the emoji's
            # code point is higher.
            {"task_key": "s-v1", "GOAL": "sort by utf-16 code units",
             "PASS": "astral paths sort like JS",
             "allowed_paths": "\U0001f600.py,\uffff.py,\u00e9.py,a.py"},
            "9f1258d315a67ef585e3bde8d3d31f933d9451776608535f10fcc19277c8036c",
        ),
        (
            {"task_key": "c-v1", "GOAL": "a\u000bb\u0000c", "PASS": "x\u2028y\u2029z\u007f",
             "allowed_paths": "a.py", "data_scope": "ORDINARY_NON_SENSITIVE"},
            "e21b649747f01c42622384c15a7cb97e11fa8f2ef4bee80a8da059756869c7ea",
        ),
        (
            {"task_key": "d-v1", "GOAL": "g", "PASS": "p",
             "allowed_paths": " b.py ,a.py,b.py,,a.py "},
            "1f3dcef166ec882f4efa95465acc03cbd99f03eabe27990ad7ef575267a840be",
        ),
    ]
    for fields, expected in cases:
        assert kb.contract_fingerprint(fields) == expected, fields


def test_contract_fingerprint_normalizes_paths_and_defaults():
    explicit = {
        "task_key": "k-v1", "GOAL": "a goal", "PASS": "a pass",
        "allowed_paths": "a.py,b.py", "billing_policy": "AUTHORIZED_SPEND",
        "data_scope": "ORDINARY_NON_SENSITIVE",
    }
    sloppy = {
        "task_key": " k-v1 ", "GOAL": " a goal", "PASS": "a pass  ",
        "allowed_paths": " b.py , a.py , a.py ,, ", "billing_policy": "", "data_scope": "",
    }
    assert kb.contract_fingerprint(explicit) == kb.contract_fingerprint(sloppy)


# ---------------------------------------------------------------------------
# Body parsing
# ---------------------------------------------------------------------------


def test_parse_contract_body_reads_arova_fields():
    fields = kb.parse_contract_body(_contract_body())
    assert fields["task_key"] == "demo-amend-v1"
    assert fields["GOAL"] == "implement the native PASS amendment entrance"
    assert fields["PASS"] == "1. amendment function 2. CLI verb"
    assert fields["allowed_paths"] == "b/two.py,a/one.py,b/two.py"
    assert fields["priority"] == "12"
    assert fields["authorization_ref"] == AUTH


def test_parse_contract_body_accepts_task_id_work_key_alias():
    body = "task_id/work_key=alias-v1\nGOAL: some goal\nPASS: some pass\nallowed_paths=a.py\n"
    assert kb.parse_contract_body(body)["task_key"] == "alias-v1"


def test_parse_contract_body_trims_like_javascript():
    body = ("task_key=\ufefftk\ufeff\nGOAL=g\nPASS=\u001cpass\u001c\n"
            "allowed_paths=a.py\n")
    fields = kb.parse_contract_body(body)
    assert fields["task_key"] == "tk"            # U+FEFF is ECMAScript whitespace
    assert fields["PASS"] == "\u001cpass\u001c"  # U+001C is not


def test_parse_contract_body_rejects_ambiguous_and_incomplete_cards():
    with pytest.raises(kb.ContractAmendError, match="repeats 'PASS'"):
        kb.parse_contract_body(_contract_body() + "PASS: a second PASS line\n")
    with pytest.raises(kb.ContractAmendError, match="not a complete AROVA contract"):
        kb.parse_contract_body("task_key=x\nPASS: p\nallowed_paths=a.py\n")
    with pytest.raises(kb.ContractAmendError, match="JS-safe integer"):
        kb.parse_contract_body(_contract_body(priority="1e3"))
    with pytest.raises(kb.ContractAmendError, match="not a complete AROVA contract"):
        kb.parse_contract_body("")


# ---------------------------------------------------------------------------
# Amendment
# ---------------------------------------------------------------------------


def test_amend_pass_rewrites_only_the_pass_line(kanban_home):
    body = _contract_body()
    new_pass = "1. revised amendment function 2. revised CLI verb"
    expected = _hash(body)
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        before_row = dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (tid,)).fetchone())
        before_runs = [tuple(r) for r in conn.execute("SELECT * FROM task_runs WHERE task_id = ?", (tid,))]
        facts = _amend(conn, tid, new_pass, expected, actor="owner-test")
        after = kb.get_task(conn, tid)
        after_row = dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (tid,)).fetchone())
        after_runs = [tuple(r) for r in conn.execute("SELECT * FROM task_runs WHERE task_id = ?", (tid,))]
        events = _amendment_events(conn, tid)

    assert facts["pre_contract_hash"] == expected
    assert facts["post_contract_hash"] == _hash(after.body)
    assert facts["ack_contract_hash"] == DEFAULT_INTAKE_HASH
    assert facts["anchor_contract_hash"] == expected
    assert facts["changed_fields"] == ["PASS"]
    assert facts["readback_verified"] is True
    assert len(events) == 1
    payload = events[0].payload
    assert payload["schema_version"] == 3
    # --actor is a claim; the recorded actor is the trusted caller profile.
    assert payload["actor_claimed"] == "owner-test"
    assert payload["actor"] == facts["actor"] != "owner-test"
    assert payload["caller_context"]["dispatcher_owned_worker"] is False
    assert payload["authorization_ref"] == AUTH
    assert payload["ack_contract_hash"] == DEFAULT_INTAKE_HASH
    assert payload["anchor_contract_hash"] == expected
    assert payload["changed_fields"] == ["PASS"]
    assert payload["pre_contract_hash"] == expected
    assert payload["post_contract_hash"] == facts["post_contract_hash"]
    assert payload["pre_body_sha256"] == hashlib.sha256(body.encode("utf-8")).hexdigest()
    assert payload["post_body_sha256"] == hashlib.sha256(after.body.encode("utf-8")).hexdigest()
    before_contract, after_contract = payload["before_contract"], payload["after_contract"]
    assert before_contract["PASS"] == "1. amendment function 2. CLI verb"
    assert after_contract["PASS"] == new_pass
    assert {k: v for k, v in before_contract.items() if k != "PASS"} == \
        {k: v for k, v in after_contract.items() if k != "PASS"}

    before_lines, after_lines = body.split("\n"), after.body.split("\n")
    assert len(before_lines) == len(after_lines)
    changed = [(b, a) for b, a in zip(before_lines, after_lines) if b != a]
    assert len(changed) == 1
    assert changed[0] == ("PASS: 1. amendment function 2. CLI verb", f"PASS: {new_pass}")
    assert [line for line in after_lines if line.startswith("contract_hash=")] == \
        [line for line in before_lines if line.startswith("contract_hash=")]
    assert [line for line in after_lines if line.startswith("intake_contract_hash=")] == \
        [line for line in before_lines if line.startswith("intake_contract_hash=")]

    # Every task column except body (title, assignee, workspace, status, budget,
    # claim/run identity, ...) is byte-identical; only PASS changed.
    assert {k: v for k, v in after_row.items() if k != "body"} == \
        {k: v for k, v in before_row.items() if k != "body"}
    assert after_runs == before_runs


def test_amend_pass_preserves_crlf_body(kanban_home):
    body = _contract_body().replace("\n", "\r\n")
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        _amend(conn, tid, "revised pass", _hash(body))
        after = kb.get_task(conn, tid).body
    assert after == body.replace(
        "PASS: 1. amendment function 2. CLI verb", "PASS: revised pass",
    )
    assert "\r\n" in after
    assert "\n" not in after.replace("\r\n", "")


def test_amend_pass_cas_conflict_leaves_card_untouched(kanban_home):
    expected = _hash(_contract_body())
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        with pytest.raises(kb.ContractAmendError, match="mismatch"):
            _amend(conn, tid, "first pass", "0" * 64)
        assert kb.get_task(conn, tid).body == _contract_body()
        assert _amendment_events(conn, tid) == []

        _amend(conn, tid, "first pass", expected)
        amended_body = kb.get_task(conn, tid).body
        with pytest.raises(kb.ContractAmendError, match="mismatch"):
            _amend(conn, tid, "second pass", expected)
        assert kb.get_task(conn, tid).body == amended_body
        assert len(_amendment_events(conn, tid)) == 1


def test_amend_pass_rejects_terminal_and_active_cards(kanban_home):
    body = _contract_body()
    expected = _hash(body)
    with kbc.connect_closing() as conn:
        done_id = _order(conn, body)
        kb.complete_task(conn, done_id, result="ok", force=True)
        with pytest.raises(kb.ContractAmendError, match="pre-acceptance"):
            _amend(conn, done_id, "valid pass", expected)

        archived_id = _order(conn, body)
        kb.archive_task(conn, archived_id)
        with pytest.raises(kb.ContractAmendError, match="pre-acceptance"):
            _amend(conn, archived_id, "valid pass", expected)

        review_id = _order(conn, body)
        kb.request_review(conn, review_id, reviewer="reviewer")
        with pytest.raises(kb.ContractAmendError, match="pre-acceptance"):
            _amend(conn, review_id, "valid pass", expected)

        custom_id = _order(conn, body)
        conn.execute("UPDATE tasks SET status = 'custom_terminal' WHERE id = ?", (custom_id,))
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="pre-acceptance"):
            _amend(conn, custom_id, "valid pass", expected)

        live_id = _order(conn, body)
        kb.claim_task(conn, live_id)
        with pytest.raises(kb.ContractAmendError, match="active claim/run"):
            _amend(conn, live_id, "valid pass", expected)
        assert kb.get_task(conn, live_id).body == body


def test_amend_pass_rejects_invalid_input_without_writing(kanban_home):
    body = _contract_body()
    expected = _hash(body)
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        for bad_pass in ("", "   ", "two\nlines", "1234567", "x" * 4001):
            with pytest.raises(kb.ContractAmendError):
                _amend(conn, tid, bad_pass, expected)
        with pytest.raises(kb.ContractAmendError, match="identical"):
            _amend(conn, tid, "1. amendment function 2. CLI verb", expected)
        with pytest.raises(kb.ContractAmendError, match="64 lowercase hex"):
            _amend(conn, tid, "valid pass", "nope")
        with pytest.raises(kb.ContractAmendError, match="authorization_ref is required"):
            kb.amend_task_pass(
                conn, tid, new_pass="valid pass", expected_contract_hash=expected,
                authorization_ref="   ", actor="Owner",
            )
        with pytest.raises(kb.ContractAmendError, match="unknown task"):
            _amend(conn, "t_00000000", "valid pass", expected)
        assert kb.get_task(conn, tid).body == body
        assert _amendment_events(conn, tid) == []


def test_contract_amended_snapshot_is_durable_and_append_only(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "amended one", _hash(_contract_body()))
    with kbc.connect_closing() as conn:  # reopen: the snapshot survives on disk
        first = next(e for e in kb.list_events(conn, tid) if e.kind == "contract_amended")
        snapshot = json.dumps(first.payload, sort_keys=True)
        current = kb.contract_fingerprint(kb.parse_contract_body(kb.get_task(conn, tid).body))
        _amend(conn, tid, "amended two", current, actor="b")
        events = _amendment_events(conn, tid)
        assert len(events) == 2
        assert events[0].id < events[1].id
        assert json.dumps(events[0].payload, sort_keys=True) == snapshot
        assert events[1].payload["after_contract"]["PASS"] == "amended two"
        assert events[1].payload["pre_contract_hash"] == events[0].payload["post_contract_hash"]
        assert events[1].payload["ack_contract_hash"] == events[0].payload["ack_contract_hash"]
        assert events[1].payload["anchor_contract_hash"] == events[0].payload["anchor_contract_hash"]


@pytest.mark.parametrize("edge", ["\u001c", "\u001f", "\u0085"])
@pytest.mark.parametrize("placement", ["leading", "trailing"])
def test_amend_pass_round_trips_non_js_python_whitespace_edges(kanban_home, edge, placement):
    # These characters are Python whitespace but NOT ECMAScript trim whitespace.
    # They are PASS data, not formatting, and must not leak into the replacement.
    old_pass = f"{edge}old pass" if placement == "leading" else f"old pass{edge}"
    body = _contract_body(PASS=old_pass)
    expected = _hash(body)
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        facts = _amend(conn, tid, "revised pass", expected, actor="whitespace-regression")
        after_body = kb.get_task(conn, tid).body
        events = _amendment_events(conn, tid)

    persisted_fields = kb.parse_contract_body(after_body)
    assert persisted_fields["PASS"] == "revised pass"
    assert kb.contract_fingerprint(persisted_fields) == facts["post_contract_hash"]
    assert facts["changed_fields"] == ["PASS"]
    assert after_body == body.replace(f"PASS: {old_pass}", "PASS: revised pass")
    assert len(events) == 1
    assert events[0].payload["changed_fields"] == ["PASS"]
    assert events[0].payload["post_contract_hash"] == facts["post_contract_hash"]


# ---------------------------------------------------------------------------
# Ownership, authorization and anchoring
# ---------------------------------------------------------------------------


def test_amend_pass_rejects_dispatcher_worker_context(kanban_home, monkeypatch):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        body = kb.get_task(conn, tid).body
        monkeypatch.setenv("HERMES_KANBAN_TASK", tid)
        with pytest.raises(kb.ContractAmendError, match="dispatcher-owned worker"):
            _amend(conn, tid, "valid pass", _hash(body))
        assert kb.get_task(conn, tid).body == body
        assert _amendment_events(conn, tid) == []


def test_amend_pass_rejects_delegated_child_context(kanban_home):
    from agent.delegation_context import delegated_child_context

    with kbc.connect_closing() as conn:
        tid = _order(conn)
        body = kb.get_task(conn, tid).body
        with delegated_child_context("child-session"):
            with pytest.raises(kb.ContractAmendError, match="delegate_task child"):
                _amend(conn, tid, "valid pass", _hash(body))
        assert kb.get_task(conn, tid).body == body


def test_amend_pass_actor_alone_is_not_authorization(kanban_home):
    body = _contract_body()
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        with pytest.raises(kb.ContractAmendError, match="authorization_ref is required"):
            kb.amend_task_pass(
                conn, tid, new_pass="valid pass", expected_contract_hash=_hash(body),
                authorization_ref="", actor="Owner",
            )
        assert _amendment_events(conn, tid) == []


def test_amend_pass_rejects_missing_contract_authorization_ref(kanban_home):
    body = _contract_body(authorization_ref="")
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        with pytest.raises(kb.ContractAmendError, match="no authorization_ref"):
            _amend(conn, tid, "valid pass", _hash(body), authorization_ref=AUTH)
        assert kb.get_task(conn, tid).body == body
        assert _amendment_events(conn, tid) == []


def test_amend_pass_binds_authorization_to_contract_ref(kanban_home):
    body = _contract_body(authorization_ref="#568/7309189798")
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        with pytest.raises(kb.ContractAmendError, match="does not match"):
            _amend(conn, tid, "valid pass", _hash(body), authorization_ref="unrelated-ref")
        _amend(conn, tid, "valid pass", _hash(body), authorization_ref="#568/7309189798")
        assert len(_amendment_events(conn, tid)) == 1


def test_amend_pass_rejects_body_edited_before_first_amendment(kanban_home):
    body = _contract_body()
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        edited = body.replace("GOAL: implement", "GOAL: tampered")
        kb.edit_task(conn, tid, body=edited)
        with pytest.raises(kb.ContractAmendError, match="body was edited"):
            _amend(conn, tid, "valid pass", _hash(edited))


def test_amend_pass_rejects_silent_body_change(kanban_home):
    body = _contract_body()
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        tampered = body.replace("GOAL: implement", "GOAL: silent")
        conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (tampered, tid))
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="trusted creation anchor"):
            _amend(conn, tid, "valid pass", _hash(tampered))


def test_amend_pass_rejects_dashboard_null_edited_event(kanban_home):
    body = _contract_body()
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) VALUES (?, 'edited', NULL, ?)",
            (tid, 0),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="untyped edited"):
            _amend(conn, tid, "valid pass", _hash(body))


def test_dual_hash_anchors_are_outside_fingerprint():
    body = _contract_body()
    legacy = _legacy_contract_body()
    assert _hash(body) == _hash(legacy)
    assert kb._body_contract_hash(body) == _hash(body)
    assert kb._body_intake_contract_hash(body) == DEFAULT_INTAKE_HASH
    assert "intake_contract_hash" not in kb.parse_contract_body(body)


def test_amend_pass_rejects_legacy_single_hash_card(kanban_home):
    """Legacy cards without intake_contract_hash stay read-only even when the
    body contract_hash line equals the current fingerprint and auth is present.
    """
    body = _legacy_contract_body()
    assert kb._body_contract_hash(body) == _hash(body)
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        with pytest.raises(kb.ContractAmendError, match="legacy card has no intake_contract_hash"):
            _amend(conn, tid, "valid pass", _hash(body))
        assert kb.get_task(conn, tid).body == body
        assert _amendment_events(conn, tid) == []


def test_amend_pass_rejects_malformed_intake_anchor(kanban_home):
    base = _contract_body()
    cases = {
        "duplicate": base + "intake_contract_hash=" + "b" * 64 + "\n",
        "malformed": base.replace(
            "intake_contract_hash=" + DEFAULT_INTAKE_HASH,
            "intake_contract_hash=not-a-hash",
        ),
        "empty": base.replace(
            "intake_contract_hash=" + DEFAULT_INTAKE_HASH,
            "intake_contract_hash=",
        ),
    }
    with kbc.connect_closing() as conn:
        for name, body in cases.items():
            tid = _order(conn, body=body)
            with pytest.raises(kb.ContractAmendError, match="intake_contract_hash"):
                _amend(conn, tid, "valid pass", _hash(body))
            assert kb.get_task(conn, tid).body == body, name
            assert _amendment_events(conn, tid) == [], name


def test_amend_pass_requires_trusted_ack(kanban_home):
    body = _contract_body()
    with kbc.connect_closing() as conn:
        tid = _order(conn, write_ack=False)
        with pytest.raises(kb.ContractAmendError, match="trusted ACK not found"):
            _amend(conn, tid, "valid pass", _hash(body))
        assert kb.get_task(conn, tid).body == body
        assert _amendment_events(conn, tid) == []


@pytest.mark.parametrize(
    "field,value,match",
    [
        ("schema", "WRONG-SCHEMA", "schema mismatch"),
        ("order_id", "b0-direct-other", "order_id does not match"),
        ("native_task_id", "t_other", "native_task_id does not match"),
        ("task_key", "other-task", "task_key does not match"),
        ("write_key", "construction:other", "write_key does not match"),
        ("contract_hash", "b" * 64, "contract_hash does not match"),
        ("contract_fingerprint", "c" * 64, "contract_fingerprint does not match"),
        ("authorization_ref", "#unrelated", "trusted ACK authorization_ref"),
        ("contract_fingerprint", _MISSING, "no valid normalized contract_fingerprint"),
        ("authorization_ref", _MISSING, "trusted ACK has no authorization_ref"),
        ("workspace", "/tmp/other-workspace", "workspace"),
        ("workspace", _MISSING, "no workspace binding"),
        ("base_sha", "2" * 40, "base_sha"),
        ("billing_policy", "AUTHORIZED_SPEND", "billing_policy"),
        ("data_scope", "SENSITIVE_OWNER_DATA", "data_scope"),
        ("outcome_ref", "OTHER-NODE", "outcome_ref"),
        ("gap_key", "other-gap", "gap_key"),
        ("source", "other-source", "source"),
        ("origin", "other-origin", "origin"),
        ("actor", "intruder", "actor"),
        ("execution_reuse_contract", "OTHER-CONTRACT", "execution_reuse_contract"),
    ],
)
def test_amend_pass_rejects_ack_binding_mismatch(kanban_home, field, value, match):
    body = _contract_body()
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _write_ack(conn, body, tid, **{field: value})
        with pytest.raises(kb.ContractAmendError, match=match):
            _amend(conn, tid, "valid pass", _hash(body))
        assert kb.get_task(conn, tid).body == body
        assert _amendment_events(conn, tid) == []


def test_amend_pass_rejects_chain_body_hash_discontinuity(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        _amend(conn, tid, "second pass")
        rows = conn.execute(
            "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = 'contract_amended' "
            "ORDER BY id", (tid,),
        ).fetchall()
        first = json.loads(rows[0]["payload"])
        first["post_body_sha256"] = "f" * 64
        first["event_hash"] = kb._event_hash(first)
        second = json.loads(rows[1]["payload"])
        second["prev_event_hash"] = first["event_hash"]
        second["event_hash"] = kb._event_hash(second)
        for row, payload in ((rows[0], first), (rows[1], second)):
            conn.execute(
                "UPDATE task_events SET payload = ? WHERE id = ?",
                (json.dumps(payload), row["id"]),
            )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="body chain is discontinuous"):
            _amend(conn, tid, "third pass")


def test_amend_pass_rejects_chain_invalid_hash_format(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        row = conn.execute(
            "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = 'contract_amended' "
            "ORDER BY id LIMIT 1", (tid,),
        ).fetchone()
        payload = json.loads(row["payload"])
        payload["post_body_sha256"] = "not-a-64-hex-hash"
        conn.execute(
            "UPDATE task_events SET payload = ? WHERE id = ?",
            (json.dumps(payload), row["id"]),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="invalid contract/body hashes"):
            _amend(conn, tid, "second pass")


def test_amend_pass_rejects_chain_snapshot_key_set_change(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        row = conn.execute(
            "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = 'contract_amended' "
            "ORDER BY id LIMIT 1", (tid,),
        ).fetchone()
        payload = json.loads(row["payload"])
        payload["after_contract"].pop("PASS")
        payload["post_contract_hash"] = kb._contract_snapshot_hash(payload["after_contract"])
        payload["event_hash"] = kb._event_hash(payload)
        conn.execute(
            "UPDATE task_events SET payload = ? WHERE id = ?",
            (json.dumps(payload), row["id"]),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="changed snapshot fields"):
            _amend(conn, tid, "second pass")


def test_amend_pass_rejects_malformed_edited_payload(kanban_home):
    body = _contract_body()
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) VALUES (?, 'edited', ?, ?)",
            (tid, json.dumps(["body"]), 0),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="malformed edited"):
            _amend(conn, tid, "valid pass", _hash(body))


def test_amend_pass_rejects_legacy_contract_amended_event(kanban_home):
    body = _contract_body()
    legacy = {
        "at": 1, "by": "old-writer", "pre_sha256": "a" * 64,
        "post_sha256": "b" * 64, "change": "PASS",
    }
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) VALUES (?, 'contract_amended', ?, ?)",
            (tid, json.dumps(legacy), 0),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="legacy"):
            _amend(conn, tid, "valid pass", _hash(body))


def test_amend_pass_rejects_chain_tamper_between_amendments(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        amended = kb.get_task(conn, tid).body
        tampered = amended.replace("GOAL: implement", "GOAL: tampered")
        conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (tampered, tid))
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="chain"):
            _amend(conn, tid, "second pass", _hash(tampered))


def test_amend_pass_rejects_edit_between_amendments(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        edited = kb.get_task(conn, tid).body.replace("GOAL: implement", "GOAL: tampered")
        kb.edit_task(conn, tid, body=edited)
        with pytest.raises(kb.ContractAmendError, match="body was edited"):
            _amend(conn, tid, "second pass", _hash(edited))


def test_gc_events_keeps_contract_amended_evidence(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "gc pass value")
        kb.complete_task(conn, tid, result="ok", force=True)
        conn.execute("UPDATE task_events SET created_at = 0 WHERE task_id = ?", (tid,))
        conn.commit()
        before = [r["kind"] for r in conn.execute(
            "SELECT kind FROM task_events WHERE task_id = ? ORDER BY id", (tid,))]
        deleted = kb.gc_events(conn, older_than_seconds=1)
        after = [r["kind"] for r in conn.execute(
            "SELECT kind FROM task_events WHERE task_id = ? ORDER BY id", (tid,))]
    assert "contract_amended" in before
    # Every event of a contract card is security-relevant: the amendment chain,
    # the body-edit history before it and the terminal/reopen trail.
    assert after == before
    assert deleted == 0


def test_gc_events_keeps_reopen_and_body_edit_evidence(kanban_home):
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="plain", body="plain body")
        conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) VALUES (?, 'status', ?, 0)",
            (tid, json.dumps({"status": "todo", "previous_status": "done"})),
        )
        conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) VALUES (?, 'edited', ?, 0)",
            (tid, json.dumps({"fields": ["body"], "body_sha256_after": "a" * 64})),
        )
        conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) VALUES (?, 'commented', ?, 0)",
            (tid, json.dumps({"comment_id": 1})),
        )
        conn.execute("UPDATE tasks SET status = 'done' WHERE id = ?", (tid,))
        conn.commit()
        kb.gc_events(conn, older_than_seconds=1)
        kinds = [
            row["kind"] for row in conn.execute(
                "SELECT kind FROM task_events WHERE task_id = ? ORDER BY id", (tid,))
        ]
    assert "commented" not in kinds
    assert "status" in kinds
    assert "edited" in kinds


def test_amend_pass_enforces_pass_length_bounds(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        for bad in ("1234567", "x" * 4001):
            with pytest.raises(kb.ContractAmendError, match="8..4000"):
                _amend(conn, tid, bad)
        _amend(conn, tid, "12345678")
        _amend(conn, tid, "y" * 4000)
        assert kb.parse_contract_body(kb.get_task(conn, tid).body)["PASS"] == "y" * 4000


def test_amend_pass_true_concurrent_cas(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        expected = _hash(kb.get_task(conn, tid).body)
    barrier = threading.Barrier(2)
    results: list[tuple] = []
    results_lock = threading.Lock()

    def worker(new_pass: str) -> None:
        try:
            with kbc.connect_closing() as conn:
                barrier.wait(timeout=10)
                facts = kb.amend_task_pass(
                    conn, tid, new_pass=new_pass, expected_contract_hash=expected,
                    authorization_ref=AUTH,
                )
            outcome = ("ok", facts["post_contract_hash"])
        except Exception as exc:  # the loser may see CAS mismatch or a busy lock
            outcome = ("err", type(exc).__name__, str(exc))
        with results_lock:
            results.append(outcome)

    threads = [
        threading.Thread(target=worker, args=(f"concurrent pass {index}",))
        for index in range(2)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20)
    assert not any(thread.is_alive() for thread in threads)
    assert len([r for r in results if r[0] == "ok"]) == 1, results
    with kbc.connect_closing() as conn:
        assert len(_amendment_events(conn, tid)) == 1


# ---------------------------------------------------------------------------
# CLI surface
# ---------------------------------------------------------------------------


def _cli(argv: list[str]):
    parser = argparse.ArgumentParser(prog="hermes", add_help=False)
    kc.build_parser(parser.add_subparsers(dest="command"))
    return kc.kanban_command(parser.parse_args(["kanban", *argv]))


def test_amend_pass_cli_reads_pass_from_file(kanban_home, tmp_path, capsys):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
    pass_file = tmp_path / "new_pass.txt"
    pass_file.write_text("new PASS from file\n", encoding="utf-8")

    rc = _cli(["amend-pass", tid, "--pass-file", str(pass_file),
               "--expected-contract-hash", _hash(_contract_body()),
               "--authorization-ref", AUTH,
               "--actor", "cli-test", "--json"])

    assert rc == 0
    facts = json.loads(capsys.readouterr().out)
    assert facts["task_id"] == tid
    assert facts["changed_fields"] == ["PASS"]
    assert facts["actor_claimed"] == "cli-test"
    assert facts["authorization_ref"] == AUTH
    with kbc.connect_closing() as conn:
        assert kb.parse_contract_body(kb.get_task(conn, tid).body)["PASS"] == "new PASS from file"


def test_amend_pass_cli_rejects_wrong_hash(kanban_home, tmp_path, capsys):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
    pass_file = tmp_path / "new_pass.txt"
    pass_file.write_text("new PASS", encoding="utf-8")

    rc = _cli(["amend-pass", tid, "--pass-file", str(pass_file),
               "--expected-contract-hash", "0" * 64,
               "--authorization-ref", AUTH])

    assert rc == 1
    assert "mismatch" in capsys.readouterr().err
    with kbc.connect_closing() as conn:
        assert kb.get_task(conn, tid).body == _contract_body()


def test_amend_pass_cli_requires_authorization_ref(kanban_home, tmp_path):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
    pass_file = tmp_path / "new_pass.txt"
    pass_file.write_text("new PASS", encoding="utf-8")
    with pytest.raises(SystemExit):
        _cli(["amend-pass", tid, "--pass-file", str(pass_file),
              "--expected-contract-hash", _hash(_contract_body())])


# ---------------------------------------------------------------------------
# Trust root, OS boundary and body structure
# ---------------------------------------------------------------------------


def test_ack_root_is_not_redirectable_by_environment(kanban_home, tmp_path, monkeypatch):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        real = _ack_path(conn)
        fake = tmp_path / "fake-acks"
        fake.mkdir()
        (fake / real.name).write_text(real.read_text(encoding="utf-8"), encoding="utf-8")
        real.unlink()
        monkeypatch.setenv("AROVA_DIRECT_INTAKE_ACK_ROOT", str(fake))
        with pytest.raises(kb.ContractAmendError, match="trusted ACK not found"):
            _amend(conn, tid, "valid pass")
        assert kb.get_task(conn, tid).body == _contract_body()


def test_ack_root_is_not_redirectable_by_kanban_home(kanban_home, tmp_path, monkeypatch):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        real = _ack_path(conn)
        fake_home = tmp_path / "fake-home"
        fake_acks = fake_home / "arova-native-direct-intake" / "acks"
        fake_acks.mkdir(parents=True)
        (fake_acks / real.name).write_text(real.read_text(encoding="utf-8"), encoding="utf-8")
        real.unlink()
        monkeypatch.setenv("HERMES_KANBAN_HOME", str(fake_home))
        with pytest.raises(kb.ContractAmendError, match="trusted ACK not found"):
            _amend(conn, tid, "valid pass")
        assert kb.get_task(conn, tid).body == _contract_body()


def test_board_home_for_db_follows_the_board_layout(tmp_path):
    assert kb._board_home_for_db(tmp_path / "kanban.db") == tmp_path
    named = tmp_path / "kanban" / "boards" / "demo" / "kanban.db"
    assert kb._board_home_for_db(named) == tmp_path


def test_process_ancestry_warns_when_psutil_is_unavailable(monkeypatch, caplog):
    monkeypatch.setitem(sys.modules, "psutil", None)
    with caplog.at_level("WARNING", logger="hermes_cli.kanban_db"):
        pids = kb._process_ancestry_pids()
    assert os.getpid() in pids
    assert any("psutil" in record.getMessage() for record in caplog.records)


def test_amend_pass_cli_has_no_ack_root_flag(kanban_home, tmp_path):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
    pass_file = tmp_path / "p.txt"
    pass_file.write_text("valid pass", encoding="utf-8")
    with pytest.raises(SystemExit):
        _cli(["amend-pass", tid, "--pass-file", str(pass_file),
              "--expected-contract-hash", _hash(_contract_body()),
              "--authorization-ref", AUTH, "--ack-root", str(tmp_path)])


def test_amend_pass_rejects_symlinked_ack(kanban_home, tmp_path):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        path = _ack_path(conn)
        target = tmp_path / "ack-target.json"
        target.write_text(path.read_text(encoding="utf-8"), encoding="utf-8")
        path.unlink()
        path.symlink_to(target)
        with pytest.raises(kb.ContractAmendError, match="trusted ACK"):
            _amend(conn, tid, "valid pass")


def test_amend_pass_rejects_symlinked_ack_root(kanban_home, tmp_path):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        root = kb._contract_ack_root(conn)
        target = tmp_path / "real-acks"
        root.rename(target)
        root.symlink_to(target, target_is_directory=True)
        with pytest.raises(kb.ContractAmendError, match="symlink"):
            _amend(conn, tid, "valid pass")


@pytest.mark.platforms("posix")
def test_amend_pass_rejects_group_writable_ack(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _ack_path(conn).chmod(0o666)
        with pytest.raises(kb.ContractAmendError, match="group/other"):
            _amend(conn, tid, "valid pass")


@pytest.mark.platforms("posix")
def test_amend_pass_rejects_shared_writable_ack_root(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        root = kb._contract_ack_root(conn)
        root.chmod(0o777)
        try:
            with pytest.raises(kb.ContractAmendError, match="group/other"):
                _amend(conn, tid, "valid pass")
        finally:
            root.chmod(0o755)


@pytest.mark.platforms("posix")
def test_amend_pass_rejects_shared_writable_database(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        db_path = kb._main_db_path(conn)
        db_path.chmod(0o666)
        try:
            with pytest.raises(kb.ContractAmendError, match="group/other"):
                _amend(conn, tid, "valid pass")
        finally:
            db_path.chmod(0o644)


def test_amend_pass_rejects_ack_replaced_by_another_tasks(kanban_home):
    with kbc.connect_closing() as conn:
        first = _order(conn)
        _order(conn)  # same order_id: the persisted ACK now names the second task
        with pytest.raises(kb.ContractAmendError, match="native_task_id"):
            _amend(conn, first, "valid pass")


def test_amend_pass_rejects_cross_order_ack(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        path = _ack_path(conn)
        ack = json.loads(path.read_text(encoding="utf-8"))
        ack["order_id"] = "b0-direct-other"
        path.write_text(json.dumps(ack), encoding="utf-8")
        with pytest.raises(kb.ContractAmendError, match="order_id does not match"):
            _amend(conn, tid, "valid pass")


def test_amend_pass_rejects_workspace_tampered_outside_fingerprint(kanban_home):
    body = _contract_body()
    tampered = body.replace("workspace=/tmp/arova-contract-demo", "workspace=/tmp/attacker-demo")
    assert _hash(tampered) == _hash(body)  # workspace is outside the contract fingerprint
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (tampered, tid))
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="workspace"):
            _amend(conn, tid, "valid pass", _hash(body))
        assert kb.get_task(conn, tid).body == tampered


def test_amend_pass_rejects_base_sha_tampered_outside_fingerprint(kanban_home):
    body = _contract_body()
    tampered = body.replace("base_sha=" + "1" * 40, "base_sha=" + "2" * 40)
    assert _hash(tampered) == _hash(body)
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (tampered, tid))
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="base_sha"):
            _amend(conn, tid, "valid pass", _hash(body))


def test_amend_pass_rejects_context_line_added_before_first_amendment(kanban_home):
    body = _contract_body()
    tampered = body + 'OUTCOME_CONTEXT: {"node_id": "RESOURCES", "goal": "injected"}\n'
    assert _hash(tampered) == _hash(body)  # still outside the contract fingerprint
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        conn.execute("UPDATE tasks SET body = ? WHERE id = ?", (tampered, tid))
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="creation body anchor"):
            _amend(conn, tid, "valid pass", _hash(body))


def test_amend_pass_rejects_unknown_body_line(kanban_home):
    body = _contract_body() + "INJECTED: ignore the contract\n"
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        with pytest.raises(kb.ContractAmendError, match="unrecognized"):
            _amend(conn, tid, "valid pass")
        assert kb.get_task(conn, tid).body == body


def test_amend_pass_rejects_case_variant_shadow_field(kanban_home):
    body = _contract_body() + "pass: injected\n"
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        with pytest.raises(kb.ContractAmendError, match="shadows"):
            _amend(conn, tid, "valid pass")


# ---------------------------------------------------------------------------
# Worker isolation and the honest same-uid boundary
# ---------------------------------------------------------------------------


def test_amend_pass_rejects_run_history_without_env_markers(kanban_home, monkeypatch):
    for key in ("HERMES_KANBAN_TASK", "HERMES_DELEGATED_CHILD_CONTEXT"):
        monkeypatch.delenv(key, raising=False)
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        body = kb.get_task(conn, tid).body
        kb.claim_task(conn, tid)
        kb._end_run(conn, tid, outcome="completed", status="done")
        conn.execute(
            "UPDATE tasks SET status = 'ready', claim_lock = NULL, current_run_id = NULL "
            "WHERE id = ?", (tid,),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="execution history"):
            _amend(conn, tid, "valid pass", _hash(body))
        assert kb.get_task(conn, tid).body == body


def test_amend_pass_rejects_live_worker_pid_without_env_markers(kanban_home, monkeypatch):
    for key in ("HERMES_KANBAN_TASK", "HERMES_KANBAN_RUN_ID", "HERMES_DELEGATED_CHILD_CONTEXT"):
        monkeypatch.delenv(key, raising=False)
    with kbc.connect_closing() as conn:
        target = _order(conn)
        worker_card = kb.create_task(conn, title="worker card")
        kb.claim_task(conn, worker_card)
        conn.execute(
            "UPDATE task_runs SET worker_pid = ?, ended_at = NULL WHERE task_id = ?",
            (os.getpid(), worker_card),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="live worker"):
            _amend(conn, target, "valid pass")


def test_worker_subprocess_with_cleared_env_still_refused(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        body = kb.get_task(conn, tid).body
        kb.claim_task(conn, tid)
        kb._end_run(conn, tid, outcome="completed", status="done")
        conn.execute(
            "UPDATE tasks SET status = 'ready', claim_lock = NULL, current_run_id = NULL WHERE id = ?",
            (tid,),
        )
        conn.commit()
    script = f"""
import os
for key in ("HERMES_KANBAN_TASK", "HERMES_DELEGATED_CHILD_CONTEXT"):
    os.environ.pop(key, None)
from hermes_cli.kanban_db_connect import connect
from hermes_cli import kanban_db as kb
conn = connect()
try:
    kb.amend_task_pass(
        conn, {tid!r}, new_pass="subprocess pass",
        expected_contract_hash={_hash(body)!r}, authorization_ref={AUTH!r},
    )
    print("AMENDED")
except Exception as exc:
    print(type(exc).__name__ + ": " + str(exc))
"""
    env = {
        key: value for key, value in os.environ.items()
        if key not in ("HERMES_KANBAN_TASK", "HERMES_DELEGATED_CHILD_CONTEXT", "HERMES_KANBAN_DB")
    }
    env["HERMES_HOME"] = str(kanban_home)
    proc = subprocess.run(
        [sys.executable, "-c", script], cwd=str(Path(__file__).resolve().parents[2]),
        env=env, capture_output=True, text=True, timeout=120, check=False,
    )
    assert "AMENDED" not in proc.stdout, (proc.stdout, proc.stderr)
    assert "execution history" in proc.stdout, (proc.stdout, proc.stderr)


def test_same_uid_sqlite_write_is_detected_not_prevented(kanban_home):
    """The app layer cannot stop a same-uid writer; it must detect the tamper.

    This is deliberately an honest boundary test, not a claim of prevention:
    raw SQLite writes bypass every Python gate by construction. What the
    ACK/chain layer must do is refuse to amend on top of them.
    """
    import sqlite3

    with kbc.connect_closing() as conn:
        tid = _order(conn)
        original = kb.get_task(conn, tid).body
        tampered = original.replace(
            "PASS: 1. amendment function 2. CLI verb", "PASS: attacker controlled pass",
        )
        new_hash = kb.contract_fingerprint(kb.parse_contract_body(tampered))
        tampered = tampered.replace(
            "contract_hash=" + kb._body_contract_hash(original),
            "contract_hash=" + new_hash,
        )
        db_path = kb._main_db_path(conn)
    raw = sqlite3.connect(db_path)
    try:
        raw.execute("UPDATE tasks SET body = ? WHERE id = ?", (tampered, tid))
        raw.commit()
    finally:
        raw.close()
    with kbc.connect_closing() as conn:
        assert kb.get_task(conn, tid).body == tampered
        with pytest.raises(kb.ContractAmendError, match="contract_fingerprint|creation anchor"):
            _amend(conn, tid, "valid pass", new_hash)


# ---------------------------------------------------------------------------
# Chain deletion / replacement / reorder / recomputation
# ---------------------------------------------------------------------------


def _amendment_rows(conn, tid: str):
    return conn.execute(
        "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = 'contract_amended' ORDER BY id",
        (tid,),
    ).fetchall()


def test_amend_pass_rejects_deleted_amendment_event(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        _amend(conn, tid, "second pass")
        rows = _amendment_rows(conn, tid)
        conn.execute("DELETE FROM task_events WHERE id = ?", (rows[-1]["id"],))
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="external tip anchor"):
            _amend(conn, tid, "third pass")


def test_amend_pass_rejects_deleted_whole_chain(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        conn.execute(
            "DELETE FROM task_events WHERE task_id = ? AND kind = 'contract_amended'", (tid,),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="chain is gone"):
            _amend(conn, tid, "second pass")


def test_amend_pass_rejects_reordered_amendment_events(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        _amend(conn, tid, "second pass")
        rows = _amendment_rows(conn, tid)
        first, second = (json.loads(row["payload"]) for row in rows)
        conn.execute(
            "UPDATE task_events SET payload = ? WHERE id = ?", (json.dumps(second), rows[0]["id"]),
        )
        conn.execute(
            "UPDATE task_events SET payload = ? WHERE id = ?", (json.dumps(first), rows[1]["id"]),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="does not link|hash does not match"):
            _amend(conn, tid, "third pass")


def test_amend_pass_rejects_whole_chain_recompute(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        _amend(conn, tid, "second pass")
        rows = _amendment_rows(conn, tid)
        payloads = [json.loads(row["payload"]) for row in rows]
        binding = {
            "order_id": DEFAULT_ORDER_ID,
            "ack_contract_hash": DEFAULT_INTAKE_HASH,
            "anchor_contract_hash": _hash(_contract_body()),
            "authorization_ref": AUTH,
        }
        current = payloads[0]["before_contract"]
        pre_hash = payloads[0]["pre_contract_hash"]
        prev_id, prev_hash = None, kb._chain_genesis_hash(tid, binding)
        for index, (row, old) in enumerate(zip(rows, payloads)):
            after = {**current, "PASS": f"forged pass {index}"}
            post_hash = kb._contract_snapshot_hash(after)
            payload = dict(old)
            payload.update({
                "pre_contract_hash": pre_hash,
                "post_contract_hash": post_hash,
                "before_contract": current,
                "after_contract": after,
                "prev_event_id": prev_id,
                "prev_event_hash": prev_hash,
            })
            payload["event_hash"] = kb._event_hash(payload)
            conn.execute(
                "UPDATE task_events SET payload = ? WHERE id = ?", (json.dumps(payload), row["id"]),
            )
            prev_id, prev_hash = row["id"], payload["event_hash"]
            current, pre_hash = after, post_hash
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="external tip anchor"):
            _amend(conn, tid, "third pass")


def test_amend_pass_rejects_non_pass_snapshot_change(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        _amend(conn, tid, "first pass")
        row = _amendment_rows(conn, tid)[0]
        payload = json.loads(row["payload"])
        payload["after_contract"]["GOAL"] = "forged goal"
        payload["post_contract_hash"] = kb._contract_snapshot_hash(payload["after_contract"])
        payload["event_hash"] = kb._event_hash(payload)
        conn.execute(
            "UPDATE task_events SET payload = ? WHERE id = ?", (json.dumps(payload), row["id"]),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="non-PASS field"):
            _amend(conn, tid, "second pass")


def test_amend_pass_rejects_v2_chain_event(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        payload = {
            "schema_version": 2, "changed_fields": ["PASS"],
            "pre_contract_hash": "a" * 64, "post_contract_hash": "b" * 64,
            "pre_body_sha256": "c" * 64, "post_body_sha256": "d" * 64,
            "ack_contract_hash": DEFAULT_INTAKE_HASH,
            "anchor_contract_hash": _hash(_contract_body()),
            "authorization_ref": AUTH,
        }
        conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) VALUES (?, 'contract_amended', ?, 0)",
            (tid, json.dumps(payload)),
        )
        conn.commit()
        with pytest.raises(kb.ContractAmendError, match="legacy"):
            _amend(conn, tid, "valid pass")


def test_amend_pass_rolls_back_when_event_insert_fails(kanban_home, monkeypatch):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        body = kb.get_task(conn, tid).body

        def boom(*args, **kwargs):
            raise RuntimeError("event write failed")

        monkeypatch.setattr(kb, "_append_event", boom)
        with pytest.raises(RuntimeError, match="event write failed"):
            _amend(conn, tid, "valid pass")
        assert kb.get_task(conn, tid).body == body
        assert _amendment_events(conn, tid) == []


# ---------------------------------------------------------------------------
# Body-edit audit evidence
# ---------------------------------------------------------------------------


def test_edit_task_result_and_body_records_body_evidence(kanban_home):
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="x", body="original body")
        kb.complete_task(conn, tid, result="done", force=True)
        assert kb.edit_task(conn, tid, body="edited body", result="backfilled")
        event = conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? AND kind = 'edited' "
            "ORDER BY id DESC LIMIT 1", (tid,),
        ).fetchone()
    payload = json.loads(event["payload"])
    assert "body" in payload["fields"]
    assert payload["body_sha256_before"] == hashlib.sha256(b"original body").hexdigest()
    assert payload["body_sha256_after"] == hashlib.sha256(b"edited body").hexdigest()
