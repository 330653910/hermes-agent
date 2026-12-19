"""Tests for the AROVA PASS-only contract amendment (hermes_cli.kanban_db / kanban).

The fingerprint contract is AROVA's ``contractFingerprint`` from
``scripts/arova-native-direct-intake-v0.mjs``; the golden digests below were
produced by running that exact JS function under node over the same fields.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import pytest

from hermes_cli import kanban as kc
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc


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
        "outcome_ref": "RESOURCES",
        "gap_key": "hermes-kanban-pass-amend-cas-v1",
        "priority": "12",
        "TERMINAL PROTOCOL": "finish ONLY by calling native MCP kanban_complete/kanban_block.",
    }
    fields.update(overrides)
    lines = ["task_key=demo-amend-v1"]
    lines += [
        f"{key}: {value}" if key in ("WHO", "GOAL", "PASS") else f"{key}={value}"
        for key, value in fields.items()
    ]
    lines.append("contract_hash=" + "0" * 64)
    return "\n".join(lines) + "\n"


def _hash(body: str) -> str:
    return kb.contract_fingerprint(kb.parse_contract_body(body))


def _order(conn, body: str | None = None, **kwargs) -> str:
    return kb.create_task(
        conn, title="native order", body=body if body is not None else _contract_body(),
        assignee="b05-iceman-worker", **kwargs,
    )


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
    assert fields["authorization_ref"] == ""


def test_parse_contract_body_accepts_task_id_work_key_alias():
    body = "task_id/work_key=alias-v1\nGOAL: some goal\nPASS: some pass\nallowed_paths=a.py\n"
    assert kb.parse_contract_body(body)["task_key"] == "alias-v1"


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
        before = kb.get_task(conn, tid)
        before_runs = [tuple(r) for r in conn.execute("SELECT * FROM task_runs WHERE task_id = ?", (tid,))]
        facts = kb.amend_task_pass(
            conn, tid, new_pass=new_pass, expected_contract_hash=expected, actor="owner-test",
        )
        after = kb.get_task(conn, tid)
        after_runs = [tuple(r) for r in conn.execute("SELECT * FROM task_runs WHERE task_id = ?", (tid,))]
        events = [e for e in kb.list_events(conn, tid) if e.kind == "contract_amended"]

    assert facts["pre_contract_hash"] == expected
    assert facts["post_contract_hash"] == _hash(after.body)
    assert facts["changed_fields"] == ["PASS"]
    assert len(events) == 1
    payload = events[0].payload
    assert payload["actor"] == "owner-test"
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

    assert (after.title, after.assignee, after.status, after.priority, after.created_at,
            after.workspace_kind, after.workspace_path, after.current_run_id) == \
        (before.title, before.assignee, before.status, before.priority, before.created_at,
         before.workspace_kind, before.workspace_path, before.current_run_id)
    assert after_runs == before_runs


def test_amend_pass_preserves_crlf_body(kanban_home):
    body = _contract_body().replace("\n", "\r\n")
    with kbc.connect_closing() as conn:
        tid = _order(conn, body=body)
        kb.amend_task_pass(
            conn, tid, new_pass="revised pass", expected_contract_hash=_hash(body), actor="a",
        )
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
            kb.amend_task_pass(conn, tid, new_pass="first", expected_contract_hash="0" * 64, actor="a")
        assert kb.get_task(conn, tid).body == _contract_body()
        assert [e for e in kb.list_events(conn, tid) if e.kind == "contract_amended"] == []

        kb.amend_task_pass(conn, tid, new_pass="first", expected_contract_hash=expected, actor="a")
        amended_body = kb.get_task(conn, tid).body
        with pytest.raises(kb.ContractAmendError, match="mismatch"):
            kb.amend_task_pass(conn, tid, new_pass="second", expected_contract_hash=expected, actor="a")
        assert kb.get_task(conn, tid).body == amended_body
        assert len([e for e in kb.list_events(conn, tid) if e.kind == "contract_amended"]) == 1


def test_amend_pass_rejects_terminal_and_active_cards(kanban_home):
    body = _contract_body()
    expected = _hash(body)
    with kbc.connect_closing() as conn:
        done_id = _order(conn, body)
        kb.complete_task(conn, done_id, result="ok", force=True)
        with pytest.raises(kb.ContractAmendError, match="terminal"):
            kb.amend_task_pass(conn, done_id, new_pass="x", expected_contract_hash=expected, actor="a")

        archived_id = _order(conn, body)
        kb.archive_task(conn, archived_id)
        with pytest.raises(kb.ContractAmendError, match="terminal"):
            kb.amend_task_pass(conn, archived_id, new_pass="x", expected_contract_hash=expected, actor="a")

        live_id = _order(conn, body)
        kb.claim_task(conn, live_id)
        with pytest.raises(kb.ContractAmendError, match="active claim/run"):
            kb.amend_task_pass(conn, live_id, new_pass="x", expected_contract_hash=expected, actor="a")
        assert kb.get_task(conn, live_id).body == body


def test_amend_pass_rejects_invalid_input_without_writing(kanban_home):
    body = _contract_body()
    expected = _hash(body)
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        for bad_pass in ("", "   ", "two\nlines"):
            with pytest.raises(kb.ContractAmendError):
                kb.amend_task_pass(
                    conn, tid, new_pass=bad_pass, expected_contract_hash=expected, actor="a",
                )
        with pytest.raises(kb.ContractAmendError, match="identical"):
            kb.amend_task_pass(
                conn, tid, new_pass="1. amendment function 2. CLI verb",
                expected_contract_hash=expected, actor="a",
            )
        with pytest.raises(kb.ContractAmendError, match="64 lowercase hex"):
            kb.amend_task_pass(conn, tid, new_pass="x", expected_contract_hash="nope", actor="a")
        with pytest.raises(kb.ContractAmendError, match="actor is required"):
            kb.amend_task_pass(conn, tid, new_pass="x", expected_contract_hash=expected, actor="  ")
        with pytest.raises(kb.ContractAmendError, match="unknown task"):
            kb.amend_task_pass(conn, "t_00000000", new_pass="x", expected_contract_hash=expected, actor="a")
        assert kb.get_task(conn, tid).body == body
        assert [e for e in kb.list_events(conn, tid) if e.kind == "contract_amended"] == []


def test_contract_amended_snapshot_is_durable_and_append_only(kanban_home):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
        kb.amend_task_pass(
            conn, tid, new_pass="amended one",
            expected_contract_hash=_hash(_contract_body()), actor="a",
        )
    with kbc.connect_closing() as conn:  # reopen: the snapshot survives on disk
        first = [e for e in kb.list_events(conn, tid) if e.kind == "contract_amended"][0]
        snapshot = json.dumps(first.payload, sort_keys=True)
        current = kb.contract_fingerprint(kb.parse_contract_body(kb.get_task(conn, tid).body))
        kb.amend_task_pass(
            conn, tid, new_pass="amended two", expected_contract_hash=current, actor="b",
        )
        events = [e for e in kb.list_events(conn, tid) if e.kind == "contract_amended"]
        assert len(events) == 2
        assert events[0].id < events[1].id
        assert json.dumps(events[0].payload, sort_keys=True) == snapshot
        assert events[1].payload["after_contract"]["PASS"] == "amended two"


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
               "--actor", "cli-test", "--json"])

    assert rc == 0
    facts = json.loads(capsys.readouterr().out)
    assert facts["task_id"] == tid
    assert facts["changed_fields"] == ["PASS"]
    with kbc.connect_closing() as conn:
        assert kb.parse_contract_body(kb.get_task(conn, tid).body)["PASS"] == "new PASS from file"


def test_amend_pass_cli_rejects_wrong_hash(kanban_home, tmp_path, capsys):
    with kbc.connect_closing() as conn:
        tid = _order(conn)
    pass_file = tmp_path / "new_pass.txt"
    pass_file.write_text("new PASS", encoding="utf-8")

    rc = _cli(["amend-pass", tid, "--pass-file", str(pass_file),
               "--expected-contract-hash", "0" * 64])

    assert rc == 1
    assert "mismatch" in capsys.readouterr().err
    with kbc.connect_closing() as conn:
        assert kb.get_task(conn, tid).body == _contract_body()
