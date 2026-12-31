"""B0.5-F2 outcome-driven worker-identity decoupling subtraction tests.

Legacy single-hash native cards carry only the intake ACK canonical hash on
``contract_hash`` and no ``intake_contract_hash`` / ``authorization_ref`` line.
A verified PASS-only ``contract_amended`` chain under a trusted Owner decision
must suffice for a restricted ``base_sha`` correction after worker handoff;
intake-time identity duplication is removed while ACK, chain, exact-bound
delivery and active-state guards remain fail-closed.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb

AUTH = "#568/7309189798"
UNTRUSTED_AUTH = "#568/9999999999"
ORDER = "b0-direct-f2-legacy-subtraction"
WRITE_KEY = "construction:f2_identity_subtraction_v1"
TASK_ID = "t_f201a1b2c3d4"
ACK_SCHEMA = "AROVA-NATIVE-DIRECT-INTAKE-ACK-V1"


def _legacy_body(base_sha: str, pass_text: str = "python3 scripts/demo.test.py") -> str:
    lines = [
        "task_key=legacy-upstream-freshness-v1",
        "WHO: Qualified Hermes Worker",
        f"GOAL: restore exact upstream observation for {ORDER}",
        f"PASS: {pass_text}",
        "BOUNDARY: FREE_ONLY. no fabricated freshness",
        "RETURN: native receipt",
        "allowed_paths=scripts/demo.py,scripts/demo.test.py",
        "billing_policy=FREE_ONLY",
        "data_scope=ORDINARY_NON_SENSITIVE",
        f"order_id={ORDER}",
        "write_key=" + WRITE_KEY,
        "outcome_ref=BOARD",
        "gap_key=legacy-upstream-freshness-v1",
        f"base_sha={base_sha}",
        "contract_hash=" + "0" * 64,
    ]
    text = "\n".join(lines) + "\n"
    ack_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return text.replace("contract_hash=" + "0" * 64, "contract_hash=" + ack_hash)


def _append_pass_amendment(conn, before_body: str, after_body: str,
                           authorization: str = AUTH) -> None:
    before = kb.parse_contract_body(before_body)
    after = kb.parse_contract_body(after_body)
    assert {k: v for k, v in before.items() if k != "PASS"} == {
        k: v for k, v in after.items() if k != "PASS"
    }
    anchor = kb._body_contract_hash(before_body)
    payload = {
        "schema_version": kb._CONTRACT_AMEND_SCHEMA_VERSION,
        "actor": "default",
        "actor_claimed": "foreman-gpt",
        "authorization_ref": authorization,
        "ack_contract_hash": anchor,
        "anchor_contract_hash": anchor,
        "pre_contract_hash": kb.contract_fingerprint(before),
        "post_contract_hash": kb.contract_fingerprint(after),
        "pre_body_sha256": kb._sha256_text(before_body),
        "post_body_sha256": kb._sha256_text(after_body),
        "changed_fields": ["PASS"],
        "before_contract": kb.normalize_contract(before),
        "after_contract": kb.normalize_contract(after),
        "legacy_single_hash": True,
    }
    conn.execute(
        "INSERT INTO task_events(task_id,kind,payload,created_at) VALUES(?,?,?,?)",
        (TASK_ID, kb._CONTRACT_AMEND_EVENT, json.dumps(payload, ensure_ascii=False), int(time.time())),
    )


@pytest.fixture
def env(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    ack_root = home / "arova-native-direct-intake" / "acks"
    ack_root.mkdir(parents=True)
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.delenv("HERMES_KANBAN_TASK", raising=False)
    monkeypatch.delenv("HERMES_DELEGATED_CHILD_CONTEXT", raising=False)
    monkeypatch.setenv("AROVA_DIRECT_INTAKE_ACK_ROOT", str(ack_root))
    kb.init_db()
    git_env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@e.invalid",
               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@e.invalid"}

    def git(*args):
        return subprocess.run(["git", "-C", str(repo), *args], check=True, text=True,
                              capture_output=True, env=git_env).stdout.strip()

    git("init", "-q", "-b", "main")
    (repo / "f").write_text("base\n")
    git("add", "f")
    git("commit", "-q", "-m", "base")
    old = git("rev-parse", "HEAD")
    old_body = _legacy_body(old)
    amended_body = old_body.replace(
        "PASS: python3 scripts/demo.test.py",
        "PASS: python3 scripts/demo.test.py; explicit verifier: `python3 scripts/demo.test.py`",
    )
    git("update-ref", "refs/remotes/origin/main", old)
    (repo / "f").write_text("fix\n")
    git("add", "f")
    git("commit", "-q", "-m",
        f"fix [B05 {TASK_ID}]\n\nB05-Task: {TASK_ID}\n"
        f"Native order: {TASK_ID}\nOrder id: {ORDER}\n"
        "Verifier: python3 scripts/demo.test.py => 69/69 PASS")
    delivered = git("rev-parse", "HEAD")
    git("update-ref", "refs/remotes/origin/main", delivered)
    ack = {"schema": ACK_SCHEMA, "order_id": ORDER, "native_task_id": TASK_ID,
           "task_key": "legacy-upstream-freshness-v1", "write_key": WRITE_KEY,
           "contract_hash": kb._body_contract_hash(old_body),
           "base_sha": old, "workspace": str(repo)}
    (ack_root / f"{ORDER}.json").write_text(json.dumps(ack), encoding="utf-8")
    with kb.connect_closing() as conn:
        conn.execute(
            "INSERT INTO tasks(id,title,status,body,workspace_path,created_at) VALUES(?,?,?,?,?,?)",
            (TASK_ID, "legacy handoff", "ready", amended_body, str(repo), 1),
        )
        _append_pass_amendment(conn, old_body, amended_body)
    return {"home": home, "ack_root": ack_root, "repo": repo, "old": old,
            "delivered": delivered, "old_body": old_body, "amended_body": amended_body}


def _args(env):
    return dict(new_base_sha=env["delivered"],
                expected_contract_hash=kb._body_contract_hash(env["amended_body"]),
                expected_old_base_sha=env["old"],
                authorization_ref=AUTH,
                legacy_single_hash=True,
                source_repo=str(env["repo"]))


def test_legacy_single_hash_handoff_correction_and_idempotence(env):
    with kb.connect_closing() as conn:
        out = kb.amend_base_sha(conn, TASK_ID, **_args(env))
        assert out["changed_fields"] == ["base_sha"]
        assert out["old_base_sha"] == env["old"]
        assert out["new_base_sha"] == env["delivered"] == out["delivery_commit"]
        assert out["authorization_ref"] == AUTH
        assert out["intake_contract_hash"] is None
        assert out["readback_verified"] and not out["idempotent"]
        body = conn.execute("SELECT body FROM tasks WHERE id=?", (TASK_ID,)).fetchone()[0]
        expected = env["amended_body"].replace(f"base_sha={env['old']}",
                                               f"base_sha={env['delivered']}")
        assert body == expected
        assert kb._body_contract_hash(body) == kb._body_contract_hash(env["amended_body"])
        assert kb.parse_contract_body(body)["PASS"] == kb.parse_contract_body(env["amended_body"])["PASS"]
        ev = conn.execute("SELECT payload FROM task_events WHERE task_id=? AND kind='base_sha_corrected'",
                          (TASK_ID,)).fetchone()
        assert ev is not None
        p = json.loads(ev[0])
        assert p["pass_only_chain_preserved"] is True
        assert p["intake_contract_hash"] is None
        assert p["authorization_ref"] == AUTH
        again = kb.amend_base_sha(conn, TASK_ID, **_args(env))
        assert again["idempotent"] is True and again["event_id"] == out["event_id"]
        assert conn.execute("SELECT count(*) FROM task_events WHERE task_id=? AND kind='base_sha_corrected'",
                            (TASK_ID,)).fetchone()[0] == 1


def test_legacy_subtraction_keeps_authorization_and_active_state_guards(env):
    with kb.connect_closing() as conn:
        # Untrusted owner decision ref cannot satisfy the removed body-ref gate.
        with pytest.raises(kb.ContractAmendError):
            kb.amend_base_sha(conn, TASK_ID, **{**_args(env), "authorization_ref": UNTRUSTED_AUTH})
        # Wrong exact-bound delivery, wrong CAS, wrong old base all fail closed.
        for kw in ({"new_base_sha": "3" * 40},
                   {"expected_contract_hash": "4" * 64},
                   {"expected_old_base_sha": "5" * 40}):
            with pytest.raises(kb.ContractAmendError):
                kb.amend_base_sha(conn, TASK_ID, **{**_args(env), **kw})
        # Active claim / strong hold / open run are never bypassed.
        for updates in ({"claim_lock": "bogon:1"},
                        {"last_failure_error": "NO_RESUME: protected"},
                        {"status": "running"}):
            conn.execute("UPDATE tasks SET " + ",".join(f"{k}=?" for k in updates)
                         + " WHERE id=?", (*updates.values(), TASK_ID))
            with pytest.raises(kb.ContractAmendError):
                kb.amend_base_sha(conn, TASK_ID, **_args(env))
            conn.execute("UPDATE tasks SET claim_lock=NULL,last_failure_error=NULL,status='ready' "
                         "WHERE id=?", (TASK_ID,))


def test_legacy_subtraction_refuses_unverified_amendment_chain(env):
    with kb.connect_closing() as conn:
        conn.execute("DELETE FROM task_events WHERE task_id=? AND kind=?",
                     (TASK_ID, kb._CONTRACT_AMEND_EVENT))
        with pytest.raises(kb.ContractAmendError):
            kb.amend_base_sha(conn, TASK_ID, **_args(env))
