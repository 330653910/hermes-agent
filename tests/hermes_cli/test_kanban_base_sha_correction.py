"""Tests for Owner-authorized restricted base_sha CAS correction."""
from __future__ import annotations

import hashlib, json, os, subprocess
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb

AUTH = "native-order-t_f9990c1d/OWNER-AUTHORIZED-BASE-SHA-A"
ACK_SCHEMA = "AROVA-NATIVE-DIRECT-INTAKE-ACK-V1"
ORDER = "b0-direct-unit-test"
WRITE_KEY = "construction:demo-amend-v1"


def _hash(body: str) -> str:
    fields = kb.parse_contract_body(body)
    return kb.contract_fingerprint(fields)


def _body(base_sha="1" * 40, pass_text="node --test a.test.mjs => 95/95 PASS") -> str:
    lines = [
        "task_key=demo-amend-v1",
        f"order_id={ORDER}",
        f"write_key={WRITE_KEY}",
        "GOAL: deliver the authorized fix",
        f"PASS: {pass_text}",
        "BOUNDARY: no duplicate construction",
        "RETURN: native receipt",
        "allowed_paths=scripts/demo.mjs",
        "billing_policy=FREE_ONLY",
        "data_scope=ORDINARY_NON_SENSITIVE",
        f"base_sha={base_sha}",
        "authorization_ref=" + AUTH,
        "outcome_ref=RESOURCES",
        "gap_key=hermes-kanban-pass-amend-cas-v1",
        "contract_hash=" + "0" * 64,
        "intake_contract_hash=" + "a" * 64,
    ]
    text = "\n".join(lines) + "\n"
    return text.replace("contract_hash=" + "0" * 64, "contract_hash=" + _hash(text))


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
    body = _body()
    with kb.connect_closing() as conn:
        conn.execute(
            "INSERT INTO tasks(id,title,status,body,workspace_path,created_at) VALUES(?,?,?,?,?,?)",
            ("t_f9990c1d", "demo", "ready", body, str(repo), 1),
        )
    git_env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@e.invalid",
               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@e.invalid"}
    def git(*args):
        return subprocess.run(["git", "-C", str(repo), *args], check=True, text=True,
                              capture_output=True, env=git_env).stdout.strip()
    git("init", "-q", "-b", "main")
    (repo / "f").write_text("base\n")
    git("add", "f"); git("commit", "-q", "-m", "base")
    old = git("rev-parse", "HEAD")
    git("update-ref", "refs/remotes/origin/main", old)
    (repo / "f").write_text("fix\n")
    git("add", "f")
    git("commit", "-q", "-m",
        f"fix [t_f9990c1d]\n\nB05-Task: t_f9990c1d\n"
        f"Original order: t_f9990c1d ({ORDER})\nFocused tests: 95/95 PASS")
    delivered = git("rev-parse", "HEAD")
    git("update-ref", "refs/remotes/origin/main", delivered)
    ack = {"schema": ACK_SCHEMA, "order_id": ORDER, "native_task_id": "t_f9990c1d",
           "task_key": "demo-amend-v1", "write_key": WRITE_KEY,
           "contract_hash": "b" * 64, "contract_fingerprint": "a" * 64,
           "authorization_ref": AUTH, "base_sha": old, "workspace": str(repo)}
    (ack_root / f"{ORDER}.json").write_text(json.dumps(ack), encoding="utf-8")
    return {"home": home, "ack_root": ack_root, "repo": repo, "old": old,
            "delivered": delivered, "body": _body(old)}


def test_owner_authorized_base_sha_correction_and_idempotence(env, monkeypatch):
    # _verify_contract_ack requires ack_contract_hash == body intake_contract_hash
    # for dual-hash cards; align the fixture ACK canonical hash.
    ack_path = env["ack_root"] / f"{ORDER}.json"
    ack = json.loads(ack_path.read_text())
    ack["contract_hash"] = "a" * 64
    ack["contract_fingerprint"] = _hash(_body(env["old"]))
    ack_path.write_text(json.dumps(ack), encoding="utf-8")
    with kb.connect_closing() as conn:
        conn.execute("UPDATE tasks SET body=? WHERE id=?", (env["body"], "t_f9990c1d"))
        args = dict(new_base_sha=env["delivered"], expected_contract_hash=_hash(env["body"]),
                    expected_old_base_sha=env["old"], authorization_ref=AUTH,
                    source_repo=str(env["repo"]))
        out = kb.amend_base_sha(conn, "t_f9990c1d", **args)
        assert out["changed_fields"] == ["base_sha"]
        assert out["old_base_sha"] == env["old"]
        assert out["new_base_sha"] == env["delivered"]
        assert out["delivery_commit"] == env["delivered"]
        assert out["readback_verified"] and not out["idempotent"]
        body = conn.execute("SELECT body FROM tasks WHERE id='t_f9990c1d'").fetchone()[0]
        assert _hash(body) == _hash(env["body"])
        assert f"base_sha={env['delivered']}" in body
        ev = conn.execute("SELECT payload FROM task_events WHERE task_id='t_f9990c1d' "
                          "AND kind='base_sha_corrected'").fetchone()
        assert ev is not None
        p = json.loads(ev[0])
        assert p["changed_fields"] == ["base_sha"] and p["pass_only_chain_preserved"] is True
        # Repeat is idempotent, no second event.
        out2 = kb.amend_base_sha(conn, "t_f9990c1d", **args)
        assert out2["idempotent"] is True and out2["event_id"] == out["event_id"]
        # Idempotent branch still enforces expected_old_base_sha and exact binding.
        with pytest.raises(kb.ContractAmendError):
            kb.amend_base_sha(conn, "t_f9990c1d", **{**args, "expected_old_base_sha": "4" * 40})
        assert conn.execute("SELECT count(*) FROM task_events WHERE task_id='t_f9990c1d' "
                            "AND kind='base_sha_corrected'").fetchone()[0] == 1


def test_correction_refuses_wrong_authorization_hash_and_protected_states(env, monkeypatch):
    ack_path = env["ack_root"] / f"{ORDER}.json"
    ack = json.loads(ack_path.read_text())
    ack["contract_hash"] = "a" * 64
    ack["contract_fingerprint"] = _hash(_body(env["old"]))
    ack_path.write_text(json.dumps(ack), encoding="utf-8")
    with kb.connect_closing() as conn:
        conn.execute("UPDATE tasks SET body=? WHERE id=?", (env["body"], "t_f9990c1d"))
        base_args = dict(new_base_sha=env["delivered"], expected_contract_hash=_hash(env["body"]),
                         expected_old_base_sha=env["old"], authorization_ref=AUTH,
                         source_repo=str(env["repo"]))
        # Wrong old hash, wrong authorization, wrong target sha all fail closed.
        for kw in ({"expected_old_base_sha": "2" * 40},
                   {"authorization_ref": "other"},
                   {"authorization_ref": AUTH + "\r"},
                   {"new_base_sha": "3" * 40}):
            with pytest.raises(kb.ContractAmendError):
                kb.amend_base_sha(conn, "t_f9990c1d", **{**base_args, **kw})
        # Strong hold / active claim / exhausted retries all fail closed.
        for updates in ({"last_failure_error": "NO_RESUME: Owner"},
                        {"claim_lock": "bogon:1"},
                        {"consecutive_failures": 2, "max_retries": 2},
                        {"status": "running"}):
            conn.execute("UPDATE tasks SET " + ",".join(f"{k}=?" for k in updates)
                         + " WHERE id='t_f9990c1d'", tuple(updates.values()))
            with pytest.raises(kb.ContractAmendError):
                kb.amend_base_sha(conn, "t_f9990c1d", **base_args)
            conn.execute("UPDATE tasks SET last_failure_error=NULL,claim_lock=NULL,"
                         "consecutive_failures=0,max_retries=NULL,status='ready' "
                         "WHERE id='t_f9990c1d'")
