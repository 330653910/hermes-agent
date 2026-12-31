"""Focused wiring tests for the Tencent CodeBuddy GLM-5.3 Flash free lane.

Onboarding 2026-12-31 (Owner command): the limited-time-free GLM-5.3-Flash
(x0.00 credits) becomes the FIRST primary construction model on the EXISTING
CodeBuddy ACP channel - no new channel. Covers:
* the reused Copilot ACP client with a fail-closed model pin (strict pin),
* CodeBuddy quota-wall text recognised by the worker dead-end classifier,
* the single resource ledger pool: cooling holds dispatch, window expiry
  re-admits the pool automatically (no second ledger / no manual step),
* the shared account quotaPoolId is declared so shared quota counts once.
"""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone

import pytest

from agent.copilot_acp_client import CopilotACPClient
from hermes_cli import kanban_db as kb

_FAKE_ACP = r'''
import json, sys
MODE = sys.argv[1]
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    if msg.get("id") is None:
        continue
    rid = msg["id"]
    if method == "initialize":
        out = {"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}}
    elif method == "session/new":
        out = {"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "sess-1"}}
    elif method == "session/set_config_option":
        current = "hy4std" if MODE == "mismatch" else "glm-5.3-flash"
        out = {"jsonrpc": "2.0", "id": rid, "result": {"configOptions": [
            {"id": "model", "currentValue": current}]}}
    elif method == "session/prompt":
        if MODE == "wall":
            out = {"jsonrpc": "2.0", "id": rid, "error": {
                "code": -32000,
                "message": "429 \u60a8\u7684\u4f7f\u7528\u91cf\u5df2\u8d85\u51fa\u9891\u7387\u9650\u5236\uff0c\u5c06\u5728 2026-12-31 13:55:49 UTC+8 \u91cd\u7f6e"}}
        else:
            sys.stdout.write(json.dumps({"jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": "sess-1", "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": "OK"}}}}) + "\n")
            sys.stdout.flush()
            out = {"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}}
    else:
        out = {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": "unknown"}}
    sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
    sys.stdout.flush()
'''


def _acp_client(tmp_path, mode, monkeypatch):
    script = tmp_path / "fake_acp.py"
    script.write_text(_FAKE_ACP, encoding="utf-8")
    monkeypatch.setenv("HERMES_ACP_STRICT_MODEL_PIN", "1")
    return CopilotACPClient(
        acp_command=sys.executable,
        acp_args=[str(script), mode],
        acp_cwd=str(tmp_path),
    )


def test_strict_pin_accepts_confirmed_model(tmp_path, monkeypatch):
    client = _acp_client(tmp_path, "ok", monkeypatch)
    text, _reasoning, model = client._run_prompt(
        "hello", timeout_seconds=15, model="glm-5.3-flash"
    )
    assert text == "OK"
    assert model == "glm-5.3-flash"


def test_strict_pin_fails_closed_when_session_reports_other_model(tmp_path, monkeypatch):
    client = _acp_client(tmp_path, "mismatch", monkeypatch)
    with pytest.raises(RuntimeError, match="strict model pin mismatch"):
        client._run_prompt("hello", timeout_seconds=15, model="glm-5.3-flash")


def test_strict_pin_surfaces_codebuddy_quota_wall_as_usage_limit(tmp_path, monkeypatch):
    import cli

    client = _acp_client(tmp_path, "wall", monkeypatch)
    with pytest.raises(RuntimeError, match="usage limit reached") as excinfo:
        client._run_prompt("hello", timeout_seconds=15, model="glm-5.3-flash")
    assert cli._kanban_provider_wall(str(excinfo.value))


def test_codebuddy_chinese_quota_wall_message_is_classified_as_provider_wall():
    import cli

    text = "429 您的使用量已超出频率限制，将在 2026-12-31 13:55:49 UTC+8 重置，您也可以切换其他模型继续使用。"
    assert cli._kanban_provider_wall(text)
    assert not cli._kanban_provider_wall("task complete: 3 files changed")


def _iso(offset_seconds: int = 0) -> str:
    stamp = datetime.fromtimestamp(time.time() + offset_seconds, tz=timezone.utc)
    return stamp.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "kanban").mkdir(parents=True)
    (home / "workspaces").mkdir()
    for key in (
        "HERMES_KANBAN_DB",
        "HERMES_KANBAN_BOARD",
        "HERMES_KANBAN_TASK",
        "HERMES_KANBAN_CLAIM_LOCK",
        "HERMES_KANBAN_RUN_ID",
        "AROVA_B05_MANAGED_PROFILES",
        "AROVA_B05_LEDGER_MANAGED_PROFILES",
        "AROVA_B05_LEDGER_FRESHNESS_SECONDS",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_DB", str(home / "kanban" / "kanban.db"))
    monkeypatch.setenv("HERMES_KANBAN_WORKSPACES_ROOT", str(home / "workspaces"))
    monkeypatch.setattr("hermes_cli.profiles.profile_exists", lambda name: True)
    conn = kb.connect()
    yield conn, home, monkeypatch
    conn.close()


def _glm53_pool(cooldown_until):
    return {
        "id": "tencent:account-glm53-flash",
        "provider": "codebuddy-acp",
        "profile": "tencent-glm53-flash",
        "resource_ids": ["tencent:codebuddy:glm-5.3-flash"],
        "skus": ["glm-5.3-flash"],
        "quotaPoolId": "tencent:workbuddy-codebuddy-account-shared",
        "base_url": "acp://copilot",
        "runtime_provider": "copilot-acp",
        "status": "green",
        "concurrency": 1,
        "cooldown_until": cooldown_until,
        "entitlement": "FREE_ONLY",
        "billing_lane": "FREE_ONLY",
        "paid_fallback": False,
        "profiles": ["tencent-glm53-flash"],
        "lifecycle": "ACTIVE",
        "resource_tier": "L1_FREE",
    }


def _write_ledger(home, pools):
    path = home / "kanban" / "resource-state.json"
    ledger = {
        "schema": "AROVA-B05-RESOURCE-LEDGER-V1",
        "updated_at": _iso(),
        "pools": pools,
    }
    path.write_text(json.dumps(ledger, ensure_ascii=False), encoding="utf-8")
    return path


def test_glm53_pool_is_managed_and_cools_down_then_rejoins_automatically(isolated):
    conn, home, monkeypatch = isolated
    assert "tencent-glm53-flash" in kb.B05_LEDGER_MANAGED_PROFILES
    path = _write_ledger(home, [_glm53_pool(time.time() + 3600)])
    ledger = json.loads(path.read_text(encoding="utf-8"))
    assert kb._b05_ledger_validation_error(ledger, now=time.time()) is None
    assert kb._b05_ledger_identity_conflicts(ledger) == []
    pool = ledger["pools"][0]
    assert kb._b05_pool_paid_path_violation(pool) is None
    assert kb._b05_native_resource_id("tencent-glm53-flash")[0] == (
        "native:tencent:account-glm53-flash:glm-5.3-flash"
    )

    tid = kb.create_task(conn, title="unassigned-ready", created_by="test")
    conn.execute(
        "UPDATE tasks SET status='ready', claim_lock=NULL, claim_expires=NULL WHERE id=?",
        (tid,),
    )
    conn.commit()

    calls = []
    result = kb.dispatch_once(
        conn,
        spawn_fn=lambda task, workspace, **kw: calls.append((task.id, task.assignee)),
        max_spawn=2,
        default_assignee=["tencent-glm53-flash"],
    )
    assert calls == []
    assert tid in result.skipped_unassigned
    assert conn.execute(
        "SELECT assignee FROM tasks WHERE id=?", (tid,)
    ).fetchone()["assignee"] is None

    # The cooldown window clears (the real reset instant passed): the same
    # ledger record re-admits the profile with no manual step.
    _write_ledger(home, [_glm53_pool(time.time() - 1)])
    calls = []
    kb.dispatch_once(
        conn,
        spawn_fn=lambda task, workspace, **kw: calls.append((task.id, task.assignee)),
        max_spawn=2,
        default_assignee=["tencent-glm53-flash"],
    )
    assert calls == [(tid, "tencent-glm53-flash")]
    assert conn.execute(
        "SELECT assignee FROM tasks WHERE id=?", (tid,)
    ).fetchone()["assignee"] == "tencent-glm53-flash"


def test_glm53_pool_shares_account_quota_pool_with_hy41(isolated):
    conn, home, monkeypatch = isolated
    path = _write_ledger(home, [_glm53_pool(None)])
    ledger = json.loads(path.read_text(encoding="utf-8"))
    pool = ledger["pools"][0]
    assert pool["quotaPoolId"] == "tencent:workbuddy-codebuddy-account-shared"
    assert kb._b05_ledger_validation_error(ledger, now=time.time()) is None
