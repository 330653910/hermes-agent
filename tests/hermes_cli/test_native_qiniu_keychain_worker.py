"""Native Gateway worker: Keychain-only FREE_ONLY construction credentials.

These tests pin the spawn-time contract added for the Qiniu Conatus Free and
iFlytek Spark X2.6-4B construction channels: the credential comes from the
existing macOS Keychain item through the CredentialProvider identity, never
from the inherited environment or a profile ``.env``; it stays out of ``argv``
and logs; and a missing/denied credential aborts the spawn instead of running
unauthenticated.
"""

from __future__ import annotations

import logging
import subprocess

import pytest


def _make_task(kb, *, assignee: str):
    return kb.Task(
        id="t_spawn_qiniu",
        title="spawn qiniu",
        body=None,
        assignee=assignee,
        status="running",
        priority=0,
        created_by="test",
        created_at=1,
        started_at=None,
        completed_at=None,
        workspace_kind="dir",
        workspace_path=None,
        claim_lock="lock",
        claim_expires=None,
        tenant=None,
        current_run_id=9,
    )


def _write_profile(root, name: str, config_text: str):
    profile = root / "profiles" / name
    profile.mkdir(parents=True)
    profile.joinpath("config.yaml").write_text(config_text, encoding="utf-8")
    return profile


def _patch_spawn(monkeypatch, kb):
    monkeypatch.setattr(kb, "_resolve_hermes_argv", lambda: ["hermes"])
    captured = {}

    class FakeProc:
        pid = 4242

    def fake_popen(cmd, *args, **kwargs):
        captured["cmd"] = list(cmd)
        captured["env"] = dict(kwargs.get("env") or {})
        return FakeProc()

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    return captured


QINIU_PROFILE_CONFIG = """
custom_providers:
  - name: qiniu
    base_url: https://api.qnaigc.com/v1
    key_env: QINIU_API_KEY
fallback_providers: []
""".lstrip()


def test_default_spawn_injects_qiniu_credential_from_keychain(monkeypatch, tmp_path, caplog):
    root = tmp_path / ".hermes"
    _write_profile(root, "qiniu-conatus", QINIU_PROFILE_CONFIG)
    monkeypatch.setenv("HERMES_HOME", str(root))
    monkeypatch.setenv("QINIU_API_KEY", "stale-environment-value")
    caplog.set_level(logging.DEBUG)

    from hermes_cli import kanban_db as kb

    captured = _patch_spawn(monkeypatch, kb)
    seen = {}

    def fake_run(argv, **kwargs):
        seen["argv"] = list(argv)
        seen["kwargs"] = dict(kwargs)
        return subprocess.CompletedProcess(argv, 0, stdout="keychain-secret\n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    pid = kb._default_spawn(_make_task(kb, assignee="qiniu-conatus"), str(workspace))

    assert pid == 4242
    assert captured["env"]["QINIU_API_KEY"] == "keychain-secret"
    # Environment fallback is disabled: the inherited value is gone.
    assert "stale-environment-value" not in captured["env"].values()
    # The secret is never in argv, and neither is any secret-bearing argument.
    assert "keychain-secret" not in captured["cmd"]
    assert all("keychain-secret" not in str(part) for part in captured["cmd"])
    # Only the fixed Keychain lookup argv is used, with the read flag last.
    assert seen["argv"] == [
        "security",
        "find-generic-password",
        "-s",
        "com.hermes.design-workbench",
        "-a",
        "QINIU_API_KEY",
        "-w",
    ]
    assert seen["kwargs"].get("capture_output") is True
    # The value must never reach a log line.
    assert "keychain-secret" not in caplog.text


def test_default_spawn_fails_closed_when_keychain_item_is_missing(monkeypatch, tmp_path):
    root = tmp_path / ".hermes"
    _write_profile(root, "qiniu-conatus", QINIU_PROFILE_CONFIG)
    monkeypatch.setenv("HERMES_HOME", str(root))
    # Even an inherited value must not rescue a missing Keychain item.
    monkeypatch.setenv("QINIU_API_KEY", "stale-environment-value")

    from hermes_cli import kanban_db as kb

    _patch_spawn(monkeypatch, kb)
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(argv, 44, stdout="", stderr=""),
    )

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with pytest.raises(RuntimeError, match="B05_CREDENTIAL_NOT_FOUND"):
        kb._default_spawn(_make_task(kb, assignee="qiniu-conatus"), str(workspace))


def test_default_spawn_fails_closed_when_keychain_access_is_denied(monkeypatch, tmp_path):
    root = tmp_path / ".hermes"
    _write_profile(root, "qiniu-conatus", QINIU_PROFILE_CONFIG)
    monkeypatch.setenv("HERMES_HOME", str(root))

    from hermes_cli import kanban_db as kb

    _patch_spawn(monkeypatch, kb)
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(argv, 36, stdout="", stderr=""),
    )

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with pytest.raises(RuntimeError, match="B05_CREDENTIAL_ACCESS_DENIED"):
        kb._default_spawn(_make_task(kb, assignee="qiniu-conatus"), str(workspace))


def test_non_qiniu_profile_never_queries_keychain(monkeypatch, tmp_path):
    root = tmp_path / ".hermes"
    _write_profile(
        root,
        "siliconflow-xing",
        "custom_providers:\n  - name: siliconflow\n    key_env: SILICONFLOW_API_KEY\n",
    )
    monkeypatch.setenv("HERMES_HOME", str(root))

    from hermes_cli import kanban_db as kb

    captured = _patch_spawn(monkeypatch, kb)

    def forbidden_run(*args, **kwargs):  # pragma: no cover - must not happen
        raise AssertionError("non-Qiniu profiles must not read the Keychain")

    monkeypatch.setattr(subprocess, "run", forbidden_run)

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    assert kb._default_spawn(_make_task(kb, assignee="siliconflow-xing"), str(workspace)) == 4242
    assert "QINIU_API_KEY" not in captured["env"]


XFYUN_PROFILE_CONFIG = """
custom_providers:
  - name: xfyun
    base_url: https://maas-api.cn-huabei-1.xf-yun.com/v2
    key_env: XFYUN_API_KEY
fallback_providers: []
""".lstrip()


def test_default_spawn_injects_xfyun_credential_from_keychain(
    monkeypatch, tmp_path, caplog
):
    root = tmp_path / ".hermes"
    _write_profile(root, "xfyun-spark-x26-4b", XFYUN_PROFILE_CONFIG)
    monkeypatch.setenv("HERMES_HOME", str(root))
    monkeypatch.setenv("XFYUN_API_KEY", "stale-environment-value")
    caplog.set_level(logging.DEBUG)

    from hermes_cli import kanban_db as kb

    captured = _patch_spawn(monkeypatch, kb)
    seen = {}

    def fake_run(argv, **kwargs):
        seen["argv"] = list(argv)
        return subprocess.CompletedProcess(argv, 0, stdout="keychain-secret\n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    pid = kb._default_spawn(
        _make_task(kb, assignee="xfyun-spark-x26-4b"), str(workspace)
    )

    assert pid == 4242
    assert captured["env"]["XFYUN_API_KEY"] == "keychain-secret"
    assert "stale-environment-value" not in captured["env"].values()
    assert all("keychain-secret" not in str(part) for part in captured["cmd"])
    assert seen["argv"] == [
        "security", "find-generic-password",
        "-s", "com.hermes.design-workbench",
        "-a", "XFYUN_API_KEY",
        "-w",
    ]
    assert "keychain-secret" not in caplog.text


def test_default_spawn_fails_closed_when_xfyun_keychain_item_is_missing(
    monkeypatch, tmp_path
):
    root = tmp_path / ".hermes"
    _write_profile(root, "xfyun-spark-x26-4b", XFYUN_PROFILE_CONFIG)
    monkeypatch.setenv("HERMES_HOME", str(root))
    monkeypatch.setenv("XFYUN_API_KEY", "stale-environment-value")

    from hermes_cli import kanban_db as kb

    _patch_spawn(monkeypatch, kb)
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(argv, 44, stdout="", stderr=""),
    )

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with pytest.raises(RuntimeError, match="B05_CREDENTIAL_NOT_FOUND"):
        kb._default_spawn(
            _make_task(kb, assignee="xfyun-spark-x26-4b"), str(workspace)
        )
