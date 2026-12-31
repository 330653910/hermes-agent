"""Regression tests for the ``codebuddy-acp`` <-> ``copilot-acp`` alias.

The unified resource ledger names the WorkBuddy/CodeBuddy ACP socket
``codebuddy-acp`` with endpoint ``acp://copilot``, while existing profile
configs may name the same protocol socket as ``copilot-acp``. The alias is
accepted only in that exact protocol-equivalent case; every other mismatch
stays fail-closed with ``PROVIDER_MISMATCH`` / ``ENDPOINT_MISMATCH``.
"""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb


def _make_profile_home(tmp_path: Path, provider: str, base_url: str) -> Path:
    prof_dir = tmp_path / "profiles" / "test-prof"
    prof_dir.mkdir(parents=True, exist_ok=True)
    (prof_dir / "config.yaml").write_text(
        textwrap.dedent(
            f"""\
            model:
              provider: {provider}
              base_url: {base_url}
              default: hy4.1-flash
            """
        ),
        encoding="utf-8",
    )
    return tmp_path


@pytest.fixture
def wired_profile(monkeypatch, tmp_path):
    def _wire(provider: str, base_url: str) -> Path:
        home = _make_profile_home(tmp_path, provider, base_url)
        monkeypatch.setattr(
            "hermes_cli.profiles.get_profile_dir",
            lambda name: home / "profiles" / name,
        )
        monkeypatch.setattr(
            "hermes_cli.config.load_config",
            lambda: {
                "model": {
                    "provider": "codebuddy-acp",
                    "base_url": "acp://copilot",
                    "default": "hy4.1-flash",
                }
            },
        )
        return home

    return _wire


def test_alias_accepted_for_protocol_equivalent_socket(wired_profile):
    home = wired_profile("copilot-acp", "acp://copilot")
    route = {"provider": "codebuddy-acp", "baseUrl": "acp://copilot"}
    chosen, error, preferred = kb._validate_managed_profile_route(
        "test-prof", home, route,
    )
    assert error is None
    assert chosen == "copilot-acp"
    assert preferred == "hy4.1-flash"


def test_strict_provider_equality_still_accepted(wired_profile):
    home = wired_profile("copilot-acp", "acp://copilot")
    route = {"provider": "copilot-acp", "baseUrl": "acp://copilot"}
    chosen, error, _ = kb._validate_managed_profile_route(
        "test-prof", home, route,
    )
    assert error is None
    assert chosen == "copilot-acp"


def test_endpoint_mismatch_fails_closed(wired_profile):
    home = wired_profile("copilot-acp", "acp://copilot")
    route = {"provider": "codebuddy-acp", "baseUrl": "acp://other"}
    _chosen, error, _ = kb._validate_managed_profile_route(
        "test-prof", home, route,
    )
    assert error is not None
    assert error.startswith("PROVIDER_MISMATCH")


def test_unrelated_provider_fails_closed(wired_profile):
    home = wired_profile("copilot-acp", "acp://copilot")
    route = {"provider": "unrelated-acp", "baseUrl": "acp://copilot"}
    _chosen, error, _ = kb._validate_managed_profile_route(
        "test-prof", home, route,
    )
    assert error is not None
    assert error.startswith("PROVIDER_MISMATCH")


def test_missing_hermes_home_fails_closed():
    route = {"provider": "codebuddy-acp", "baseUrl": "acp://copilot"}
    chosen, error, _ = kb._validate_managed_profile_route(
        "test-prof", None, route,
    )
    assert chosen is None
    assert error == "PROFILE_HOME_UNAVAILABLE"
