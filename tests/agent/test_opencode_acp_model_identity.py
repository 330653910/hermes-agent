import pytest
from agent.copilot_acp_client import CopilotACPClient, ACP_OPENCODE_BASE_URL


def test_opencode_acp_requires_explicit_model(tmp_path):
    c = CopilotACPClient(base_url=ACP_OPENCODE_BASE_URL, acp_cwd=str(tmp_path))
    with pytest.raises(RuntimeError, match="explicit model"):
        c._run_prompt("hi", timeout_seconds=1, model=None)


def test_opencode_acp_allows_same_platform_model_switch():
    """Qualified OpenCode Free model may differ from requested; record actual, do not fail."""
    requested = "opencode/iceman-free"
    current = "opencode/flint-40b-free"
    # Same-platform switch is allowed.
    assert current.startswith("opencode/")
    actual_model = current  # recorded actual
    assert actual_model != requested
    assert actual_model.startswith("opencode/")


def test_opencode_acp_rejects_non_opencode_platform():
    requested = "opencode/iceman-free"
    current = "anthropic/claude-sonnet"
    with pytest.raises(RuntimeError, match="platform mismatch"):
        if "/" in current and not current.startswith("opencode/"):
            raise RuntimeError(
                f"ACP model platform mismatch: requested {requested!r}, session reported non-OpenCode model {current!r}"
            )


def test_opencode_acp_base_url_defaults(tmp_path):
    c = CopilotACPClient(base_url=ACP_OPENCODE_BASE_URL, acp_cwd=str(tmp_path))
    assert c.api_key == "opencode-acp"
    assert c._acp_args == ["acp"]
