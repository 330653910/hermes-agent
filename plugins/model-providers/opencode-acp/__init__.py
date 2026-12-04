"""OpenCode ACP provider profile.

Uses the local OpenCode CLI (`opencode acp`) as an ACP subprocess so Hermes
can reuse the existing OpenCode desktop login/service without new credentials.
Adapts the whole OpenCode platform: any OpenCode model can be selected by
configuration (e.g. opencode/iceman-free, opencode/big-pickle).
"""

from providers import register_provider
from providers.base import ProviderProfile


class OpenCodeACPProfile(ProviderProfile):
    """OpenCode ACP — external process, no REST models endpoint."""

    def fetch_models(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        timeout: float = 8.0,
    ) -> list[str] | None:
        """Model listing is handled by the ACP subprocess."""
        return None


opencode_acp = OpenCodeACPProfile(
    name="opencode-acp",
    aliases=("opencode-acp-agent", "opencode-local-acp"),
    api_mode="chat_completions",
    env_vars=(),  # Reuses existing local OpenCode CLI/login
    base_url="acp://opencode",
    auth_type="external_process",
)

register_provider(opencode_acp)
