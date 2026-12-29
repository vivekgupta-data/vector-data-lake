"""Azure OpenAI LLMEmbedAdapter skeleton (Phase 2a primary cloud target)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

from vdl_core.models import LLMResponse, Message


class AzureOpenAIAdapter:
    """Placeholder implementing LLMEmbedAdapter for Azure OpenAI deployments."""

    def __init__(self, endpoint: str, api_key_secret_ref: str) -> None:
        self.endpoint = endpoint
        self.api_key_secret_ref = api_key_secret_ref

    def embed_batch(self, texts: list[str], model: str) -> list[list[float]]:
        raise NotImplementedError("AzureOpenAIAdapter.embed_batch planned for Phase 2a.")

    def generate(
        self, messages: list[Message], model: str, params: dict[str, Any] | None = None
    ) -> LLMResponse:
        raise NotImplementedError("AzureOpenAIAdapter.generate planned for Phase 2a.")

    async def stream(
        self, messages: list[Message], model: str, params: dict[str, Any] | None = None
    ) -> AsyncIterator[str]:
        raise NotImplementedError("AzureOpenAIAdapter.stream planned for Phase 2a.")
        yield ""  # pragma: no cover
