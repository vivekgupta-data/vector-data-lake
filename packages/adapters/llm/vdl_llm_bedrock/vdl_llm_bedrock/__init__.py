"""AWS Bedrock LLMEmbedAdapter skeleton (Phase 2b multi-cloud parity)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

from vdl_core.models import LLMResponse, Message


class BedrockLLMAdapter:
    def __init__(self, region: str = "us-east-1") -> None:
        self.region = region

    def embed_batch(self, texts: list[str], model: str) -> list[list[float]]:
        raise NotImplementedError("BedrockLLMAdapter.embed_batch planned for Phase 2b.")

    def generate(
        self, messages: list[Message], model: str, params: dict[str, Any] | None = None
    ) -> LLMResponse:
        raise NotImplementedError("BedrockLLMAdapter.generate planned for Phase 2b.")

    async def stream(
        self, messages: list[Message], model: str, params: dict[str, Any] | None = None
    ) -> AsyncIterator[str]:
        raise NotImplementedError("BedrockLLMAdapter.stream planned for Phase 2b.")
        yield ""  # pragma: no cover

    def health_check(self) -> dict[str, Any]:
        return {
            "provider": "bedrock",
            "mode": "config_validated",
            "ok": bool(self.region),
            "region": self.region,
            "message": "AWS Bedrock skeleton validated (Phase 2b target after Azure).",
        }
