"""Deterministic mock LLMEmbedAdapter for lightweight local testing & CI."""

from __future__ import annotations

import hashlib
import math
from collections.abc import AsyncIterator
from typing import Any

from vdl_core.models import LLMResponse, Message


class MockLLMEmbedAdapter:
    """Produces repeatable unit-norm embeddings & echo responses with zero API cost."""

    def __init__(self, dim: int = 16) -> None:
        self.dim = dim

    def _embed_one(self, text: str) -> list[float]:
        digest = hashlib.sha256(text.strip().lower().encode("utf-8")).digest()
        raw = [((digest[i % len(digest)] / 127.5) - 1.0) for i in range(self.dim)]
        norm = math.sqrt(sum(v * v for v in raw)) or 1.0
        return [round(v / norm, 6) for v in raw]

    def embed_batch(self, texts: list[str], model: str = "mock-embed-v1") -> list[list[float]]:
        return [self._embed_one(t) for t in texts]

    def generate(
        self, messages: list[Message], model: str = "mock-chat-v1", params: dict[str, Any] | None = None
    ) -> LLMResponse:
        last_user = next((m.content for m in reversed(messages) if m.role == "user"), "")
        reply = f"[mock:{model}] Received prompt: {last_user[:160]}"
        prompt_tokens = sum(len(m.content.split()) for m in messages)
        return LLMResponse(
            content=reply,
            model=model,
            prompt_tokens=prompt_tokens,
            completion_tokens=len(reply.split()),
        )

    async def stream(
        self, messages: list[Message], model: str = "mock-chat-v1", params: dict[str, Any] | None = None
    ) -> AsyncIterator[str]:
        resp = self.generate(messages, model=model, params=params)
        for token in resp.content.split(" "):
            yield token + " "
