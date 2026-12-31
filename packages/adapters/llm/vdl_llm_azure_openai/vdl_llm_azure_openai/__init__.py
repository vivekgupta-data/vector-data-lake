"""Azure OpenAI LLMEmbedAdapter (Phase 2a REST implementation)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx

from vdl_core.contracts import SecretsAdapter
from vdl_core.http import http_client_ctx
from vdl_core.models import LLMResponse, Message


class AzureOpenAIAdapter:
    """Calls Azure OpenAI REST API for embeddings, chat completions, and SSE streaming."""

    def __init__(
        self,
        endpoint: str,
        api_key_secret_ref: str = "",
        *,
        api_key: str | None = None,
        secrets: SecretsAdapter | None = None,
        api_version: str = "2024-06-01",
        http_client: httpx.Client | None = None,
    ) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.api_key_secret_ref = api_key_secret_ref
        self._api_key = api_key
        self._secrets = secrets
        self.api_version = api_version
        self._client = http_client

    def _resolve_key(self) -> str:
        if self._api_key:
            return self._api_key
        if self._secrets and self.api_key_secret_ref:
            return self._secrets.get_secret(self.api_key_secret_ref)
        raise RuntimeError("Azure OpenAI API key not configured.")

    def _headers(self) -> dict[str, str]:
        return {"api-key": self._resolve_key(), "Content-Type": "application/json"}

    def embed_batch(self, texts: list[str], model: str) -> list[list[float]]:
        if not texts:
            return []
        url = f"{self.endpoint}/openai/deployments/{model}/embeddings"
        with http_client_ctx(self._client, timeout=30.0) as client:
            resp = client.post(
                url,
                params={"api-version": self.api_version},
                headers=self._headers(),
                json={"input": texts},
            )
            resp.raise_for_status()
            data = resp.json()["data"]
            ordered = sorted(data, key=lambda item: item["index"])
            return [list(item["embedding"]) for item in ordered]

    def generate(
        self, messages: list[Message], model: str, params: dict[str, Any] | None = None
    ) -> LLMResponse:
        url = f"{self.endpoint}/openai/deployments/{model}/chat/completions"
        payload: dict[str, Any] = {
            "messages": [{"role": m.role, "content": m.content} for m in messages],
            **(params or {}),
        }
        with http_client_ctx(self._client, timeout=30.0) as client:
            resp = client.post(
                url,
                params={"api-version": self.api_version},
                headers=self._headers(),
                json=payload,
            )
            resp.raise_for_status()
            body = resp.json()
        choice = body["choices"][0]["message"]["content"]
        usage = body.get("usage", {})
        return LLMResponse(
            content=choice,
            model=model,
            prompt_tokens=int(usage.get("prompt_tokens", 0)),
            completion_tokens=int(usage.get("completion_tokens", 0)),
            metadata={"id": body.get("id", "")},
        )

    async def stream(
        self, messages: list[Message], model: str, params: dict[str, Any] | None = None
    ) -> AsyncIterator[str]:
        url = f"{self.endpoint}/openai/deployments/{model}/chat/completions"
        payload: dict[str, Any] = {
            "messages": [{"role": m.role, "content": m.content} for m in messages],
            "stream": True,
            **(params or {}),
        }
        async with httpx.AsyncClient(timeout=60.0) as client:
            async with client.stream(
                "POST",
                url,
                params={"api-version": self.api_version},
                headers=self._headers(),
                json=payload,
            ) as resp:
                resp.raise_for_status()
                async for line in resp.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    raw = line[6:].strip()
                    if raw == "[DONE]":
                        break
                    chunk = json.loads(raw)
                    choices = chunk.get("choices", [])
                    if choices:
                        delta = choices[0].get("delta", {}).get("content")
                        if delta:
                            yield delta

    def health_check(self) -> dict[str, Any]:
        if not self.endpoint:
            return {"provider": "azure_openai", "mode": "unconfigured", "ok": False, "message": "Missing endpoint."}
        has_key = bool(self._api_key or (self._secrets and self.api_key_secret_ref))
        if not has_key:
            return {
                "provider": "azure_openai",
                "mode": "config_validated",
                "ok": True,
                "endpoint": self.endpoint,
                "message": "Azure OpenAI endpoint validated (no live key supplied).",
            }
        with http_client_ctx(self._client, timeout=30.0) as client:
            resp = client.get(
                f"{self.endpoint}/openai/models",
                params={"api-version": self.api_version},
                headers=self._headers(),
            )
            return {
                "provider": "azure_openai",
                "mode": "live_probe",
                "ok": resp.status_code < 400,
                "status_code": resp.status_code,
                "endpoint": self.endpoint,
            }
