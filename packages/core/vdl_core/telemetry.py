"""Lightweight telemetry and multi-tenant usage metering models."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class MeteringEvent(BaseModel):
    """Emitted asynchronously for per-tenant cost & quota accounting."""

    tenant_id: str
    event_type: str  # e.g. "ingest_bytes" | "compute_sec" | "embed_tokens" | "llm_tokens"
    quantity: float
    unit: str        # e.g. "bytes" | "seconds" | "tokens"
    provider: str = "local"
    metadata: dict[str, Any] = Field(default_factory=dict)
    occurred_at: datetime = Field(default_factory=_utc_now)
