"""Core Pydantic v2 domain models for Unified Vector Data Lake."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Modality(str, Enum):
    STRUCTURED = "structured"
    SEMI_STRUCTURED = "semi_structured"
    TEXT = "text"
    IMAGE = "image"
    VIDEO = "video"


class CloudProvider(str, Enum):
    LOCAL = "local"
    AZURE = "azure"
    AWS = "aws"
    GCP = "gcp"


class TenancyTier(str, Enum):
    POOLED = "pooled"
    SILOED_BYOC = "siloed_byoc"


class JobState(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class TenantConfig(BaseModel):
    """Per-tenant configuration binding cloud providers, storage, Vector DB, and LLM.

    Supports both pooled multi-tenant SaaS and siloed BYOC customer-VPC deployments,
    as well as hybrid combinations across clouds.
    """

    tenant_id: str = Field(..., pattern=r"^[a-z0-9][a-z0-9_-]{1,62}$")
    display_name: str
    tenancy_tier: TenancyTier = TenancyTier.POOLED

    # Provider selections (defaults keep local prototype lightweight)
    storage_provider: str = "local"       # "local" | "adls" | "s3" | "gcs"
    compute_provider: str = "local"       # "local" | "databricks" | "glue" | "dataproc"
    vectordb_provider: str = "qdrant"     # "inmemory" | "qdrant" | "opensearch" | ...
    llm_provider: str = "mock"            # "mock" | "azure_openai" | "bedrock" | "vertex"
    secrets_provider: str = "local"       # "local" | "azure_kv" | "aws_sm" | "gcp_sm"

    # Non-secret location / namespace metadata (credentials use secret_ref only!)
    storage_root: str = ""                # e.g. bucket/container or local path override
    vector_namespace: str = ""            # defaults to t_<tenant_id> when empty
    embedding_model: str = "mock-embed-v1"
    embedding_dim: int = 16
    chat_model: str = "mock-chat-v1"
    kms_key_ref: str | None = None        # required in production for BYOC tier
    provider_options: dict[str, Any] = Field(default_factory=dict)

    def resolved_namespace(self) -> str:
        return self.vector_namespace or f"t_{self.tenant_id}"


class ValidationReport(BaseModel):
    valid: bool
    modality: Modality
    errors: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)


class SparkJobSpec(BaseModel):
    tenant_id: str
    pipeline_id: str
    job_name: str
    entrypoint: str
    modality: Modality | None = None
    arguments: dict[str, str] = Field(default_factory=dict)
    compute_options: dict[str, Any] = Field(default_factory=dict)


class JobStatus(BaseModel):
    run_id: str
    state: JobState
    message: str = ""
    started_at: datetime = Field(default_factory=_utc_now)
    finished_at: datetime | None = None


class Message(BaseModel):
    role: str = Field(..., pattern=r"^(system|user|assistant|tool)$")
    content: str


class LLMResponse(BaseModel):
    content: str
    model: str
    prompt_tokens: int = 0
    completion_tokens: int = 0
    metadata: dict[str, Any] = Field(default_factory=dict)


class VectorRecord(BaseModel):
    """Canonical record written to any VectorDBAdapter."""

    chunk_id: str
    tenant_id: str
    doc_id: str
    vector: list[float]
    text: str
    chunk_hash: str
    embed_model: str
    acl_tags: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)


class ScoredChunk(BaseModel):
    chunk_id: str
    doc_id: str
    score: float
    text: str
    metadata: dict[str, Any] = Field(default_factory=dict)


# --- Medallion Table Row Models (Bronze -> Silver -> Gold -> Sync State) ---


class BronzeAssetRecord(BaseModel):
    tenant_id: str
    asset_id: str
    source_id: str
    modality: Modality
    raw_uri: str
    mime_type: str
    file_size: int = 0
    checksum: str
    ingested_at: datetime = Field(default_factory=_utc_now)


class SilverDocumentRecord(BaseModel):
    tenant_id: str
    doc_id: str
    modality: Modality
    text_body: str
    language: str = "en"
    content_hash: str
    acl_tags: list[str] = Field(default_factory=list)
    metadata_json: str = "{}"
    processor_ver: str = "0.1.0"
    doc_version: int = 1
    is_deleted: bool = False
    updated_at: datetime = Field(default_factory=_utc_now)


class GoldChunkRecord(BaseModel):
    tenant_id: str
    chunk_id: str
    doc_id: str
    modality: Modality
    chunk_index: int
    chunk_text: str
    chunk_hash: str
    cite_ref: str = ""
    acl_tags: list[str] = Field(default_factory=list)
    embed_model: str = ""
    embed_dim: int = 0
    metadata_json: str = "{}"
    updated_at: datetime = Field(default_factory=_utc_now)


class VectorSyncStateRecord(BaseModel):
    tenant_id: str
    vector_namespace: str
    last_delta_version: int = -1
    synced_count: int = 0
    deleted_count: int = 0
    patched_count: int = 0
    embed_model: str = ""
    synced_at: datetime = Field(default_factory=_utc_now)
    status: str = "ok"
