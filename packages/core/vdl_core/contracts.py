"""Cloud-agnostic Ports-and-Adapters interface protocols."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Protocol, runtime_checkable

from vdl_core.models import (
    JobStatus,
    LLMResponse,
    Message,
    ScoredChunk,
    SparkJobSpec,
    VectorRecord,
)


@runtime_checkable
class StorageAdapter(Protocol):
    """Abstracts S3, ADLS Gen2, GCS, and local filesystem / MinIO storage."""

    def to_uri(self, tenant_id: str, path: str) -> str: ...

    def put_bytes(self, tenant_id: str, path: str, data: bytes) -> str: ...

    def get_bytes(self, tenant_id: str, path: str) -> bytes: ...

    def list_paths(self, tenant_id: str, prefix: str = "") -> list[str]: ...

    def delete(self, tenant_id: str, path: str) -> None: ...

    def spark_delta_options(self) -> dict[str, str]: ...

    def signed_preview_url(self, uri: str, ttl_seconds: int = 300) -> str: ...


@runtime_checkable
class ComputeAdapter(Protocol):
    """Abstracts Azure Databricks, AWS Glue, GCP Dataproc, and local runners."""

    def submit_job(self, job_spec: SparkJobSpec) -> str: ...

    def get_status(self, run_id: str) -> JobStatus: ...

    def cancel_job(self, run_id: str) -> None: ...


@runtime_checkable
class VectorDBAdapter(Protocol):
    """Abstracts Qdrant (baseline), Milvus, Pinecone, OpenSearch, AI Search, Vertex."""

    def ensure_collection(self, namespace: str, dim: int, metric: str = "cosine") -> None: ...

    def upsert(self, namespace: str, records: list[VectorRecord]) -> None: ...

    def patch_metadata(
        self, namespace: str, chunk_ids: list[str], metadata: dict[str, Any]
    ) -> None: ...

    def delete(self, namespace: str, chunk_ids: list[str]) -> None: ...

    def hybrid_search(
        self,
        namespace: str,
        query_vec: list[float],
        query_text: str,
        tenant_id: str,
        filters: dict[str, Any] | None = None,
        top_k: int = 5,
    ) -> list[ScoredChunk]: ...


@runtime_checkable
class LLMEmbedAdapter(Protocol):
    """Abstracts Azure OpenAI, AWS Bedrock, GCP Vertex AI, OpenAI, and mock engines."""

    def embed_batch(self, texts: list[str], model: str) -> list[list[float]]: ...

    def generate(
        self, messages: list[Message], model: str, params: dict[str, Any] | None = None
    ) -> LLMResponse: ...

    def stream(
        self, messages: list[Message], model: str, params: dict[str, Any] | None = None
    ) -> AsyncIterator[str]: ...


@runtime_checkable
class SecretsAdapter(Protocol):
    """Abstracts Azure Key Vault, AWS Secrets Manager, GCP Secret Manager, and local env."""

    def get_secret(self, secret_ref: str) -> str: ...

    def put_secret(self, secret_ref: str, value: str) -> None: ...
