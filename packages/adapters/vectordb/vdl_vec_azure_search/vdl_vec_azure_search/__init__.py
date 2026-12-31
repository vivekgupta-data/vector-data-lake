"""Azure AI Search VectorDBAdapter (Phase 2a REST hybrid search + ACL filter)."""

from __future__ import annotations

import json
from typing import Any

import httpx

from vdl_core.contracts import SecretsAdapter
from vdl_core.http import http_client_ctx
from vdl_core.models import ScoredChunk, VectorRecord


class AzureAISearchAdapter:
    """Implements VectorDBAdapter against Azure AI Search REST API (2024-07-01)."""

    def __init__(
        self,
        endpoint: str,
        api_key_secret_ref: str = "",
        *,
        api_key: str | None = None,
        secrets: SecretsAdapter | None = None,
        api_version: str = "2024-07-01",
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
        raise RuntimeError("Azure AI Search admin/query api_key not configured.")

    def _headers(self) -> dict[str, str]:
        return {"api-key": self._resolve_key(), "Content-Type": "application/json"}

    def ensure_collection(self, namespace: str, dim: int, metric: str = "cosine") -> None:
        index_def = {
            "name": namespace,
            "fields": [
                {"name": "chunk_id", "type": "Edm.String", "key": True, "filterable": True},
                {"name": "tenant_id", "type": "Edm.String", "filterable": True},
                {"name": "doc_id", "type": "Edm.String", "filterable": True},
                {"name": "text", "type": "Edm.String", "searchable": True},
                {"name": "chunk_hash", "type": "Edm.String", "filterable": True},
                {"name": "embed_model", "type": "Edm.String", "filterable": True},
                {"name": "acl_tags", "type": "Collection(Edm.String)", "filterable": True},
                {"name": "metadata_json", "type": "Edm.String", "searchable": False},
                {
                    "name": "vector",
                    "type": "Collection(Edm.Single)",
                    "searchable": True,
                    "dimensions": dim,
                    "vectorSearchProfile": "vdl-hnsw",
                },
            ],
            "vectorSearch": {
                "algorithms": [{"name": "hnsw-alg", "kind": "hnsw", "hnswParameters": {"metric": metric}}],
                "profiles": [{"name": "vdl-hnsw", "algorithm": "hnsw-alg"}],
            },
        }
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.put(
                f"{self.endpoint}/indexes/{namespace}",
                params={"api-version": self.api_version},
                headers=self._headers(),
                json=index_def,
            )
            resp.raise_for_status()

    def upsert(self, namespace: str, records: list[VectorRecord]) -> None:
        if not records:
            return
        actions = [
            {
                "@search.action": "mergeOrUpload",
                "chunk_id": r.chunk_id,
                "tenant_id": r.tenant_id,
                "doc_id": r.doc_id,
                "text": r.text,
                "chunk_hash": r.chunk_hash,
                "embed_model": r.embed_model,
                "acl_tags": r.acl_tags,
                "metadata_json": json.dumps(r.metadata),
                "vector": r.vector,
            }
            for r in records
        ]
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.post(
                f"{self.endpoint}/indexes/{namespace}/docs/index",
                params={"api-version": self.api_version},
                headers=self._headers(),
                json={"value": actions},
            )
            resp.raise_for_status()

    def patch_metadata(self, namespace: str, chunk_ids: list[str], metadata: dict[str, Any]) -> None:
        if not chunk_ids:
            return
        actions = []
        for cid in chunk_ids:
            doc: dict[str, Any] = {"@search.action": "merge", "chunk_id": cid}
            if "acl_tags" in metadata:
                doc["acl_tags"] = list(metadata["acl_tags"])
            extra = {k: v for k, v in metadata.items() if k != "acl_tags"}
            if extra:
                doc["metadata_json"] = json.dumps(extra)
            actions.append(doc)
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.post(
                f"{self.endpoint}/indexes/{namespace}/docs/index",
                params={"api-version": self.api_version},
                headers=self._headers(),
                json={"value": actions},
            )
            resp.raise_for_status()

    def delete(self, namespace: str, chunk_ids: list[str]) -> None:
        if not chunk_ids:
            return
        actions = [{"@search.action": "delete", "chunk_id": cid} for cid in chunk_ids]
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.post(
                f"{self.endpoint}/indexes/{namespace}/docs/index",
                params={"api-version": self.api_version},
                headers=self._headers(),
                json={"value": actions},
            )
            resp.raise_for_status()

    def hybrid_search(
        self,
        namespace: str,
        query_vec: list[float],
        query_text: str,
        tenant_id: str,
        filters: dict[str, Any] | None = None,
        top_k: int = 5,
    ) -> list[ScoredChunk]:
        clauses = [f"tenant_id eq '{tenant_id}'"]
        if filters and "acl_tags" in filters:
            tags = filters["acl_tags"]
            tag_list = [tags] if isinstance(tags, str) else list(tags)
            if tag_list:
                or_clause = " or ".join(f"acl_tags/any(t: t eq '{t}')" for t in tag_list)
                clauses.append(f"({or_clause})")

        body = {
            "search": query_text,
            "filter": " and ".join(clauses),
            "top": top_k,
            "vectorQueries": [
                {"kind": "vector", "vector": query_vec, "fields": "vector", "k": top_k}
            ],
        }
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.post(
                f"{self.endpoint}/indexes/{namespace}/docs/search",
                params={"api-version": self.api_version},
                headers=self._headers(),
                json=body,
            )
            resp.raise_for_status()
            rows = resp.json().get("value", [])
        return [
            ScoredChunk(
                chunk_id=row["chunk_id"],
                doc_id=row["doc_id"],
                score=float(row.get("@search.score", 0.0)),
                text=row.get("text", ""),
                metadata=json.loads(row.get("metadata_json") or "{}"),
            )
            for row in rows
        ]

    def health_check(self) -> dict[str, Any]:
        if not self.endpoint:
            return {"provider": "azure_search", "mode": "unconfigured", "ok": False, "message": "Missing endpoint."}
        has_key = bool(self._api_key or (self._secrets and self.api_key_secret_ref))
        if not has_key:
            return {
                "provider": "azure_search",
                "mode": "config_validated",
                "ok": True,
                "endpoint": self.endpoint,
                "message": "Azure AI Search endpoint validated (no live key supplied).",
            }
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.get(
                f"{self.endpoint}/indexes",
                params={"api-version": self.api_version},
                headers=self._headers(),
            )
            return {
                "provider": "azure_search",
                "mode": "live_probe",
                "ok": resp.status_code < 400,
                "status_code": resp.status_code,
                "endpoint": self.endpoint,
            }
