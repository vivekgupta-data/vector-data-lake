"""Qdrant VectorDBAdapter (default prototype engine) + zero-dep InMemory fallback."""

from __future__ import annotations

import math
import uuid
from typing import Any

from vdl_core.models import ScoredChunk, VectorRecord


def _to_qdrant_id(chunk_id: str) -> str:
    """Convert 64-char SHA-256 chunk_id deterministically into a valid UUID string for Qdrant."""
    cleaned = chunk_id.replace("-", "")
    if len(cleaned) >= 32:
        return str(uuid.UUID(cleaned[:32]))
    return str(uuid.uuid5(uuid.NAMESPACE_URL, chunk_id))


def _cosine_similarity(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=False))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(y * y for y in b))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)


def _matches_filters(record: VectorRecord, filters: dict[str, Any] | None) -> bool:
    if not filters:
        return True
    for key, expected in filters.items():
        if key == "acl_tags":
            required = set(expected) if isinstance(expected, (list, set, tuple)) else {expected}
            if record.acl_tags and not required.intersection(record.acl_tags):
                return False
        else:
            if record.metadata.get(key) != expected:
                return False
    return True


class InMemoryVectorDBAdapter:
    """Zero-dependency VectorDBAdapter mirroring Qdrant semantics for Phase 0 CI."""

    def __init__(self) -> None:
        self._collections: dict[str, dict[str, Any]] = {}

    def ensure_collection(self, namespace: str, dim: int, metric: str = "cosine") -> None:
        if namespace not in self._collections:
            self._collections[namespace] = {"dim": dim, "metric": metric, "records": {}}

    def upsert(self, namespace: str, records: list[VectorRecord]) -> None:
        col = self._collections.get(namespace)
        if col is None:
            raise KeyError(f"Collection not initialized: {namespace}")
        for rec in records:
            if len(rec.vector) != col["dim"]:
                raise ValueError(
                    f"Vector dimension mismatch for {rec.chunk_id}: "
                    f"got {len(rec.vector)}, expected {col['dim']}"
                )
            col["records"][rec.chunk_id] = rec.model_copy(deep=True)

    def patch_metadata(
        self, namespace: str, chunk_ids: list[str], metadata: dict[str, Any]
    ) -> None:
        """Update payload/ACL tags in place without re-embedding vectors."""
        col = self._collections.get(namespace)
        if col is None:
            raise KeyError(f"Collection not initialized: {namespace}")
        for cid in chunk_ids:
            rec = col["records"].get(cid)
            if rec is None:
                continue
            new_acl = metadata.get("acl_tags", rec.acl_tags)
            merged_meta = {**rec.metadata, **{k: v for k, v in metadata.items() if k != "acl_tags"}}
            col["records"][cid] = rec.model_copy(
                update={"acl_tags": list(new_acl), "metadata": merged_meta}
            )

    def delete(self, namespace: str, chunk_ids: list[str]) -> None:
        col = self._collections.get(namespace)
        if col is None:
            return
        for cid in chunk_ids:
            col["records"].pop(cid, None)

    def hybrid_search(
        self,
        namespace: str,
        query_vec: list[float],
        query_text: str,
        tenant_id: str,
        filters: dict[str, Any] | None = None,
        top_k: int = 5,
    ) -> list[ScoredChunk]:
        col = self._collections.get(namespace)
        if col is None:
            return []
        terms = {t.lower() for t in query_text.split() if t.strip()}
        scored: list[ScoredChunk] = []
        for rec in col["records"].values():
            # Mandatory server-side tenant isolation
            if rec.tenant_id != tenant_id:
                continue
            if not _matches_filters(rec, filters):
                continue
            vec_score = _cosine_similarity(query_vec, rec.vector)
            lexical_hits = sum(1 for t in terms if t in rec.text.lower())
            lex_score = (lexical_hits / len(terms)) if terms else 0.0
            final_score = 0.8 * vec_score + 0.2 * lex_score
            scored.append(
                ScoredChunk(
                    chunk_id=rec.chunk_id,
                    doc_id=rec.doc_id,
                    score=round(final_score, 6),
                    text=rec.text,
                    metadata={**rec.metadata, "acl_tags": rec.acl_tags},
                )
            )
        scored.sort(key=lambda s: s.score, reverse=True)
        return scored[:top_k]


class QdrantVectorDBAdapter:
    """Production/prototype Qdrant adapter (lazy-imports qdrant-client)."""

    def __init__(self, url: str | None = None, api_key: str | None = None, in_memory: bool = False) -> None:
        from qdrant_client import QdrantClient

        if in_memory:
            self._client = QdrantClient(":memory:")
        else:
            self._client = QdrantClient(url=url or "http://localhost:6333", api_key=api_key or None)

    def ensure_collection(self, namespace: str, dim: int, metric: str = "cosine") -> None:
        from qdrant_client.models import Distance, VectorParams

        dist_map = {"cosine": Distance.COSINE, "dot": Distance.DOT, "euclid": Distance.EUCLID}
        if not self._client.collection_exists(namespace):
            self._client.create_collection(
                collection_name=namespace,
                vectors_config=VectorParams(size=dim, distance=dist_map.get(metric, Distance.COSINE)),
            )

    def upsert(self, namespace: str, records: list[VectorRecord]) -> None:
        from qdrant_client.models import PointStruct

        points = [
            PointStruct(
                id=_to_qdrant_id(rec.chunk_id),
                vector=rec.vector,
                payload={
                    "chunk_id": rec.chunk_id,
                    "tenant_id": rec.tenant_id,
                    "doc_id": rec.doc_id,
                    "text": rec.text,
                    "chunk_hash": rec.chunk_hash,
                    "embed_model": rec.embed_model,
                    "acl_tags": rec.acl_tags,
                    **rec.metadata,
                },
            )
            for rec in records
        ]
        if points:
            self._client.upsert(collection_name=namespace, points=points, wait=True)

    def patch_metadata(
        self, namespace: str, chunk_ids: list[str], metadata: dict[str, Any]
    ) -> None:
        if chunk_ids:
            self._client.set_payload(
                collection_name=namespace,
                payload=metadata,
                points=[_to_qdrant_id(cid) for cid in chunk_ids],
                wait=True,
            )

    def delete(self, namespace: str, chunk_ids: list[str]) -> None:
        from qdrant_client.models import PointIdsList

        if chunk_ids:
            self._client.delete(
                collection_name=namespace,
                points_selector=PointIdsList(points=[_to_qdrant_id(cid) for cid in chunk_ids]),
                wait=True,
            )

    def hybrid_search(
        self,
        namespace: str,
        query_vec: list[float],
        query_text: str,  # Reserved for sparse/BM25 fusion in Phase 1
        tenant_id: str,
        filters: dict[str, Any] | None = None,
        top_k: int = 5,
    ) -> list[ScoredChunk]:
        from qdrant_client.models import FieldCondition, Filter, MatchAny, MatchValue

        must = [FieldCondition(key="tenant_id", match=MatchValue(value=tenant_id))]
        for key, value in (filters or {}).items():
            if key == "acl_tags" and isinstance(value, (list, set, tuple)):
                must.append(FieldCondition(key="acl_tags", match=MatchAny(any=list(value))))
            else:
                must.append(FieldCondition(key=key, match=MatchValue(value=value)))

        response = self._client.query_points(
            collection_name=namespace,
            query=query_vec,
            query_filter=Filter(must=must),
            limit=top_k,
            with_payload=True,
        )
        results: list[ScoredChunk] = []
        for hit in response.points:
            payload = dict(hit.payload or {})
            results.append(
                ScoredChunk(
                    chunk_id=str(payload.pop("chunk_id", hit.id)),
                    doc_id=str(payload.pop("doc_id", "")),
                    score=float(hit.score),
                    text=str(payload.pop("text", "")),
                    metadata=payload,
                )
            )
        return results
