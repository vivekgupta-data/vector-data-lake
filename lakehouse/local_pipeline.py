"""Lightweight local Medallion + Delta-CDF simulator for Phase 1 vertical slice.

Implements the exact same semantics as our production PySpark + Delta Lake jobs:
1. Bronze (append-only snapshot + SHA-256 checksum)
2. Silver MERGE (skip unchanged content_hash, update text, patch ACL-only, soft-delete)
3. Gold MERGE + scoped orphan chunk cleanup (WHEN NOT MATCHED BY SOURCE DELETE)
4. Gold Change Data Feed (versioned insert / update_postimage / metadata_patch / delete log)
5. Vector Sync CDF collapse -> VectorDBAdapter (upsert / patch_metadata / delete)
6. Checkpoint advance ONLY after Vector DB acknowledges success
7. Blue-green re-indexing directly from Gold into a new namespace
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from vdl_core.base_processor import get_processor
from vdl_core.contracts import LLMEmbedAdapter, StorageAdapter, VectorDBAdapter
from vdl_core.models import (
    BronzeAssetRecord,
    GoldChunkRecord,
    Modality,
    SilverDocumentRecord,
    TenantConfig,
    VectorRecord,
)


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class SyncRunStats(BaseModel):
    tenant_id: str
    pipeline_id: str
    modality: str
    delta_version_start: int
    delta_version_end: int
    bronze_assets_added: int = 0
    silver_inserted: int = 0
    silver_updated: int = 0
    silver_acl_patched: int = 0
    silver_deleted: int = 0
    silver_skipped: int = 0
    gold_upserted: int = 0
    gold_orphans_deleted: int = 0
    vectors_upserted: int = 0
    vectors_patched: int = 0
    vectors_deleted: int = 0
    embed_calls_saved: int = 0
    vector_namespace: str = ""
    details: dict[str, Any] = Field(default_factory=dict)


class LocalMedallionEngine:
    """SQLite + StorageAdapter-backed transactional Medallion + CDF engine."""

    def __init__(self, db_path: str | Path, storage: StorageAdapter) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.storage = storage
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS bronze_assets (
                    tenant_id TEXT NOT NULL,
                    asset_id TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    modality TEXT NOT NULL,
                    raw_uri TEXT NOT NULL,
                    mime_type TEXT NOT NULL,
                    file_size INTEGER NOT NULL,
                    checksum TEXT NOT NULL,
                    ingested_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS silver_documents (
                    tenant_id TEXT NOT NULL,
                    doc_id TEXT NOT NULL,
                    modality TEXT NOT NULL,
                    text_body TEXT NOT NULL,
                    language TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    acl_tags_json TEXT NOT NULL,
                    metadata_json TEXT NOT NULL,
                    processor_ver TEXT NOT NULL,
                    doc_version INTEGER NOT NULL,
                    is_deleted INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, doc_id)
                );

                CREATE TABLE IF NOT EXISTS gold_chunks (
                    tenant_id TEXT NOT NULL,
                    chunk_id TEXT NOT NULL,
                    doc_id TEXT NOT NULL,
                    modality TEXT NOT NULL,
                    chunk_index INTEGER NOT NULL,
                    chunk_text TEXT NOT NULL,
                    chunk_hash TEXT NOT NULL,
                    cite_ref TEXT NOT NULL,
                    acl_tags_json TEXT NOT NULL,
                    embed_model TEXT NOT NULL,
                    embed_dim INTEGER NOT NULL,
                    metadata_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, chunk_id)
                );

                CREATE TABLE IF NOT EXISTS gold_cdf_log (
                    commit_version INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    chunk_id TEXT NOT NULL,
                    doc_id TEXT NOT NULL,
                    change_type TEXT NOT NULL, -- insert | update_postimage | metadata_patch | delete
                    chunk_text TEXT NOT NULL,
                    chunk_hash TEXT NOT NULL,
                    cite_ref TEXT NOT NULL,
                    acl_tags_json TEXT NOT NULL,
                    metadata_json TEXT NOT NULL,
                    committed_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS vector_sync_state (
                    tenant_id TEXT NOT NULL,
                    vector_namespace TEXT NOT NULL,
                    last_delta_version INTEGER NOT NULL,
                    synced_count INTEGER NOT NULL,
                    deleted_count INTEGER NOT NULL,
                    patched_count INTEGER NOT NULL,
                    embed_model TEXT NOT NULL,
                    synced_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, vector_namespace)
                );
                """
            )

    def _latest_cdf_version(self, conn: sqlite3.Connection) -> int:
        row = conn.execute("SELECT COALESCE(MAX(commit_version), 0) AS v FROM gold_cdf_log").fetchone()
        return int(row["v"])

    def _last_synced_version(self, conn: sqlite3.Connection, tenant_id: str, namespace: str) -> int:
        row = conn.execute(
            "SELECT last_delta_version FROM vector_sync_state WHERE tenant_id = ? AND vector_namespace = ?",
            (tenant_id, namespace),
        ).fetchone()
        return int(row["last_delta_version"]) if row else 0

    def ingest_and_sync(
        self,
        tenant: TenantConfig,
        pipeline_id: str,
        source_id: str,
        modality: Modality | str,
        records: list[dict[str, Any]],
        raw_filename: str,
        raw_bytes: bytes | None,
        vectordb: VectorDBAdapter,
        llm: LLMEmbedAdapter,
        processor_config: dict[str, Any] | None = None,
        namespace_override: str | None = None,
    ) -> SyncRunStats:
        """Execute full Bronze -> Silver MERGE -> Gold MERGE+CDF -> Vector DB sync."""
        mod = modality if isinstance(modality, Modality) else Modality(modality)
        namespace = namespace_override or tenant.resolved_namespace()
        vectordb.ensure_collection(namespace, dim=tenant.embedding_dim, metric="cosine")

        # 1. BRONZE — Append-only raw asset snapshot
        payload = raw_bytes if raw_bytes is not None else json.dumps(records, default=str).encode("utf-8")
        checksum = hashlib.sha256(payload).hexdigest()
        asset_id = f"{source_id}_{checksum[:12]}"
        bronze_path = f"bronze/{mod.value}/{source_id}/{checksum[:12]}_{raw_filename}"
        raw_uri = self.storage.put_bytes(tenant.tenant_id, bronze_path, payload)

        bronze = BronzeAssetRecord(
            tenant_id=tenant.tenant_id,
            asset_id=asset_id,
            source_id=source_id,
            modality=mod,
            raw_uri=raw_uri,
            mime_type="application/octet-stream",
            file_size=len(payload),
            checksum=checksum,
        )

        # 2. PROCESSOR TRANSFORM -> canonical Silver candidates
        processor = get_processor(mod)
        silver_candidates = processor.transform(
            tenant_id=tenant.tenant_id,
            source_id=source_id,
            records=records,
            config=processor_config,
        )

        with self._connect() as conn:
            start_ver = self._last_synced_version(conn, tenant.tenant_id, namespace)
            conn.execute(
                """
                INSERT INTO bronze_assets (tenant_id, asset_id, source_id, modality, raw_uri, mime_type, file_size, checksum, ingested_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    bronze.tenant_id,
                    bronze.asset_id,
                    bronze.source_id,
                    bronze.modality.value,
                    bronze.raw_uri,
                    bronze.mime_type,
                    bronze.file_size,
                    bronze.checksum,
                    _utc_iso(),
                ),
            )

            stats = SyncRunStats(
                tenant_id=tenant.tenant_id,
                pipeline_id=pipeline_id,
                modality=mod.value,
                delta_version_start=start_ver,
                delta_version_end=start_ver,
                bronze_assets_added=1,
                vector_namespace=namespace,
            )

            # 3. SILVER MERGE (detect insert, text update, ACL-only patch, delete, skip)
            dirty_text_docs: list[SilverDocumentRecord] = []
            acl_only_docs: list[SilverDocumentRecord] = []
            deleted_doc_ids: list[str] = []

            for doc in silver_candidates:
                existing = conn.execute(
                    "SELECT * FROM silver_documents WHERE tenant_id = ? AND doc_id = ?",
                    (doc.tenant_id, doc.doc_id),
                ).fetchone()

                acl_json = json.dumps(doc.acl_tags)
                now_iso = _utc_iso()

                if existing is None:
                    if doc.is_deleted:
                        stats.silver_skipped += 1
                        continue
                    conn.execute(
                        """
                        INSERT INTO silver_documents
                        (tenant_id, doc_id, modality, text_body, language, content_hash, acl_tags_json,
                         metadata_json, processor_ver, doc_version, is_deleted, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, ?)
                        """,
                        (
                            doc.tenant_id,
                            doc.doc_id,
                            doc.modality.value,
                            doc.text_body,
                            doc.language,
                            doc.content_hash,
                            acl_json,
                            doc.metadata_json,
                            doc.processor_ver,
                            now_iso,
                        ),
                    )
                    stats.silver_inserted += 1
                    dirty_text_docs.append(doc)
                    continue

                if doc.is_deleted:
                    if not bool(existing["is_deleted"]):
                        conn.execute(
                            """
                            UPDATE silver_documents
                            SET is_deleted = 1, doc_version = doc_version + 1, updated_at = ?
                            WHERE tenant_id = ? AND doc_id = ?
                            """,
                            (now_iso, doc.tenant_id, doc.doc_id),
                        )
                        stats.silver_deleted += 1
                        deleted_doc_ids.append(doc.doc_id)
                    else:
                        stats.silver_skipped += 1
                    continue

                text_changed = (existing["content_hash"] != doc.content_hash) or bool(existing["is_deleted"])
                acl_changed = (existing["acl_tags_json"] != acl_json) or (existing["metadata_json"] != doc.metadata_json)

                if not text_changed and not acl_changed:
                    stats.silver_skipped += 1
                    continue

                if text_changed:
                    conn.execute(
                        """
                        UPDATE silver_documents
                        SET text_body = ?, content_hash = ?, acl_tags_json = ?, metadata_json = ?,
                            processor_ver = ?, doc_version = doc_version + 1, is_deleted = 0, updated_at = ?
                        WHERE tenant_id = ? AND doc_id = ?
                        """,
                        (
                            doc.text_body,
                            doc.content_hash,
                            acl_json,
                            doc.metadata_json,
                            doc.processor_ver,
                            now_iso,
                            doc.tenant_id,
                            doc.doc_id,
                        ),
                    )
                    stats.silver_updated += 1
                    dirty_text_docs.append(doc)
                else:
                    # ACL / metadata change only -> zero re-chunking, zero embedding cost!
                    conn.execute(
                        """
                        UPDATE silver_documents
                        SET acl_tags_json = ?, metadata_json = ?, doc_version = doc_version + 1, updated_at = ?
                        WHERE tenant_id = ? AND doc_id = ?
                        """,
                        (acl_json, doc.metadata_json, now_iso, doc.tenant_id, doc.doc_id),
                    )
                    stats.silver_acl_patched += 1
                    acl_only_docs.append(doc)

            # 4. GOLD MERGE + ORPHAN CHUNK CLEANUP + CDF EMISSION
            now_iso = _utc_iso()

            # 4a. Handle ACL-only documents directly in Gold & CDF
            for doc in acl_only_docs:
                acl_json = json.dumps(doc.acl_tags)
                rows = conn.execute(
                    "SELECT * FROM gold_chunks WHERE tenant_id = ? AND doc_id = ?",
                    (doc.tenant_id, doc.doc_id),
                ).fetchall()
                for row in rows:
                    conn.execute(
                        "UPDATE gold_chunks SET acl_tags_json = ?, metadata_json = ?, updated_at = ? WHERE tenant_id = ? AND chunk_id = ?",
                        (acl_json, doc.metadata_json, now_iso, doc.tenant_id, row["chunk_id"]),
                    )
                    self._append_cdf(
                        conn,
                        tenant_id=doc.tenant_id,
                        chunk_id=row["chunk_id"],
                        doc_id=doc.doc_id,
                        change_type="metadata_patch",
                        chunk_text=row["chunk_text"],
                        chunk_hash=row["chunk_hash"],
                        cite_ref=row["cite_ref"],
                        acl_tags_json=acl_json,
                        metadata_json=doc.metadata_json,
                    )

            # 4b. Handle soft-deleted docs -> remove all Gold chunks & emit delete CDF
            for doc_id in deleted_doc_ids:
                rows = conn.execute(
                    "SELECT * FROM gold_chunks WHERE tenant_id = ? AND doc_id = ?",
                    (tenant.tenant_id, doc_id),
                ).fetchall()
                for row in rows:
                    conn.execute(
                        "DELETE FROM gold_chunks WHERE tenant_id = ? AND chunk_id = ?",
                        (tenant.tenant_id, row["chunk_id"]),
                    )
                    self._append_cdf(
                        conn,
                        tenant_id=tenant.tenant_id,
                        chunk_id=row["chunk_id"],
                        doc_id=doc_id,
                        change_type="delete",
                        chunk_text="",
                        chunk_hash="",
                        cite_ref=row["cite_ref"],
                        acl_tags_json="[]",
                        metadata_json="{}",
                    )
                    stats.gold_orphans_deleted += 1

            # 4c. Re-chunk dirty text docs + clean up any orphan chunks (when doc shrinks!)
            new_chunks: list[GoldChunkRecord] = processor.chunk(dirty_text_docs, config=processor_config)
            by_doc: dict[str, list[GoldChunkRecord]] = {d.doc_id: [] for d in dirty_text_docs}
            for ch in new_chunks:
                by_doc.setdefault(ch.doc_id, []).append(ch)

            for doc_id, doc_chunks in by_doc.items():
                existing_rows = {
                    r["chunk_id"]: r
                    for r in conn.execute(
                        "SELECT * FROM gold_chunks WHERE tenant_id = ? AND doc_id = ?",
                        (tenant.tenant_id, doc_id),
                    ).fetchall()
                }
                incoming_ids = {c.chunk_id for c in doc_chunks}

                # Upsert active chunks
                for c in doc_chunks:
                    acl_json = json.dumps(c.acl_tags)
                    prev = existing_rows.get(c.chunk_id)
                    if prev is None:
                        conn.execute(
                            """
                            INSERT INTO gold_chunks
                            (tenant_id, chunk_id, doc_id, modality, chunk_index, chunk_text, chunk_hash,
                             cite_ref, acl_tags_json, embed_model, embed_dim, metadata_json, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                c.tenant_id,
                                c.chunk_id,
                                c.doc_id,
                                c.modality.value,
                                c.chunk_index,
                                c.chunk_text,
                                c.chunk_hash,
                                c.cite_ref,
                                acl_json,
                                tenant.embedding_model,
                                tenant.embedding_dim,
                                c.metadata_json,
                                now_iso,
                            ),
                        )
                        self._append_cdf(
                            conn,
                            tenant_id=c.tenant_id,
                            chunk_id=c.chunk_id,
                            doc_id=c.doc_id,
                            change_type="insert",
                            chunk_text=c.chunk_text,
                            chunk_hash=c.chunk_hash,
                            cite_ref=c.cite_ref,
                            acl_tags_json=acl_json,
                            metadata_json=c.metadata_json,
                        )
                        stats.gold_upserted += 1
                    elif prev["chunk_hash"] != c.chunk_hash:
                        conn.execute(
                            """
                            UPDATE gold_chunks
                            SET chunk_text = ?, chunk_hash = ?, cite_ref = ?, acl_tags_json = ?,
                                metadata_json = ?, embed_model = ?, embed_dim = ?, updated_at = ?
                            WHERE tenant_id = ? AND chunk_id = ?
                            """,
                            (
                                c.chunk_text,
                                c.chunk_hash,
                                c.cite_ref,
                                acl_json,
                                c.metadata_json,
                                tenant.embedding_model,
                                tenant.embedding_dim,
                                now_iso,
                                c.tenant_id,
                                c.chunk_id,
                            ),
                        )
                        self._append_cdf(
                            conn,
                            tenant_id=c.tenant_id,
                            chunk_id=c.chunk_id,
                            doc_id=c.doc_id,
                            change_type="update_postimage",
                            chunk_text=c.chunk_text,
                            chunk_hash=c.chunk_hash,
                            cite_ref=c.cite_ref,
                            acl_tags_json=acl_json,
                            metadata_json=c.metadata_json,
                        )
                        stats.gold_upserted += 1
                    elif prev["acl_tags_json"] != acl_json or prev["metadata_json"] != c.metadata_json:
                        conn.execute(
                            "UPDATE gold_chunks SET acl_tags_json = ?, metadata_json = ?, updated_at = ? WHERE tenant_id = ? AND chunk_id = ?",
                            (acl_json, c.metadata_json, now_iso, c.tenant_id, c.chunk_id),
                        )
                        self._append_cdf(
                            conn,
                            tenant_id=c.tenant_id,
                            chunk_id=c.chunk_id,
                            doc_id=c.doc_id,
                            change_type="metadata_patch",
                            chunk_text=c.chunk_text,
                            chunk_hash=c.chunk_hash,
                            cite_ref=c.cite_ref,
                            acl_tags_json=acl_json,
                            metadata_json=c.metadata_json,
                        )
                    else:
                        # Unchanged chunk inside a modified doc -> save an embedding call!
                        stats.embed_calls_saved += 1

                # Delete orphaned chunks (WHEN NOT MATCHED BY SOURCE DELETE)
                for old_cid, old_row in existing_rows.items():
                    if old_cid not in incoming_ids:
                        conn.execute(
                            "DELETE FROM gold_chunks WHERE tenant_id = ? AND chunk_id = ?",
                            (tenant.tenant_id, old_cid),
                        )
                        self._append_cdf(
                            conn,
                            tenant_id=tenant.tenant_id,
                            chunk_id=old_cid,
                            doc_id=doc_id,
                            change_type="delete",
                            chunk_text="",
                            chunk_hash="",
                            cite_ref=old_row["cite_ref"],
                            acl_tags_json="[]",
                            metadata_json="{}",
                        )
                        stats.gold_orphans_deleted += 1

            # 5. VECTOR SYNC FROM CDF (collapse window -> apply -> advance checkpoint after ack)
            end_ver = self._sync_cdf_window(
                conn=conn,
                tenant=tenant,
                namespace=namespace,
                vectordb=vectordb,
                llm=llm,
                stats=stats,
            )
            stats.delta_version_end = end_ver
            conn.commit()
            return stats

    def _append_cdf(
        self,
        conn: sqlite3.Connection,
        *,
        tenant_id: str,
        chunk_id: str,
        doc_id: str,
        change_type: str,
        chunk_text: str,
        chunk_hash: str,
        cite_ref: str,
        acl_tags_json: str,
        metadata_json: str,
    ) -> None:
        conn.execute(
            """
            INSERT INTO gold_cdf_log
            (tenant_id, chunk_id, doc_id, change_type, chunk_text, chunk_hash, cite_ref,
             acl_tags_json, metadata_json, committed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                tenant_id,
                chunk_id,
                doc_id,
                change_type,
                chunk_text,
                chunk_hash,
                cite_ref,
                acl_tags_json,
                metadata_json,
                _utc_iso(),
            ),
        )

    def _sync_cdf_window(
        self,
        conn: sqlite3.Connection,
        tenant: TenantConfig,
        namespace: str,
        vectordb: VectorDBAdapter,
        llm: LLMEmbedAdapter,
        stats: SyncRunStats,
    ) -> int:
        last_ver = self._last_synced_version(conn, tenant.tenant_id, namespace)
        latest_ver = self._latest_cdf_version(conn)
        if latest_ver <= last_ver:
            return last_ver

        cdf_rows = conn.execute(
            """
            SELECT * FROM gold_cdf_log
            WHERE tenant_id = ? AND commit_version > ? AND commit_version <= ?
            ORDER BY commit_version ASC
            """,
            (tenant.tenant_id, last_ver, latest_ver),
        ).fetchall()

        # Collapse multiple changes per chunk_id to its final state in this window
        collapsed: dict[str, sqlite3.Row] = {}
        for r in cdf_rows:
            collapsed[r["chunk_id"]] = r

        to_upsert_rows: list[sqlite3.Row] = []
        to_patch_rows: list[sqlite3.Row] = []
        to_delete_ids: list[str] = []

        for cid, r in collapsed.items():
            ctype = r["change_type"]
            if ctype == "delete":
                to_delete_ids.append(cid)
            elif ctype == "metadata_patch":
                to_patch_rows.append(r)
            else:
                to_upsert_rows.append(r)

        if to_upsert_rows:
            embeddings = llm.embed_batch(
                [r["chunk_text"] for r in to_upsert_rows],
                model=tenant.embedding_model,
            )
            vec_records = [
                VectorRecord(
                    chunk_id=r["chunk_id"],
                    tenant_id=tenant.tenant_id,
                    doc_id=r["doc_id"],
                    vector=vec,
                    text=r["chunk_text"],
                    chunk_hash=r["chunk_hash"],
                    embed_model=tenant.embedding_model,
                    acl_tags=json.loads(r["acl_tags_json"]),
                    metadata={
                        **json.loads(r["metadata_json"]),
                        "cite_ref": r["cite_ref"],
                    },
                )
                for r, vec in zip(to_upsert_rows, embeddings, strict=True)
            ]
            vectordb.upsert(namespace, vec_records)
            stats.vectors_upserted += len(vec_records)

        for r in to_patch_rows:
            vectordb.patch_metadata(
                namespace,
                [r["chunk_id"]],
                {
                    "acl_tags": json.loads(r["acl_tags_json"]),
                    **json.loads(r["metadata_json"]),
                },
            )
            stats.vectors_patched += 1

        if to_delete_ids:
            vectordb.delete(namespace, to_delete_ids)
            stats.vectors_deleted += len(to_delete_ids)

        # Advance checkpoint ONLY after Vector DB operations succeeded
        conn.execute(
            """
            INSERT INTO vector_sync_state
            (tenant_id, vector_namespace, last_delta_version, synced_count, deleted_count, patched_count, embed_model, synced_at, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ok')
            ON CONFLICT(tenant_id, vector_namespace) DO UPDATE SET
                last_delta_version = excluded.last_delta_version,
                synced_count = vector_sync_state.synced_count + excluded.synced_count,
                deleted_count = vector_sync_state.deleted_count + excluded.deleted_count,
                patched_count = vector_sync_state.patched_count + excluded.patched_count,
                embed_model = excluded.embed_model,
                synced_at = excluded.synced_at,
                status = 'ok'
            """,
            (
                tenant.tenant_id,
                namespace,
                latest_ver,
                stats.vectors_upserted,
                stats.vectors_deleted,
                stats.vectors_patched,
                tenant.embedding_model,
                _utc_iso(),
            ),
        )
        return latest_ver

    def blue_green_reindex(
        self,
        tenant: TenantConfig,
        target_namespace: str,
        vectordb: VectorDBAdapter,
        llm: LLMEmbedAdapter,
    ) -> int:
        """Rebuild a brand-new vector namespace directly from Gold chunks (zero downtime)."""
        vectordb.ensure_collection(target_namespace, dim=tenant.embedding_dim, metric="cosine")
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM gold_chunks WHERE tenant_id = ?",
                (tenant.tenant_id,),
            ).fetchall()
            if not rows:
                return 0
            embeddings = llm.embed_batch([r["chunk_text"] for r in rows], model=tenant.embedding_model)
            records = [
                VectorRecord(
                    chunk_id=r["chunk_id"],
                    tenant_id=tenant.tenant_id,
                    doc_id=r["doc_id"],
                    vector=vec,
                    text=r["chunk_text"],
                    chunk_hash=r["chunk_hash"],
                    embed_model=tenant.embedding_model,
                    acl_tags=json.loads(r["acl_tags_json"]),
                    metadata={**json.loads(r["metadata_json"]), "cite_ref": r["cite_ref"]},
                )
                for r, vec in zip(rows, embeddings, strict=True)
            ]
            vectordb.upsert(target_namespace, records)
            latest_ver = self._latest_cdf_version(conn)
            conn.execute(
                """
                INSERT INTO vector_sync_state
                (tenant_id, vector_namespace, last_delta_version, synced_count, deleted_count, patched_count, embed_model, synced_at, status)
                VALUES (?, ?, ?, ?, 0, 0, ?, ?, 'ok')
                ON CONFLICT(tenant_id, vector_namespace) DO UPDATE SET
                    last_delta_version = excluded.last_delta_version,
                    synced_count = excluded.synced_count,
                    embed_model = excluded.embed_model,
                    synced_at = excluded.synced_at
                """,
                (tenant.tenant_id, target_namespace, latest_ver, len(records), tenant.embedding_model, _utc_iso()),
            )
            conn.commit()
            return len(records)

    def count_chunks(self, tenant_id: str) -> int:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM gold_chunks WHERE tenant_id = ?",
                (tenant_id,),
            ).fetchone()
            return int(row["cnt"])

    def get_lakehouse_summary(self, tenant_id: str) -> dict[str, Any]:
        """Return live Medallion layer counts, CDF commit watermark, and sync checkpoints."""
        with self._connect() as conn:
            bronze = conn.execute(
                "SELECT COUNT(*) AS c FROM bronze_assets WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()["c"]
            silver_active = conn.execute(
                "SELECT COUNT(*) AS c FROM silver_documents WHERE tenant_id = ? AND is_deleted = 0",
                (tenant_id,),
            ).fetchone()["c"]
            silver_deleted = conn.execute(
                "SELECT COUNT(*) AS c FROM silver_documents WHERE tenant_id = ? AND is_deleted = 1",
                (tenant_id,),
            ).fetchone()["c"]
            gold_chunks = conn.execute(
                "SELECT COUNT(*) AS c FROM gold_chunks WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()["c"]
            cdf_events = conn.execute(
                "SELECT COUNT(*) AS c, COALESCE(MAX(commit_version), 0) AS max_v "
                "FROM gold_cdf_log WHERE tenant_id = ?",
                (tenant_id,),
            ).fetchone()
            sync_rows = conn.execute(
                "SELECT * FROM vector_sync_state WHERE tenant_id = ? ORDER BY synced_at DESC",
                (tenant_id,),
            ).fetchall()
            return {
                "tenant_id": tenant_id,
                "bronze_assets": int(bronze),
                "silver_active_docs": int(silver_active),
                "silver_deleted_docs": int(silver_deleted),
                "gold_chunks": int(gold_chunks),
                "cdf_events": int(cdf_events["c"]),
                "latest_cdf_version": int(cdf_events["max_v"]),
                "sync_states": [dict(r) for r in sync_rows],
            }

    def list_gold_chunks(
        self, tenant_id: str, search: str = "", limit: int = 50
    ) -> list[dict[str, Any]]:
        """Browse active Gold chunks with optional text filter for the UI explorer."""
        with self._connect() as conn:
            if search.strip():
                like = f"%{search.strip()}%"
                rows = conn.execute(
                    """
                    SELECT chunk_id, doc_id, modality, chunk_index, chunk_text, chunk_hash,
                           cite_ref, acl_tags_json, embed_model, updated_at
                    FROM gold_chunks
                    WHERE tenant_id = ? AND (chunk_text LIKE ? OR cite_ref LIKE ?)
                    ORDER BY updated_at DESC LIMIT ?
                    """,
                    (tenant_id, like, like, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT chunk_id, doc_id, modality, chunk_index, chunk_text, chunk_hash,
                           cite_ref, acl_tags_json, embed_model, updated_at
                    FROM gold_chunks
                    WHERE tenant_id = ?
                    ORDER BY updated_at DESC LIMIT ?
                    """,
                    (tenant_id, limit),
                ).fetchall()
            return [
                {
                    "chunk_id": r["chunk_id"],
                    "doc_id": r["doc_id"],
                    "modality": r["modality"],
                    "chunk_index": r["chunk_index"],
                    "chunk_text": r["chunk_text"],
                    "chunk_hash": r["chunk_hash"],
                    "cite_ref": r["cite_ref"],
                    "acl_tags": json.loads(r["acl_tags_json"]),
                    "embed_model": r["embed_model"],
                    "updated_at": r["updated_at"],
                }
                for r in rows
            ]
