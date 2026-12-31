"""Production PySpark Delta CDF -> VectorDBAdapter incremental sync job."""

from __future__ import annotations

import json
from typing import Any

from vdl_core.contracts import LLMEmbedAdapter, VectorDBAdapter
from vdl_core.models import TenantConfig, VectorRecord


def run_vector_cdf_sync(
    spark: Any,
    gold_table_uri: str,
    tenant: TenantConfig,
    starting_version: int,
    vectordb: VectorDBAdapter,
    llm: LLMEmbedAdapter,
) -> int:
    """Read Delta CDF, collapse per chunk_id, and apply upsert/delete to Vector DB."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    cdf_df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", starting_version)
        .load(gold_table_uri)
        .filter(F.col("tenant_id") == tenant.tenant_id)
        .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
    )

    rows = (
        cdf_df.withColumn(
            "_rn",
            F.row_number().over(Window.partitionBy("chunk_id").orderBy(F.col("_commit_version").desc())),
        )
        .filter(F.col("_rn") == 1)
        .collect()
    )
    if not rows:
        return starting_version

    namespace = tenant.resolved_namespace()
    vectordb.ensure_collection(namespace, dim=tenant.embedding_dim, metric="cosine")

    delete_ids = [r["chunk_id"] for r in rows if r["_change_type"] == "delete"]
    upsert_rows = [r for r in rows if r["_change_type"] != "delete"]

    if upsert_rows:
        embeddings = llm.embed_batch([r["chunk_text"] for r in upsert_rows], model=tenant.embedding_model)
        records = [
            VectorRecord(
                chunk_id=r["chunk_id"],
                tenant_id=tenant.tenant_id,
                doc_id=r["doc_id"],
                vector=vec,
                text=r["chunk_text"],
                chunk_hash=r["chunk_hash"],
                embed_model=tenant.embedding_model,
                acl_tags=list(r["acl_tags"] or []),
                metadata={**json.loads(r["metadata_json"] or "{}"), "cite_ref": r["cite_ref"] or ""},
            )
            for r, vec in zip(upsert_rows, embeddings, strict=True)
        ]
        vectordb.upsert(namespace, records)

    if delete_ids:
        vectordb.delete(namespace, delete_ids)

    return max(int(r["_commit_version"]) for r in rows)
