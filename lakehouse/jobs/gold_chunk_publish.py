"""Production PySpark Gold Delta MERGE job with scoped orphan chunk cleanup + CDF."""

from __future__ import annotations

from typing import Any


def run_gold_merge(
    spark: Any,
    gold_table_uri: str,
    chunk_rows: list[dict[str, Any]],
    dirty_doc_ids: list[str],
    tenant_id: str,
) -> None:
    """Merge Gold chunks and delete orphan chunks for updated/shrunk/deleted doc_ids."""
    from delta.tables import DeltaTable
    from vdl_core.schemas import GOLD_COLUMNS, build_spark_schema

    schema = build_spark_schema(GOLD_COLUMNS)
    src_df = spark.createDataFrame(chunk_rows, schema=schema)

    if not DeltaTable.isDeltaTable(spark, gold_table_uri):
        (
            src_df.write.format("delta")
            .option("delta.enableChangeDataFeed", "true")
            .mode("overwrite")
            .partitionBy("tenant_id", "modality")
            .save(gold_table_uri)
        )
        return

    target = DeltaTable.forPath(spark, gold_table_uri)
    dirty_sql = ", ".join(f"'{d}'" for d in dirty_doc_ids) if dirty_doc_ids else "''"
    (
        target.alias("t")
        .merge(src_df.alias("s"), "t.tenant_id = s.tenant_id AND t.chunk_id = s.chunk_id")
        .whenMatchedUpdate(
            condition="t.chunk_hash <> s.chunk_hash OR t.acl_tags <> s.acl_tags",
            set={
                "chunk_text": "s.chunk_text",
                "chunk_hash": "s.chunk_hash",
                "cite_ref": "s.cite_ref",
                "acl_tags": "s.acl_tags",
                "metadata_json": "s.metadata_json",
                "updated_at": "s.updated_at",
            },
        )
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(
            condition=f"t.tenant_id = '{tenant_id}' AND t.doc_id IN ({dirty_sql})"
        )
        .execute()
    )
