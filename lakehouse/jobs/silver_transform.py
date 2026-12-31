"""Production PySpark Silver Delta MERGE job (hash-based skip + soft deletes)."""

from __future__ import annotations

from typing import Any


def run_silver_merge(spark: Any, silver_table_uri: str, candidate_rows: list[dict[str, Any]]) -> None:
    """Upsert Silver records by (tenant_id, doc_id), skipping unchanged content_hash rows."""
    from delta.tables import DeltaTable
    from vdl_core.schemas import SILVER_COLUMNS, build_spark_schema

    schema = build_spark_schema(SILVER_COLUMNS)
    src_df = spark.createDataFrame(candidate_rows, schema=schema)

    if not DeltaTable.isDeltaTable(spark, silver_table_uri):
        src_df.write.format("delta").mode("overwrite").partitionBy("tenant_id", "modality").save(silver_table_uri)
        return

    target = DeltaTable.forPath(spark, silver_table_uri)
    (
        target.alias("t")
        .merge(src_df.alias("s"), "t.tenant_id = s.tenant_id AND t.doc_id = s.doc_id")
        .whenMatchedUpdate(
            condition="t.content_hash <> s.content_hash OR t.acl_tags <> s.acl_tags OR t.is_deleted <> s.is_deleted",
            set={
                "text_body": "s.text_body",
                "content_hash": "s.content_hash",
                "acl_tags": "s.acl_tags",
                "metadata_json": "s.metadata_json",
                "processor_ver": "s.processor_ver",
                "doc_version": "t.doc_version + 1",
                "is_deleted": "s.is_deleted",
                "updated_at": "s.updated_at",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
