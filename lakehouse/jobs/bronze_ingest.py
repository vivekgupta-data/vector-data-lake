"""Production PySpark Bronze ingestion job (append-only raw asset manifest)."""

from __future__ import annotations

from typing import Any


def run_bronze_ingest(spark: Any, bronze_table_uri: str, manifest_rows: list[dict[str, Any]]) -> int:
    """Append raw asset manifest records into Delta Bronze table."""
    from vdl_core.schemas import BRONZE_COLUMNS, build_spark_schema

    schema = build_spark_schema(BRONZE_COLUMNS)
    df = spark.createDataFrame(manifest_rows, schema=schema)
    df.write.format("delta").mode("append").partitionBy("tenant_id", "modality").save(bronze_table_uri)
    return df.count()
