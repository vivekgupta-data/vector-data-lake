"""Canonical Delta Lake Medallion table names & schema definitions.

Kept dependency-free at import time so non-Spark services (APIs, tests, CLI)
can import schema constants without requiring PySpark / JVM.
"""

from __future__ import annotations

from typing import Any

BRONZE_TABLE = "bronze_assets"
SILVER_TABLE = "silver_documents"
GOLD_TABLE = "gold_chunks"
VECTOR_SYNC_TABLE = "vector_sync_state"

BRONZE_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("tenant_id", "string", False),
    ("asset_id", "string", False),
    ("source_id", "string", False),
    ("modality", "string", False),
    ("raw_uri", "string", False),
    ("mime_type", "string", False),
    ("file_size", "long", False),
    ("checksum", "string", False),
    ("ingested_at", "timestamp", False),
)

SILVER_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("tenant_id", "string", False),
    ("doc_id", "string", False),
    ("modality", "string", False),
    ("text_body", "string", False),
    ("language", "string", True),
    ("content_hash", "string", False),
    ("acl_tags", "array<string>", True),
    ("metadata_json", "string", True),
    ("processor_ver", "string", False),
    ("doc_version", "int", False),
    ("is_deleted", "boolean", False),
    ("updated_at", "timestamp", False),
)

GOLD_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("tenant_id", "string", False),
    ("chunk_id", "string", False),
    ("doc_id", "string", False),
    ("modality", "string", False),
    ("chunk_index", "int", False),
    ("chunk_text", "string", False),
    ("chunk_hash", "string", False),
    ("cite_ref", "string", True),
    ("acl_tags", "array<string>", True),
    ("embed_model", "string", True),
    ("embed_dim", "int", True),
    ("metadata_json", "string", True),
    ("updated_at", "timestamp", False),
)

VECTOR_SYNC_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("tenant_id", "string", False),
    ("vector_namespace", "string", False),
    ("last_delta_version", "long", False),
    ("synced_count", "long", False),
    ("deleted_count", "long", False),
    ("patched_count", "long", False),
    ("embed_model", "string", True),
    ("synced_at", "timestamp", False),
    ("status", "string", False),
)

DELTA_TABLE_PROPERTIES_GOLD: dict[str, str] = {
    "delta.enableChangeDataFeed": "true",
    "delta.autoOptimize.optimizeWrite": "true",
}


def build_spark_schema(column_spec: tuple[tuple[str, str, bool], ...]) -> Any:
    """Lazily convert canonical column specs into a PySpark StructType."""
    from pyspark.sql import types as T  # Local import keeps vdl_core lightweight

    type_map: dict[str, T.DataType] = {
        "string": T.StringType(),
        "int": T.IntegerType(),
        "long": T.LongType(),
        "boolean": T.BooleanType(),
        "timestamp": T.TimestampType(),
        "array<string>": T.ArrayType(T.StringType()),
    }
    return T.StructType(
        [T.StructField(name, type_map[dtype], nullable=nullable) for name, dtype, nullable in column_spec]
    )
