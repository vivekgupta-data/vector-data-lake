"""PySpark + Delta Lake SparkSession factory (used when Spark/Databricks is available)."""

from __future__ import annotations

from typing import Any


def create_delta_spark_session(app_name: str, extra_options: dict[str, str] | None = None) -> Any:
    """Create a SparkSession configured for open-source Delta Lake with CDF enabled."""
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
    )
    for k, v in (extra_options or {}).items():
        builder = builder.config(k, v)
    return configure_spark_with_delta_pip(builder).getOrCreate()
