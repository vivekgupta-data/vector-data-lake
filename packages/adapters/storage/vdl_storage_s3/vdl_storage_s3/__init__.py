"""AWS S3 StorageAdapter skeleton (Phase 2b multi-cloud parity)."""

from __future__ import annotations

from typing import Any


class S3StorageAdapter:
    def __init__(self, bucket: str, region: str = "us-east-1") -> None:
        self.bucket = bucket
        self.region = region

    def to_uri(self, tenant_id: str, path: str) -> str:
        return f"s3a://{self.bucket}/t_{tenant_id}/{path.lstrip('/')}"

    def put_bytes(self, tenant_id: str, path: str, data: bytes) -> str:
        raise NotImplementedError("S3StorageAdapter.put_bytes planned for Phase 2b.")

    def get_bytes(self, tenant_id: str, path: str) -> bytes:
        raise NotImplementedError("S3StorageAdapter.get_bytes planned for Phase 2b.")

    def list_paths(self, tenant_id: str, prefix: str = "") -> list[str]:
        raise NotImplementedError("S3StorageAdapter.list_paths planned for Phase 2b.")

    def delete(self, tenant_id: str, path: str) -> None:
        raise NotImplementedError("S3StorageAdapter.delete planned for Phase 2b.")

    def spark_delta_options(self) -> dict[str, str]:
        return {
            "fs.s3a.aws.credentials.provider": "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        }

    def signed_preview_url(self, uri: str, ttl_seconds: int = 300) -> str:
        return uri

    def health_check(self) -> dict[str, Any]:
        return {
            "provider": "s3",
            "mode": "config_validated",
            "ok": bool(self.bucket),
            "sample_uri": self.to_uri("probe", ""),
            "message": "AWS S3 skeleton validated (Phase 2b target after Azure).",
        }
