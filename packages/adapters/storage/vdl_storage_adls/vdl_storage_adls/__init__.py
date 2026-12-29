"""Azure ADLS Gen2 StorageAdapter skeleton (Phase 2a primary cloud target)."""

from __future__ import annotations


class ADLSStorageAdapter:
    """Placeholder implementing the StorageAdapter contract for Azure ADLS Gen2 (abfss://)."""

    def __init__(self, storage_account: str, container: str) -> None:
        self.storage_account = storage_account
        self.container = container

    def to_uri(self, tenant_id: str, path: str) -> str:
        cleaned = path.lstrip("/")
        return (
            f"abfss://{self.container}@{self.storage_account}.dfs.core.windows.net/"
            f"t_{tenant_id}/{cleaned}"
        )

    def put_bytes(self, tenant_id: str, path: str, data: bytes) -> str:
        raise NotImplementedError("ADLSStorageAdapter.put_bytes planned for Phase 2a.")

    def get_bytes(self, tenant_id: str, path: str) -> bytes:
        raise NotImplementedError("ADLSStorageAdapter.get_bytes planned for Phase 2a.")

    def list_paths(self, tenant_id: str, prefix: str = "") -> list[str]:
        raise NotImplementedError("ADLSStorageAdapter.list_paths planned for Phase 2a.")

    def delete(self, tenant_id: str, path: str) -> None:
        raise NotImplementedError("ADLSStorageAdapter.delete planned for Phase 2a.")

    def spark_delta_options(self) -> dict[str, str]:
        return {
            f"fs.azure.account.auth.type.{self.storage_account}.dfs.core.windows.net": "OAuth",
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        }

    def signed_preview_url(self, uri: str, ttl_seconds: int = 300) -> str:
        raise NotImplementedError("ADLS SAS preview URL generation planned for Phase 2a.")
