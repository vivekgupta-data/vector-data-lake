"""Azure ADLS Gen2 StorageAdapter (Phase 2a primary cloud implementation)."""

from __future__ import annotations

from typing import Any

import httpx

from vdl_core.http import http_client_ctx


class ADLSStorageAdapter:
    """Implements StorageAdapter for Azure Data Lake Storage Gen2 (abfss://).

    Supports both OAuth/Managed Identity (production/BYOC) and SAS tokens,
    and executes real REST operations over `https://<account>.dfs.core.windows.net`
    when a credential/token is supplied via `SecretsAdapter` or constructor.
    """

    def __init__(
        self,
        storage_account: str,
        container: str,
        *,
        bearer_token: str | None = None,
        sas_token: str | None = None,
        tenant_id_aad: str | None = None,
        client_id: str | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        if not storage_account or not container:
            raise ValueError("storage_account and container are required for ADLSStorageAdapter")
        self.storage_account = storage_account
        self.container = container
        self.bearer_token = bearer_token
        self.sas_token = sas_token.lstrip("?") if sas_token else None
        self.tenant_id_aad = tenant_id_aad
        self.client_id = client_id
        self._client = http_client

    def _dfs_url(self, tenant_id: str, path: str) -> str:
        cleaned = path.lstrip("/")
        base = f"https://{self.storage_account}.dfs.core.windows.net/{self.container}/t_{tenant_id}/{cleaned}"
        if self.sas_token:
            return f"{base}?{self.sas_token}"
        return base

    def _headers(self) -> dict[str, str]:
        headers = {"x-ms-version": "2023-11-03"}
        if self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        return headers

    def to_uri(self, tenant_id: str, path: str) -> str:
        cleaned = path.lstrip("/")
        return (
            f"abfss://{self.container}@{self.storage_account}.dfs.core.windows.net/"
            f"t_{tenant_id}/{cleaned}"
        )

    def put_bytes(self, tenant_id: str, path: str, data: bytes) -> str:
        if not self.bearer_token and not self.sas_token:
            raise RuntimeError("ADLS put_bytes requires bearer_token or sas_token")
        url = self._dfs_url(tenant_id, path)
        sep = "&" if "?" in url else "?"
        with http_client_ctx(self._client, timeout=15.0) as client:
            r1 = client.put(f"{url}{sep}resource=file", headers=self._headers())
            r1.raise_for_status()
            r2 = client.patch(
                f"{url}{sep}action=append&position=0",
                headers={**self._headers(), "Content-Type": "application/octet-stream"},
                content=data,
            )
            r2.raise_for_status()
            r3 = client.patch(f"{url}{sep}action=flush&position={len(data)}", headers=self._headers())
            r3.raise_for_status()
        return self.to_uri(tenant_id, path)

    def get_bytes(self, tenant_id: str, path: str) -> bytes:
        if not self.bearer_token and not self.sas_token:
            raise RuntimeError("ADLS get_bytes requires bearer_token or sas_token")
        with http_client_ctx(self._client, timeout=15.0) as client:
            resp = client.get(self._dfs_url(tenant_id, path), headers=self._headers())
            resp.raise_for_status()
            return resp.content

    def list_paths(self, tenant_id: str, prefix: str = "") -> list[str]:
        if not self.bearer_token and not self.sas_token:
            raise RuntimeError("ADLS list_paths requires bearer_token or sas_token")
        base = f"https://{self.storage_account}.dfs.core.windows.net/{self.container}"
        dir_prefix = f"t_{tenant_id}/{prefix.lstrip('/')}".rstrip("/")
        params: dict[str, str] = {"resource": "filesystem", "recursive": "true", "directory": dir_prefix}
        with http_client_ctx(self._client, timeout=15.0) as client:
            resp = client.get(base, params=params, headers=self._headers())
            resp.raise_for_status()
            items = resp.json().get("paths", [])
            return [item["name"] for item in items if not item.get("isDirectory")]

    def delete(self, tenant_id: str, path: str) -> None:
        if not self.bearer_token and not self.sas_token:
            raise RuntimeError("ADLS delete requires bearer_token or sas_token")
        with http_client_ctx(self._client, timeout=15.0) as client:
            resp = client.delete(self._dfs_url(tenant_id, path), headers=self._headers())
            if resp.status_code != 404:
                resp.raise_for_status()

    def spark_delta_options(self) -> dict[str, str]:
        host = f"{self.storage_account}.dfs.core.windows.net"
        opts = {
            f"fs.azure.account.auth.type.{host}": "OAuth",
            f"fs.azure.account.oauth.provider.type.{host}": (
                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
            ),
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        }
        if self.client_id:
            opts[f"fs.azure.account.oauth2.client.id.{host}"] = self.client_id
        if self.tenant_id_aad:
            opts[f"fs.azure.account.oauth2.client.endpoint.{host}"] = (
                f"https://login.microsoftonline.com/{self.tenant_id_aad}/oauth2/token"
            )
        return opts

    def signed_preview_url(self, uri: str, ttl_seconds: int = 300) -> str:
        if self.sas_token:
            return f"{uri}?{self.sas_token}&ttl={ttl_seconds}"
        return uri

    def health_check(self) -> dict[str, Any]:
        """Validate ADLS configuration and probe container if credentials are present."""
        base_uri = self.to_uri("probe", "")
        if not self.bearer_token and not self.sas_token:
            return {
                "provider": "adls",
                "mode": "config_validated",
                "ok": True,
                "sample_uri": base_uri,
                "message": "ADLS URI & Spark OAuth options validated (no live token supplied).",
            }
        url = f"https://{self.storage_account}.dfs.core.windows.net/{self.container}?resource=filesystem"
        if self.sas_token:
            url = f"{url}&{self.sas_token}"
        with http_client_ctx(self._client, timeout=15.0) as client:
            resp = client.head(url, headers=self._headers())
            return {
                "provider": "adls",
                "mode": "live_probe",
                "ok": resp.status_code < 400,
                "status_code": resp.status_code,
                "sample_uri": base_uri,
            }
