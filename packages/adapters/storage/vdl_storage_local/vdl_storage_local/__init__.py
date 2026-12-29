"""Local filesystem StorageAdapter with strict per-tenant prefix isolation."""

from __future__ import annotations

from pathlib import Path


class LocalStorageAdapter:
    """Lightweight StorageAdapter for Phase 0/1 local testing & CI.

    Prevents path traversal and isolates every tenant under `<root>/t_<tenant_id>/`.
    """

    def __init__(self, root_dir: str | Path) -> None:
        self.root_dir = Path(root_dir).resolve()
        self.root_dir.mkdir(parents=True, exist_ok=True)

    def _tenant_dir(self, tenant_id: str) -> Path:
        if not tenant_id or any(sep in tenant_id for sep in ("/", "\\", "..")):
            raise ValueError(f"Invalid tenant_id: {tenant_id!r}")
        tdir = (self.root_dir / f"t_{tenant_id}").resolve()
        if self.root_dir not in tdir.parents:
            raise ValueError("Tenant path escapes storage root")
        return tdir

    def _resolve_safe(self, tenant_id: str, path: str) -> Path:
        base = self._tenant_dir(tenant_id)
        cleaned = path.lstrip("/\\")
        target = (base / cleaned).resolve()
        if target != base and base not in target.parents:
            raise ValueError(f"Path traversal blocked: {path!r}")
        return target

    def to_uri(self, tenant_id: str, path: str) -> str:
        return self._resolve_safe(tenant_id, path).as_uri()

    def put_bytes(self, tenant_id: str, path: str, data: bytes) -> str:
        target = self._resolve_safe(tenant_id, path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        return target.as_uri()

    def get_bytes(self, tenant_id: str, path: str) -> bytes:
        target = self._resolve_safe(tenant_id, path)
        if not target.is_file():
            raise FileNotFoundError(f"Object not found: {tenant_id}/{path}")
        return target.read_bytes()

    def list_paths(self, tenant_id: str, prefix: str = "") -> list[str]:
        base = self._tenant_dir(tenant_id)
        if not base.exists():
            return []
        search_root = self._resolve_safe(tenant_id, prefix) if prefix else base
        if not search_root.exists():
            return []
        return sorted(
            p.relative_to(base).as_posix() for p in search_root.rglob("*") if p.is_file()
        )

    def delete(self, tenant_id: str, path: str) -> None:
        target = self._resolve_safe(tenant_id, path)
        if target.is_file():
            target.unlink()

    def spark_delta_options(self) -> dict[str, str]:
        return {
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        }

    def signed_preview_url(self, uri: str, ttl_seconds: int = 300) -> str:
        return f"{uri}?ttl={ttl_seconds}"
