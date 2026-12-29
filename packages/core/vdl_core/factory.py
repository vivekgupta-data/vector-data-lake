"""Dynamic runtime adapter registry driven strictly by TenantConfig."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from vdl_core.models import TenantConfig

AdapterBuilder = Callable[[TenantConfig], Any]


class AdapterRegistry:
    """Maps (category, provider_name) -> builder callable.

    Core services resolve providers at runtime without importing cloud SDKs directly.
    """

    def __init__(self) -> None:
        self._builders: dict[tuple[str, str], AdapterBuilder] = {}

    def register(self, category: str, provider: str, builder: AdapterBuilder) -> None:
        key = (category.strip().lower(), provider.strip().lower())
        self._builders[key] = builder

    def build(self, category: str, provider: str, tenant: TenantConfig) -> Any:
        key = (category.strip().lower(), provider.strip().lower())
        if key not in self._builders:
            registered = [p for c, p in self._builders if c == key[0]]
            raise KeyError(
                f"No adapter registered for category='{key[0]}', provider='{key[1]}'. "
                f"Available: {sorted(registered)}"
            )
        return self._builders[key](tenant)

    def get_storage(self, tenant: TenantConfig) -> Any:
        return self.build("storage", tenant.storage_provider, tenant)

    def get_compute(self, tenant: TenantConfig) -> Any:
        return self.build("compute", tenant.compute_provider, tenant)

    def get_vectordb(self, tenant: TenantConfig) -> Any:
        return self.build("vectordb", tenant.vectordb_provider, tenant)

    def get_llm(self, tenant: TenantConfig) -> Any:
        return self.build("llm", tenant.llm_provider, tenant)

    def get_secrets(self, tenant: TenantConfig) -> Any:
        return self.build("secrets", tenant.secrets_provider, tenant)

    def list_providers(self, category: str | None = None) -> dict[str, list[str]]:
        grouped: dict[str, list[str]] = {}
        for cat, prov in sorted(self._builders):
            if category and cat != category.strip().lower():
                continue
            grouped.setdefault(cat, []).append(prov)
        return grouped
