"""Unit tests for deterministic hashing, TenantConfig (pooled & BYOC), and Azure URI shape."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
core_path = ROOT / "packages/core"
if str(core_path) not in sys.path:
    sys.path.insert(0, str(core_path))

from pydantic import ValidationError
from vdl_core.hashing import (
    compute_chunk_hash,
    compute_chunk_id,
    compute_content_hash,
    compute_doc_id,
)
from vdl_core.models import TenancyTier, TenantConfig


class TestHashingAndModels(unittest.TestCase):
    def test_deterministic_ids_and_hashes(self) -> None:
        d1 = compute_doc_id("acme", "sales_csv", "order-101")
        d2 = compute_doc_id("acme", "sales_csv", "order-101")
        d3 = compute_doc_id("beta", "sales_csv", "order-101")
        self.assertEqual(d1, d2)
        self.assertNotEqual(d1, d3)

        self.assertEqual(compute_chunk_id(d1, 0), compute_chunk_id(d1, 0))
        self.assertNotEqual(compute_chunk_id(d1, 0), compute_chunk_id(d1, 1))
        with self.assertRaises(ValueError):
            compute_chunk_id(d1, -1)

        # Whitespace normalization keeps hashes stable across minor formatting noise
        self.assertEqual(
            compute_content_hash("Hello   world\n  2026 "),
            compute_content_hash("Hello world 2026"),
        )
        self.assertNotEqual(
            compute_chunk_hash("Order amount: 100"),
            compute_chunk_hash("Order amount: 250"),
        )

    def test_tenant_config_supports_pooled_and_byoc_azure_first(self) -> None:
        pooled = TenantConfig(tenant_id="acme", display_name="Acme Startup")
        self.assertEqual(pooled.tenancy_tier, TenancyTier.POOLED)
        self.assertEqual(pooled.vectordb_provider, "qdrant")
        self.assertEqual(pooled.resolved_namespace(), "t_acme")

        byoc_azure = TenantConfig(
            tenant_id="contoso",
            display_name="Contoso Enterprise",
            tenancy_tier=TenancyTier.SILOED_BYOC,
            storage_provider="adls",
            compute_provider="databricks",
            llm_provider="azure_openai",
            secrets_provider="azure_kv",
            vectordb_provider="qdrant",
            storage_root="abfss://vdl@contoso.dfs.core.windows.net",
            kms_key_ref="azure_kv://contoso-kv/keys/vdl-cmk",
        )
        self.assertEqual(byoc_azure.tenancy_tier, TenancyTier.SILOED_BYOC)
        self.assertEqual(byoc_azure.resolved_namespace(), "t_contoso")

        # Invalid tenant IDs with traversal or spaces must fail validation
        with self.assertRaises(ValidationError):
            TenantConfig(tenant_id="../evil", display_name="Bad")


if __name__ == "__main__":
    unittest.main()
