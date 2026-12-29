"""Shared contract conformance & multi-tenant isolation tests for Phase 0 adapters.

Uses stdlib unittest so tests run cleanly both with `python -m unittest` and `pytest`.
"""

from __future__ import annotations

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for p in [
    ROOT / "packages/core",
    ROOT / "packages/adapters/storage/vdl_storage_local",
    ROOT / "packages/adapters/compute/vdl_compute_local",
    ROOT / "packages/adapters/vectordb/vdl_vec_qdrant",
    ROOT / "packages/adapters/llm/vdl_llm_mock",
    ROOT / "packages/adapters/secrets/vdl_secrets_local",
    ROOT / "packages/adapters/storage/vdl_storage_adls",
]:
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from vdl_compute_local import LocalComputeAdapter
from vdl_core.contracts import (
    ComputeAdapter,
    LLMEmbedAdapter,
    SecretsAdapter,
    StorageAdapter,
    VectorDBAdapter,
)
from vdl_core.factory import AdapterRegistry
from vdl_core.hashing import compute_chunk_hash, compute_chunk_id, compute_doc_id
from vdl_core.models import JobState, Message, SparkJobSpec, TenantConfig, VectorRecord
from vdl_llm_mock import MockLLMEmbedAdapter
from vdl_secrets_local import LocalSecretsAdapter
from vdl_storage_adls import ADLSStorageAdapter
from vdl_storage_local import LocalStorageAdapter
from vdl_vec_qdrant import InMemoryVectorDBAdapter


class TestAdapterContracts(unittest.TestCase):
    def test_protocol_conformance(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIsInstance(LocalStorageAdapter(tmp), StorageAdapter)
            self.assertIsInstance(LocalComputeAdapter(), ComputeAdapter)
            self.assertIsInstance(InMemoryVectorDBAdapter(), VectorDBAdapter)
            self.assertIsInstance(MockLLMEmbedAdapter(), LLMEmbedAdapter)
            self.assertIsInstance(LocalSecretsAdapter(), SecretsAdapter)
            # Azure skeleton also satisfies StorageAdapter protocol shape
            self.assertIsInstance(ADLSStorageAdapter("acct", "lake"), StorageAdapter)

    def test_local_storage_isolation_and_path_traversal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = LocalStorageAdapter(tmp)
            storage.put_bytes("acme", "bronze/orders.csv", b"id,amt\n1,50\n")
            storage.put_bytes("beta", "bronze/orders.csv", b"id,amt\n9,999\n")

            self.assertEqual(storage.get_bytes("acme", "bronze/orders.csv"), b"id,amt\n1,50\n")
            self.assertEqual(storage.list_paths("acme"), ["bronze/orders.csv"])
            self.assertEqual(storage.list_paths("beta"), ["bronze/orders.csv"])

            # Cross-tenant traversal must be blocked
            with self.assertRaises(ValueError):
                storage.get_bytes("acme", "../t_beta/bronze/orders.csv")

            storage.delete("acme", "bronze/orders.csv")
            self.assertEqual(storage.list_paths("acme"), [])
            # Beta data untouched
            self.assertEqual(storage.list_paths("beta"), ["bronze/orders.csv"])

    def test_vectordb_upsert_acl_patch_delete_and_tenant_isolation(self) -> None:
        vec = InMemoryVectorDBAdapter()
        llm = MockLLMEmbedAdapter(dim=8)
        ns = "shared_pool"
        vec.ensure_collection(ns, dim=8, metric="cosine")

        doc_a = compute_doc_id("acme", "crm", "row-1")
        doc_b = compute_doc_id("beta", "crm", "row-1")
        cid_a = compute_chunk_id(doc_a, 0)
        cid_b = compute_chunk_id(doc_b, 0)
        emb = llm.embed_batch(["revenue report Q4", "secret beta report"])

        vec.upsert(
            ns,
            [
                VectorRecord(
                    chunk_id=cid_a,
                    tenant_id="acme",
                    doc_id=doc_a,
                    vector=emb[0],
                    text="revenue report Q4",
                    chunk_hash=compute_chunk_hash("revenue report Q4"),
                    embed_model="mock-embed-v1",
                    acl_tags=["finance"],
                ),
                VectorRecord(
                    chunk_id=cid_b,
                    tenant_id="beta",
                    doc_id=doc_b,
                    vector=emb[1],
                    text="secret beta report",
                    chunk_hash=compute_chunk_hash("secret beta report"),
                    embed_model="mock-embed-v1",
                    acl_tags=["finance"],
                ),
            ],
        )

        # Tenant acme must NEVER see beta chunks even inside a pooled collection
        hits = vec.hybrid_search(ns, emb[1], "secret beta report", tenant_id="acme", top_k=5)
        self.assertTrue(all(h.chunk_id != cid_b for h in hits))

        # Idempotent upsert overwrites instead of duplicating
        updated_text = "revenue report Q4 revised 2026"
        new_emb = llm.embed_batch([updated_text])[0]
        vec.upsert(
            ns,
            [
                VectorRecord(
                    chunk_id=cid_a,
                    tenant_id="acme",
                    doc_id=doc_a,
                    vector=new_emb,
                    text=updated_text,
                    chunk_hash=compute_chunk_hash(updated_text),
                    embed_model="mock-embed-v1",
                    acl_tags=["finance"],
                )
            ],
        )
        hits_upd = vec.hybrid_search(ns, new_emb, "revised", tenant_id="acme", top_k=5)
        self.assertEqual(len(hits_upd), 1)
        self.assertEqual(hits_upd[0].text, updated_text)

        # Zero-re-embed metadata/ACL patch restricts access immediately
        vec.patch_metadata(ns, [cid_a], {"acl_tags": ["executives"]})
        denied = vec.hybrid_search(
            ns, new_emb, "revised", tenant_id="acme", filters={"acl_tags": ["finance"]}, top_k=5
        )
        self.assertEqual(denied, [])
        allowed = vec.hybrid_search(
            ns, new_emb, "revised", tenant_id="acme", filters={"acl_tags": ["executives"]}, top_k=5
        )
        self.assertEqual(len(allowed), 1)

        # Delete removes chunk cleanly
        vec.delete(ns, [cid_a])
        after_del = vec.hybrid_search(ns, new_emb, "revised", tenant_id="acme", top_k=5)
        self.assertEqual(after_del, [])

    def test_compute_llm_secrets_and_registry(self) -> None:
        compute = LocalComputeAdapter()
        run_id = compute.submit_job(
            SparkJobSpec(
                tenant_id="acme",
                pipeline_id="pipe-1",
                job_name="structured_silver",
                entrypoint="lakehouse/jobs/silver_transform.py",
            )
        )
        self.assertEqual(compute.get_status(run_id).state, JobState.SUCCEEDED)
        compute.cancel_job(run_id)
        self.assertEqual(compute.get_status(run_id).state, JobState.CANCELLED)

        llm = MockLLMEmbedAdapter(dim=12)
        resp = llm.generate([Message(role="user", content="Total revenue?")], model="mock-chat-v1")
        self.assertIn("Total revenue?", resp.content)

        async def _collect() -> str:
            return "".join([tok async for tok in llm.stream([Message(role="user", content="Hi")])])

        self.assertIn("Hi", asyncio.run(_collect()))

        secrets = LocalSecretsAdapter()
        secrets.put_secret("azure/openai-key", "dummy-value")
        self.assertEqual(secrets.get_secret("azure/openai-key"), "dummy-value")

        registry = AdapterRegistry()
        registry.register("vectordb", "inmemory", lambda t: InMemoryVectorDBAdapter())
        registry.register("storage", "adls", lambda t: ADLSStorageAdapter("myacct", "lake"))
        tenant = TenantConfig(
            tenant_id="acme",
            display_name="Acme Corp",
            storage_provider="adls",
            vectordb_provider="inmemory",
        )
        self.assertEqual(
            registry.get_storage(tenant).to_uri("acme", "bronze/a.csv"),
            "abfss://lake@myacct.dfs.core.windows.net/t_acme/bronze/a.csv",
        )
        self.assertIsInstance(registry.get_vectordb(tenant), InMemoryVectorDBAdapter)


if __name__ == "__main__":
    unittest.main()
