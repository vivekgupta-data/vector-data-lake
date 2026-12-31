"""Phase 2 integration & mock-transport REST tests for Azure adapters & UI APIs."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
for p in [
    ROOT / "packages/core",
    ROOT / "packages/adapters/storage/vdl_storage_local",
    ROOT / "packages/adapters/storage/vdl_storage_adls",
    ROOT / "packages/adapters/storage/vdl_storage_s3",
    ROOT / "packages/adapters/compute/vdl_compute_local",
    ROOT / "packages/adapters/compute/vdl_compute_databricks",
    ROOT / "packages/adapters/compute/vdl_compute_glue",
    ROOT / "packages/adapters/vectordb/vdl_vec_qdrant",
    ROOT / "packages/adapters/vectordb/vdl_vec_azure_search",
    ROOT / "packages/adapters/llm/vdl_llm_mock",
    ROOT / "packages/adapters/llm/vdl_llm_azure_openai",
    ROOT / "packages/adapters/llm/vdl_llm_bedrock",
    ROOT / "packages/adapters/secrets/vdl_secrets_local",
    ROOT / "packages/adapters/secrets/vdl_secrets_azure_kv",
    ROOT / "packages/processors/vdl_proc_structured",
    ROOT / "packages/processors/vdl_proc_semistructured",
    ROOT / "packages/processors/vdl_proc_text",
    ROOT / "packages/processors/vdl_proc_image",
    ROOT / "packages/processors/vdl_proc_video",
]:
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from fastapi.testclient import TestClient

from services.app import create_app
from vdl_compute_databricks import DatabricksComputeAdapter
from vdl_core.contracts import (
    ComputeAdapter,
    LLMEmbedAdapter,
    SecretsAdapter,
    StorageAdapter,
    VectorDBAdapter,
)
from vdl_core.models import JobState, Message, SparkJobSpec, VectorRecord
from vdl_llm_azure_openai import AzureOpenAIAdapter
from vdl_secrets_azure_kv import AzureKeyVaultSecretsAdapter
from vdl_storage_adls import ADLSStorageAdapter
from vdl_storage_s3 import S3StorageAdapter
from vdl_vec_azure_search import AzureAISearchAdapter


class TestPhase2AzureAndUIAPIs(unittest.TestCase):
    def test_azure_adapters_satisfy_core_protocols(self) -> None:
        self.assertIsInstance(ADLSStorageAdapter("acct", "lake"), StorageAdapter)
        self.assertIsInstance(DatabricksComputeAdapter("https://adb.azuredatabricks.net", token="t"), ComputeAdapter)
        self.assertIsInstance(AzureOpenAIAdapter("https://oai.openai.azure.com", api_key="k"), LLMEmbedAdapter)
        self.assertIsInstance(AzureKeyVaultSecretsAdapter("https://kv.vault.azure.net"), SecretsAdapter)
        self.assertIsInstance(AzureAISearchAdapter("https://srch.search.windows.net", api_key="k"), VectorDBAdapter)
        self.assertIsInstance(S3StorageAdapter("my-bucket"), StorageAdapter)

    def test_azure_rest_adapters_with_mock_transport(self) -> None:
        seen_requests: list[tuple[str, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_requests.append((request.method, str(request.url)))
            url = str(request.url)
            if "dfs.core.windows.net" in url:
                if request.method == "GET" and "resource=filesystem" in url:
                    return httpx.Response(200, json={"paths": [{"name": "t_acme/bronze/a.csv", "isDirectory": False}]})
                if request.method == "GET":
                    return httpx.Response(200, content=b"id,val\n1,ok\n")
                return httpx.Response(201)
            if "/api/2.1/jobs/runs/submit" in url:
                return httpx.Response(200, json={"run_id": 98765})
            if "/api/2.1/jobs/runs/get" in url:
                return httpx.Response(200, json={"state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}})
            if "/api/2.1/jobs/runs/cancel" in url:
                return httpx.Response(200, json={})
            if "/embeddings" in url:
                return httpx.Response(200, json={"data": [{"index": 0, "embedding": [0.1, 0.2, 0.3]}]})
            if "/chat/completions" in url:
                return httpx.Response(
                    200,
                    json={
                        "id": "chatcmpl-1",
                        "choices": [{"message": {"content": "Azure OpenAI grounded answer"}}],
                        "usage": {"prompt_tokens": 10, "completion_tokens": 5},
                    },
                )
            if "vault.azure.net/secrets/" in url:
                return httpx.Response(200, json={"value": "super-secret-kv"})
            if "search.windows.net/indexes/t_acme/docs/search" in url:
                body = json.loads(request.content.decode("utf-8"))
                self.assertIn("tenant_id eq 'acme'", body["filter"])
                self.assertIn("acl_tags/any(t: t eq 'finance')", body["filter"])
                return httpx.Response(
                    200,
                    json={
                        "value": [
                            {
                                "chunk_id": "c1",
                                "doc_id": "d1",
                                "@search.score": 0.94,
                                "text": "Revenue $24.5k",
                                "metadata_json": '{"cite_ref":"structured:d1#r0"}',
                            }
                        ]
                    },
                )
            if "search.windows.net" in url:
                return httpx.Response(200, json={"value": []})
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))

        # ADLS Gen2
        adls = ADLSStorageAdapter("acct", "lake", bearer_token="aad-tok", client_id="cid", tenant_id_aad="tid", http_client=client)
        uri = adls.put_bytes("acme", "bronze/a.csv", b"id,val\n1,ok\n")
        self.assertEqual(uri, "abfss://lake@acct.dfs.core.windows.net/t_acme/bronze/a.csv")
        self.assertEqual(adls.get_bytes("acme", "bronze/a.csv"), b"id,val\n1,ok\n")
        self.assertEqual(adls.list_paths("acme"), ["t_acme/bronze/a.csv"])
        self.assertIn("fs.azure.account.oauth2.client.id.acct.dfs.core.windows.net", adls.spark_delta_options())

        # Databricks
        dbr = DatabricksComputeAdapter("https://adb.azuredatabricks.net", token="pat", http_client=client)
        rid = dbr.submit_job(SparkJobSpec(tenant_id="acme", pipeline_id="p1", job_name="silver", entrypoint="job.py"))
        self.assertEqual(rid, "98765")
        self.assertEqual(dbr.get_status(rid).state, JobState.SUCCEEDED)
        dbr.cancel_job(rid)

        # Azure OpenAI
        aoai = AzureOpenAIAdapter("https://oai.openai.azure.com", api_key="k", http_client=client)
        self.assertEqual(aoai.embed_batch(["hello"], model="text-embedding-3-small"), [[0.1, 0.2, 0.3]])
        llm_resp = aoai.generate([Message(role="user", content="Hi")], model="gpt-4o-mini")
        self.assertEqual(llm_resp.content, "Azure OpenAI grounded answer")

        # Key Vault
        kv = AzureKeyVaultSecretsAdapter("https://kv.vault.azure.net", bearer_token="aad", http_client=client)
        self.assertEqual(kv.get_secret("db-password"), "super-secret-kv")

        # Azure AI Search
        ais = AzureAISearchAdapter("https://srch.search.windows.net", api_key="k", http_client=client)
        ais.ensure_collection("t_acme", dim=3)
        ais.upsert(
            "t_acme",
            [VectorRecord(chunk_id="c1", tenant_id="acme", doc_id="d1", vector=[0.1, 0.2, 0.3], text="Revenue", chunk_hash="h", embed_model="m")],
        )
        ais.patch_metadata("t_acme", ["c1"], {"acl_tags": ["finance"]})
        hits = ais.hybrid_search("t_acme", [0.1, 0.2, 0.3], "revenue", tenant_id="acme", filters={"acl_tags": ["finance"]})
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0].chunk_id, "c1")
        ais.delete("t_acme", ["c1"])

    def test_control_plane_connection_test_and_lakehouse_explorer(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(data_dir=tmp, vectordb_mode="qdrant_memory")
            client = TestClient(app)

            # Create Azure BYOC tenant (no live tokens -> config_validated probe)
            res = client.post(
                "/v1/tenants",
                json={
                    "tenant_id": "contoso_az",
                    "display_name": "Contoso Azure BYOC",
                    "tenancy_tier": "siloed_byoc",
                    "storage_provider": "adls",
                    "compute_provider": "databricks",
                    "vectordb_provider": "azure_search",
                    "llm_provider": "azure_openai",
                    "secrets_provider": "azure_kv",
                    "provider_options": {
                        "storage_account": "contosoadls",
                        "container": "vdl-lake",
                        "databricks_host": "https://adb-123.azuredatabricks.net",
                        "azure_openai_endpoint": "https://contoso.openai.azure.com",
                        "azure_search_endpoint": "https://contoso.search.windows.net",
                        "key_vault_url": "https://contoso-kv.vault.azure.net",
                    },
                },
            )
            self.assertEqual(res.status_code, 200)

            probe = client.post("/v1/tenants/contoso_az/test-connection")
            self.assertEqual(probe.status_code, 200)
            pdata = probe.json()
            self.assertTrue(pdata["overall_ok"])
            self.assertEqual(pdata["checks"]["storage"]["mode"], "config_validated")
            self.assertIn("abfss://vdl-lake@contosoadls.dfs.core.windows.net", pdata["checks"]["storage"]["sample_uri"])

            # Create local Qdrant tenant & ingest CSV -> verify lakehouse stats + chunks explorer
            client.post("/v1/tenants", json={"tenant_id": "acme", "display_name": "Acme"})
            client.post(
                "/v1/tenants/acme/pipelines",
                json={"pipeline_id": "orders", "source_id": "erp", "modality": "structured"},
            )
            client.post(
                "/v1/tenants/acme/pipelines/orders/runs",
                json={"records": [{"id": "1", "item": "Delta Lake", "acl_tags": ["finance"]}]},
            )
            stats = client.get("/v1/tenants/acme/lakehouse/stats").json()
            self.assertEqual(stats["bronze_assets"], 1)
            self.assertEqual(stats["silver_active_docs"], 1)
            self.assertEqual(stats["gold_chunks"], 1)

            chunks = client.get("/v1/tenants/acme/lakehouse/chunks?q=Delta").json()
            self.assertEqual(chunks["count"], 1)
            self.assertIn("Delta Lake", chunks["chunks"][0]["chunk_text"])

        # Verify Azure Terraform files exist
        self.assertTrue((ROOT / "infra/azure/main.tf").is_file())
        self.assertTrue((ROOT / "infra/azure/variables.tf").is_file())
        self.assertTrue((ROOT / "infra/azure/outputs.tf").is_file())


if __name__ == "__main__":
    unittest.main()
