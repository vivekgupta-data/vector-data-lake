"""End-to-end Phase 1 Vertical Slice integration tests.

Tests the full stack with FastAPI TestClient + QdrantVectorDBAdapter(in_memory=True):
1. Structured CSV upload -> Bronze -> Silver MERGE -> Gold CDF -> Qdrant -> Agent /ask & /stream SSE
2. Semi-structured JSON + XML upload -> Agent retrieval & citations
3. Upsert & shrink orphan chunk cleanup (10 chunks -> 1 chunk deletes 9 orphan vectors)
4. ACL-only metadata patch (zero re-embedding) + soft-delete removal
5. Multi-tenant isolation (Pooled & BYOC tenants cannot access each other's agents or vectors)
6. Airflow Dynamic DAG Factory 6-stage topology + concurrency pool check
7. Blue-green zero-downtime re-indexing into a new Qdrant namespace
"""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
for p in [
    ROOT / "packages/core",
    ROOT / "packages/adapters/storage/vdl_storage_local",
    ROOT / "packages/adapters/compute/vdl_compute_local",
    ROOT / "packages/adapters/vectordb/vdl_vec_qdrant",
    ROOT / "packages/adapters/llm/vdl_llm_mock",
    ROOT / "packages/adapters/secrets/vdl_secrets_local",
    ROOT / "packages/adapters/storage/vdl_storage_adls",
    ROOT / "packages/adapters/compute/vdl_compute_databricks",
    ROOT / "packages/adapters/llm/vdl_llm_azure_openai",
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

from orchestration.dags.dag_factory import PipelineSpec, build_pipeline_dag_spec
from services.app import create_app
from vdl_core.models import Modality, TenancyTier, TenantConfig


class TestPhase1VerticalSlice(unittest.TestCase):
    def test_airflow_dag_factory_six_stage_topology(self) -> None:
        tenant = TenantConfig(tenant_id="acme", display_name="Acme Corp")
        dag = build_pipeline_dag_spec(
            PipelineSpec(
                pipeline_id="orders_csv",
                tenant=tenant,
                source_id="erp",
                modality=Modality.STRUCTURED,
            )
        )
        self.assertEqual(dag.dag_id, "vdl__acme__orders_csv__structured")
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.concurrency_pool, "vdl_pool_acme_structured")
        self.assertEqual(len(dag.task_ids), 6)
        self.assertEqual(
            dag.task_ids,
            [
                "check_quota_and_source",
                "bronze_ingest",
                "silver_transform_structured",
                "gold_chunk_publish",
                "vector_cdf_sync",
                "emit_metering_and_lineage",
            ],
        )

    def test_full_vertical_slice_qdrant_upsert_orphan_acl_and_rag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(data_dir=tmp, vectordb_mode="qdrant_memory")
            client = TestClient(app)

            # 1. Create two tenants: Pooled (acme) & BYOC (contoso)
            r = client.post(
                "/v1/tenants",
                json={"tenant_id": "acme", "display_name": "Acme Corp", "tenancy_tier": "pooled"},
            )
            self.assertEqual(r.status_code, 200)
            r2 = client.post(
                "/v1/tenants",
                json={
                    "tenant_id": "contoso",
                    "display_name": "Contoso Ltd",
                    "tenancy_tier": "siloed_byoc",
                },
            )
            self.assertEqual(r2.status_code, 200)

            # Issue scoped API key for acme
            key_res = client.post("/v1/tenants/acme/api-keys", json={"label": "plugin-test"})
            self.assertEqual(key_res.status_code, 200)
            acme_key = key_res.json()["api_key"]

            # 2. Create Structured & Semi-Structured pipelines (image/video rejected cleanly)
            p_struct = client.post(
                "/v1/tenants/acme/pipelines",
                json={
                    "pipeline_id": "orders_csv",
                    "source_id": "erp",
                    "modality": "structured",
                    "processor_config": {"primary_key": "id"},
                },
            )
            self.assertEqual(p_struct.status_code, 200)

            p_semi = client.post(
                "/v1/tenants/acme/pipelines",
                json={
                    "pipeline_id": "events_semi",
                    "source_id": "telemetry",
                    "modality": "semi_structured",
                    "processor_config": {"id_field": "id", "max_chars": 60, "overlap_chars": 0},
                },
            )
            self.assertEqual(p_semi.status_code, 200)

            p_img = client.post(
                "/v1/tenants/acme/pipelines",
                json={"pipeline_id": "img_pipe", "source_id": "cam", "modality": "image"},
            )
            self.assertEqual(p_img.status_code, 400)

            # 3. Upload CSV to Structured pipeline
            csv_bytes = (
                b"id,customer,product,revenue,acl_tags\n"
                b"ORD-1,Northwind,Delta Lake License,12500,finance\n"
                b"ORD-2,Fabrikam,Support Tier,4200,support\n"
            )
            up_csv = client.post(
                "/v1/tenants/acme/pipelines/orders_csv/upload",
                files={"file": ("orders.csv", csv_bytes, "text/csv")},
            )
            self.assertEqual(up_csv.status_code, 200)
            stats_csv = up_csv.json()["stats"]
            self.assertEqual(stats_csv["silver_inserted"], 2)
            self.assertEqual(stats_csv["vectors_upserted"], 2)

            # 4. Upload XML to Semi-Structured pipeline (long text -> multiple chunks)
            xml_bytes = (
                b"<events><event><id>EVT-1</id>"
                b"<summary>" + (b"latency spike in eastus cluster " * 8) + b"</summary>"
                b"</event></events>"
            )
            up_xml = client.post(
                "/v1/tenants/acme/pipelines/events_semi/upload",
                files={"file": ("events.xml", xml_bytes, "application/xml")},
                data={"acl_tags": "ops"},
            )
            self.assertEqual(up_xml.status_code, 200)
            initial_xml_chunks = up_xml.json()["stats"]["vectors_upserted"]
            self.assertGreater(initial_xml_chunks, 2)

            # 5. Upsert + SHRINK test: update EVT-1 to short text -> must delete orphan chunks!
            short_json = json.dumps([{"id": "EVT-1", "summary": "healthy", "acl_tags": ["ops"]}]).encode("utf-8")
            up_shrink = client.post(
                "/v1/tenants/acme/pipelines/events_semi/upload",
                files={"file": ("events.json", short_json, "application/json")},
            )
            self.assertEqual(up_shrink.status_code, 200)
            shrink_stats = up_shrink.json()["stats"]
            self.assertEqual(shrink_stats["silver_updated"], 1)
            self.assertEqual(shrink_stats["gold_orphans_deleted"], initial_xml_chunks - 1)
            self.assertEqual(shrink_stats["vectors_deleted"], initial_xml_chunks - 1)

            # 6. ACL-only metadata patch (text identical -> 0 re-embeddings, 1 vector patch!)
            acl_only = client.post(
                "/v1/tenants/acme/pipelines/events_semi/runs",
                json={
                    "records": [{"id": "EVT-1", "summary": "healthy", "acl_tags": ["sre_lead"]}],
                    "raw_filename": "acl_update.json",
                },
            )
            self.assertEqual(acl_only.status_code, 200)
            acl_stats = acl_only.json()["stats"]
            self.assertEqual(acl_stats["silver_acl_patched"], 1)
            self.assertEqual(acl_stats["vectors_upserted"], 0)
            self.assertEqual(acl_stats["vectors_patched"], 1)

            # 7. Deploy Agent for acme & query via /ask and /stream SSE
            ag = client.post(
                "/v1/tenants/acme/agents",
                json={"agent_id": "acme_bot", "name": "Acme Copilot"},
            )
            self.assertEqual(ag.status_code, 200)

            ask_res = client.post(
                "/v1/agents/acme_bot/ask",
                headers={"X-API-Key": acme_key},
                json={"prompt": "What did Northwind buy?", "acl_tags": ["finance"]},
            )
            self.assertEqual(ask_res.status_code, 200)
            body = ask_res.json()
            self.assertGreaterEqual(len(body["citations"]), 1)
            self.assertTrue(any("Northwind" in c["snippet"] for c in body["citations"]))

            stream_res = client.post(
                "/v1/agents/acme_bot/stream",
                headers={"X-API-Key": acme_key},
                json={"prompt": "Summarize cluster status", "acl_tags": ["sre_lead"]},
            )
            self.assertEqual(stream_res.status_code, 200)
            self.assertIn("event: token", stream_res.text)
            self.assertIn("event: done", stream_res.text)

            # 8. Cross-tenant isolation: contoso cannot call acme's agent
            cross = client.post(
                "/v1/agents/acme_bot/ask",
                headers={"X-Tenant-Id": "contoso"},
                json={"prompt": "Steal acme data"},
            )
            self.assertEqual(cross.status_code, 404)

            # 9. Soft-delete ORD-1 -> removed from Vector DB search
            del_run = client.post(
                "/v1/tenants/acme/pipelines/orders_csv/runs",
                json={
                    "records": [{"id": "ORD-1", "is_deleted": True}],
                    "raw_filename": "delete_ord1.json",
                },
            )
            self.assertEqual(del_run.status_code, 200)
            self.assertEqual(del_run.json()["stats"]["silver_deleted"], 1)
            self.assertEqual(del_run.json()["stats"]["vectors_deleted"], 1)

            ret_after_del = client.post(
                "/v1/retrieve",
                headers={"X-API-Key": acme_key},
                json={"query": "Northwind Delta Lake License", "acl_tags": ["finance"]},
            )
            self.assertEqual(ret_after_del.status_code, 200)
            self.assertFalse(any("Northwind" in h["text"] for h in ret_after_del.json()["hits"]))

            # 10. Blue-green re-index into new Qdrant namespace
            reidx = client.post(
                "/v1/tenants/acme/reindex",
                json={"target_namespace": "t_acme_v2", "bind_agents": True},
            )
            self.assertEqual(reidx.status_code, 200)
            self.assertEqual(reidx.json()["chunks_reindexed"], 2)  # ORD-2 + EVT-1


if __name__ == "__main__":
    unittest.main()
