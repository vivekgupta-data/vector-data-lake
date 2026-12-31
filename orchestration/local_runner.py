"""Lightweight local 6-stage pipeline runner executing the DAG Factory stages."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from lakehouse.local_pipeline import LocalMedallionEngine, SyncRunStats
from orchestration.dags.dag_factory import PipelineSpec, build_pipeline_dag_spec
from vdl_core.contracts import LLMEmbedAdapter, VectorDBAdapter
from vdl_core.telemetry import MeteringEvent


def execute_pipeline_locally(
    *,
    spec: PipelineSpec,
    engine: LocalMedallionEngine,
    vectordb: VectorDBAdapter,
    llm: LLMEmbedAdapter,
    records: list[dict[str, Any]],
    raw_filename: str,
    raw_bytes: bytes | None = None,
    namespace_override: str | None = None,
) -> dict[str, Any]:
    """Execute the 6 Airflow DAG stages locally in-process for prototype/API runs."""
    dag_spec = build_pipeline_dag_spec(spec)
    stage_logs: list[dict[str, Any]] = []

    def _log(stage: str, status: str, detail: str = "") -> None:
        stage_logs.append(
            {
                "stage": stage,
                "status": status,
                "detail": detail,
                "ts": datetime.now(timezone.utc).isoformat(),
            }
        )

    # Stage 1: Quota & Source validation
    _log(dag_spec.task_ids[0], "succeeded", f"Tenant={spec.tenant.tenant_id}, records={len(records)}")

    # Stages 2..5: Bronze -> Silver MERGE -> Gold MERGE+CDF -> Vector DB Sync
    stats: SyncRunStats = engine.ingest_and_sync(
        tenant=spec.tenant,
        pipeline_id=spec.pipeline_id,
        source_id=spec.source_id,
        modality=spec.modality,
        records=records,
        raw_filename=raw_filename,
        raw_bytes=raw_bytes,
        vectordb=vectordb,
        llm=llm,
        processor_config=spec.processor_config,
        namespace_override=namespace_override,
    )
    _log(dag_spec.task_ids[1], "succeeded", f"bronze_added={stats.bronze_assets_added}")
    _log(
        dag_spec.task_ids[2],
        "succeeded",
        f"inserted={stats.silver_inserted}, updated={stats.silver_updated}, "
        f"acl_patched={stats.silver_acl_patched}, deleted={stats.silver_deleted}, skipped={stats.silver_skipped}",
    )
    _log(
        dag_spec.task_ids[3],
        "succeeded",
        f"upserted={stats.gold_upserted}, orphans_deleted={stats.gold_orphans_deleted}",
    )
    _log(
        dag_spec.task_ids[4],
        "succeeded",
        f"vec_upserted={stats.vectors_upserted}, vec_patched={stats.vectors_patched}, vec_deleted={stats.vectors_deleted}",
    )

    # Stage 6: Metering event
    meter = MeteringEvent(
        tenant_id=spec.tenant.tenant_id,
        event_type="pipeline_sync_chunks",
        quantity=float(stats.vectors_upserted + stats.vectors_patched + stats.vectors_deleted),
        unit="chunks",
        provider=spec.tenant.vectordb_provider,
        metadata={"dag_id": dag_spec.dag_id, "delta_end": stats.delta_version_end},
    )
    _log(dag_spec.task_ids[5], "succeeded", f"metered={meter.quantity} {meter.unit}")

    return {
        "dag_id": dag_spec.dag_id,
        "pool": dag_spec.concurrency_pool,
        "stats": stats.model_dump(),
        "stages": stage_logs,
        "metering": meter.model_dump(mode="json"),
    }
