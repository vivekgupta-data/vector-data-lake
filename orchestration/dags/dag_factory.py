"""Metadata-driven Apache Airflow Dynamic DAG Factory.

Builds the standardized 6-stage pipeline topology per (tenant_id, pipeline_id):
1. check_quota_and_source
2. bronze_ingest
3. silver_transform_<modality>
4. gold_chunk_publish
5. vector_cdf_sync
6. emit_metering_and_lineage
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from orchestration.plugins.vdl_airflow.operators import VDLComputeOperator
from vdl_core.models import Modality, TenantConfig


@dataclass(frozen=True)
class PipelineSpec:
    pipeline_id: str
    tenant: TenantConfig
    source_id: str
    modality: Modality
    schedule: str | None = "@hourly"
    enabled: bool = True
    processor_config: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class GeneratedDAGSpec:
    dag_id: str
    schedule: str | None
    max_active_runs: int
    concurrency_pool: str
    task_ids: list[str]
    edges: list[tuple[str, str]]
    tasks: dict[str, VDLComputeOperator]


def build_pipeline_dag_spec(spec: PipelineSpec) -> GeneratedDAGSpec:
    """Create the deterministic 6-stage DAG spec & operators for any tenant pipeline."""
    tid = spec.tenant.tenant_id
    pid = spec.pipeline_id
    mod = spec.modality.value
    dag_id = f"vdl__{tid}__{pid}__{mod}"
    pool_name = f"vdl_pool_{tid}_{mod}"

    stages: list[tuple[str, str]] = [
        ("check_quota_and_source", "services/control_plane_api/checks.py"),
        ("bronze_ingest", "lakehouse/jobs/bronze_ingest.py"),
        (f"silver_transform_{mod}", "lakehouse/jobs/silver_transform.py"),
        ("gold_chunk_publish", "lakehouse/jobs/gold_chunk_publish.py"),
        ("vector_cdf_sync", "lakehouse/jobs/vector_sync_cdf.py"),
        ("emit_metering_and_lineage", "services/metering_worker/emit.py"),
    ]

    tasks: dict[str, VDLComputeOperator] = {}
    task_ids: list[str] = []
    for stage_name, entrypoint in stages:
        op = VDLComputeOperator(
            task_id=stage_name,
            tenant_config=spec.tenant,
            pipeline_id=pid,
            stage_name=stage_name,
            entrypoint=entrypoint,
            modality=spec.modality,
            pool=pool_name,
            retries=3,
        )
        tasks[stage_name] = op
        task_ids.append(stage_name)

    edges: list[tuple[str, str]] = []
    for i in range(len(task_ids) - 1):
        src, dst = task_ids[i], task_ids[i + 1]
        tasks[src] >> tasks[dst]
        edges.append((src, dst))

    return GeneratedDAGSpec(
        dag_id=dag_id,
        schedule=spec.schedule,
        max_active_runs=1,  # Serialize writes per (tenant_id, modality)
        concurrency_pool=pool_name,
        task_ids=task_ids,
        edges=edges,
        tasks=tasks,
    )


def register_airflow_dags(pipeline_specs: list[PipelineSpec]) -> dict[str, Any]:
    """Build real Airflow DAG objects when running inside an Airflow scheduler."""
    try:
        from airflow import DAG  # type: ignore[import-not-found]
        from airflow.utils.dates import days_ago  # type: ignore[import-not-found]
    except ImportError:
        return {}

    dags: dict[str, Any] = {}
    for spec in pipeline_specs:
        if not spec.enabled:
            continue
        gen = build_pipeline_dag_spec(spec)
        with DAG(
            dag_id=gen.dag_id,
            schedule=gen.schedule,
            start_date=days_ago(1),
            catchup=False,
            max_active_runs=gen.max_active_runs,
            default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
            tags=["vdl", spec.tenant.tenant_id, spec.modality.value],
        ) as dag:
            build_pipeline_dag_spec(spec)
            dags[gen.dag_id] = dag
    return dags
