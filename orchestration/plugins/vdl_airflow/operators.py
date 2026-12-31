"""Cloud-agnostic Airflow operator dispatching Spark/Python jobs via AdapterRegistry."""

from __future__ import annotations

from typing import Any

from vdl_core.factory import AdapterRegistry
from vdl_core.models import Modality, SparkJobSpec, TenantConfig

try:
    from airflow.models import BaseOperator as _AirflowBaseOperator  # type: ignore[import-not-found]
except ImportError:  # Lightweight fallback when Airflow is not installed locally
    class _AirflowBaseOperator:  # type: ignore[no-redef]
        def __init__(self, task_id: str, **kwargs: Any) -> None:
            self.task_id = task_id
            self.pool = kwargs.get("pool", "default_pool")
            self.retries = kwargs.get("retries", 0)
            self.downstream_task_ids: list[str] = []

        def set_downstream(self, other: _AirflowBaseOperator) -> None:
            self.downstream_task_ids.append(other.task_id)

        def __rshift__(self, other: _AirflowBaseOperator) -> _AirflowBaseOperator:
            self.set_downstream(other)
            return other


class VDLComputeOperator(_AirflowBaseOperator):
    """Submits a VDL stage job to the tenant's configured ComputeAdapter."""

    def __init__(
        self,
        *,
        task_id: str,
        tenant_config: TenantConfig,
        pipeline_id: str,
        stage_name: str,
        entrypoint: str,
        modality: Modality | None = None,
        registry: AdapterRegistry | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.tenant_config = tenant_config
        self.pipeline_id = pipeline_id
        self.stage_name = stage_name
        self.entrypoint = entrypoint
        self.modality = modality
        self.registry = registry

    def execute(self, context: dict[str, Any] | None = None) -> str:
        if self.registry is None:
            raise RuntimeError("AdapterRegistry must be provided to execute VDLComputeOperator")
        compute = self.registry.get_compute(self.tenant_config)
        spec = SparkJobSpec(
            tenant_id=self.tenant_config.tenant_id,
            pipeline_id=self.pipeline_id,
            job_name=f"{self.pipeline_id}__{self.stage_name}",
            entrypoint=self.entrypoint,
            modality=self.modality,
            arguments={"stage": self.stage_name},
        )
        return compute.submit_job(spec)
