"""Azure Databricks ComputeAdapter skeleton (Phase 2a primary cloud target)."""

from __future__ import annotations

from vdl_core.models import JobStatus, SparkJobSpec


class DatabricksComputeAdapter:
    """Placeholder implementing ComputeAdapter for Azure Databricks Jobs API."""

    def __init__(self, host: str, token_secret_ref: str) -> None:
        self.host = host
        self.token_secret_ref = token_secret_ref

    def submit_job(self, job_spec: SparkJobSpec) -> str:
        raise NotImplementedError("DatabricksComputeAdapter.submit_job planned for Phase 2a.")

    def get_status(self, run_id: str) -> JobStatus:
        raise NotImplementedError("DatabricksComputeAdapter.get_status planned for Phase 2a.")

    def cancel_job(self, run_id: str) -> None:
        raise NotImplementedError("DatabricksComputeAdapter.cancel_job planned for Phase 2a.")
