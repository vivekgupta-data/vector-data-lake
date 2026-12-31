"""AWS Glue ComputeAdapter skeleton (Phase 2b multi-cloud parity)."""

from __future__ import annotations

from typing import Any

from vdl_core.models import JobStatus, SparkJobSpec


class GlueComputeAdapter:
    def __init__(self, region: str = "us-east-1", role_arn: str = "") -> None:
        self.region = region
        self.role_arn = role_arn

    def submit_job(self, job_spec: SparkJobSpec) -> str:
        raise NotImplementedError("GlueComputeAdapter.submit_job planned for Phase 2b.")

    def get_status(self, run_id: str) -> JobStatus:
        raise NotImplementedError("GlueComputeAdapter.get_status planned for Phase 2b.")

    def cancel_job(self, run_id: str) -> None:
        raise NotImplementedError("GlueComputeAdapter.cancel_job planned for Phase 2b.")

    def health_check(self) -> dict[str, Any]:
        return {
            "provider": "glue",
            "mode": "config_validated",
            "ok": bool(self.region),
            "region": self.region,
            "message": "AWS Glue skeleton validated (Phase 2b target after Azure).",
        }
