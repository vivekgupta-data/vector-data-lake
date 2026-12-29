"""Lightweight local ComputeAdapter for Phase 0 contract testing."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from vdl_core.models import JobState, JobStatus, SparkJobSpec


class LocalComputeAdapter:
    """Tracks submitted jobs in memory (replaced by local SparkSubmit in Phase 1)."""

    def __init__(self) -> None:
        self._jobs: dict[str, JobStatus] = {}
        self.submitted_specs: dict[str, SparkJobSpec] = {}

    def submit_job(self, job_spec: SparkJobSpec) -> str:
        run_id = f"local-{uuid.uuid4().hex[:12]}"
        self.submitted_specs[run_id] = job_spec
        self._jobs[run_id] = JobStatus(
            run_id=run_id,
            state=JobState.SUCCEEDED,
            message=f"Queued locally: {job_spec.job_name}",
            finished_at=datetime.now(timezone.utc),
        )
        return run_id

    def get_status(self, run_id: str) -> JobStatus:
        if run_id not in self._jobs:
            raise KeyError(f"Unknown run_id: {run_id}")
        return self._jobs[run_id]

    def cancel_job(self, run_id: str) -> None:
        if run_id not in self._jobs:
            raise KeyError(f"Unknown run_id: {run_id}")
        status = self._jobs[run_id]
        self._jobs[run_id] = status.model_copy(
            update={
                "state": JobState.CANCELLED,
                "message": "Cancelled locally",
                "finished_at": datetime.now(timezone.utc),
            }
        )
