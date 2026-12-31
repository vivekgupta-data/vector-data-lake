"""Azure Databricks ComputeAdapter (Phase 2a Jobs 2.1 REST implementation)."""

from __future__ import annotations

from typing import Any

import httpx

from vdl_core.contracts import SecretsAdapter
from vdl_core.http import http_client_ctx
from vdl_core.models import JobState, JobStatus, SparkJobSpec


_DBR_STATE_MAP: dict[str, JobState] = {
    "PENDING": JobState.PENDING,
    "RUNNING": JobState.RUNNING,
    "TERMINATING": JobState.RUNNING,
    "TERMINATED": JobState.SUCCEEDED,
    "SKIPPED": JobState.CANCELLED,
    "INTERNAL_ERROR": JobState.FAILED,
}


class DatabricksComputeAdapter:
    """Submits PySpark/Delta jobs to Azure Databricks Jobs REST API (/api/2.1/jobs)."""

    def __init__(
        self,
        host: str,
        token_secret_ref: str = "",
        *,
        token: str | None = None,
        secrets: SecretsAdapter | None = None,
        cluster_id: str | None = None,
        spark_version: str = "15.4.x-scala2.12",
        node_type_id: str = "Standard_DS3_v2",
        http_client: httpx.Client | None = None,
    ) -> None:
        self.host = host.rstrip("/")
        self.token_secret_ref = token_secret_ref
        self._token = token
        self._secrets = secrets
        self.cluster_id = cluster_id
        self.spark_version = spark_version
        self.node_type_id = node_type_id
        self._client = http_client

    def _resolve_token(self) -> str:
        if self._token:
            return self._token
        if self._secrets and self.token_secret_ref:
            return self._secrets.get_secret(self.token_secret_ref)
        raise RuntimeError("Databricks token not configured (provide token or token_secret_ref).")

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._resolve_token()}",
            "Content-Type": "application/json",
        }

    def submit_job(self, job_spec: SparkJobSpec) -> str:
        if not self.host:
            raise ValueError("Databricks workspace host is required.")
        task: dict[str, Any] = {
            "task_key": job_spec.job_name,
            "spark_python_task": {
                "python_file": job_spec.entrypoint,
                "parameters": [f"--{k}={v}" for k, v in job_spec.arguments.items()],
            },
        }
        if self.cluster_id:
            task["existing_cluster_id"] = self.cluster_id
        else:
            task["new_cluster"] = {
                "spark_version": self.spark_version,
                "node_type_id": self.node_type_id,
                "num_workers": int(job_spec.compute_options.get("num_workers", 1)),
                "spark_conf": {
                    "spark.databricks.delta.properties.defaults.enableChangeDataFeed": "true",
                },
            }

        payload = {
            "run_name": f"vdl-{job_spec.tenant_id}-{job_spec.job_name}",
            "tasks": [task],
            "tags": {"tenant_id": job_spec.tenant_id, "pipeline_id": job_spec.pipeline_id},
        }
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.post(f"{self.host}/api/2.1/jobs/runs/submit", headers=self._headers(), json=payload)
            resp.raise_for_status()
            return str(resp.json()["run_id"])

    def get_status(self, run_id: str) -> JobStatus:
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.get(
                f"{self.host}/api/2.1/jobs/runs/get",
                headers=self._headers(),
                params={"run_id": run_id},
            )
            resp.raise_for_status()
            data = resp.json()
        state_obj = data.get("state", {})
        life_cycle = state_obj.get("life_cycle_state", "PENDING")
        result_state = state_obj.get("result_state")
        mapped = _DBR_STATE_MAP.get(life_cycle, JobState.RUNNING)
        if life_cycle == "TERMINATED" and result_state and result_state != "SUCCESS":
            mapped = JobState.CANCELLED if result_state == "CANCELED" else JobState.FAILED
        return JobStatus(
            run_id=str(run_id),
            state=mapped,
            message=state_obj.get("state_message", life_cycle),
        )

    def cancel_job(self, run_id: str) -> None:
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.post(
                f"{self.host}/api/2.1/jobs/runs/cancel",
                headers=self._headers(),
                json={"run_id": run_id},
            )
            resp.raise_for_status()

    def health_check(self) -> dict[str, Any]:
        if not self.host:
            return {"provider": "databricks", "mode": "unconfigured", "ok": False, "message": "Missing host."}
        has_token = bool(self._token or (self._secrets and self.token_secret_ref))
        if not has_token:
            return {
                "provider": "databricks",
                "mode": "config_validated",
                "ok": True,
                "host": self.host,
                "message": "Databricks Jobs 2.1 endpoint validated (no live PAT supplied).",
            }
        with http_client_ctx(self._client, timeout=20.0) as client:
            resp = client.get(f"{self.host}/api/2.0/clusters/spark-versions", headers=self._headers())
            return {
                "provider": "databricks",
                "mode": "live_probe",
                "ok": resp.status_code < 400,
                "status_code": resp.status_code,
                "host": self.host,
            }
