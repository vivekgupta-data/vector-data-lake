"""Shared lightweight Control Plane persistence & adapter runtime."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

# Ensure all independent processor modules self-register
import vdl_proc_image  # noqa: F401
import vdl_proc_semistructured  # noqa: F401
import vdl_proc_structured  # noqa: F401
import vdl_proc_text  # noqa: F401
import vdl_proc_video  # noqa: F401

from lakehouse.local_pipeline import LocalMedallionEngine
from vdl_compute_databricks import DatabricksComputeAdapter
from vdl_compute_glue import GlueComputeAdapter
from vdl_compute_local import LocalComputeAdapter
from vdl_core.factory import AdapterRegistry
from vdl_core.models import Modality, TenantConfig
from vdl_llm_azure_openai import AzureOpenAIAdapter
from vdl_llm_bedrock import BedrockLLMAdapter
from vdl_llm_mock import MockLLMEmbedAdapter
from vdl_secrets_azure_kv import AzureKeyVaultSecretsAdapter
from vdl_secrets_local import LocalSecretsAdapter
from vdl_storage_adls import ADLSStorageAdapter
from vdl_storage_local import LocalStorageAdapter
from vdl_storage_s3 import S3StorageAdapter
from vdl_vec_azure_search import AzureAISearchAdapter
from vdl_vec_qdrant import InMemoryVectorDBAdapter, QdrantVectorDBAdapter


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class PipelineDefinition(BaseModel):
    pipeline_id: str
    tenant_id: str
    source_id: str
    modality: Modality
    schedule: str | None = "@hourly"
    enabled: bool = True
    processor_config: dict[str, Any] = Field(default_factory=dict)
    created_at: str = Field(default_factory=_utc_iso)


class AgentDefinition(BaseModel):
    agent_id: str
    tenant_id: str
    name: str
    system_prompt: str = "You are a helpful enterprise data assistant. Answer strictly from retrieved context."
    vector_namespace: str = ""
    llm_model: str = "mock-chat-v1"
    top_k: int = 5
    default_acl_tags: list[str] = Field(default_factory=list)
    created_at: str = Field(default_factory=_utc_iso)


class ControlPlaneStore:
    """Lightweight SQLite store for tenants, pipelines, runs, agents, and API keys."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS tenants (
                    tenant_id TEXT PRIMARY KEY,
                    config_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pipelines (
                    tenant_id TEXT NOT NULL,
                    pipeline_id TEXT NOT NULL,
                    spec_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, pipeline_id)
                );
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    pipeline_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    result_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS agents (
                    agent_id TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    spec_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS api_keys (
                    key_hash TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    label TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    def upsert_tenant(self, cfg: TenantConfig) -> TenantConfig:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO tenants (tenant_id, config_json, created_at) VALUES (?, ?, ?)
                ON CONFLICT(tenant_id) DO UPDATE SET config_json = excluded.config_json
                """,
                (cfg.tenant_id, cfg.model_dump_json(), _utc_iso()),
            )
            conn.commit()
        return cfg

    def get_tenant(self, tenant_id: str) -> TenantConfig | None:
        with self._connect() as conn:
            row = conn.execute("SELECT config_json FROM tenants WHERE tenant_id = ?", (tenant_id,)).fetchone()
            return TenantConfig.model_validate_json(row["config_json"]) if row else None

    def list_tenants(self) -> list[TenantConfig]:
        with self._connect() as conn:
            rows = conn.execute("SELECT config_json FROM tenants ORDER BY created_at ASC").fetchall()
            return [TenantConfig.model_validate_json(r["config_json"]) for r in rows]

    def upsert_pipeline(self, pipe: PipelineDefinition) -> PipelineDefinition:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO pipelines (tenant_id, pipeline_id, spec_json, created_at) VALUES (?, ?, ?, ?)
                ON CONFLICT(tenant_id, pipeline_id) DO UPDATE SET spec_json = excluded.spec_json
                """,
                (pipe.tenant_id, pipe.pipeline_id, pipe.model_dump_json(), pipe.created_at),
            )
            conn.commit()
        return pipe

    def get_pipeline(self, tenant_id: str, pipeline_id: str) -> PipelineDefinition | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT spec_json FROM pipelines WHERE tenant_id = ? AND pipeline_id = ?",
                (tenant_id, pipeline_id),
            ).fetchone()
            return PipelineDefinition.model_validate_json(row["spec_json"]) if row else None

    def list_pipelines(self, tenant_id: str) -> list[PipelineDefinition]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT spec_json FROM pipelines WHERE tenant_id = ? ORDER BY created_at ASC",
                (tenant_id,),
            ).fetchall()
            return [PipelineDefinition.model_validate_json(r["spec_json"]) for r in rows]

    def record_run(self, run_id: str, tenant_id: str, pipeline_id: str, status: str, result: dict[str, Any]) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO pipeline_runs (run_id, tenant_id, pipeline_id, status, result_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (run_id, tenant_id, pipeline_id, status, json.dumps(result), _utc_iso()),
            )
            conn.commit()

    def list_runs(self, tenant_id: str, limit: int = 25) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT run_id, tenant_id, pipeline_id, status, result_json, created_at
                FROM pipeline_runs WHERE tenant_id = ?
                ORDER BY created_at DESC LIMIT ?
                """,
                (tenant_id, limit),
            ).fetchall()
            return [
                {
                    "run_id": r["run_id"],
                    "tenant_id": r["tenant_id"],
                    "pipeline_id": r["pipeline_id"],
                    "status": r["status"],
                    "result": json.loads(r["result_json"]),
                    "created_at": r["created_at"],
                }
                for r in rows
            ]

    def upsert_agent(self, agent: AgentDefinition) -> AgentDefinition:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO agents (agent_id, tenant_id, spec_json, created_at) VALUES (?, ?, ?, ?)
                ON CONFLICT(agent_id) DO UPDATE SET spec_json = excluded.spec_json
                """,
                (agent.agent_id, agent.tenant_id, agent.model_dump_json(), agent.created_at),
            )
            conn.commit()
        return agent

    def get_agent(self, agent_id: str) -> AgentDefinition | None:
        with self._connect() as conn:
            row = conn.execute("SELECT spec_json FROM agents WHERE agent_id = ?", (agent_id,)).fetchone()
            return AgentDefinition.model_validate_json(row["spec_json"]) if row else None

    def list_agents(self, tenant_id: str) -> list[AgentDefinition]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT spec_json FROM agents WHERE tenant_id = ? ORDER BY created_at ASC",
                (tenant_id,),
            ).fetchall()
            return [AgentDefinition.model_validate_json(r["spec_json"]) for r in rows]

    def create_api_key(self, tenant_id: str, label: str = "default") -> str:
        raw_key = f"vdl_{tenant_id}_{secrets.token_urlsafe(24)}"
        key_hash = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO api_keys (key_hash, tenant_id, label, created_at) VALUES (?, ?, ?, ?)",
                (key_hash, tenant_id, label, _utc_iso()),
            )
            conn.commit()
        return raw_key

    def resolve_api_key(self, raw_key: str) -> str | None:
        key_hash = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
        with self._connect() as conn:
            row = conn.execute("SELECT tenant_id FROM api_keys WHERE key_hash = ?", (key_hash,)).fetchone()
            return str(row["tenant_id"]) if row else None


class PlatformRuntime:
    """Wires Control Plane, Lakehouse Medallion engine, and AdapterRegistry."""

    def __init__(
        self,
        data_dir: str | Path = "./data",
        vectordb_mode: str = "qdrant_memory",  # "qdrant_memory" | "qdrant_url" | "inmemory"
        qdrant_url: str | None = None,
    ) -> None:
        self.data_dir = Path(data_dir).resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.store = ControlPlaneStore(self.data_dir / "control_plane.db")
        self.local_storage = LocalStorageAdapter(self.data_dir / "lake_storage")
        self.engine = LocalMedallionEngine(self.data_dir / "lakehouse_state.db", self.local_storage)

        # Shared singleton local instances so prototype state persists across requests
        self._compute_local = LocalComputeAdapter()
        self._secrets_local = LocalSecretsAdapter()
        self._llm_mock = MockLLMEmbedAdapter(dim=16)

        if vectordb_mode == "inmemory":
            self._qdrant_adapter: Any = InMemoryVectorDBAdapter()
        elif vectordb_mode == "qdrant_url":
            self._qdrant_adapter = QdrantVectorDBAdapter(
                url=qdrant_url or os.getenv("QDRANT_URL", "http://localhost:6333"),
                api_key=os.getenv("QDRANT_API_KEY") or None,
                in_memory=False,
            )
        else:
            self._qdrant_adapter = QdrantVectorDBAdapter(in_memory=True)

        self._inmemory_vec = InMemoryVectorDBAdapter()

        self.registry = AdapterRegistry()
        self.registry.register("storage", "local", lambda t: self.local_storage)
        self.registry.register(
            "storage",
            "adls",
            lambda t: ADLSStorageAdapter(
                storage_account=str(t.provider_options.get("storage_account", "vdlacct")),
                container=str(t.provider_options.get("container", "vdl-lake")),
                sas_token=t.provider_options.get("adls_sas_token"),
            ),
        )
        self.registry.register(
            "storage",
            "s3",
            lambda t: S3StorageAdapter(
                bucket=str(t.provider_options.get("s3_bucket", "vdl-lake")),
                region=str(t.provider_options.get("aws_region", "us-east-1")),
            ),
        )
        self.registry.register("compute", "local", lambda t: self._compute_local)
        self.registry.register(
            "compute",
            "databricks",
            lambda t: DatabricksComputeAdapter(
                host=str(t.provider_options.get("databricks_host", "")),
                token_secret_ref=str(t.provider_options.get("databricks_token_ref", "")),
                token=t.provider_options.get("databricks_token"),
                secrets=self._secrets_local,
            ),
        )
        self.registry.register(
            "compute",
            "glue",
            lambda t: GlueComputeAdapter(
                region=str(t.provider_options.get("aws_region", "us-east-1")),
                role_arn=str(t.provider_options.get("glue_role_arn", "")),
            ),
        )
        self.registry.register("vectordb", "qdrant", lambda t: self._qdrant_adapter)
        self.registry.register("vectordb", "inmemory", lambda t: self._inmemory_vec)
        self.registry.register(
            "vectordb",
            "azure_search",
            lambda t: AzureAISearchAdapter(
                endpoint=str(t.provider_options.get("azure_search_endpoint", "")),
                api_key_secret_ref=str(t.provider_options.get("azure_search_key_ref", "")),
                api_key=t.provider_options.get("azure_search_key"),
                secrets=self._secrets_local,
            ),
        )
        self.registry.register("llm", "mock", lambda t: self._llm_mock)
        self.registry.register(
            "llm",
            "azure_openai",
            lambda t: AzureOpenAIAdapter(
                endpoint=str(t.provider_options.get("azure_openai_endpoint", "")),
                api_key_secret_ref=str(t.provider_options.get("azure_openai_key_ref", "")),
                api_key=t.provider_options.get("azure_openai_key"),
                secrets=self._secrets_local,
            ),
        )
        self.registry.register(
            "llm",
            "bedrock",
            lambda t: BedrockLLMAdapter(
                region=str(t.provider_options.get("aws_region", "us-east-1")),
            ),
        )
        self.registry.register("secrets", "local", lambda t: self._secrets_local)
        self.registry.register(
            "secrets",
            "azure_kv",
            lambda t: AzureKeyVaultSecretsAdapter(
                vault_url=str(t.provider_options.get("key_vault_url", "")),
            ),
        )
