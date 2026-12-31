"""Control Plane API router (tenants, pipelines, uploads, runs, agents, API keys)."""

from __future__ import annotations

import time
import uuid
from typing import Any

from fastapi import APIRouter, File, Form, HTTPException, Request, UploadFile
from pydantic import BaseModel, Field

from orchestration.dags.dag_factory import PipelineSpec, build_pipeline_dag_spec
from orchestration.local_runner import execute_pipeline_locally
from services.shared.runtime import AgentDefinition, PipelineDefinition, PlatformRuntime
from vdl_core.base_processor import list_processors
from vdl_core.models import Modality, TenancyTier, TenantConfig
from vdl_proc_semistructured import parse_semistructured_bytes
from vdl_proc_structured import parse_structured_bytes


class CreateTenantRequest(BaseModel):
    tenant_id: str
    display_name: str
    tenancy_tier: TenancyTier = TenancyTier.POOLED
    storage_provider: str = "local"
    compute_provider: str = "local"
    vectordb_provider: str = "qdrant"
    llm_provider: str = "mock"
    secrets_provider: str = "local"
    storage_root: str = ""
    vector_namespace: str = ""
    embedding_model: str = "mock-embed-v1"
    embedding_dim: int = 16
    chat_model: str = "mock-chat-v1"
    kms_key_ref: str | None = None
    provider_options: dict[str, Any] = Field(default_factory=dict)


class CreatePipelineRequest(BaseModel):
    pipeline_id: str
    source_id: str
    modality: Modality
    schedule: str | None = "@hourly"
    processor_config: dict[str, Any] = Field(default_factory=dict)


class TriggerBatchRunRequest(BaseModel):
    records: list[dict[str, Any]]
    raw_filename: str = "batch_payload.json"


class CreateAgentRequest(BaseModel):
    agent_id: str
    name: str
    system_prompt: str = "Answer strictly from the retrieved enterprise context and cite sources."
    vector_namespace: str = ""
    llm_model: str = "mock-chat-v1"
    top_k: int = 5
    default_acl_tags: list[str] = Field(default_factory=list)


class ReindexRequest(BaseModel):
    target_namespace: str
    bind_agents: bool = True


class CreateApiKeyRequest(BaseModel):
    label: str = "default"


def _rt(request: Request) -> PlatformRuntime:
    return request.app.state.runtime  # type: ignore[no-any-return]


def _require_tenant(rt: PlatformRuntime, tenant_id: str) -> TenantConfig:
    tenant = rt.store.get_tenant(tenant_id)
    if tenant is None:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found")
    return tenant


router = APIRouter(prefix="/v1", tags=["control-plane"])


@router.get("/health")
def health(request: Request) -> dict[str, Any]:
    rt = _rt(request)
    return {
        "status": "ok",
        "processors": list_processors(),
        "providers": rt.registry.list_providers(),
    }


@router.get("/providers")
def get_providers(request: Request) -> dict[str, Any]:
    rt = _rt(request)
    return {"providers": rt.registry.list_providers(), "processors": list_processors()}


@router.post("/tenants", response_model=TenantConfig)
def create_tenant(body: CreateTenantRequest, request: Request) -> TenantConfig:
    rt = _rt(request)
    cfg = TenantConfig(**body.model_dump())
    return rt.store.upsert_tenant(cfg)


@router.get("/tenants", response_model=list[TenantConfig])
def list_tenants(request: Request) -> list[TenantConfig]:
    return _rt(request).store.list_tenants()


@router.get("/tenants/{tenant_id}", response_model=TenantConfig)
def get_tenant(tenant_id: str, request: Request) -> TenantConfig:
    return _require_tenant(_rt(request), tenant_id)


@router.post("/tenants/{tenant_id}/api-keys")
def create_api_key(tenant_id: str, body: CreateApiKeyRequest, request: Request) -> dict[str, str]:
    rt = _rt(request)
    _require_tenant(rt, tenant_id)
    raw_key = rt.store.create_api_key(tenant_id, label=body.label)
    return {"tenant_id": tenant_id, "label": body.label, "api_key": raw_key}


@router.post("/tenants/{tenant_id}/pipelines")
def create_pipeline(tenant_id: str, body: CreatePipelineRequest, request: Request) -> dict[str, Any]:
    rt = _rt(request)
    tenant = _require_tenant(rt, tenant_id)
    if body.modality in (Modality.IMAGE, Modality.VIDEO):
        raise HTTPException(
            status_code=400,
            detail=f"Modality '{body.modality.value}' is a Phase 0 skeleton; Phase 1 supports structured & semi_structured.",
        )
    pipe = PipelineDefinition(
        pipeline_id=body.pipeline_id,
        tenant_id=tenant_id,
        source_id=body.source_id,
        modality=body.modality,
        schedule=body.schedule,
        processor_config=body.processor_config,
    )
    rt.store.upsert_pipeline(pipe)
    dag_spec = build_pipeline_dag_spec(
        PipelineSpec(
            pipeline_id=pipe.pipeline_id,
            tenant=tenant,
            source_id=pipe.source_id,
            modality=pipe.modality,
            schedule=pipe.schedule,
            processor_config=pipe.processor_config,
        )
    )
    return {
        "pipeline": pipe.model_dump(),
        "airflow_dag": {
            "dag_id": dag_spec.dag_id,
            "pool": dag_spec.concurrency_pool,
            "max_active_runs": dag_spec.max_active_runs,
            "tasks": dag_spec.task_ids,
        },
    }


@router.get("/tenants/{tenant_id}/pipelines", response_model=list[PipelineDefinition])
def list_pipelines(tenant_id: str, request: Request) -> list[PipelineDefinition]:
    rt = _rt(request)
    _require_tenant(rt, tenant_id)
    return rt.store.list_pipelines(tenant_id)


@router.post("/tenants/{tenant_id}/pipelines/{pipeline_id}/runs")
def trigger_batch_run(
    tenant_id: str, pipeline_id: str, body: TriggerBatchRunRequest, request: Request
) -> dict[str, Any]:
    rt = _rt(request)
    tenant = _require_tenant(rt, tenant_id)
    pipe = rt.store.get_pipeline(tenant_id, pipeline_id)
    if pipe is None:
        raise HTTPException(status_code=404, detail=f"Pipeline '{pipeline_id}' not found")

    spec = PipelineSpec(
        pipeline_id=pipe.pipeline_id,
        tenant=tenant,
        source_id=pipe.source_id,
        modality=pipe.modality,
        schedule=pipe.schedule,
        processor_config=pipe.processor_config,
    )
    result = execute_pipeline_locally(
        spec=spec,
        engine=rt.engine,
        vectordb=rt.registry.get_vectordb(tenant),
        llm=rt.registry.get_llm(tenant),
        records=body.records,
        raw_filename=body.raw_filename,
    )
    run_id = f"run_{uuid.uuid4().hex[:12]}"
    rt.store.record_run(run_id, tenant_id, pipeline_id, "succeeded", result)
    return {"run_id": run_id, **result}


@router.post("/tenants/{tenant_id}/pipelines/{pipeline_id}/upload")
async def upload_and_run_pipeline(
    tenant_id: str,
    pipeline_id: str,
    request: Request,
    file: UploadFile = File(...),
    acl_tags: str = Form(default=""),
) -> dict[str, Any]:
    rt = _rt(request)
    tenant = _require_tenant(rt, tenant_id)
    pipe = rt.store.get_pipeline(tenant_id, pipeline_id)
    if pipe is None:
        raise HTTPException(status_code=404, detail=f"Pipeline '{pipeline_id}' not found")

    raw_bytes = await file.read()
    filename = file.filename or "upload.dat"
    try:
        if pipe.modality == Modality.STRUCTURED:
            records = parse_structured_bytes(raw_bytes, filename, pipe.processor_config)
        elif pipe.modality == Modality.SEMI_STRUCTURED:
            records = parse_semistructured_bytes(raw_bytes, filename, pipe.processor_config)
        else:
            raise HTTPException(status_code=400, detail=f"Upload not yet enabled for modality '{pipe.modality.value}'")
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Failed to parse uploaded file '{filename}': {exc}") from exc

    if acl_tags.strip():
        parsed_acl = [t.strip() for t in acl_tags.split(",") if t.strip()]
        for rec in records:
            rec.setdefault("acl_tags", parsed_acl)

    spec = PipelineSpec(
        pipeline_id=pipe.pipeline_id,
        tenant=tenant,
        source_id=pipe.source_id,
        modality=pipe.modality,
        schedule=pipe.schedule,
        processor_config=pipe.processor_config,
    )
    result = execute_pipeline_locally(
        spec=spec,
        engine=rt.engine,
        vectordb=rt.registry.get_vectordb(tenant),
        llm=rt.registry.get_llm(tenant),
        records=records,
        raw_filename=filename,
        raw_bytes=raw_bytes,
    )
    run_id = f"run_{uuid.uuid4().hex[:12]}"
    rt.store.record_run(run_id, tenant_id, pipeline_id, "succeeded", result)
    return {"run_id": run_id, "records_parsed": len(records), **result}


@router.get("/tenants/{tenant_id}/runs")
def list_runs(tenant_id: str, request: Request) -> list[dict[str, Any]]:
    rt = _rt(request)
    _require_tenant(rt, tenant_id)
    return rt.store.list_runs(tenant_id)


@router.post("/tenants/{tenant_id}/reindex")
def blue_green_reindex(tenant_id: str, body: ReindexRequest, request: Request) -> dict[str, Any]:
    rt = _rt(request)
    tenant = _require_tenant(rt, tenant_id)
    reindexed = rt.engine.blue_green_reindex(
        tenant=tenant,
        target_namespace=body.target_namespace,
        vectordb=rt.registry.get_vectordb(tenant),
        llm=rt.registry.get_llm(tenant),
    )
    if body.bind_agents:
        updated_tenant = tenant.model_copy(update={"vector_namespace": body.target_namespace})
        rt.store.upsert_tenant(updated_tenant)
        for ag in rt.store.list_agents(tenant_id):
            rt.store.upsert_agent(ag.model_copy(update={"vector_namespace": body.target_namespace}))
    return {
        "tenant_id": tenant_id,
        "target_namespace": body.target_namespace,
        "chunks_reindexed": reindexed,
        "agents_rebound": body.bind_agents,
    }


@router.get("/tenants/{tenant_id}/lakehouse/stats")
def lakehouse_stats(tenant_id: str, request: Request) -> dict[str, Any]:
    rt = _rt(request)
    tenant = _require_tenant(rt, tenant_id)
    summary = rt.engine.get_lakehouse_summary(tenant_id)
    summary["active_namespace"] = tenant.resolved_namespace()
    summary["providers"] = {
        "storage": tenant.storage_provider,
        "compute": tenant.compute_provider,
        "vectordb": tenant.vectordb_provider,
        "llm": tenant.llm_provider,
        "secrets": tenant.secrets_provider,
    }
    return summary


@router.get("/tenants/{tenant_id}/lakehouse/chunks")
def lakehouse_chunks(
    tenant_id: str, request: Request, q: str = "", limit: int = 50
) -> dict[str, Any]:
    rt = _rt(request)
    _require_tenant(rt, tenant_id)
    chunks = rt.engine.list_gold_chunks(tenant_id, search=q, limit=min(max(limit, 1), 200))
    return {"tenant_id": tenant_id, "count": len(chunks), "chunks": chunks}


@router.post("/tenants/{tenant_id}/test-connection")
def test_tenant_connections(tenant_id: str, request: Request) -> dict[str, Any]:
    """Validate & probe all 5 cloud-agnostic adapters configured for a tenant."""
    rt = _rt(request)
    tenant = _require_tenant(rt, tenant_id)
    checks: dict[str, Any] = {}
    bindings = [
        ("storage", tenant.storage_provider, rt.registry.get_storage),
        ("compute", tenant.compute_provider, rt.registry.get_compute),
        ("vectordb", tenant.vectordb_provider, rt.registry.get_vectordb),
        ("llm", tenant.llm_provider, rt.registry.get_llm),
        ("secrets", tenant.secrets_provider, rt.registry.get_secrets),
    ]
    for category, provider_name, getter in bindings:
        t0 = time.perf_counter()
        try:
            adapter = getter(tenant)
            if hasattr(adapter, "health_check"):
                res = adapter.health_check()
            else:
                res = {
                    "provider": provider_name,
                    "mode": "local_ready",
                    "ok": True,
                    "message": f"{adapter.__class__.__name__} initialized cleanly.",
                }
            if category == "storage" and hasattr(adapter, "spark_delta_options"):
                res["sample_uri"] = adapter.to_uri(tenant_id, "gold/gold_chunks")
                res["delta_options_count"] = len(adapter.spark_delta_options())
        except Exception as exc:
            res = {"provider": provider_name, "mode": "error", "ok": False, "message": str(exc)}
        res["latency_ms"] = max(int((time.perf_counter() - t0) * 1000), 1)
        checks[category] = res

    overall_ok = all(item.get("ok", False) for item in checks.values())
    return {
        "tenant_id": tenant_id,
        "tenancy_tier": tenant.tenancy_tier.value,
        "overall_ok": overall_ok,
        "checks": checks,
    }


@router.post("/tenants/{tenant_id}/agents", response_model=AgentDefinition)
def create_agent(tenant_id: str, body: CreateAgentRequest, request: Request) -> AgentDefinition:
    rt = _rt(request)
    tenant = _require_tenant(rt, tenant_id)
    agent = AgentDefinition(
        agent_id=body.agent_id,
        tenant_id=tenant_id,
        name=body.name,
        system_prompt=body.system_prompt,
        vector_namespace=body.vector_namespace or tenant.resolved_namespace(),
        llm_model=body.llm_model or tenant.chat_model,
        top_k=body.top_k,
        default_acl_tags=body.default_acl_tags,
    )
    return rt.store.upsert_agent(agent)


@router.get("/tenants/{tenant_id}/agents", response_model=list[AgentDefinition])
def list_agents(tenant_id: str, request: Request) -> list[AgentDefinition]:
    rt = _rt(request)
    _require_tenant(rt, tenant_id)
    return rt.store.list_agents(tenant_id)
