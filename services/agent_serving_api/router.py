"""Plug-and-play Agent Serving API router (/ask, /stream SSE, /retrieve)."""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from services.shared.runtime import AgentDefinition, PlatformRuntime
from vdl_core.models import Message, ScoredChunk, TenantConfig


class AskAgentRequest(BaseModel):
    prompt: str = Field(..., min_length=1)
    session_id: str | None = None
    top_k: int | None = None
    acl_tags: list[str] = Field(default_factory=list)
    filters: dict[str, Any] = Field(default_factory=dict)


class Citation(BaseModel):
    chunk_id: str
    doc_id: str
    cite_ref: str
    score: float
    snippet: str


class AskAgentResponse(BaseModel):
    agent_id: str
    tenant_id: str
    answer: str
    citations: list[Citation]
    model: str
    usage: dict[str, int]
    latency_ms: int
    trace_id: str


class RetrieveRequest(BaseModel):
    query: str = Field(..., min_length=1)
    namespace: str | None = None
    top_k: int = 5
    acl_tags: list[str] = Field(default_factory=list)
    filters: dict[str, Any] = Field(default_factory=dict)


def _rt(request: Request) -> PlatformRuntime:
    return request.app.state.runtime  # type: ignore[no-any-return]


def _resolve_tenant_id(
    rt: PlatformRuntime,
    x_api_key: str | None,
    x_tenant_id: str | None,
) -> str:
    if x_api_key:
        resolved = rt.store.resolve_api_key(x_api_key)
        if not resolved:
            raise HTTPException(status_code=401, detail="Invalid API key")
        return resolved
    if x_tenant_id:
        return x_tenant_id
    raise HTTPException(status_code=401, detail="Provide X-API-Key or X-Tenant-Id header")


def _load_agent_and_tenant(
    rt: PlatformRuntime, agent_id: str, caller_tenant_id: str
) -> tuple[AgentDefinition, TenantConfig]:
    agent = rt.store.get_agent(agent_id)
    if agent is None or agent.tenant_id != caller_tenant_id:
        # Never reveal existence of another business's agent
        raise HTTPException(status_code=404, detail=f"Agent '{agent_id}' not found")
    tenant = rt.store.get_tenant(caller_tenant_id)
    if tenant is None:
        raise HTTPException(status_code=404, detail=f"Tenant '{caller_tenant_id}' not found")
    return agent, tenant


def _retrieve_hits(
    rt: PlatformRuntime,
    tenant: TenantConfig,
    namespace: str,
    query: str,
    top_k: int,
    acl_tags: list[str],
    filters: dict[str, Any],
) -> list[ScoredChunk]:
    llm = rt.registry.get_llm(tenant)
    vectordb = rt.registry.get_vectordb(tenant)
    query_vec = llm.embed_batch([query], model=tenant.embedding_model)[0]
    merged_filters = dict(filters)
    if acl_tags:
        merged_filters["acl_tags"] = acl_tags
    return vectordb.hybrid_search(
        namespace=namespace,
        query_vec=query_vec,
        query_text=query,
        tenant_id=tenant.tenant_id,
        filters=merged_filters or None,
        top_k=top_k,
    )


def _build_grounded_messages(
    agent: AgentDefinition, prompt: str, hits: list[ScoredChunk]
) -> tuple[list[Message], list[Citation]]:
    citations: list[Citation] = []
    context_lines: list[str] = []
    for idx, hit in enumerate(hits, start=1):
        cite_ref = str(hit.metadata.get("cite_ref") or f"chunk:{hit.chunk_id[:8]}")
        citations.append(
            Citation(
                chunk_id=hit.chunk_id,
                doc_id=hit.doc_id,
                cite_ref=cite_ref,
                score=hit.score,
                snippet=hit.text[:240],
            )
        )
        context_lines.append(f"[{idx} | {cite_ref}] {hit.text}")

    context_block = "\n".join(context_lines) if context_lines else "(No matching records found in tenant lake)"
    user_msg = (
        f"Context from Unified Vector Data Lake:\n{context_block}\n\n"
        f"User Question: {prompt}"
    )
    messages = [
        Message(role="system", content=agent.system_prompt),
        Message(role="user", content=user_msg),
    ]
    return messages, citations


router = APIRouter(prefix="/v1", tags=["agent-serving"])


@router.post("/retrieve")
def retrieve(
    body: RetrieveRequest,
    request: Request,
    x_api_key: str | None = Header(default=None),
    x_tenant_id: str | None = Header(default=None),
) -> dict[str, Any]:
    rt = _rt(request)
    tid = _resolve_tenant_id(rt, x_api_key, x_tenant_id)
    tenant = rt.store.get_tenant(tid)
    if tenant is None:
        raise HTTPException(status_code=404, detail=f"Tenant '{tid}' not found")
    ns = body.namespace or tenant.resolved_namespace()
    hits = _retrieve_hits(rt, tenant, ns, body.query, body.top_k, body.acl_tags, body.filters)
    return {
        "tenant_id": tid,
        "namespace": ns,
        "hits": [h.model_dump() for h in hits],
    }


@router.post("/agents/{agent_id}/ask", response_model=AskAgentResponse)
def ask_agent(
    agent_id: str,
    body: AskAgentRequest,
    request: Request,
    x_api_key: str | None = Header(default=None),
    x_tenant_id: str | None = Header(default=None),
) -> AskAgentResponse:
    t0 = time.perf_counter()
    rt = _rt(request)
    tid = _resolve_tenant_id(rt, x_api_key, x_tenant_id)
    agent, tenant = _load_agent_and_tenant(rt, agent_id, tid)

    ns = agent.vector_namespace or tenant.resolved_namespace()
    acl = body.acl_tags or agent.default_acl_tags
    hits = _retrieve_hits(
        rt, tenant, ns, body.prompt, body.top_k or agent.top_k, acl, body.filters
    )
    messages, citations = _build_grounded_messages(agent, body.prompt, hits)
    llm = rt.registry.get_llm(tenant)
    llm_resp = llm.generate(messages, model=agent.llm_model)

    if hits:
        summary_lines = "; ".join(f"[{c.cite_ref}] {c.snippet}" for c in citations[:3])
        answer = f"{llm_resp.content}\n\nGrounded Evidence: {summary_lines}"
    else:
        answer = f"{llm_resp.content}\n\nGrounded Evidence: No matching tenant records found."

    elapsed_ms = max(int((time.perf_counter() - t0) * 1000), 1)
    return AskAgentResponse(
        agent_id=agent.agent_id,
        tenant_id=tenant.tenant_id,
        answer=answer,
        citations=citations,
        model=llm_resp.model,
        usage={
            "prompt_tokens": llm_resp.prompt_tokens,
            "completion_tokens": llm_resp.completion_tokens,
        },
        latency_ms=elapsed_ms,
        trace_id=f"tr_{uuid.uuid4().hex[:12]}",
    )


@router.post("/agents/{agent_id}/stream")
async def stream_agent(
    agent_id: str,
    body: AskAgentRequest,
    request: Request,
    x_api_key: str | None = Header(default=None),
    x_tenant_id: str | None = Header(default=None),
) -> StreamingResponse:
    t0 = time.perf_counter()
    rt = _rt(request)
    tid = _resolve_tenant_id(rt, x_api_key, x_tenant_id)
    agent, tenant = _load_agent_and_tenant(rt, agent_id, tid)

    ns = agent.vector_namespace or tenant.resolved_namespace()
    acl = body.acl_tags or agent.default_acl_tags
    hits = _retrieve_hits(
        rt, tenant, ns, body.prompt, body.top_k or agent.top_k, acl, body.filters
    )
    messages, citations = _build_grounded_messages(agent, body.prompt, hits)
    llm = rt.registry.get_llm(tenant)

    async def _sse_events() -> AsyncIterator[str]:
        async for token in llm.stream(messages, model=agent.llm_model):
            yield f"event: token\ndata: {json.dumps({'token': token})}\n\n"
        elapsed_ms = max(int((time.perf_counter() - t0) * 1000), 1)
        final_payload = {
            "agent_id": agent.agent_id,
            "tenant_id": tenant.tenant_id,
            "citations": [c.model_dump() for c in citations],
            "latency_ms": elapsed_ms,
            "trace_id": f"tr_{uuid.uuid4().hex[:12]}",
        }
        yield f"event: done\ndata: {json.dumps(final_payload)}\n\n"

    return StreamingResponse(_sse_events(), media_type="text/event-stream")
