export type TenancyTier = "pooled" | "siloed_byoc";
export type Modality = "structured" | "semi_structured" | "text" | "image" | "video";

export interface TenantConfig {
  tenant_id: string;
  display_name: string;
  tenancy_tier: TenancyTier;
  storage_provider: string;
  compute_provider: string;
  vectordb_provider: string;
  llm_provider: string;
  secrets_provider: string;
  vector_namespace: string;
  embedding_model: string;
  embedding_dim: number;
  chat_model: string;
}

export interface PipelineDef {
  pipeline_id: string;
  tenant_id: string;
  source_id: string;
  modality: Modality;
  schedule: string | null;
  processor_config: Record<string, unknown>;
}

export interface PipelineRunRecord {
  run_id: string;
  tenant_id: string;
  pipeline_id: string;
  status: string;
  created_at: string;
  result: {
    dag_id: string;
    stats: {
      silver_inserted: number;
      silver_updated: number;
      silver_acl_patched: number;
      silver_deleted: number;
      silver_skipped: number;
      gold_upserted: number;
      gold_orphans_deleted: number;
      vectors_upserted: number;
      vectors_patched: number;
      vectors_deleted: number;
      embed_calls_saved: number;
    };
  };
}

export interface AgentDef {
  agent_id: string;
  tenant_id: string;
  name: string;
  system_prompt: string;
  vector_namespace: string;
  llm_model: string;
  top_k: number;
}

export interface Citation {
  chunk_id: string;
  doc_id: string;
  cite_ref: string;
  score: number;
  snippet: string;
}

export interface AskResponse {
  agent_id: string;
  tenant_id: string;
  answer: string;
  citations: Citation[];
  model: string;
  latency_ms: number;
  trace_id: string;
}

async function req<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  if (!res.ok) {
    const errText = await res.text();
    throw new Error(`${res.status}: ${errText}`);
  }
  return (await res.json()) as T;
}

export const api = {
  listTenants: () => req<TenantConfig[]>("/v1/tenants"),
  createTenant: (body: Partial<TenantConfig> & { tenant_id: string; display_name: string }) =>
    req<TenantConfig>("/v1/tenants", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  createApiKey: (tenantId: string, label = "ui-key") =>
    req<{ api_key: string }>(`/v1/tenants/${tenantId}/api-keys`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ label }),
    }),
  listPipelines: (tenantId: string) => req<PipelineDef[]>(`/v1/tenants/${tenantId}/pipelines`),
  createPipeline: (tenantId: string, body: Omit<PipelineDef, "tenant_id">) =>
    req(`/v1/tenants/${tenantId}/pipelines`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  uploadToPipeline: (tenantId: string, pipelineId: string, file: File, aclTags = "") => {
    const form = new FormData();
    form.append("file", file);
    if (aclTags) form.append("acl_tags", aclTags);
    return req(`/v1/tenants/${tenantId}/pipelines/${pipelineId}/upload`, {
      method: "POST",
      body: form,
    });
  },
  listRuns: (tenantId: string) => req<PipelineRunRecord[]>(`/v1/tenants/${tenantId}/runs`),
  listAgents: (tenantId: string) => req<AgentDef[]>(`/v1/tenants/${tenantId}/agents`),
  createAgent: (tenantId: string, body: Partial<AgentDef> & { agent_id: string; name: string }) =>
    req<AgentDef>(`/v1/tenants/${tenantId}/agents`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  askAgent: (tenantId: string, agentId: string, prompt: string, aclTags: string[] = []) =>
    req<AskResponse>(`/v1/agents/${agentId}/ask`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Tenant-Id": tenantId },
      body: JSON.stringify({ prompt, acl_tags: aclTags }),
    }),
};
