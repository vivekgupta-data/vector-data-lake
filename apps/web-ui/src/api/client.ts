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
  storage_root: string;
  vector_namespace: string;
  embedding_model: string;
  embedding_dim: number;
  chat_model: string;
  kms_key_ref?: string | null;
  provider_options: Record<string, string>;
}

export interface PipelineDef {
  pipeline_id: string;
  tenant_id: string;
  source_id: string;
  modality: Modality;
  schedule: string | null;
  processor_config: Record<string, unknown>;
}

export interface StageLog {
  stage: string;
  status: string;
  detail: string;
  ts: string;
}

export interface PipelineRunRecord {
  run_id: string;
  tenant_id: string;
  pipeline_id: string;
  status: string;
  created_at: string;
  result: {
    dag_id: string;
    pool: string;
    stages?: StageLog[];
    stats: {
      bronze_assets_added: number;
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
      delta_version_start: number;
      delta_version_end: number;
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
  default_acl_tags: string[];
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

export interface LakehouseStats {
  tenant_id: string;
  active_namespace: string;
  bronze_assets: number;
  silver_active_docs: number;
  silver_deleted_docs: number;
  gold_chunks: number;
  cdf_events: number;
  latest_cdf_version: number;
  providers: Record<string, string>;
  sync_states: Array<{
    vector_namespace: string;
    last_delta_version: number;
    synced_count: number;
    deleted_count: number;
    patched_count: number;
    synced_at: string;
  }>;
}

export interface GoldChunkItem {
  chunk_id: string;
  doc_id: string;
  modality: string;
  chunk_index: number;
  chunk_text: string;
  chunk_hash: string;
  cite_ref: string;
  acl_tags: string[];
  embed_model: string;
  updated_at: string;
}

export interface ConnectionCheckResult {
  tenant_id: string;
  tenancy_tier: string;
  overall_ok: boolean;
  checks: Record<
    string,
    {
      provider: string;
      mode: string;
      ok: boolean;
      latency_ms: number;
      message?: string;
      sample_uri?: string;
      delta_options_count?: number;
    }
  >;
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
  getProviders: () =>
    req<{ providers: Record<string, string[]>; processors: Record<string, string> }>("/v1/providers"),
  listTenants: () => req<TenantConfig[]>("/v1/tenants"),
  createTenant: (body: Partial<TenantConfig> & { tenant_id: string; display_name: string }) =>
    req<TenantConfig>("/v1/tenants", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  testConnection: (tenantId: string) =>
    req<ConnectionCheckResult>(`/v1/tenants/${tenantId}/test-connection`, { method: "POST" }),
  reindexTenant: (tenantId: string, target_namespace: string, bind_agents = true) =>
    req<{ chunks_reindexed: number; target_namespace: string }>(`/v1/tenants/${tenantId}/reindex`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ target_namespace, bind_agents }),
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
  triggerBatchRun: (
    tenantId: string,
    pipelineId: string,
    records: Array<Record<string, unknown>>,
    raw_filename = "interactive_batch.json"
  ) =>
    req(`/v1/tenants/${tenantId}/pipelines/${pipelineId}/runs`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ records, raw_filename }),
    }),
  listRuns: (tenantId: string) => req<PipelineRunRecord[]>(`/v1/tenants/${tenantId}/runs`),
  getLakehouseStats: (tenantId: string) =>
    req<LakehouseStats>(`/v1/tenants/${tenantId}/lakehouse/stats`),
  listChunks: (tenantId: string, q = "") =>
    req<{ count: number; chunks: GoldChunkItem[] }>(
      `/v1/tenants/${tenantId}/lakehouse/chunks?q=${encodeURIComponent(q)}`
    ),
  listAgents: (tenantId: string) => req<AgentDef[]>(`/v1/tenants/${tenantId}/agents`),
  createAgent: (tenantId: string, body: Partial<AgentDef> & { agent_id: string; name: string }) =>
    req<AgentDef>(`/v1/tenants/${tenantId}/agents`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  askAgent: (
    tenantId: string,
    agentId: string,
    prompt: string,
    aclTags: string[] = [],
    topK = 5
  ) =>
    req<AskResponse>(`/v1/agents/${agentId}/ask`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Tenant-Id": tenantId },
      body: JSON.stringify({ prompt, acl_tags: aclTags, top_k: topK }),
    }),

  async streamAgent(
    tenantId: string,
    agentId: string,
    prompt: string,
    aclTags: string[],
    topK: number,
    onToken: (tok: string) => void,
    onDone: (meta: { citations: Citation[]; latency_ms: number; trace_id: string }) => void
  ): Promise<void> {
    const res = await fetch(`/v1/agents/${agentId}/stream`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Tenant-Id": tenantId },
      body: JSON.stringify({ prompt, acl_tags: aclTags, top_k: topK }),
    });
    if (!res.ok || !res.body) {
      throw new Error(`${res.status}: ${await res.text()}`);
    }
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let currentEvent = "message";

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const parts = buffer.split("\n\n");
      buffer = parts.pop() || "";

      for (const block of parts) {
        const lines = block.split("\n");
        for (const line of lines) {
          if (line.startsWith("event:")) {
            currentEvent = line.slice(6).trim();
          } else if (line.startsWith("data:")) {
            const payload = JSON.parse(line.slice(5).trim());
            if (currentEvent === "token") {
              onToken(payload.token);
            } else if (currentEvent === "done") {
              onDone(payload);
            }
          }
        }
      }
    }
  },
};
