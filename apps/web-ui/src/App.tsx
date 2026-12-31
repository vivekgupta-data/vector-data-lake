import React, { useEffect, useState } from "react";
import {
  AgentDef,
  api,
  Citation,
  ConnectionCheckResult,
  GoldChunkItem,
  LakehouseStats,
  Modality,
  PipelineDef,
  PipelineRunRecord,
  TenancyTier,
  TenantConfig,
} from "./api/client";

type NavTab = "cloud" | "pipelines" | "lakehouse" | "agents";

interface ChatMsg {
  role: "user" | "assistant";
  content: string;
  citations?: Citation[];
  meta?: string;
}

const ACL_PRESETS = ["finance", "support", "ops", "sre_lead", "executives"];

export function App() {
  const [tab, setTab] = useState<NavTab>("cloud");
  const [tenants, setTenants] = useState<TenantConfig[]>([]);
  const [activeTenant, setActiveTenant] = useState<string>("");
  const [pipelines, setPipelines] = useState<PipelineDef[]>([]);
  const [runs, setRuns] = useState<PipelineRunRecord[]>([]);
  const [selectedRun, setSelectedRun] = useState<PipelineRunRecord | null>(null);
  const [agents, setAgents] = useState<AgentDef[]>([]);
  const [lakeStats, setLakeStats] = useState<LakehouseStats | null>(null);
  const [chunks, setChunks] = useState<GoldChunkItem[]>([]);
  const [chunkFilter, setChunkFilter] = useState("");
  const [connCheck, setConnCheck] = useState<ConnectionCheckResult | null>(null);
  const [status, setStatus] = useState<string>("");
  const [error, setError] = useState<string>("");

  // Tenant & Cloud Form (Phase 2 Multi-Cloud + Azure-First)
  const [tId, setTId] = useState("acme");
  const [tName, setTName] = useState("Acme Corp");
  const [tTier, setTTier] = useState<TenancyTier>("pooled");
  const [storageProv, setStorageProv] = useState("local");
  const [computeProv, setComputeProv] = useState("local");
  const [vecProv, setVecProv] = useState("qdrant");
  const [llmProv, setLlmProv] = useState("mock");
  const [secProv, setSecProv] = useState("local");
  const [azureAccount, setAzureAccount] = useState("vdldlstorage");
  const [azureContainer, setAzureContainer] = useState("vdl-lake");
  const [dbrHost, setDbrHost] = useState("https://adb-123456.azuredatabricks.net");
  const [aoaiEndpoint, setAoaiEndpoint] = useState("https://vdl-eastus.openai.azure.com");
  const [aiSearchEndpoint, setAiSearchEndpoint] = useState("https://vdl-search.search.windows.net");
  const [kvUrl, setKvUrl] = useState("https://kv-vdl-dev.vault.azure.net");
  const [issuedKey, setIssuedKey] = useState("");
  const [reindexNs, setReindexNs] = useState("t_acme_v2");

  // Pipeline Form & Drag-Drop Upload
  const [pId, setPId] = useState("orders_csv");
  const [pSource, setPSource] = useState("erp_orders");
  const [pModality, setPModality] = useState<Modality>("structured");
  const [uploadFile, setUploadFile] = useState<File | null>(null);
  const [uploadAcl, setUploadAcl] = useState("finance");
  const [dragOver, setDragOver] = useState(false);

  // Agent Studio & SSE Streaming Playground
  const [aId, setAId] = useState("acme_copilot");
  const [aName, setAName] = useState("Acme Enterprise Copilot");
  const [aPrompt, setAPrompt] = useState(
    "You are an enterprise AI agent. Answer strictly from retrieved Delta Lake records and cite sources."
  );
  const [selectedAgent, setSelectedAgent] = useState("");
  const [chatAcl, setChatAcl] = useState<string[]>([]);
  const [topK, setTopK] = useState(5);
  const [question, setQuestion] = useState("");
  const [streaming, setStreaming] = useState(false);
  const [messages, setMessages] = useState<ChatMsg[]>([]);

  const notify = (msg: string) => {
    setError("");
    setStatus(msg);
  };

  const refreshTenants = async () => {
    try {
      const list = await api.listTenants();
      setTenants(list);
      if (!activeTenant && list.length > 0) setActiveTenant(list[0].tenant_id);
    } catch (e) {
      setError(String(e));
    }
  };

  const refreshWorkspace = async (tid: string) => {
    if (!tid) return;
    try {
      const [p, r, a, st, ch] = await Promise.all([
        api.listPipelines(tid),
        api.listRuns(tid),
        api.listAgents(tid),
        api.getLakehouseStats(tid),
        api.listChunks(tid, chunkFilter),
      ]);
      setPipelines(p);
      setRuns(r);
      if (r.length > 0) setSelectedRun(r[0]);
      setAgents(a);
      if (a.length > 0 && !a.some((x) => x.agent_id === selectedAgent)) {
        setSelectedAgent(a[0].agent_id);
      }
      setLakeStats(st);
      setChunks(ch.chunks);
    } catch (e) {
      setError(String(e));
    }
  };

  useEffect(() => {
    void refreshTenants();
  }, []);

  useEffect(() => {
    if (activeTenant) {
      setReindexNs(`t_${activeTenant}_v2`);
      void refreshWorkspace(activeTenant);
    }
  }, [activeTenant]);

  const applyPreset = (preset: "local" | "azure_byoc" | "aws_preview") => {
    if (preset === "local") {
      setTTier("pooled");
      setStorageProv("local");
      setComputeProv("local");
      setVecProv("qdrant");
      setLlmProv("mock");
      setSecProv("local");
    } else if (preset === "azure_byoc") {
      setTTier("siloed_byoc");
      setStorageProv("adls");
      setComputeProv("databricks");
      setVecProv("azure_search");
      setLlmProv("azure_openai");
      setSecProv("azure_kv");
    } else {
      setTTier("siloed_byoc");
      setStorageProv("s3");
      setComputeProv("glue");
      setVecProv("qdrant");
      setLlmProv("bedrock");
      setSecProv("local");
    }
  };

  const handleSaveTenant = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      await api.createTenant({
        tenant_id: tId,
        display_name: tName,
        tenancy_tier: tTier,
        storage_provider: storageProv,
        compute_provider: computeProv,
        vectordb_provider: vecProv,
        llm_provider: llmProv,
        secrets_provider: secProv,
        provider_options: {
          storage_account: azureAccount,
          container: azureContainer,
          databricks_host: dbrHost,
          azure_openai_endpoint: aoaiEndpoint,
          azure_search_endpoint: aiSearchEndpoint,
          key_vault_url: kvUrl,
        },
      });
      await refreshTenants();
      setActiveTenant(tId);
      setConnCheck(null);
      notify(`Saved tenant '${tId}' (${tTier} | ${storageProv} + ${computeProv} + ${vecProv}).`);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleTestConnections = async () => {
    if (!activeTenant) return;
    try {
      const res = await api.testConnection(activeTenant);
      setConnCheck(res);
      notify(
        res.overall_ok
          ? `All 5 adapters validated for '${activeTenant}'.`
          : `Some adapters need live credentials for '${activeTenant}'.`
      );
    } catch (err) {
      setError(String(err));
    }
  };

  const handleIssueKey = async () => {
    if (!activeTenant) return;
    try {
      const res = await api.createApiKey(activeTenant);
      setIssuedKey(res.api_key);
      notify("Issued scoped API key for external agent plugins.");
    } catch (err) {
      setError(String(err));
    }
  };

  const handleReindex = async () => {
    if (!activeTenant || !reindexNs.trim()) return;
    try {
      const res = await api.reindexTenant(activeTenant, reindexNs.trim(), true);
      await refreshWorkspace(activeTenant);
      notify(`Blue-green re-indexed ${res.chunks_reindexed} chunks into '${res.target_namespace}'.`);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleCreatePipeline = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeTenant) return;
    try {
      await api.createPipeline(activeTenant, {
        pipeline_id: pId,
        source_id: pSource,
        modality: pModality,
        schedule: "@hourly",
        processor_config:
          pModality === "structured"
            ? { primary_key: "id" }
            : { id_field: "id", max_chars: 140, overlap_chars: 20 },
      });
      await refreshWorkspace(activeTenant);
      notify(`Created pipeline '${pId}' (${pModality}) with 6-stage Airflow DAG.`);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleUpload = async (pipelineId: string) => {
    if (!activeTenant || !uploadFile) return;
    try {
      await api.uploadToPipeline(activeTenant, pipelineId, uploadFile, uploadAcl);
      await refreshWorkspace(activeTenant);
      notify(`Synced '${uploadFile.name}' through Bronze → Silver MERGE → Gold CDF → Vector DB.`);
    } catch (err) {
      setError(String(err));
    }
  };

  const ensurePipeline = async (id: string, modality: Modality, sourceId: string) => {
    if (!pipelines.some((p) => p.pipeline_id === id)) {
      await api.createPipeline(activeTenant, {
        pipeline_id: id,
        source_id: sourceId,
        modality,
        schedule: "@hourly",
        processor_config:
          modality === "structured"
            ? { primary_key: "id" }
            : { id_field: "id", max_chars: 80, overlap_chars: 0 },
      });
    }
  };

  const runDemoScenario = async (scenario: "csv" | "shrink" | "acl" | "delete") => {
    if (!activeTenant) return;
    try {
      if (scenario === "csv") {
        await ensurePipeline("orders_csv", "structured", "erp_orders");
        await api.triggerBatchRun(
          activeTenant,
          "orders_csv",
          [
            { id: "ORD-101", customer: "Northwind", product: "Delta Lake Enterprise", revenue: 24500, acl_tags: ["finance"] },
            { id: "ORD-102", customer: "Contoso", product: "Qdrant Cluster", revenue: 8900, acl_tags: ["support"] },
            { id: "ORD-103", customer: "Fabrikam", product: "Azure Databricks Sync", revenue: 15400, acl_tags: ["finance", "ops"] },
          ],
          "sample_orders.csv"
        );
        notify("Loaded 3 sample structured orders into Bronze → Silver → Gold → Qdrant.");
      } else if (scenario === "shrink") {
        await ensurePipeline("telemetry_semi", "semi_structured", "cluster_logs");
        await api.triggerBatchRun(
          activeTenant,
          "telemetry_semi",
          [{ id: "EVT-9", service: "eastus-aks", summary: "high latency warning on payment gateway ".repeat(4), acl_tags: ["ops"] }],
          "events_v1.json"
        );
        await api.triggerBatchRun(
          activeTenant,
          "telemetry_semi",
          [{ id: "EVT-9", service: "eastus-aks", summary: "healthy", acl_tags: ["ops"] }],
          "events_v2_shrunk.json"
        );
        notify("Ran multi-chunk insert followed by shrunk update — check 'Orphans Deleted' in Run Audit!");
      } else if (scenario === "acl") {
        await ensurePipeline("orders_csv", "structured", "erp_orders");
        await api.triggerBatchRun(
          activeTenant,
          "orders_csv",
          [{ id: "ORD-101", customer: "Northwind", product: "Delta Lake Enterprise", revenue: 24500, acl_tags: ["executives"] }],
          "acl_patch_ord101.json"
        );
        notify("Patched ORD-101 ACL to ['executives'] with ZERO vector re-embedding!");
      } else {
        await ensurePipeline("orders_csv", "structured", "erp_orders");
        await api.triggerBatchRun(
          activeTenant,
          "orders_csv",
          [{ id: "ORD-102", is_deleted: true }],
          "soft_delete_ord102.json"
        );
        notify("Soft-deleted ORD-102 across Silver, Gold, and Vector DB.");
      }
      await refreshWorkspace(activeTenant);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleCreateAgent = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeTenant) return;
    try {
      await api.createAgent(activeTenant, {
        agent_id: aId,
        name: aName,
        system_prompt: aPrompt,
        top_k: topK,
      });
      await refreshWorkspace(activeTenant);
      setSelectedAgent(aId);
      notify(`Agent '${aId}' deployed and bound to '${lakeStats?.active_namespace || `t_${activeTenant}`}'.`);
    } catch (err) {
      setError(String(err));
    }
  };

  const toggleAclChip = (tag: string) => {
    setChatAcl((prev) => (prev.includes(tag) ? prev.filter((t) => t !== tag) : [...prev, tag]));
  };

  const handleSendChat = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeTenant || !selectedAgent || !question.trim() || streaming) return;
    const prompt = question.trim();
    setQuestion("");
    setMessages((prev) => [...prev, { role: "user", content: prompt }, { role: "assistant", content: "" }]);
    setStreaming(true);

    try {
      let accumulated = "";
      await api.streamAgent(
        activeTenant,
        selectedAgent,
        prompt,
        chatAcl,
        topK,
        (tok) => {
          accumulated += tok;
          setMessages((prev) => {
            const copy = [...prev];
            copy[copy.length - 1] = { role: "assistant", content: accumulated };
            return copy;
          });
        },
        (meta) => {
          setMessages((prev) => {
            const copy = [...prev];
            copy[copy.length - 1] = {
              role: "assistant",
              content: accumulated.trim(),
              citations: meta.citations,
              meta: `Trace ${meta.trace_id} • ${meta.latency_ms} ms • ${meta.citations.length} citations`,
            };
            return copy;
          });
        }
      );
    } catch (err) {
      setError(String(err));
    } finally {
      setStreaming(false);
    }
  };

  const currentTenantObj = tenants.find((t) => t.tenant_id === activeTenant);

  return (
    <div className="app-shell">
      {/* Sidebar */}
      <aside className="sidebar">
        <div className="brand">
          <span>Phase 2 &bull; Multi-Cloud</span>
          <h1>Unified Vector Data Lake</h1>
        </div>

        <div className="tenant-box">
          <label>Active Business Tenant</label>
          <select value={activeTenant} onChange={(e) => setActiveTenant(e.target.value)}>
            {tenants.length === 0 && <option value="">Create a tenant &rarr;</option>}
            {tenants.map((t) => (
              <option key={t.tenant_id} value={t.tenant_id}>
                {t.display_name} ({t.tenancy_tier})
              </option>
            ))}
          </select>
        </div>

        <nav className="nav-list">
          <button className={`nav-btn ${tab === "cloud" ? "active" : ""}`} onClick={() => setTab("cloud")}>
            <span>1. Cloud &amp; Tenant Studio</span>
            <span className="badge">{currentTenantObj?.storage_provider || "local"}</span>
          </button>
          <button className={`nav-btn ${tab === "pipelines" ? "active" : ""}`} onClick={() => setTab("pipelines")}>
            <span>2. Pipelines &amp; Airflow DAGs</span>
            <span className="badge">{runs.length}</span>
          </button>
          <button className={`nav-btn ${tab === "lakehouse" ? "active" : ""}`} onClick={() => setTab("lakehouse")}>
            <span>3. Lakehouse &amp; CDF Explorer</span>
            <span className="badge">{lakeStats?.gold_chunks ?? 0}</span>
          </button>
          <button className={`nav-btn ${tab === "agents" ? "active" : ""}`} onClick={() => setTab("agents")}>
            <span>4. Agent Studio &amp; Chat</span>
            <span className="badge">{agents.length}</span>
          </button>
        </nav>

        <div className="sidebar-footer">
          <strong>Architecture Guardrails</strong>
          <br />
          &bull; Delta CDF Single Source of Truth
          <br />
          &bull; Azure-First (ADLS / Databricks / OAI)
          <br />
          &bull; Qdrant Lightweight Baseline
          <br />
          &bull; Image/Video: Skeleton Stubs
        </div>
      </aside>

      {/* Main Workspace */}
      <main className="workspace">
        {status && <div className="banner-ok">{status}</div>}
        {error && <div className="banner-err">{error}</div>}

        {/* Live Lakehouse KPI Strip */}
        <div className="kpi-grid">
          <div className="kpi-card">
            <div className="k-lbl">Bronze Assets</div>
            <div className="k-val">{lakeStats?.bronze_assets ?? 0}</div>
            <div className="k-sub">Append-only snapshots</div>
          </div>
          <div className="kpi-card">
            <div className="k-lbl">Silver Active / Deleted</div>
            <div className="k-val">
              {lakeStats?.silver_active_docs ?? 0} / {lakeStats?.silver_deleted_docs ?? 0}
            </div>
            <div className="k-sub">Deduplicated via SHA-256</div>
          </div>
          <div className="kpi-card">
            <div className="k-lbl">Gold Chunks (CDF v{lakeStats?.latest_cdf_version ?? 0})</div>
            <div className="k-val">{lakeStats?.gold_chunks ?? 0}</div>
            <div className="k-sub">{lakeStats?.cdf_events ?? 0} CDF log events</div>
          </div>
          <div className="kpi-card">
            <div className="k-lbl">Active Vector Namespace</div>
            <div className="k-val" style={{ fontSize: 15, wordBreak: "break-all" }}>
              {lakeStats?.active_namespace || (activeTenant ? `t_${activeTenant}` : "—")}
            </div>
            <div className="k-sub">Vector DB: {currentTenantObj?.vectordb_provider || "qdrant"}</div>
          </div>
        </div>

        {/* TAB 1: CLOUD & TENANT STUDIO */}
        {tab === "cloud" && (
          <>
            <div className="page-header">
              <div>
                <h2>Cloud-Agnostic Tenant &amp; Azure Provider Studio</h2>
                <p>Bind Pooled or Siloed/BYOC tenants across Storage, Compute, Vector DB, LLM, and Secrets.</p>
              </div>
              <div className="btn-row" style={{ marginTop: 0 }}>
                <button className="btn btn-ghost" type="button" onClick={() => applyPreset("local")}>
                  Preset: Lightweight Local (Qdrant)
                </button>
                <button className="btn btn-teal" type="button" onClick={() => applyPreset("azure_byoc")}>
                  Preset: Azure BYOC (Phase 2a)
                </button>
                <button className="btn btn-ghost" type="button" onClick={() => applyPreset("aws_preview")}>
                  Preset: AWS Preview (Phase 2b)
                </button>
              </div>
            </div>

            <div className="grid-2">
              <form className="card" onSubmit={handleSaveTenant}>
                <h3>Tenant Profile &amp; Provider Bindings</h3>
                <div className="grid-2" style={{ gap: 10 }}>
                  <div>
                    <label>Tenant ID</label>
                    <input value={tId} onChange={(e) => setTId(e.target.value)} required />
                  </div>
                  <div>
                    <label>Display Name</label>
                    <input value={tName} onChange={(e) => setTName(e.target.value)} required />
                  </div>
                </div>
                <label>Tenancy Deployment Model</label>
                <select value={tTier} onChange={(e) => setTTier(e.target.value as TenancyTier)}>
                  <option value="pooled">Pooled Multi-Tenant SaaS (Shared Cluster + Prefix/Filter Isolation)</option>
                  <option value="siloed_byoc">Siloed / BYOC (Dedicated Customer Cloud Storage &amp; Compute)</option>
                </select>

                <div className="grid-2" style={{ gap: 10 }}>
                  <div>
                    <label>Storage Adapter (Delta Lake)</label>
                    <select value={storageProv} onChange={(e) => setStorageProv(e.target.value)}>
                      <option value="local">Local / MinIO</option>
                      <option value="adls">Azure ADLS Gen2 (abfss://)</option>
                      <option value="s3">AWS S3 Skeleton (s3a://)</option>
                    </select>
                  </div>
                  <div>
                    <label>Compute Adapter (PySpark)</label>
                    <select value={computeProv} onChange={(e) => setComputeProv(e.target.value)}>
                      <option value="local">Local Prototype Runner</option>
                      <option value="databricks">Azure Databricks (Jobs 2.1)</option>
                      <option value="glue">AWS Glue Skeleton</option>
                    </select>
                  </div>
                  <div>
                    <label>Vector DB Adapter</label>
                    <select value={vecProv} onChange={(e) => setVecProv(e.target.value)}>
                      <option value="qdrant">Qdrant (Lightweight Default)</option>
                      <option value="azure_search">Azure AI Search (Hybrid)</option>
                      <option value="inmemory">In-Memory CI Engine</option>
                    </select>
                  </div>
                  <div>
                    <label>LLM &amp; Embedding Adapter</label>
                    <select value={llmProv} onChange={(e) => setLlmProv(e.target.value)}>
                      <option value="mock">Mock Deterministic LLM</option>
                      <option value="azure_openai">Azure OpenAI (REST)</option>
                      <option value="bedrock">AWS Bedrock Skeleton</option>
                    </select>
                  </div>
                </div>

                <label>Secrets Provider</label>
                <select value={secProv} onChange={(e) => setSecProv(e.target.value)}>
                  <option value="local">Local Secret Store</option>
                  <option value="azure_kv">Azure Key Vault</option>
                </select>

                {(storageProv === "adls" || computeProv === "databricks" || llmProv === "azure_openai" || vecProv === "azure_search") && (
                  <div style={{ marginTop: 10, padding: 10, background: "#f0f9ff", borderRadius: 8, border: "1px solid #bae6fd" }}>
                    <strong style={{ fontSize: 12, color: "#0369a1" }}>Azure Configuration (Non-Secret Endpoints)</strong>
                    <div className="grid-2" style={{ gap: 8 }}>
                      <div>
                        <label>ADLS Storage Account</label>
                        <input value={azureAccount} onChange={(e) => setAzureAccount(e.target.value)} />
                      </div>
                      <div>
                        <label>ADLS Container</label>
                        <input value={azureContainer} onChange={(e) => setAzureContainer(e.target.value)} />
                      </div>
                      <div>
                        <label>Databricks Workspace Host</label>
                        <input value={dbrHost} onChange={(e) => setDbrHost(e.target.value)} />
                      </div>
                      <div>
                        <label>Azure OpenAI Endpoint</label>
                        <input value={aoaiEndpoint} onChange={(e) => setAoaiEndpoint(e.target.value)} />
                      </div>
                      <div>
                        <label>Azure AI Search Endpoint</label>
                        <input value={aiSearchEndpoint} onChange={(e) => setAiSearchEndpoint(e.target.value)} />
                      </div>
                      <div>
                        <label>Azure Key Vault URL</label>
                        <input value={kvUrl} onChange={(e) => setKvUrl(e.target.value)} />
                      </div>
                    </div>
                  </div>
                )}

                <div className="btn-row">
                  <button className="btn" type="submit">Save Tenant Configuration</button>
                  <button className="btn btn-teal" type="button" disabled={!activeTenant} onClick={handleTestConnections}>
                    Test All 5 Cloud Connections
                  </button>
                </div>
              </form>

              <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
                <div className="card">
                  <h3>Live Adapter Health &amp; Probe Matrix</h3>
                  {!connCheck ? (
                    <p style={{ fontSize: 13, color: "#64748b" }}>
                      Click <strong>Test All 5 Cloud Connections</strong> to validate URI formatting, Spark Delta options, and provider readiness.
                    </p>
                  ) : (
                    <div className="provider-matrix">
                      {Object.entries(connCheck.checks).map(([cat, info]) => (
                        <div key={cat} className={`prov-tile ${info.ok ? "ok" : "err"}`}>
                          <strong>{cat}</strong>
                          <div className="p-name">{info.provider}</div>
                          <small>{info.mode} &bull; {info.latency_ms} ms</small>
                          {info.sample_uri && <small style={{ marginTop: 4 }}>URI: {info.sample_uri}</small>}
                          {info.message && <small style={{ marginTop: 4 }}>{info.message}</small>}
                        </div>
                      ))}
                    </div>
                  )}
                </div>

                <div className="card">
                  <h3>Zero-Downtime Blue-Green Re-Index &amp; API Keys</h3>
                  <label>Target Vector Namespace (e.g. new embedding model rollout)</label>
                  <div style={{ display: "flex", gap: 8 }}>
                    <input value={reindexNs} onChange={(e) => setReindexNs(e.target.value)} />
                    <button className="btn btn-amber" type="button" disabled={!activeTenant} onClick={handleReindex}>
                      Re-Index from Gold
                    </button>
                  </div>
                  <div className="btn-row">
                    <button className="btn btn-dark" type="button" disabled={!activeTenant} onClick={handleIssueKey}>
                      Issue Scoped Agent API Key
                    </button>
                  </div>
                  {issuedKey && (
                    <div className="cite-card">
                      <strong>Copy once (stored hashed):</strong> <code>{issuedKey}</code>
                    </div>
                  )}
                </div>
              </div>
            </div>
          </>
        )}

        {/* TAB 2: PIPELINES & AIRFLOW DAGS */}
        {tab === "pipelines" && (
          <>
            <div className="page-header">
              <div>
                <h2>Multimodal Pipelines &amp; 6-Stage Airflow DAG Studio</h2>
                <p>Focused on lightweight Structured &amp; Semi-Structured data; Image &amp; Video remain skeleton stubs.</p>
              </div>
              <div className="btn-row" style={{ marginTop: 0 }}>
                <button className="btn btn-teal" type="button" disabled={!activeTenant} onClick={() => runDemoScenario("csv")}>
                  Demo: Load Orders CSV
                </button>
                <button className="btn btn-ghost" type="button" disabled={!activeTenant} onClick={() => runDemoScenario("shrink")}>
                  Demo: Upsert + Shrink (Orphans)
                </button>
                <button className="btn btn-ghost" type="button" disabled={!activeTenant} onClick={() => runDemoScenario("acl")}>
                  Demo: ACL-Only Patch
                </button>
                <button className="btn btn-ghost" type="button" disabled={!activeTenant} onClick={() => runDemoScenario("delete")}>
                  Demo: Soft-Delete Row
                </button>
              </div>
            </div>

            <div className="grid-2">
              <form className="card" onSubmit={handleCreatePipeline}>
                <h3>Register Pipeline (Dynamic Airflow DAG)</h3>
                <label>Pipeline ID</label>
                <input value={pId} onChange={(e) => setPId(e.target.value)} required />
                <label>Source ID</label>
                <input value={pSource} onChange={(e) => setPSource(e.target.value)} required />
                <label>Processor Modality</label>
                <select value={pModality} onChange={(e) => setPModality(e.target.value as Modality)}>
                  <option value="structured">Structured (CSV / TSV / JSON Table — Phase 1 Active)</option>
                  <option value="semi_structured">Semi-Structured (JSON / JSONL / XML / Logs — Phase 1 Active)</option>
                  <option value="image" disabled>Image OCR/VLM (Phase 3 Skeleton Only)</option>
                  <option value="video" disabled>Video STT/Keyframes (Phase 3 Skeleton Only)</option>
                </select>
                <button className="btn" type="submit" disabled={!activeTenant} style={{ marginTop: 12 }}>
                  Create Pipeline &amp; DAG Spec
                </button>
              </form>

              <div className="card">
                <h3>Drag &amp; Drop Data Ingestion</h3>
                <div
                  className={`dropzone ${dragOver ? "over" : ""}`}
                  onDragOver={(e) => { e.preventDefault(); setDragOver(true); }}
                  onDragLeave={() => setDragOver(false)}
                  onDrop={(e) => {
                    e.preventDefault();
                    setDragOver(false);
                    const f = e.dataTransfer.files?.[0];
                    if (f) setUploadFile(f);
                  }}
                  onClick={() => document.getElementById("file-input-vdl")?.click()}
                >
                  <strong>{uploadFile ? `Selected: ${uploadFile.name} (${uploadFile.size} bytes)` : "Drop .csv, .json, .xml, or .log file here (or click)"}</strong>
                  <p>Triggers Bronze &rarr; Silver MERGE &rarr; Gold CDF &rarr; Vector DB sync</p>
                  <input
                    id="file-input-vdl"
                    type="file"
                    style={{ display: "none" }}
                    onChange={(e) => setUploadFile(e.target.files?.[0] ?? null)}
                  />
                </div>
                <label>Optional ACL Tags (comma-separated)</label>
                <input value={uploadAcl} onChange={(e) => setUploadAcl(e.target.value)} placeholder="finance,ops" />
                <div className="btn-row">
                  {pipelines.map((p) => (
                    <button
                      key={p.pipeline_id}
                      className="btn btn-teal"
                      type="button"
                      disabled={!uploadFile}
                      onClick={() => handleUpload(p.pipeline_id)}
                    >
                      Run on {p.pipeline_id} ({p.modality})
                    </button>
                  ))}
                </div>
              </div>
            </div>

            {selectedRun?.result.stages && (
              <div className="card">
                <h3>
                  <span>Interactive 6-Stage DAG Execution: <code>{selectedRun.result.dag_id}</code></span>
                  <span className="badge badge-teal">Pool: {selectedRun.result.pool}</span>
                </h3>
                <div className="dag-flow">
                  {selectedRun.result.stages.map((st, idx) => (
                    <div key={st.stage} className="dag-node">
                      <div className="st-num">Stage {idx + 1} &bull; {st.status}</div>
                      <div className="st-name">{st.stage}</div>
                      <div className="st-det">{st.detail}</div>
                    </div>
                  ))}
                </div>
              </div>
            )}

            <div className="card">
              <h3>Upsert, Orphan Cleanup &amp; CDF Audit History (Click Row to Inspect Stages)</h3>
              <table className="table">
                <thead>
                  <tr>
                    <th>DAG ID</th>
                    <th>Inserted</th>
                    <th>Updated</th>
                    <th>ACL Patched</th>
                    <th>Deleted / Orphans</th>
                    <th>Skipped</th>
                    <th>Embeds Saved</th>
                    <th>Vec Upserted</th>
                  </tr>
                </thead>
                <tbody>
                  {runs.map((r) => (
                    <tr
                      key={r.run_id}
                      className={`clickable ${selectedRun?.run_id === r.run_id ? "selected" : ""}`}
                      onClick={() => setSelectedRun(r)}
                    >
                      <td><code>{r.result.dag_id}</code></td>
                      <td>{r.result.stats.silver_inserted}</td>
                      <td>{r.result.stats.silver_updated}</td>
                      <td>{r.result.stats.silver_acl_patched}</td>
                      <td>{r.result.stats.gold_orphans_deleted}</td>
                      <td>{r.result.stats.silver_skipped}</td>
                      <td>{r.result.stats.embed_calls_saved}</td>
                      <td>{r.result.stats.vectors_upserted}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        )}

        {/* TAB 3: LAKEHOUSE & CDF EXPLORER */}
        {tab === "lakehouse" && (
          <div className="card">
            <h3>
              <span>Gold Chunks &amp; Delta CDF Sync Explorer</span>
              <span className="badge badge-amber">Source of Truth</span>
            </h3>
            <div style={{ display: "flex", gap: 8, marginBottom: 12 }}>
              <input
                value={chunkFilter}
                onChange={(e) => setChunkFilter(e.target.value)}
                placeholder="Filter chunks by text or cite_ref..."
              />
              <button className="btn" type="button" disabled={!activeTenant} onClick={() => refreshWorkspace(activeTenant)}>
                Search
              </button>
            </div>
            <table className="table">
              <thead>
                <tr>
                  <th>Cite Ref</th>
                  <th>Modality</th>
                  <th>ACL Tags</th>
                  <th>Chunk Text</th>
                  <th>Chunk Hash (SHA-256)</th>
                </tr>
              </thead>
              <tbody>
                {chunks.map((c) => (
                  <tr key={c.chunk_id}>
                    <td><code>{c.cite_ref}</code></td>
                    <td><span className="badge">{c.modality}</span></td>
                    <td>{c.acl_tags.join(", ") || "public"}</td>
                    <td>{c.chunk_text}</td>
                    <td><code>{c.chunk_hash.slice(0, 12)}...</code></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {/* TAB 4: AGENT STUDIO & STREAMING PLAYGROUND */}
        {tab === "agents" && (
          <div className="chat-layout">
            <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
              <form className="card" onSubmit={handleCreateAgent}>
                <h3>Deploy Tenant Agent</h3>
                <label>Agent ID</label>
                <input value={aId} onChange={(e) => setAId(e.target.value)} required />
                <label>Agent Name</label>
                <input value={aName} onChange={(e) => setAName(e.target.value)} required />
                <label>System Prompt</label>
                <textarea rows={3} value={aPrompt} onChange={(e) => setAPrompt(e.target.value)} />
                <label>Retrieval Top-K: {topK}</label>
                <input type="range" min={1} max={10} value={topK} onChange={(e) => setTopK(Number(e.target.value))} />
                <button className="btn" type="submit" disabled={!activeTenant} style={{ marginTop: 10 }}>
                  Save &amp; Bind Agent
                </button>
              </form>

              <div className="card">
                <h3>Plug-and-Play Plugin Snippet</h3>
                <div className="code-snippet">
{`curl -X POST http://127.0.0.1:8000/v1/agents/${selectedAgent || "acme_copilot"}/ask \\
  -H "Content-Type: application/json" \\
  -H "${issuedKey ? `X-API-Key: ${issuedKey}` : `X-Tenant-Id: ${activeTenant || "acme"}`}" \\
  -d '{"prompt": "Summarize revenue", "acl_tags": ${JSON.stringify(chatAcl)}}'`}
                </div>
              </div>
            </div>

            <div className="card chat-window">
              <h3>
                <span>SSE Streaming Agent Playground</span>
                <select
                  style={{ width: 220 }}
                  value={selectedAgent}
                  onChange={(e) => setSelectedAgent(e.target.value)}
                >
                  {agents.length === 0 && <option value="">Deploy an agent first &larr;</option>}
                  {agents.map((a) => (
                    <option key={a.agent_id} value={a.agent_id}>{a.name} ({a.agent_id})</option>
                  ))}
                </select>
              </h3>

              <div style={{ marginBottom: 8 }}>
                <small style={{ color: "#64748b", fontWeight: 700 }}>
                  Caller ACL Role Filter (leave empty for all, or click to restrict):
                </small>
                <div className="chip-row">
                  {ACL_PRESETS.map((tag) => (
                    <button
                      key={tag}
                      type="button"
                      className={`chip ${chatAcl.includes(tag) ? "active" : ""}`}
                      onClick={() => toggleAclChip(tag)}
                    >
                      {tag}
                    </button>
                  ))}
                </div>
              </div>

              <div className="chat-messages">
                {messages.length === 0 && (
                  <p style={{ color: "#64748b", fontSize: 13 }}>
                    Ask anything about your ingested CSV, JSON, or XML records. Responses stream live over SSE with grounded citations.
                  </p>
                )}
                {messages.map((m, i) => (
                  <div key={i} className={`msg ${m.role === "user" ? "msg-user" : "msg-bot"}`}>
                    <div>{m.content || (streaming && m.role === "assistant" ? "Streaming..." : "")}</div>
                    {m.meta && (
                      <div style={{ fontSize: 11, color: "#64748b", marginTop: 6 }}>{m.meta}</div>
                    )}
                    {m.citations && m.citations.length > 0 && (
                      <div>
                        {m.citations.map((c) => (
                          <div key={c.chunk_id} className="cite-card">
                            <strong>{c.cite_ref}</strong> &bull; score {(c.score * 100).toFixed(1)}%
                            <div className="score-bar">
                              <div className="score-fill" style={{ width: `${Math.max(8, Math.min(100, c.score * 100))}%` }} />
                            </div>
                            <div style={{ marginTop: 4 }}>{c.snippet}</div>
                          </div>
                        ))}
                      </div>
                    )}
                  </div>
                ))}
              </div>

              <form onSubmit={handleSendChat} style={{ display: "flex", gap: 8, marginTop: 10 }}>
                <input
                  value={question}
                  onChange={(e) => setQuestion(e.target.value)}
                  placeholder="Ask your agent (e.g. What did Northwind buy?)"
                  disabled={!selectedAgent || streaming}
                />
                <button className="btn btn-teal" type="submit" disabled={!selectedAgent || streaming}>
                  {streaming ? "Streaming..." : "Send"}
                </button>
              </form>
            </div>
          </div>
        )}
      </main>
    </div>
  );
}

export default App;
