import React, { useEffect, useState } from "react";
import {
  AgentDef,
  api,
  AskResponse,
  Modality,
  PipelineDef,
  PipelineRunRecord,
  TenancyTier,
  TenantConfig,
} from "./api/client";

type Tab = "tenants" | "pipelines" | "agents";

export function App() {
  const [tab, setTab] = useState<Tab>("tenants");
  const [tenants, setTenants] = useState<TenantConfig[]>([]);
  const [activeTenant, setActiveTenant] = useState<string>("");
  const [pipelines, setPipelines] = useState<PipelineDef[]>([]);
  const [runs, setRuns] = useState<PipelineRunRecord[]>([]);
  const [agents, setAgents] = useState<AgentDef[]>([]);
  const [status, setStatus] = useState<string>("");
  const [error, setError] = useState<string>("");

  // Tenant form
  const [tId, setTId] = useState("acme");
  const [tName, setTName] = useState("Acme Corp");
  const [tTier, setTTier] = useState<TenancyTier>("pooled");
  const [issuedKey, setIssuedKey] = useState("");

  // Pipeline form
  const [pId, setPId] = useState("orders_csv");
  const [pSource, setPSource] = useState("erp_orders");
  const [pModality, setPModality] = useState<Modality>("structured");
  const [uploadFile, setUploadFile] = useState<File | null>(null);
  const [uploadAcl, setUploadAcl] = useState("");

  // Agent form & playground
  const [aId, setAId] = useState("sales_assistant");
  const [aName, setAName] = useState("Sales Insights Agent");
  const [aPrompt, setAPrompt] = useState("Answer strictly using verified tenant lake records.");
  const [selectedAgent, setSelectedAgent] = useState("");
  const [question, setQuestion] = useState("");
  const [askResult, setAskResult] = useState<AskResponse | null>(null);

  const refreshTenants = async () => {
    try {
      const list = await api.listTenants();
      setTenants(list);
      if (!activeTenant && list.length > 0) setActiveTenant(list[0].tenant_id);
    } catch (e) {
      setError(String(e));
    }
  };

  const refreshTenantResources = async (tid: string) => {
    if (!tid) return;
    try {
      const [p, r, a] = await Promise.all([
        api.listPipelines(tid),
        api.listRuns(tid),
        api.listAgents(tid),
      ]);
      setPipelines(p);
      setRuns(r);
      setAgents(a);
      if (a.length > 0 && !selectedAgent) setSelectedAgent(a[0].agent_id);
    } catch (e) {
      setError(String(e));
    }
  };

  useEffect(() => {
    void refreshTenants();
  }, []);

  useEffect(() => {
    if (activeTenant) void refreshTenantResources(activeTenant);
  }, [activeTenant]);

  const handleCreateTenant = async (e: React.FormEvent) => {
    e.preventDefault();
    setError("");
    try {
      await api.createTenant({
        tenant_id: tId,
        display_name: tName,
        tenancy_tier: tTier,
        vectordb_provider: "qdrant",
      });
      await refreshTenants();
      setActiveTenant(tId);
      setStatus(`Tenant '${tId}' saved (${tTier}, Qdrant baseline).`);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleIssueKey = async () => {
    if (!activeTenant) return;
    setError("");
    try {
      const res = await api.createApiKey(activeTenant);
      setIssuedKey(res.api_key);
      setStatus("Issued scoped API key for external agent plugins.");
    } catch (err) {
      setError(String(err));
    }
  };

  const handleCreatePipeline = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeTenant) return;
    setError("");
    try {
      await api.createPipeline(activeTenant, {
        pipeline_id: pId,
        source_id: pSource,
        modality: pModality,
        schedule: "@hourly",
        processor_config: pModality === "structured" ? { primary_key: "id" } : { id_field: "id" },
      });
      await refreshTenantResources(activeTenant);
      setStatus(`Pipeline '${pId}' registered with 6-stage Airflow DAG topology.`);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleUpload = async (pipelineId: string) => {
    if (!activeTenant || !uploadFile) return;
    setError("");
    try {
      await api.uploadToPipeline(activeTenant, pipelineId, uploadFile, uploadAcl);
      await refreshTenantResources(activeTenant);
      setStatus(`Ingested '${uploadFile.name}' through Bronze → Silver MERGE → Gold CDF → Qdrant.`);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleCreateAgent = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeTenant) return;
    setError("");
    try {
      await api.createAgent(activeTenant, {
        agent_id: aId,
        name: aName,
        system_prompt: aPrompt,
      });
      await refreshTenantResources(activeTenant);
      setSelectedAgent(aId);
      setStatus(`Agent '${aId}' created and bound to tenant namespace.`);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleAsk = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeTenant || !selectedAgent || !question.trim()) return;
    setError("");
    try {
      const res = await api.askAgent(activeTenant, selectedAgent, question);
      setAskResult(res);
    } catch (err) {
      setError(String(err));
    }
  };

  return (
    <>
      <header className="topbar">
        <div>
          <h1>Unified Vector Data Lake</h1>
          <span>Cloud-Agnostic Multi-Tenant Platform &bull; Qdrant Baseline &bull; Phase 1 MVP</span>
        </div>
        <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
          <span>Active Tenant:</span>
          <select
            style={{ width: 200 }}
            value={activeTenant}
            onChange={(e) => setActiveTenant(e.target.value)}
          >
            {tenants.length === 0 && <option value="">No tenants yet</option>}
            {tenants.map((t) => (
              <option key={t.tenant_id} value={t.tenant_id}>
                {t.display_name} ({t.tenancy_tier})
              </option>
            ))}
          </select>
        </div>
      </header>

      <main className="container">
        {status && <div className="status-banner">{status}</div>}
        {error && <div className="err-banner">{error}</div>}

        <div className="tabs">
          <button className={`tab ${tab === "tenants" ? "active" : ""}`} onClick={() => setTab("tenants")}>
            1. Tenants &amp; Cloud Setup
          </button>
          <button className={`tab ${tab === "pipelines" ? "active" : ""}`} onClick={() => setTab("pipelines")}>
            2. Pipelines &amp; Delta Sync
          </button>
          <button className={`tab ${tab === "agents" ? "active" : ""}`} onClick={() => setTab("agents")}>
            3. Agent Studio &amp; Playground
          </button>
        </div>

        {tab === "tenants" && (
          <div className="grid-2">
            <form className="card" onSubmit={handleCreateTenant}>
              <h2>Onboard Business Tenant (Pooled / BYOC)</h2>
              <label>Tenant ID</label>
              <input value={tId} onChange={(e) => setTId(e.target.value)} required />
              <label>Display Name</label>
              <input value={tName} onChange={(e) => setTName(e.target.value)} required />
              <label>Tenancy Deployment Tier</label>
              <select value={tTier} onChange={(e) => setTTier(e.target.value as TenancyTier)}>
                <option value="pooled">Pooled Multi-Tenant SaaS</option>
                <option value="siloed_byoc">Siloed / BYOC (Azure-First Ready)</option>
              </select>
              <button className="btn" type="submit">Save Tenant</button>
            </form>

            <div className="card">
              <h2>Scoped Agent Plugin API Keys</h2>
              <p style={{ fontSize: 13, color: "#475569" }}>
                Issue a tenant-scoped key for external plugins calling <code>POST /v1/agents/&#123;id&#125;/ask</code>.
              </p>
              <button className="btn btn-teal" onClick={handleIssueKey} disabled={!activeTenant}>
                Issue Key for {activeTenant || "..."}
              </button>
              {issuedKey && (
                <div className="cite-card">
                  <strong>Copy once:</strong> <code>{issuedKey}</code>
                </div>
              )}
            </div>
          </div>
        )}

        {tab === "pipelines" && (
          <>
            <div className="grid-2">
              <form className="card" onSubmit={handleCreatePipeline}>
                <h2>Create Lightweight Pipeline (Structured / Semi-Structured)</h2>
                <label>Pipeline ID</label>
                <input value={pId} onChange={(e) => setPId(e.target.value)} required />
                <label>Source ID</label>
                <input value={pSource} onChange={(e) => setPSource(e.target.value)} required />
                <label>Modality</label>
                <select value={pModality} onChange={(e) => setPModality(e.target.value as Modality)}>
                  <option value="structured">Structured (CSV / TSV / JSON Table)</option>
                  <option value="semi_structured">Semi-Structured (JSON / JSONL / XML / Logs)</option>
                </select>
                <button className="btn" type="submit" disabled={!activeTenant}>Create Pipeline</button>
              </form>

              <div className="card">
                <h2>Upload &amp; Run 6-Stage Delta CDF Sync</h2>
                <label>Select Data File (.csv, .json, .xml, .log)</label>
                <input type="file" onChange={(e) => setUploadFile(e.target.files?.[0] ?? null)} />
                <label>Optional ACL Tags (comma-separated)</label>
                <input value={uploadAcl} onChange={(e) => setUploadAcl(e.target.value)} placeholder="finance,exec" />
                {pipelines.map((p) => (
                  <button
                    key={p.pipeline_id}
                    className="btn btn-teal"
                    style={{ marginRight: 8 }}
                    disabled={!uploadFile}
                    onClick={() => handleUpload(p.pipeline_id)}
                  >
                    Upload to {p.pipeline_id} ({p.modality})
                  </button>
                ))}
              </div>
            </div>

            <div className="card">
              <h2>Pipeline Run &amp; Upsert Audit History</h2>
              <table className="table">
                <thead>
                  <tr>
                    <th>DAG ID</th>
                    <th>Status</th>
                    <th>Inserted</th>
                    <th>Updated</th>
                    <th>ACL Patched</th>
                    <th>Orphans/Deleted</th>
                    <th>Vec Upserted</th>
                  </tr>
                </thead>
                <tbody>
                  {runs.map((r) => (
                    <tr key={r.run_id}>
                      <td><code>{r.result.dag_id}</code></td>
                      <td><span className="badge">{r.status}</span></td>
                      <td>{r.result.stats.silver_inserted}</td>
                      <td>{r.result.stats.silver_updated}</td>
                      <td>{r.result.stats.silver_acl_patched}</td>
                      <td>{r.result.stats.gold_orphans_deleted}</td>
                      <td>{r.result.stats.vectors_upserted}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        )}

        {tab === "agents" && (
          <div className="grid-2">
            <form className="card" onSubmit={handleCreateAgent}>
              <h2>Agent Studio</h2>
              <label>Agent ID</label>
              <input value={aId} onChange={(e) => setAId(e.target.value)} required />
              <label>Agent Name</label>
              <input value={aName} onChange={(e) => setAName(e.target.value)} required />
              <label>System Prompt</label>
              <textarea rows={3} value={aPrompt} onChange={(e) => setAPrompt(e.target.value)} />
              <button className="btn" type="submit" disabled={!activeTenant}>Deploy Agent</button>
            </form>

            <form className="card" onSubmit={handleAsk}>
              <h2>Chat Playground (Grounded RAG + Citations)</h2>
              <label>Select Agent</label>
              <select value={selectedAgent} onChange={(e) => setSelectedAgent(e.target.value)}>
                {agents.map((a) => (
                  <option key={a.agent_id} value={a.agent_id}>{a.name} ({a.agent_id})</option>
                ))}
              </select>
              <label>Prompt</label>
              <input value={question} onChange={(e) => setQuestion(e.target.value)} placeholder="Ask about your ingested data..." />
              <button className="btn btn-teal" type="submit" disabled={!selectedAgent}>Send Prompt</button>

              {askResult && (
                <div style={{ marginTop: 14 }}>
                  <p style={{ fontSize: 13.5, whiteSpace: "pre-wrap" }}>{askResult.answer}</p>
                  <small style={{ color: "#64748b" }}>
                    Trace: {askResult.trace_id} &bull; {askResult.latency_ms} ms &bull; {askResult.citations.length} citations
                  </small>
                  {askResult.citations.map((c) => (
                    <div key={c.chunk_id} className="cite-card">
                      <strong>{c.cite_ref}</strong> (score {c.score.toFixed(3)}) — {c.snippet}
                    </div>
                  ))}
                </div>
              )}
            </form>
          </div>
        )}
      </main>
    </>
  );
}
export default App;
