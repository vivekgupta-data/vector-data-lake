# Web UI — React + TypeScript (Phase 1 MVP)

Self-service multi-tenant portal built with React 18, TypeScript, and Vite:
- **1. Tenants & Cloud Setup:** Onboard Pooled or BYOC tenants and issue scoped API keys (`X-API-Key`).
- **2. Pipelines & Delta Sync:** Create Structured / Semi-Structured pipelines, upload CSV/JSON/XML/log files, and view 6-stage Delta CDF upsert/delete audit runs.
- **3. Agent Studio & Playground:** Create agents bound to tenant namespaces and test grounded RAG queries with inline citations.

## Run Locally (requires Node.js 18+)
```powershell
cd apps/web-ui
npm install
npm run dev
```
*(In another terminal, start the backend API: `uvicorn services.app:app --reload --port 8000`)*
