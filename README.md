# Unified Vector Data Lake Platform

A **cloud-agnostic, multi-tenant multimodal data lake and AI agent platform** built on open-format **Delta Lake**, **Apache Airflow**, **PySpark / Python**, **FastAPI**, and **React**.

> **Current Stage:** **Phase 1 — Vertical Slice MVP** (lightweight Structured & Semi-Structured processors, Bronze → Silver MERGE → Gold MERGE+CDF with orphan cleanup, Qdrant baseline sync, Airflow 6-stage Dynamic DAG Factory, FastAPI Control Plane & Agent Serving APIs, and React + TypeScript UI).

---

## Confirmed Design Decisions

| Decision | Choice |
| :--- | :--- |
| **Primary Cloud Target** | Local lightweight stack first → **Azure first** (`ADLS Gen2`, `Azure Databricks`, `Azure OpenAI`, `Key Vault`), then AWS & GCP |
| **Default Vector DB** | **Qdrant** (lightweight Docker/K8s prototype default, with hybrid search & tenant filtering) |
| **Tenancy Model** | **Both** — Pooled multi-tenant SaaS & Siloed / BYOC from the same config-driven codebase |
| **Phase 1 Focus Modalities** | **Structured** and **Semi-Structured** (lightweight compute); `text` ready; **`image` & `video` are skeleton stubs only** |
| **Delivery Workflow** | Phase-wise implementation with review, testing, and GitHub backup between phases |

See the full architecture & 22-week plan in [Unified_Vector_Data_Lake_Architecture_and_Implementation_Plan.docx](Unified_Vector_Data_Lake_Architecture_and_Implementation_Plan.docx) and diagrams in [images/](images/).

---

## Repository Structure (Phase 0)

```text
vector_data_lake/
├── pyproject.toml                   # Python 3.11+ config, pytest paths, ruff, mypy
├── docker-compose.yml               # Lightweight stack: Postgres, Redis, MinIO, Qdrant
├── .env.example                     # Safe local & Azure env variable template
├── .github/workflows/ci.yml         # GitHub Actions CI (ruff + mypy + pytest)
├── packages/
│   ├── core/vdl_core/               # Zero-vendor-SDK models, hashing, schemas, contracts, registry
│   ├── adapters/
│   │   ├── storage/                 # vdl_storage_local (working) | vdl_storage_adls (Azure skeleton)
│   │   ├── compute/                 # vdl_compute_local (working) | vdl_compute_databricks (Azure skeleton)
│   │   ├── vectordb/                # vdl_vec_qdrant (in-memory + Qdrant client adapter)
│   │   ├── llm/                     # vdl_llm_mock (working) | vdl_llm_azure_openai (Azure skeleton)
│   │   └── secrets/                 # vdl_secrets_local (working) | vdl_secrets_azure_kv (Azure skeleton)
│   └── processors/                  # 5 ISOLATED packages implementing BaseProcessor
│       ├── vdl_proc_structured/     # Phase 1 priority (lightweight)
│       ├── vdl_proc_semistructured/ # Phase 1 priority (lightweight)
│       ├── vdl_proc_text/           # Ready for later phase
│       ├── vdl_proc_image/          # Skeleton stub only (no heavy deps)
│       └── vdl_proc_video/          # Skeleton stub only (no heavy deps)
├── lakehouse/                       # Phase 1 placeholder (Bronze/Silver/Gold/CDF jobs)
├── orchestration/                   # Phase 1 placeholder (Airflow DAG Factory)
├── services/                        # Phase 1 placeholder (Control Plane & Agent APIs)
├── apps/web-ui/                     # Phase 1 placeholder (React + TypeScript UI)
├── infra/azure/                     # Phase 2a placeholder (Azure IaC)
└── tests/
    ├── contract/                    # Adapter conformance & multi-tenant isolation tests
    └── unit/                        # Deterministic hashing, config & architecture guardrail tests
```

---

## Quick Start (Phase 0 Verification)

### 1. Run unit & contract tests (zero Docker or cloud creds needed!)
```powershell
python -m pip install pytest
python -m pytest
```
*(Or using the PowerShell helper: `.\scripts\verify_phase0.ps1`)*

### 2. Optional: Start the lightweight local Docker stack
```powershell
Copy-Item .env.example .env
docker compose up -d
```
- **Qdrant Dashboard:** http://localhost:6333/dashboard
- **MinIO Console:** http://localhost:9001 (`vdladmin` / `vdladmin_dev_password`)
- **Postgres:** `localhost:5432` | **Redis:** `localhost:6379`

---

## Pushing Safely to GitHub (After Review)

```powershell
git init
git add .
git commit -m "chore: scaffold Phase 0 foundation (contracts, local/Qdrant adapters, Azure & multimodal skeletons, CI)"
git branch -M main
git remote add origin https://github.com/<your-username>/<your-repo>.git
git push -u origin main
```
*(Ensure `.env` is never committed — it is excluded by `.gitignore`.)*
