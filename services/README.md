# Platform Services (Phase 1)

Will hold:
- `control-plane-api/` — FastAPI tenant, cloud connection, connector, pipeline & RBAC APIs
- `agent-serving-api/` — Plug-and-play `POST /v1/agents/{id}/ask`, `/stream`, `/retrieve` + citations
- `mcp-server/` — Optional MCP tool wrapper for external agent ecosystems
