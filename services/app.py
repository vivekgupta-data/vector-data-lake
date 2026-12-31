"""Unified FastAPI application entrypoint combining Control Plane & Agent Serving APIs."""

from __future__ import annotations

import os
import sys
from pathlib import Path

# Allow running directly from repo root (`uvicorn services.app:app`) without editable installs
_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
for _pkg_dir in [
    _ROOT / "packages/core",
    *(_ROOT / "packages/adapters").glob("*/*"),
    *(_ROOT / "packages/processors").glob("*"),
]:
    if _pkg_dir.is_dir() and str(_pkg_dir) not in sys.path:
        sys.path.insert(0, str(_pkg_dir))

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse

from services.agent_serving_api.router import router as agent_router
from services.control_plane_api.router import router as control_router
from services.shared.runtime import PlatformRuntime


def create_app(
    data_dir: str | Path | None = None,
    vectordb_mode: str | None = None,
    qdrant_url: str | None = None,
) -> FastAPI:
    app = FastAPI(
        title="Unified Vector Data Lake API",
        version="0.1.0",
        description="Cloud-agnostic, multi-tenant Vector Data Lake Control Plane & Agent Serving API",
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[
            "http://localhost:5173",
            "http://127.0.0.1:5173",
            "http://localhost:3000",
        ],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    resolved_dir = data_dir or os.getenv("VDL_DATA_DIR", "./data")
    resolved_mode = vectordb_mode or os.getenv("VDL_VECTORDB_MODE", "qdrant_memory")
    app.state.runtime = PlatformRuntime(
        data_dir=resolved_dir,
        vectordb_mode=resolved_mode,
        qdrant_url=qdrant_url,
    )
    app.include_router(control_router)
    app.include_router(agent_router)

    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse(url="/docs")

    return app


app = create_app()
