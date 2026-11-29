"""Open-loop load generator API.

Endpoints
---------
POST /runs                  start a run (409 while another run is active)
GET  /runs                  list known runs (bounded history)
GET  /runs/{run_id}         live snapshot: in-flight and per-outcome counters
POST /runs/{run_id}/cancel  stop early
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.engine import RunConflict, RunConfig, RunManager

MAX_CALL_MS = int(os.getenv("LOADGEN_MAX_CALL_MS", "60000"))


class RunRequest(BaseModel):
    rps: float = Field(gt=0, le=10_000, description="planned requests per second")
    total: int = Field(gt=0, le=1_000_000, description="planned request count")
    max_in_flight: int = Field(gt=0, le=10_000, description="in-flight cap")
    timeout_ms: int = Field(
        gt=0, description="per-request deadline, measured from planned arrival"
    )
    path: str = Field(
        default="/work",
        pattern=r"^/[A-Za-z0-9._~/-]*$",
        description="path on the load target service",
    )


def create_app(
    target_base_url: str | None = None,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    target = (
        target_base_url
        or os.getenv("LOADGEN_TARGET_URL")
        or "http://target:8001"
    ).rstrip("/")
    manager = RunManager(target, max_call_ms=MAX_CALL_MS, transport=transport)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        await manager.shutdown()

    app = FastAPI(
        title="Open-loop load generator", version="1.0.0", lifespan=lifespan
    )
    app.state.manager = manager
    app.state.target_url = target

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok", "target": target}

    @app.post("/runs", status_code=202)
    async def start_run(payload: RunRequest) -> JSONResponse:
        try:
            run = manager.start(RunConfig(**payload.model_dump()))
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except RunConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return JSONResponse(status_code=202, content=run.snapshot())

    @app.get("/runs")
    async def list_runs() -> dict[str, list[dict]]:
        return {"runs": [run.snapshot() for run in manager.list()]}

    @app.get("/runs/{run_id}")
    async def get_run(run_id: str) -> dict:
        run = manager.get(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="unknown run_id")
        return run.snapshot()

    @app.post("/runs/{run_id}/cancel")
    async def cancel_run(run_id: str) -> dict:
        run = manager.get(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="unknown run_id")
        await run.cancel()
        return run.snapshot()

    return app


app = create_app()
