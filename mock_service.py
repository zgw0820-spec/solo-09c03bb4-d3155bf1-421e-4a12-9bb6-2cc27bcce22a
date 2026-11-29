"""Local target service for the load generator.

Response latency is chosen by the request sequence number, which the runner
sends in the ``X-Load-Seq`` header.  This makes slow-tail cases reproducible
without changing the runner::

    curl -s localhost:8001/admin/config -H 'content-type: application/json' \
         -d '{"default_ms": 20, "seq_delays_ms": {"0": 500, "25": 900},
              "fail_seqs": [10, 11], "fail_status": 503}'

``GET /work?seq=N`` can be called by hand; the same rules apply.
"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

app = FastAPI(title="Load target", version="1.0.0")


class TargetConfig(BaseModel):
    """Partial updates are merged into the current config."""

    default_ms: int = Field(default=20, ge=0, le=120_000)
    seq_delays_ms: dict[str, int] = Field(default_factory=dict)
    fail_seqs: list[int] = Field(default_factory=list)
    fail_status: int = Field(default=503, ge=400, le=599)


class _State:
    def __init__(self) -> None:
        self.config = TargetConfig()


state = _State()


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/admin/config")
async def get_config() -> dict[str, Any]:
    return state.config.model_dump()


@app.post("/admin/config")
async def set_config(payload: TargetConfig) -> dict[str, Any]:
    merged = state.config.model_copy(update=payload.model_dump(exclude_unset=True))
    state.config = merged
    return {"status": "updated", "config": merged.model_dump()}


@app.get("/work")
async def work(
    request: Request,
    seq: int | None = Query(default=None),
    fail: bool = Query(default=False),
) -> JSONResponse:
    config = state.config
    if seq is None:
        raw = request.headers.get("X-Load-Seq")
        try:
            seq = int(raw) if raw is not None else -1
        except ValueError:
            seq = -1

    delay_ms = config.seq_delays_ms.get(str(seq), config.default_ms)
    if delay_ms:
        await asyncio.sleep(delay_ms / 1000.0)

    body = {"seq": seq, "delay_ms": delay_ms}
    if fail or seq in config.fail_seqs:
        return JSONResponse(
            status_code=config.fail_status,
            content={**body, "error": "injected failure"},
        )
    return JSONResponse(content={**body, "ok": True})
