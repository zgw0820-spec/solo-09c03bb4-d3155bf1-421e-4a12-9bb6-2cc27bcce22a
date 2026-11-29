from __future__ import annotations

import asyncio
import time

import httpx
import pytest
from fastapi.testclient import TestClient

from app.engine import LoadRun, RunConfig, RunManager
from app.main import create_app


class ScriptedTransport(httpx.AsyncBaseTransport):
    """Fake target driven by the X-Load-Seq header.

    ``delays`` maps seq -> seconds before responding.
    ``statuses`` maps seq -> HTTP status code (default 200).
    ``started`` records seq -> asyncio.Event set when the request arrives.
    ``completed`` records seqs whose call actually ran to completion.
    ``cancelled`` records seqs cancelled by the runner.
    """

    def __init__(self) -> None:
        self.delays: dict[int, float] = {}
        self.statuses: dict[int, int] = {}
        self.started: dict[int, asyncio.Event] = {}
        self.seen: list[int] = []
        self.completed: list[int] = []
        self.cancelled: list[int] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        seq = int(request.headers["X-Load-Seq"])
        self.seen.append(seq)
        self.started.setdefault(seq, asyncio.Event()).set()
        try:
            await asyncio.sleep(self.delays.get(seq, 0.0))
        except asyncio.CancelledError:
            self.cancelled.append(seq)
            raise
        self.completed.append(seq)
        return httpx.Response(self.statuses.get(seq, 200), json={"seq": seq})


def poll(condition, timeout: float = 5.0, what: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {what}")


def wait_done(client: TestClient, run_id: str, timeout: float = 5.0) -> dict:
    poll(
        lambda: client.get(f"/runs/{run_id}").json()["state"] == "completed",
        timeout,
        "run completion",
    )
    return client.get(f"/runs/{run_id}").json()


def test_all_on_time() -> None:
    transport = ScriptedTransport()
    app = create_app("http://target.test", transport=transport)
    with TestClient(app) as client:
        response = client.post(
            "/runs",
            json={"rps": 100, "total": 20, "max_in_flight": 10, "timeout_ms": 1000},
        )
        assert response.status_code == 202
        snap = wait_done(client, response.json()["run_id"])
    assert snap["on_time"] == 20
    assert snap["queue_timeout"] == 0
    assert snap["response_timeout"] == 0
    assert snap["failed"] == 0
    assert snap["in_flight"] == 0
    assert snap["accounted"] == 20
    assert transport.seen == list(range(20))


def test_response_timeout_keeps_slot_and_counts_once() -> None:
    transport = ScriptedTransport()
    transport.delays = {0: 0.4}
    app = create_app("http://target.test", transport=transport)
    with TestClient(app) as client:
        run_id = client.post(
            "/runs",
            json={"rps": 1000, "total": 3, "max_in_flight": 1, "timeout_ms": 100},
        ).json()["run_id"]

        # Seq 0 is sent, expires at ~100ms, but its call keeps running.
        poll(
            lambda: client.get(f"/runs/{run_id}").json()["response_timeout"] == 1,
            what="response timeout",
        )
        live = client.get(f"/runs/{run_id}").json()
        assert live["in_flight"] == 1, "late call must still hold its slot"
        assert live["sent"] == 1
        assert live["state"] == "running"

        snap = wait_done(client, run_id, timeout=3.0)

    assert snap["response_timeout"] == 1
    assert snap["queue_timeout"] == 2, "queued seqs 1,2 expired while waiting"
    assert snap["sent"] == 1, "expired queued requests are never sent"
    assert snap["accounted"] == 3
    assert snap["in_flight"] == 0
    assert 0 in transport.completed, "late call was allowed to finish"
    assert transport.seen == [0]


def test_failed_call() -> None:
    transport = ScriptedTransport()
    transport.statuses = {1: 503}
    app = create_app("http://target.test", transport=transport)
    with TestClient(app) as client:
        run_id = client.post(
            "/runs",
            json={"rps": 500, "total": 4, "max_in_flight": 4, "timeout_ms": 1000},
        ).json()["run_id"]
        snap = wait_done(client, run_id)
    assert snap["failed"] == 1
    assert snap["on_time"] == 3
    assert snap["accounted"] == 4


def test_connection_error_is_failed() -> None:
    class Boom(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            raise httpx.ConnectError("refused", request=request)

    app = create_app("http://target.test", transport=Boom())
    with TestClient(app) as client:
        run_id = client.post(
            "/runs",
            json={"rps": 500, "total": 2, "max_in_flight": 2, "timeout_ms": 1000},
        ).json()["run_id"]
        snap = wait_done(client, run_id)
    assert snap["failed"] == 2
    assert snap["accounted"] == 2
    assert snap["in_flight"] == 0


def test_queue_is_fifo_and_sends_in_order() -> None:
    transport = ScriptedTransport()
    transport.delays = {0: 0.25}
    app = create_app("http://target.test", transport=transport)
    with TestClient(app) as client:
        run_id = client.post(
            "/runs",
            # arrivals at 0, 50, 100, 150 ms; seq 0 holds the only slot
            # until ~250 ms, all deadlines (300 ms) survive the wait.
            json={"rps": 20, "total": 4, "max_in_flight": 1, "timeout_ms": 300},
        ).json()["run_id"]
        snap = wait_done(client, run_id)
    assert transport.seen == [0, 1, 2, 3]
    assert snap["accounted"] == 4


def test_expired_queue_entries_are_skipped() -> None:
    """An expired queue head is dropped and a still-valid successor is sent."""

    transport = ScriptedTransport()
    transport.delays = {0: 0.35}
    app = create_app("http://target.test", transport=transport)
    with TestClient(app) as client:
        run_id = client.post(
            "/runs",
            # arrivals every 100 ms, 200 ms deadline:
            #   seq 0 at 0     -> sent, call ends 350 ms -> response timeout
            #   seq 1 at 100   -> deadline 300, expires while queued
            #   seq 2 at 200   -> deadline 400, sent when slot frees at 350
            json={"rps": 10, "total": 3, "max_in_flight": 1, "timeout_ms": 200},
        ).json()["run_id"]
        snap = wait_done(client, run_id)
    assert transport.seen == [0, 2]
    assert snap["sent"] == 2
    assert snap["response_timeout"] == 1
    assert snap["queue_timeout"] == 1
    assert snap["on_time"] == 1
    assert snap["accounted"] == 3


def test_conflict_validation_and_not_found() -> None:
    transport = ScriptedTransport()
    transport.delays = {0: 0.3}
    app = create_app("http://target.test", transport=transport)
    with TestClient(app) as client:
        body = {"rps": 100, "total": 1, "max_in_flight": 1, "timeout_ms": 5000}
        first = client.post("/runs", json=body)
        assert first.status_code == 202
        assert client.post("/runs", json=body).status_code == 409
        assert client.post("/runs", json={**body, "rps": 0}).status_code == 422
        assert client.get("/runs/nope").status_code == 404
        wait_done(client, first.json()["run_id"])
        # A finished run frees the slot for the next one.
        assert client.post("/runs", json=body).status_code == 202


def test_cancel_stops_run_and_marks_state() -> None:
    transport = ScriptedTransport()
    transport.delays = {0: 5.0}
    app = create_app("http://target.test", transport=transport)
    with TestClient(app) as client:
        run_id = client.post(
            "/runs",
            json={"rps": 100, "total": 100, "max_in_flight": 1, "timeout_ms": 5000},
        ).json()["run_id"]
        poll(lambda: 0 in transport.started, what="first request to start")
        snap = client.post(f"/runs/{run_id}/cancel").json()
        assert snap["state"] == "cancelled"
        assert snap["in_flight"] == 0


def test_snapshot_shape() -> None:
    transport = ScriptedTransport()
    app = create_app("http://target.test", transport=transport)
    with TestClient(app) as client:
        body = client.post(
            "/runs",
            json={"rps": 10, "total": 1, "max_in_flight": 1, "timeout_ms": 1000},
        ).json()
    for key in (
        "run_id",
        "state",
        "config",
        "in_flight",
        "queued",
        "sent",
        "scheduled",
        "on_time",
        "queue_timeout",
        "response_timeout",
        "failed",
        "accounted",
        "elapsed_ms",
        "started_at",
        "finished_at",
    ):
        assert key in body, key


def test_engine_deadline_measured_from_planned_arrival() -> None:
    """A request sent late (after queueing) still gets its original deadline."""

    async def scenario() -> None:
        transport = ScriptedTransport()
        transport.delays = {0: 0.05}
        run = LoadRun(
            RunConfig(rps=20, total=3, max_in_flight=1, timeout_ms=150),
            "http://target.test",
            transport=transport,
        )
        run.start()
        for _ in range(500):
            if run.done:
                break
            await asyncio.sleep(0.01)
        snap = run.snapshot()
        assert snap["state"] == "completed"
        assert snap["accounted"] == 3
        await run.cancel()

    asyncio.run(scenario())


def test_value_error_for_timeout_above_safety_cap() -> None:
    with pytest.raises(ValueError):
        LoadRun(
            RunConfig(rps=1, total=1, max_in_flight=1, timeout_ms=2000),
            "http://target.test",
            max_call_ms=1000,
        )


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))
