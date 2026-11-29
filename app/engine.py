"""Open-loop load runner.

Timing model
------------
* Requests are *planned* at ``start + seq / rps`` (open loop: the next
  arrival does not wait for previous responses).
* The per-request deadline is measured from that planned arrival time,
  **not** from the moment the request is actually sent.
* At most ``max_in_flight`` HTTP calls may be outstanding.  Requests that
  cannot be sent immediately wait in a FIFO queue in arrival order.
* A queued request whose deadline passes is skipped and counted as
  ``queue_timeout``; it is never sent.
* A sent request whose deadline passes is counted as ``response_timeout``
  while its HTTP call is left running.  The in-flight slot is released only
  when that call actually finishes (or reaches the ``max_call_ms`` safety
  cap, which exists only so a hung socket cannot pin a slot forever).
* Every request is accounted for exactly once; a late completion of a
  timed-out call never changes that request's outcome.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Iterable

import httpx


class Outcome(str, Enum):
    ON_TIME = "on_time"
    QUEUE_TIMEOUT = "queue_timeout"
    RESPONSE_TIMEOUT = "response_timeout"
    FAILED = "failed"


class RunConflict(Exception):
    """Raised when a run is started while another one is still active."""


@dataclass(frozen=True)
class RunConfig:
    rps: float
    total: int
    max_in_flight: int
    timeout_ms: int
    path: str = "/work"


@dataclass
class _Request:
    seq: int
    scheduled_at: float
    deadline: float
    sent_at: float | None = None
    outcome: Outcome | None = None


@dataclass
class _Counters:
    on_time: int = 0
    queue_timeout: int = 0
    response_timeout: int = 0
    failed: int = 0

    @property
    def accounted(self) -> int:
        return (
            self.on_time
            + self.queue_timeout
            + self.response_timeout
            + self.failed
        )

    def as_dict(self) -> dict[str, int]:
        return {
            "on_time": self.on_time,
            "queue_timeout": self.queue_timeout,
            "response_timeout": self.response_timeout,
            "failed": self.failed,
        }


class LoadRun:
    """A single open-loop run.  All state lives on one asyncio event loop."""

    def __init__(
        self,
        config: RunConfig,
        target_base_url: str,
        *,
        max_call_ms: int = 60_000,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if config.timeout_ms > max_call_ms:
            raise ValueError("timeout_ms must not exceed max_call_ms")
        self.run_id = f"run_{uuid.uuid4().hex[:12]}"
        self.config = config
        self._target_url = target_base_url.rstrip("/") + config.path
        self._max_call_s = max_call_ms / 1000.0
        self._transport = transport
        self._clock = clock

        self._queue: deque[_Request] = deque()
        self._kick = asyncio.Event()
        self._in_flight = 0
        self._sent = 0
        self._scheduled = 0
        self._counters = _Counters()
        self._state = "pending"
        self._error: str | None = None

        self._t0 = 0.0
        self._finished_mono: float | None = None
        self._started_at = ""
        self._finished_at: str | None = None
        self._scheduling_done = False
        self._tasks: set[asyncio.Task[Any]] = set()
        self._http: httpx.AsyncClient | None = None

    # ------------------------------------------------------------------ API

    def start(self) -> None:
        self._t0 = self._clock()
        self._started_at = datetime.now(timezone.utc).isoformat()
        self._state = "running"
        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=5.0, read=None, write=5.0, pool=None),
            limits=httpx.Limits(
                max_connections=self.config.max_in_flight,
                max_keepalive_connections=self.config.max_in_flight,
            ),
            transport=self._transport,
        )
        self._spawn(self._schedule())
        self._spawn(self._dispatch())

    @property
    def done(self) -> bool:
        return self._state in {"completed", "failed", "cancelled"}

    def snapshot(self) -> dict[str, Any]:
        now = self._clock()
        end = self._finished_mono if self._finished_mono is not None else now
        return {
            "run_id": self.run_id,
            "state": self._state,
            "config": {
                "rps": self.config.rps,
                "total": self.config.total,
                "max_in_flight": self.config.max_in_flight,
                "timeout_ms": self.config.timeout_ms,
                "path": self.config.path,
            },
            "target": self._target_url,
            "in_flight": self._in_flight,
            "queued": len(self._queue),
            "scheduled": self._scheduled,
            "sent": self._sent,
            **self._counters.as_dict(),
            "accounted": self._counters.accounted,
            "elapsed_ms": round(max(0.0, end - self._t0) * 1000, 1),
            "started_at": self._started_at,
            "finished_at": self._finished_at,
            "error": self._error,
        }

    async def cancel(self) -> None:
        if self.done:
            return
        self._state = "cancelled"
        self._finished_mono = self._clock()
        self._finished_at = datetime.now(timezone.utc).isoformat()
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._close_http()

    # -------------------------------------------------------------- internal

    def _spawn(self, coro: Any) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _schedule(self) -> None:
        """Emit one request at each planned arrival time."""
        try:
            interval = 1.0 / self.config.rps
            timeout_s = self.config.timeout_ms / 1000.0
            for seq in range(self.config.total):
                due = self._t0 + seq * interval
                delay = due - self._clock()
                if delay > 0:
                    await asyncio.sleep(delay)
                self._queue.append(
                    _Request(seq=seq, scheduled_at=due, deadline=due + timeout_s)
                )
                self._scheduled += 1
                self._kick.set()
        finally:
            self._scheduling_done = True
            self._kick.set()

    async def _dispatch(self) -> None:
        """Send queued requests FIFO while a slot is free; expire stale ones."""
        try:
            while True:
                now = self._clock()
                while self._queue and self._queue[0].deadline <= now:
                    self._finalize(self._queue.popleft(), Outcome.QUEUE_TIMEOUT)

                if (
                    self._scheduling_done
                    and not self._queue
                    and self._in_flight == 0
                ):
                    break

                if self._queue and self._in_flight < self.config.max_in_flight:
                    request = self._queue.popleft()
                    if request.deadline <= self._clock():
                        self._finalize(request, Outcome.QUEUE_TIMEOUT)
                    else:
                        self._send(request)
                    continue

                timeout: float | None = None
                if self._queue:
                    timeout = max(0.0, self._queue[0].deadline - self._clock())
                self._kick.clear()
                try:
                    await asyncio.wait_for(self._kick.wait(), timeout=timeout)
                except asyncio.TimeoutError:
                    pass

            self._state = "completed"
            self._finished_mono = self._clock()
            self._finished_at = datetime.now(timezone.utc).isoformat()
            await self._close_http()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - defensive
            self._error = repr(exc)
            self._state = "failed"
            self._finished_mono = self._clock()
            self._finished_at = datetime.now(timezone.utc).isoformat()
            await self._close_http()

    def _send(self, request: _Request) -> None:
        request.sent_at = self._clock()
        self._sent += 1
        self._in_flight += 1
        self._spawn(self._call(request))

    async def _call(self, request: _Request) -> None:
        """Perform one HTTP call and account for it exactly once.

        ``asyncio.wait`` (not ``wait_for``) is used for the deadline check so
        that a late call is *not* cancelled: it keeps its in-flight slot until
        it finishes on its own.  The only exception is the ``max_call_ms``
        safety cap, which stops calls that would otherwise hang forever.
        """
        call_task: asyncio.Task[tuple[bool, int | None]] = asyncio.create_task(
            self._perform(request)
        )
        try:
            remaining = request.deadline - self._clock()
            if remaining > 0:
                await asyncio.wait({call_task}, timeout=remaining)

            if call_task.done():
                ok, status = call_task.result()
                if ok and status is not None and 200 <= status < 300:
                    self._finalize(request, Outcome.ON_TIME)
                else:
                    self._finalize(request, Outcome.FAILED)
            else:
                self._finalize(request, Outcome.RESPONSE_TIMEOUT)
                hard_deadline = (request.sent_at or self._clock()) + self._max_call_s
                done, _ = await asyncio.wait(
                    {call_task}, timeout=max(0.0, hard_deadline - self._clock())
                )
                if not done:
                    call_task.cancel()
        finally:
            if not call_task.done():
                call_task.cancel()
            # Also retrieves any exception the background call produced.
            await asyncio.gather(call_task, return_exceptions=True)
            self._in_flight -= 1
            self._kick.set()

    async def _perform(self, request: _Request) -> tuple[bool, int | None]:
        assert self._http is not None
        try:
            response = await self._http.get(
                self._target_url,
                headers={
                    "X-Load-Run": self.run_id,
                    "X-Load-Seq": str(request.seq),
                    "X-Load-Scheduled-Ms": f"{request.scheduled_at * 1000:.3f}",
                },
            )
            return True, response.status_code
        except Exception:
            return False, None

    def _finalize(self, request: _Request, outcome: Outcome) -> None:
        if request.outcome is not None:
            return
        request.outcome = outcome
        if outcome is Outcome.ON_TIME:
            self._counters.on_time += 1
        elif outcome is Outcome.QUEUE_TIMEOUT:
            self._counters.queue_timeout += 1
        elif outcome is Outcome.RESPONSE_TIMEOUT:
            self._counters.response_timeout += 1
        else:
            self._counters.failed += 1
        self._kick.set()

    async def _close_http(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None


class RunManager:
    """Keeps runs in memory and allows one active run at a time."""

    def __init__(
        self,
        target_base_url: str,
        *,
        max_call_ms: int = 60_000,
        history_limit: int = 50,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._target_base_url = target_base_url
        self._max_call_ms = max_call_ms
        self._history_limit = history_limit
        self._transport = transport
        self._runs: dict[str, LoadRun] = {}

    def start(self, config: RunConfig) -> LoadRun:
        if any(not run.done for run in self._runs.values()):
            raise RunConflict("another run is still active")
        run = LoadRun(
            config,
            self._target_base_url,
            max_call_ms=self._max_call_ms,
            transport=self._transport,
        )
        self._runs[run.run_id] = run
        self._evict_history()
        run.start()
        return run

    def get(self, run_id: str) -> LoadRun | None:
        return self._runs.get(run_id)

    def list(self) -> Iterable[LoadRun]:
        return tuple(self._runs.values())

    async def shutdown(self) -> None:
        await asyncio.gather(
            *(run.cancel() for run in self._runs.values()), return_exceptions=True
        )

    def _evict_history(self) -> None:
        for run_id in list(self._runs):
            if len(self._runs) <= self._history_limit:
                return
            if self._runs[run_id].done:
                del self._runs[run_id]
