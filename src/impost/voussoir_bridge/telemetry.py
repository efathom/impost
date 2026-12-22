"""RuntimeMediatedTelemetrySink — forwards voussoir telemetry to impost events (impost B6).

voussoir's ITelemetrySink Protocol methods are sync, but impost.RuntimeSink.append_event
is async. The bridge uses `asyncio.get_running_loop().create_task(...)` to fire-and-forget
the append. Strong references to the in-flight tasks are held on the sink instance to
prevent GC-mid-flight task loss (asyncio only keeps weak refs to tasks).

Use `await sink.drain()` before shutdown to ensure all telemetry events have landed.
Worker shutdown calls this before storage.close so events from the last step don't get
cancelled with the storage tear-down.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import structlog
from voussoir.observability.sink import ITelemetrySink

from impost.voussoir_bridge.sink import RuntimeSink

_LOG = structlog.get_logger(__name__)
_MAX_PENDING_TASKS = 256
_DEFAULT_DRAIN_TIMEOUT_S = 10.0


class RuntimeMediatedTelemetrySink:
    """Voussoir ITelemetrySink that appends each telemetry record to the impost event log.

    Methods are sync (per voussoir Protocol) but schedule async appends via
    `loop.create_task` — caller must be running inside an asyncio event loop.
    Outside an async context the methods silently drop the event so that a
    misconfigured caller doesn't crash on telemetry.

    The sink holds strong references to in-flight tasks in `_pending`; this
    prevents GC-mid-flight task loss (asyncio uses weak refs only). Callers
    should `await sink.drain()` before storage shutdown to flush pending
    events.
    """

    def __init__(self, *, sink: RuntimeSink) -> None:
        self._sink = sink
        self._pending: set[asyncio.Task[Any]] = set()

    def _schedule_append(self, *, kind: str, payload: dict[str, Any]) -> None:
        """Common path: schedule an async append, hold a strong ref, log failures."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if len(self._pending) >= _MAX_PENDING_TASKS:
            _LOG.warning(
                "telemetry_dropped_backpressure",
                run_id=self._sink.run_id,
                kind=kind,
                pending=len(self._pending),
            )
            return
        task = loop.create_task(self._sink.append_event(kind=kind, payload=payload))
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)
        task.add_done_callback(self._on_task_done)

    def record_llm_call(
        self,
        *,
        name: str,
        tokens_in: int,
        tokens_out: int,
        cost_usd: float,
        duration_ms: float,
        payload: dict[str, Any] | None = None,
    ) -> None:
        self._schedule_append(
            kind="llm_call",
            payload={
                "name": name,
                "tokens_in": tokens_in,
                "tokens_out": tokens_out,
                "cost_usd": cost_usd,
                "duration_ms": duration_ms,
                "extra": payload or {},
            },
        )

    def record_step(
        self,
        *,
        kind: str,
        name: str,
        duration_ms: float,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """No-op. RuntimeCheckpointMiddleware.after_step already emits the
        equivalent data as a `checkpoint` event with {step_kind, step_name,
        duration_ms} payload — emitting both would land two events per
        logical step on the SSE stream.

        Kept as a sync method satisfying voussoir.ITelemetrySink's Protocol.
        """
        _ = kind, name, duration_ms, payload
        return

    @contextmanager
    def scoped(self, child: ITelemetrySink) -> Iterator[None]:
        """No-op nested scope.

        voussoir uses `scoped(child)` to redirect telemetry to a child sink during
        nested scopes (cascade validators, sub-agent delegations). impost ignores
        the child and continues forwarding all records to the parent RuntimeSink;
        nested scopes do not get isolated child storage.
        """
        yield

    async def drain(self, *, timeout_s: float = _DEFAULT_DRAIN_TIMEOUT_S) -> None:
        """Await all pending fire-and-forget telemetry tasks up to ``timeout_s``.

        Loops while ``_pending`` is non-empty so tasks scheduled during drain
        are also flushed, bounded by a deadline so a degraded DB cannot hang
        worker shutdown indefinitely.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        while self._pending:
            remaining = deadline - loop.time()
            if remaining <= 0:
                _LOG.warning(
                    "telemetry_drain_timed_out",
                    run_id=self._sink.run_id,
                    remaining_tasks=len(self._pending),
                )
                return
            pending = list(self._pending)
            try:
                await asyncio.wait_for(
                    asyncio.gather(*pending, return_exceptions=True),
                    timeout=remaining,
                )
            except TimeoutError:
                _LOG.warning(
                    "telemetry_drain_timed_out",
                    run_id=self._sink.run_id,
                    remaining_tasks=len(self._pending),
                )
                return

    def _on_task_done(self, task: asyncio.Task[Any]) -> None:
        """Log telemetry-task exceptions instead of letting them disappear."""
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            _LOG.warning(
                "telemetry_append_failed",
                run_id=self._sink.run_id,
                error=str(exc),
                exc_info=exc,
            )
