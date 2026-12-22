"""Claim loop — atomically claims one queued run (impost C3).

The loop drains all currently-queued runs first, then suspends on the
storage backend's wake-up signal (Postgres NOTIFY runs_queued / SQLite
poll tick). On each wake it re-drains the queue — multiple runs may have
arrived between notifications, so we attempt ``claim_next`` repeatedly
until it returns ``None`` before sleeping again. This drives idle wake
latency from ``POLL_BACKOFF_S`` (1s) to sub-millisecond on Postgres while
leaving SQLite unchanged.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator
from typing import cast

import structlog

from impost.observability.metrics import inc_runs_queued
from impost.storage.protocol import IStorage, RunRow

_LOG = structlog.get_logger(__name__)

POLL_BACKOFF_S = 1.0


async def claim_next(
    *, storage: IStorage, worker_id: str, expected_generation: int
) -> RunRow | None:
    """Single attempt to claim — does NOT loop (caller is responsible)."""
    run = await storage.claim_next_queued_run(
        worker_id=worker_id, expected_generation=expected_generation
    )
    if run is not None:
        inc_runs_queued(-1)
    return run


async def claim_forever(
    *,
    storage: IStorage,
    worker_id: str,
    expected_generation: int,
    stop: asyncio.Event,
) -> AsyncIterator[RunRow]:
    """Yield claimed Run rows until ``stop.set()``.

    Drains any already-queued runs first (without waiting on the listener),
    then suspends on ``storage.listen_for_run_enqueued`` until either a
    new enqueue notification arrives or ``stop`` is set. Each wake retries
    ``claim_next`` until the queue is drained — backend notification drops
    idle latency from POLL_BACKOFF_S to sub-ms on Postgres; SQLite emits
    a sentinel tick every POLL_BACKOFF_S so behavior is unchanged there.

    Transient listener or DB errors trigger reconnect with backoff rather
    than crashing the worker process.
    """
    # Initial drain: pick up anything that was already queued at startup.
    while not stop.is_set():
        run = await claim_next(
            storage=storage, worker_id=worker_id, expected_generation=expected_generation
        )
        if run is None:
            break
        yield run

    # Now listen for new enqueues with reconnect on transient errors; each
    # wake triggers a re-drain.
    while not stop.is_set():
        listener = cast(
            AsyncGenerator[str, None],
            storage.listen_for_run_enqueued(stop=stop),
        )
        try:
            async for _signal in listener:
                if stop.is_set():
                    break
                while not stop.is_set():
                    run = await claim_next(
                        storage=storage,
                        worker_id=worker_id,
                        expected_generation=expected_generation,
                    )
                    if run is None:
                        break
                    yield run
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            _LOG.warning(
                "claim_listener_error_reconnecting",
                worker_id=worker_id,
                error=str(exc),
            )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=POLL_BACKOFF_S)
        finally:
            with contextlib.suppress(BaseException):
                await listener.aclose()
