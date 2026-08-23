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
from collections.abc import AsyncIterator

from impost.storage.protocol import IStorage, RunRow

POLL_BACKOFF_S = 1.0


async def claim_next(
    *, storage: IStorage, worker_id: str, expected_generation: int
) -> RunRow | None:
    """Single attempt to claim — does NOT loop (caller is responsible)."""
    return await storage.claim_next_queued_run(
        worker_id=worker_id, expected_generation=expected_generation
    )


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

    ``expected_generation`` fences the claim on the worker row (D2): once
    the operator kills the worker, the claim is refused and the loop idles.
    """
    # Initial drain: pick up anything that was already queued at startup.
    while not stop.is_set():
        run = await claim_next(
            storage=storage, worker_id=worker_id, expected_generation=expected_generation
        )
        if run is None:
            break
        yield run

    # Now listen for new enqueues; each wake triggers a re-drain.
    async for _signal in storage.listen_for_run_enqueued(stop=stop):
        if stop.is_set():
            break
        # Drain everything currently queued — multiple enqueues may have
        # arrived between notifications.
        while not stop.is_set():
            run = await claim_next(
                storage=storage, worker_id=worker_id, expected_generation=expected_generation
            )
            if run is None:
                break
            yield run
