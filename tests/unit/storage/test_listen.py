"""IStorage.listen_for_run_enqueued — SQLite polling fallback (impost D5).

Postgres uses asyncpg LISTEN/NOTIFY (migration 0002 trigger). SQLite has
no NOTIFY support so it emits a sentinel '' tick after each
``POLL_BACKOFF_S`` interval; the claim loop reuses these ticks to
re-attempt SKIP LOCKED. Behavioral verification of the Postgres path is
deferred to F-tranche real-DB tests.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from impost.storage.sqlite import SQLiteStorage


@pytest.fixture
async def storage() -> AsyncIterator[SQLiteStorage]:
    s = SQLiteStorage(":memory:")
    await s.initialize()
    try:
        yield s
    finally:
        await s.close()


async def test_listen_for_run_enqueued_sqlite_polls_and_stops(
    storage: SQLiteStorage,
) -> None:
    """SQLite has no NOTIFY; the iterator emits a sentinel after each poll
    interval and exits cleanly when ``stop.set()``."""
    import impost.worker.claim as claim_mod

    # Shorten the poll interval so the test runs fast.
    original = claim_mod.POLL_BACKOFF_S
    claim_mod.POLL_BACKOFF_S = 0.05
    try:
        stop = asyncio.Event()
        signals: list[str] = []

        async def consume() -> None:
            async for sig in storage.listen_for_run_enqueued(stop=stop):
                signals.append(sig)
                if len(signals) >= 2:
                    stop.set()

        await asyncio.wait_for(consume(), timeout=2.0)
        assert len(signals) >= 2
        assert all(s == "" for s in signals)  # SQLite emits sentinel ticks
    finally:
        claim_mod.POLL_BACKOFF_S = original


async def test_listen_for_run_enqueued_sqlite_exits_on_pre_set_stop(
    storage: SQLiteStorage,
) -> None:
    """If stop is already set when listen starts, the iterator exits
    immediately without yielding."""
    stop = asyncio.Event()
    stop.set()

    signals: list[str] = []
    async for sig in storage.listen_for_run_enqueued(stop=stop):
        signals.append(sig)

    assert signals == []  # never yielded


async def test_listen_for_run_events_sqlite_polls_and_stops(
    storage: SQLiteStorage,
) -> None:
    """SQLite fallback for the SSE stream: emits a sentinel after each poll
    interval and exits cleanly when ``stop.set()``."""
    stop = asyncio.Event()
    signals: list[str] = []

    async def consume() -> None:
        async for sig in storage.listen_for_run_events(run_id="r1", stop=stop):
            signals.append(sig)
            if len(signals) >= 2:
                stop.set()

    await asyncio.wait_for(consume(), timeout=2.0)
    assert len(signals) >= 2
    assert all(s == "" for s in signals)


async def test_listen_for_run_events_sqlite_exits_on_pre_set_stop(
    storage: SQLiteStorage,
) -> None:
    stop = asyncio.Event()
    stop.set()

    signals: list[str] = []
    async for sig in storage.listen_for_run_events(run_id="r1", stop=stop):
        signals.append(sig)

    assert signals == []  # never yielded


async def test_listen_for_run_events_sqlite_aclose_releases_generator(
    storage: SQLiteStorage,
) -> None:
    """``aclose()`` terminates the suspended generator — the SSE endpoint's
    finally path (client disconnect) relies on this completing cleanly."""
    stop = asyncio.Event()
    listener = storage.listen_for_run_events(run_id="r1", stop=stop)
    iterator = listener.__aiter__()
    assert await iterator.__anext__() == ""  # one poll tick
    await listener.aclose()  # must not raise / hang
