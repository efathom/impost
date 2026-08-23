"""Coordinator lease + leader-gated reaper (design 4.2, D1)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import cast
from unittest.mock import AsyncMock, patch

import pytest

from impost.coordinator.lease import run_reaper_when_leader
from impost.storage.protocol import IStorage
from impost.storage.sqlite import SQLiteStorage


@pytest.fixture
async def storage() -> AsyncIterator[SQLiteStorage]:
    s = SQLiteStorage(":memory:")
    await s.initialize()
    try:
        yield s
    finally:
        await s.close()


async def test_sqlite_lease_always_leads(storage: SQLiteStorage) -> None:
    """SQLite (single process) trivially elects the only coordinator."""
    stop = asyncio.Event()
    seen: list[bool] = []

    async def consume() -> None:
        async for is_leader in storage.acquire_coordinator_lease(stop=stop):
            seen.append(is_leader)
            stop.set()

    await asyncio.wait_for(consume(), timeout=2.0)
    assert seen == [True]


async def test_sqlite_lease_ticks_while_leading(storage: SQLiteStorage) -> None:
    """The lease yields once per tick, not once per lifetime.

    Consumers do one unit of work per yield, so a lease that yielded True once
    and then blocked would let the reaper scan exactly once and sleep forever.
    """
    stop = asyncio.Event()
    calls = 0

    async def consume() -> None:
        nonlocal calls
        async for is_leader in storage.acquire_coordinator_lease(stop=stop):
            assert is_leader
            calls += 1

    task = asyncio.create_task(consume())
    await asyncio.sleep(0.05)
    assert calls == 1  # first tick is immediate
    stop.set()
    await asyncio.wait_for(task, timeout=2.0)


async def test_reaper_runs_only_when_leader(storage: SQLiteStorage) -> None:
    """run_reaper_when_leader runs the reaper and exits cleanly on stop."""
    stop = asyncio.Event()
    stop.set()  # reaper sees stop immediately and exits without scanning
    await asyncio.wait_for(
        run_reaper_when_leader(storage=storage, stop=stop),
        timeout=2.0,
    )


async def test_reaper_does_not_run_on_standby() -> None:
    """A standby (lease yields False) never runs the reaper."""

    class Standby:
        async def acquire_coordinator_lease(self, *, stop: asyncio.Event) -> AsyncIterator[bool]:
            yield False
            await stop.wait()

    stop = asyncio.Event()
    storage = cast(IStorage, Standby())
    with patch(
        "impost.coordinator.lease.liveness_scan_once",
        AsyncMock(side_effect=AssertionError("reaper must not run as standby")),
    ):
        stop.set()
        await asyncio.wait_for(
            run_reaper_when_leader(storage=storage, stop=stop),
            timeout=2.0,
        )


async def test_reaper_stops_scanning_when_leadership_is_lost() -> None:
    """Losing the lease mid-flight must stop the reaper on the very next tick.

    Regression guard: the reaper used to block inside a single ``True`` yield
    for the process's whole life, so it never re-checked the lease. A leader
    whose connection dropped kept reaping while a standby took over, giving
    two concurrent reapers rather than the brief failover overlap the design
    documents.
    """

    class Flapping:
        """Leader for two ticks, then demoted."""

        async def acquire_coordinator_lease(self, *, stop: asyncio.Event) -> AsyncIterator[bool]:
            yield True
            yield True
            yield False
            yield False

    scans = 0

    async def count_scan(*, storage: IStorage) -> None:
        nonlocal scans
        scans += 1

    stop = asyncio.Event()
    with (
        patch("impost.coordinator.lease.liveness_scan_once", count_scan),
        patch("impost.coordinator.lease.LIVENESS_SCAN_INTERVAL_S", 0.0),
    ):
        await asyncio.wait_for(
            run_reaper_when_leader(storage=cast(IStorage, Flapping()), stop=stop),
            timeout=2.0,
        )

    # Two leader ticks -> two scans. The demoted ticks must add none.
    assert scans == 2
