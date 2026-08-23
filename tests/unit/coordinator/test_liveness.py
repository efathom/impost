"""liveness_loop — periodic stale-run reclaim (impost C7)."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

from impost.coordinator.liveness import liveness_loop
from impost.storage.protocol import IStorage


async def test_liveness_loop_stops_cleanly_on_event() -> None:
    """liveness_loop exits when stop.set() — no exception."""
    storage = MagicMock(spec=IStorage)
    storage.find_stale_runs = AsyncMock(return_value=[])
    storage.find_stale_workers = AsyncMock(return_value=[])
    storage.reclaim_run = AsyncMock()
    storage.mark_worker_dead = AsyncMock()
    stop = asyncio.Event()
    stop.set()  # pre-set — first wait_for resolves immediately
    await asyncio.wait_for(
        liveness_loop(storage=storage, stop=stop),
        timeout=2.0,
    )


async def test_liveness_loop_reclaims_stale_runs() -> None:
    """liveness_loop calls reclaim_run for each stale row returned."""
    storage = MagicMock(spec=IStorage)
    stale_row = MagicMock()
    stale_row.id = str(uuid4())
    stale_row.last_heartbeat_at = None
    stale_row.fencing_generation = 1
    storage.find_stale_runs = AsyncMock(return_value=[stale_row])
    storage.find_stale_workers = AsyncMock(return_value=[])
    storage.reclaim_run = AsyncMock()
    storage.mark_worker_dead = AsyncMock()

    # Force quick first tick
    import impost.coordinator.liveness as liveness_mod

    original = liveness_mod.LIVENESS_SCAN_INTERVAL_S
    liveness_mod.LIVENESS_SCAN_INTERVAL_S = 0.05
    try:
        stop = asyncio.Event()
        task = asyncio.create_task(liveness_loop(storage=storage, stop=stop))
        await asyncio.sleep(0.2)  # Let the loop tick at least once
        stop.set()
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        liveness_mod.LIVENESS_SCAN_INTERVAL_S = original

    storage.reclaim_run.assert_called_with(run_id=stale_row.id)


async def test_liveness_loop_continues_on_scan_error() -> None:
    """A transient find_stale_runs error is logged + retried, not fatal."""
    storage = MagicMock(spec=IStorage)
    storage.find_stale_runs = AsyncMock(side_effect=[Exception("boom"), []])
    storage.find_stale_workers = AsyncMock(return_value=[])
    storage.reclaim_run = AsyncMock()
    storage.mark_worker_dead = AsyncMock()

    import impost.coordinator.liveness as liveness_mod

    original = liveness_mod.LIVENESS_SCAN_INTERVAL_S
    liveness_mod.LIVENESS_SCAN_INTERVAL_S = 0.05
    try:
        stop = asyncio.Event()
        task = asyncio.create_task(liveness_loop(storage=storage, stop=stop))
        await asyncio.sleep(0.25)  # Allow 2+ ticks
        stop.set()
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        liveness_mod.LIVENESS_SCAN_INTERVAL_S = original

    # Both ticks happened (find_stale_runs called twice); reclaim_run never
    # (no stale rows on second tick).
    assert storage.find_stale_runs.call_count >= 2
    storage.reclaim_run.assert_not_called()


async def test_liveness_loop_continues_on_reclaim_error() -> None:
    """A reclaim_run failure for one run doesn't stop the loop or other reclaims."""
    storage = MagicMock(spec=IStorage)
    stale_a = MagicMock()
    stale_a.id = "run-a"
    stale_a.last_heartbeat_at = None
    stale_a.fencing_generation = 1
    stale_b = MagicMock()
    stale_b.id = "run-b"
    stale_b.last_heartbeat_at = None
    stale_b.fencing_generation = 1
    storage.find_stale_runs = AsyncMock(return_value=[stale_a, stale_b])
    storage.find_stale_workers = AsyncMock(return_value=[])
    # First reclaim fails; second succeeds
    storage.reclaim_run = AsyncMock(side_effect=[Exception("boom"), None])
    storage.mark_worker_dead = AsyncMock()

    import impost.coordinator.liveness as liveness_mod

    original = liveness_mod.LIVENESS_SCAN_INTERVAL_S
    liveness_mod.LIVENESS_SCAN_INTERVAL_S = 0.05
    try:
        stop = asyncio.Event()
        task = asyncio.create_task(liveness_loop(storage=storage, stop=stop))
        await asyncio.sleep(0.15)
        stop.set()
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        liveness_mod.LIVENESS_SCAN_INTERVAL_S = original

    # Both reclaims were attempted despite the first raising
    assert storage.reclaim_run.call_count >= 2


async def test_liveness_loop_reaps_stale_workers() -> None:
    """liveness_loop marks stale running workers dead."""
    storage = MagicMock(spec=IStorage)
    storage.find_stale_runs = AsyncMock(return_value=[])
    storage.find_stale_workers = AsyncMock(return_value=[MagicMock(id="worker-1")])
    storage.reclaim_run = AsyncMock()
    storage.mark_worker_dead = AsyncMock()

    import impost.coordinator.liveness as liveness_mod

    original = liveness_mod.LIVENESS_SCAN_INTERVAL_S
    liveness_mod.LIVENESS_SCAN_INTERVAL_S = 0.05
    try:
        stop = asyncio.Event()
        task = asyncio.create_task(liveness_loop(storage=storage, stop=stop))
        await asyncio.sleep(0.2)
        stop.set()
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        liveness_mod.LIVENESS_SCAN_INTERVAL_S = original

    storage.mark_worker_dead.assert_called_with(worker_id="worker-1")


async def test_liveness_loop_continues_on_worker_reap_error() -> None:
    """A mark_worker_dead failure doesn't stop the loop."""
    storage = MagicMock(spec=IStorage)
    storage.find_stale_runs = AsyncMock(return_value=[])
    storage.find_stale_workers = AsyncMock(
        return_value=[MagicMock(id="worker-1"), MagicMock(id="worker-2")]
    )
    storage.reclaim_run = AsyncMock()
    storage.mark_worker_dead = AsyncMock(side_effect=[Exception("boom"), None])

    import impost.coordinator.liveness as liveness_mod

    original = liveness_mod.LIVENESS_SCAN_INTERVAL_S
    liveness_mod.LIVENESS_SCAN_INTERVAL_S = 0.05
    try:
        stop = asyncio.Event()
        task = asyncio.create_task(liveness_loop(storage=storage, stop=stop))
        await asyncio.sleep(0.2)
        stop.set()
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        liveness_mod.LIVENESS_SCAN_INTERVAL_S = original

    # Both reaps attempted despite the first raising
    assert storage.mark_worker_dead.call_count >= 2
