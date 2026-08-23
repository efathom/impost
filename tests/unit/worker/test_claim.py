"""claim_next + claim_forever + heartbeat_loop primitives (impost C3)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from impost.errors import FencingViolation
from impost.storage.sqlite import SQLiteStorage
from impost.worker.claim import claim_forever, claim_next
from impost.worker.heartbeat import heartbeat_loop
from tests._helpers import register_worker


@pytest.fixture
async def storage() -> AsyncIterator[SQLiteStorage]:
    s = SQLiteStorage(":memory:")
    await s.initialize()
    try:
        yield s
    finally:
        await s.close()


async def _seed_one_run(storage: SQLiteStorage) -> str:
    """Create an agent + thread + queued run; return the run id."""
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id, name="x", entry_point="x:x", version="v", config_path=None
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    return run_id


# --- claim_next ---


async def test_claim_next_returns_none_when_no_queued_runs(storage: SQLiteStorage) -> None:
    gen = await register_worker(storage, "w1")
    assert await claim_next(storage=storage, worker_id="w1", expected_generation=gen) is None


async def test_claim_next_returns_queued_run(storage: SQLiteStorage) -> None:
    run_id = await _seed_one_run(storage)
    gen = await register_worker(storage, "w1")
    claimed = await claim_next(storage=storage, worker_id="w1", expected_generation=gen)
    assert claimed is not None
    assert claimed.id == run_id
    assert claimed.fencing_generation == 1
    assert claimed.claimed_by_worker == "w1"


async def test_two_workers_cant_claim_same_run(storage: SQLiteStorage) -> None:
    """Second worker calling claim_next after first claimed returns None."""
    await _seed_one_run(storage)
    gen1 = await register_worker(storage, "w1")
    gen2 = await register_worker(storage, "w2")
    first = await claim_next(storage=storage, worker_id="w1", expected_generation=gen1)
    second = await claim_next(storage=storage, worker_id="w2", expected_generation=gen2)
    assert first is not None
    assert second is None


# --- claim_forever ---


async def test_claim_forever_yields_then_stops(storage: SQLiteStorage) -> None:
    """One queued run is yielded; after it's claimed, stop.set() exits the loop."""
    run_id = await _seed_one_run(storage)
    stop = asyncio.Event()
    gen = await register_worker(storage, "w1")

    yielded: list[str] = []

    async def consume() -> None:
        async for run in claim_forever(
            storage=storage, worker_id="w1", expected_generation=gen, stop=stop
        ):
            yielded.append(run.id)
            stop.set()  # signal stop after first yield

    await asyncio.wait_for(consume(), timeout=5.0)
    assert yielded == [run_id]


# --- heartbeat_loop ---


async def test_heartbeat_loop_stops_cleanly_on_event(storage: SQLiteStorage) -> None:
    """heartbeat_loop exits when stop.set() — no exception."""
    await _seed_one_run(storage)
    gen = await register_worker(storage, "w1")
    claimed = await claim_next(storage=storage, worker_id="w1", expected_generation=gen)
    assert claimed is not None
    stop = asyncio.Event()
    stop.set()  # already set — loop should exit on first check
    # Should NOT raise
    await asyncio.wait_for(
        heartbeat_loop(
            storage=storage,
            run_id=claimed.id,
            expected_generation=claimed.fencing_generation,
            stop=stop,
        ),
        timeout=2.0,
    )


async def test_heartbeat_loop_raises_fencing_violation_on_stale_generation(
    storage: SQLiteStorage,
) -> None:
    """If expected_generation doesn't match current, raise FencingViolation."""
    await _seed_one_run(storage)
    gen = await register_worker(storage, "w1")
    claimed = await claim_next(storage=storage, worker_id="w1", expected_generation=gen)
    assert claimed is not None
    # Force the loop to heartbeat immediately by setting an absurdly short
    # interval via monkey-patching the module constant.
    import impost.worker.heartbeat as hb_mod

    original = hb_mod.HEARTBEAT_INTERVAL_S
    hb_mod.HEARTBEAT_INTERVAL_S = 0.05
    try:
        stop = asyncio.Event()
        with pytest.raises(FencingViolation, match="lost fencing"):
            await asyncio.wait_for(
                heartbeat_loop(
                    storage=storage,
                    run_id=claimed.id,
                    expected_generation=999,  # wrong generation
                    stop=stop,
                ),
                timeout=2.0,
            )
    finally:
        hb_mod.HEARTBEAT_INTERVAL_S = original
