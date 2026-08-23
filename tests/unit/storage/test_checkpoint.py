"""IStorage.write_checkpoint roundtrip (impost C5)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from impost.storage.sqlite import SQLiteStorage
from tests._helpers import register_worker


@pytest.fixture
async def storage_with_run() -> AsyncIterator[tuple[SQLiteStorage, str]]:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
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
    try:
        yield storage, run_id
    finally:
        await storage.close()


async def test_write_checkpoint_returns_id_and_updates_run(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    checkpoint_id = await storage.write_checkpoint(
        run_id=run_id,
        expected_generation=0,
        after_step_seq=5,
        snapshot={"agent_name": "x", "delegation_depth": 0},
    )
    assert checkpoint_id  # non-empty

    fetched = await storage.get_run(run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id == checkpoint_id


async def test_write_checkpoint_multiple_updates_pointer(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    """Each new checkpoint becomes the run's last_checkpoint_id."""
    storage, run_id = storage_with_run
    first = await storage.write_checkpoint(
        run_id=run_id, expected_generation=0, after_step_seq=10, snapshot={"v": 1}
    )
    second = await storage.write_checkpoint(
        run_id=run_id, expected_generation=0, after_step_seq=20, snapshot={"v": 2}
    )
    assert first != second

    fetched = await storage.get_run(run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id == second


async def test_write_checkpoint_unknown_run_raises_lookup_error(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    """A non-existent run_id should fail loudly, not silently produce an orphan."""
    storage, _ = storage_with_run
    with pytest.raises(LookupError, match="not found"):
        await storage.write_checkpoint(
            run_id="nonexistent-run-id",
            expected_generation=0,
            after_step_seq=1,
            snapshot={"x": 1},
        )


async def test_write_checkpoint_returns_none_on_fencing_mismatch(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    """A checkpoint write with stale generation is silently rejected (no exception)."""
    storage, run_id = storage_with_run
    # Claim then reclaim: gen goes 0 -> 1 -> 2
    gen = await register_worker(storage, "w1")
    await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    await storage.reclaim_run(run_id=run_id)

    # Try to write with the old generation
    result = await storage.write_checkpoint(
        run_id=run_id,
        expected_generation=1,  # stale
        after_step_seq=5,
        snapshot={"agent_name": "x"},
    )
    assert result is None

    fetched = await storage.get_run(run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is None  # nothing written
