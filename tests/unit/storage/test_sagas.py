"""IStorage saga + compensation methods (impost D2)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from impost.errors import StorageError
from impost.storage.sqlite import SQLiteStorage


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


async def test_get_or_create_saga_creates_on_first_call(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    assert saga.run_id == run_id
    assert saga.status == "forward"


async def test_get_or_create_saga_returns_existing_on_second_call(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    first = await storage.get_or_create_saga(run_id=run_id)
    second = await storage.get_or_create_saga(run_id=run_id)
    assert first.id == second.id


async def test_record_and_list_compensations_returns_oldest_first(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    await storage.record_compensation(
        saga_id=saga.id,
        step_seq=3,
        compensator="refund_card",
        args={"charge_id": "ch_3"},
    )
    await storage.record_compensation(
        saga_id=saga.id,
        step_seq=1,
        compensator="refund_card",
        args={"charge_id": "ch_1"},
    )
    await storage.record_compensation(
        saga_id=saga.id,
        step_seq=2,
        compensator="refund_card",
        args={"charge_id": "ch_2"},
    )
    pending = await storage.list_pending_compensations(saga_id=saga.id)
    assert [c.step_seq for c in pending] == [1, 2, 3]


async def test_record_compensation_idempotent_on_identical(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    await storage.record_compensation(
        saga_id=saga.id, step_seq=1, compensator="refund", args={"k": "v"}
    )
    # Re-record with identical content -- must not raise
    await storage.record_compensation(
        saga_id=saga.id, step_seq=1, compensator="refund", args={"k": "v"}
    )
    pending = await storage.list_pending_compensations(saga_id=saga.id)
    assert len(pending) == 1


async def test_record_compensation_conflict_raises_storage_error(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    await storage.record_compensation(
        saga_id=saga.id, step_seq=1, compensator="refund", args={"k": "v"}
    )
    with pytest.raises(StorageError, match="compensation conflict"):
        await storage.record_compensation(
            saga_id=saga.id, step_seq=1, compensator="DIFFERENT", args={"k": "v"}
        )


async def test_mark_compensation_updates_status(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    await storage.record_compensation(saga_id=saga.id, step_seq=1, compensator="refund", args={})
    await storage.mark_compensation(saga_id=saga.id, step_seq=1, status="completed")
    pending = await storage.list_pending_compensations(saga_id=saga.id)
    assert pending == []  # no longer pending


async def test_set_saga_status_transitions_state(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    assert saga.status == "forward"
    await storage.set_saga_status(saga_id=saga.id, status="compensating")
    # No direct getter for saga; re-fetch via get_or_create
    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "compensating"


async def test_reset_compensation_requeues_failed_row_and_saga(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    """A failed row is reset to pending and the saga back to compensating, so
    compensate_saga re-fires only that row."""
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    await storage.record_compensation(saga_id=saga.id, step_seq=1, compensator="refund", args={})
    await storage.record_compensation(saga_id=saga.id, step_seq=2, compensator="refund", args={})
    await storage.mark_compensation(saga_id=saga.id, step_seq=1, status="failed")
    await storage.mark_compensation(saga_id=saga.id, step_seq=2, status="completed")

    await storage.reset_compensation(saga_id=saga.id, step_seq=1)

    pending = await storage.list_pending_compensations(saga_id=saga.id)
    assert [c.step_seq for c in pending] == [1]  # only the reset row re-queued
    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "compensating"


async def test_reset_compensation_rejects_completed_row(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    """Completed rows must never be reset — that would double-compensate."""
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    await storage.record_compensation(saga_id=saga.id, step_seq=1, compensator="refund", args={})
    await storage.mark_compensation(saga_id=saga.id, step_seq=1, status="completed")

    with pytest.raises(StorageError, match="cannot reset compensation that is not failed"):
        await storage.reset_compensation(saga_id=saga.id, step_seq=1)
    # Saga status untouched
    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "forward"


async def test_reset_compensation_missing_row_raises_lookup_error(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    with pytest.raises(LookupError, match="compensation not found"):
        await storage.reset_compensation(saga_id=saga.id, step_seq=99)


async def test_get_saga_returns_row_or_none(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    assert await storage.get_saga("saga-nope") is None
    saga = await storage.get_or_create_saga(run_id=run_id)
    fetched = await storage.get_saga(saga.id)
    assert fetched is not None
    assert fetched.id == saga.id
    assert fetched.run_id == run_id


async def test_request_compensation_resets_all_failed_rows(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    saga = await storage.get_or_create_saga(run_id=run_id)
    for seq in (1, 2, 3):
        await storage.record_compensation(
            saga_id=saga.id, step_seq=seq, compensator="refund", args={}
        )
    await storage.mark_compensation(saga_id=saga.id, step_seq=1, status="completed")
    await storage.mark_compensation(saga_id=saga.id, step_seq=2, status="failed")
    await storage.mark_compensation(saga_id=saga.id, step_seq=3, status="failed")
    await storage.set_saga_status(saga_id=saga.id, status="compensation_failed")

    reset = await storage.request_compensation(saga_id=saga.id)

    assert reset == 2
    pending = await storage.list_pending_compensations(saga_id=saga.id)
    assert [c.step_seq for c in pending] == [2, 3]  # only failed rows re-queued
    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "compensating"


async def test_request_compensation_unknown_saga_raises(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, _run_id = storage_with_run
    with pytest.raises(LookupError, match="not found"):
        await storage.request_compensation(saga_id="saga-nope")
