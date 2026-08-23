"""IStorage interrupt CRUD + run-status transitions (impost D4)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from impost.storage.sqlite import SQLiteStorage
from tests._helpers import register_worker


@pytest.fixture
async def storage_with_running_run() -> AsyncIterator[tuple[SQLiteStorage, str]]:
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
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    try:
        yield storage, run_id
    finally:
        await storage.close()


async def test_create_interrupt_returns_pending_row(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    interrupt = await storage.create_interrupt(
        run_id=run_id, kind="approve_purchase", payload={"amount": 100}
    )
    assert interrupt.kind == "approve_purchase"
    assert interrupt.payload_json == {"amount": 100}
    assert interrupt.resumed_at is None
    assert interrupt.resumed_with_json is None


async def test_get_pending_interrupt_returns_latest_unresumed(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    await storage.create_interrupt(run_id=run_id, kind="a", payload={})
    second = await storage.create_interrupt(run_id=run_id, kind="b", payload={})
    pending = await storage.get_pending_interrupt(run_id=run_id)
    assert pending is not None
    assert pending.id == second.id


async def test_get_pending_interrupt_returns_none_when_all_resumed(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    interrupt = await storage.create_interrupt(run_id=run_id, kind="a", payload={})
    await storage.resume_interrupt(interrupt_id=interrupt.id, resumed_with={"ok": True})
    pending = await storage.get_pending_interrupt(run_id=run_id)
    assert pending is None


async def test_resume_interrupt_sets_resumed_fields(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    interrupt = await storage.create_interrupt(run_id=run_id, kind="a", payload={})
    await storage.resume_interrupt(interrupt_id=interrupt.id, resumed_with={"approved": True})
    # Re-fetch via get_pending (will be None — but we want the row directly)
    from impost.storage.models import Interrupt

    async with storage._session() as session:
        row = await session.get(Interrupt, interrupt.id)
        assert row is not None
        assert row.resumed_at is not None
        assert row.resumed_with_json == {"approved": True}


async def test_resume_interrupt_unknown_raises_lookup_error(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, _ = storage_with_running_run
    with pytest.raises(LookupError, match="not found"):
        await storage.resume_interrupt(interrupt_id="nonexistent", resumed_with={})


async def test_set_run_requires_action_fenced_update(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    ok = await storage.set_run_requires_action(run_id=run_id, expected_generation=1)
    assert ok is True
    run = await storage.get_run(run_id)
    assert run is not None
    assert run.status == "requires_action"


async def test_set_run_requires_action_returns_false_on_stale_generation(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    await storage.reclaim_run(run_id=run_id)  # bumps gen 1 -> 2
    ok = await storage.set_run_requires_action(run_id=run_id, expected_generation=1)
    assert ok is False


async def test_set_run_queued_bumps_generation_and_clears_worker(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    # set_run_queued only transitions from requires_action; first move the run there.
    await storage.set_run_requires_action(run_id=run_id, expected_generation=1)

    before = await storage.get_run(run_id)
    assert before is not None
    assert before.status == "requires_action"
    assert before.fencing_generation == 1
    assert before.claimed_by_worker == "w1"

    ok = await storage.set_run_queued(run_id=run_id, expected_generation=1)
    assert ok is True

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.status == "queued"
    assert after.fencing_generation == 2  # bumped
    assert after.claimed_by_worker is None


async def test_set_run_queued_returns_false_on_stale_generation(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """Stale-generation check fires independently of the status guard."""
    storage, run_id = storage_with_running_run
    await storage.set_run_requires_action(run_id=run_id, expected_generation=1)
    # Run is now (status=requires_action, gen=1). Call with a wrong gen.
    ok = await storage.set_run_queued(run_id=run_id, expected_generation=999)
    assert ok is False


async def test_set_run_requires_action_does_not_resurrect_completed(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """status guard: set_run_requires_action must NOT flip a completed run."""
    storage, run_id = storage_with_running_run
    ok = await storage.complete_run(run_id=run_id, expected_generation=1, result={"output": "done"})
    assert ok

    # Same generation, but status is no longer 'running' — must be rejected
    ok = await storage.set_run_requires_action(run_id=run_id, expected_generation=1)
    assert ok is False

    fetched = await storage.get_run(run_id)
    assert fetched is not None
    assert fetched.status == "completed"  # NOT flipped to requires_action


async def test_set_run_queued_does_not_resurrect_completed(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """status guard: set_run_queued must NOT flip a completed run back to queued."""
    storage, run_id = storage_with_running_run
    ok = await storage.complete_run(run_id=run_id, expected_generation=1, result={"output": "done"})
    assert ok

    # Same generation, but status is 'completed' not 'requires_action'
    ok = await storage.set_run_queued(run_id=run_id, expected_generation=1)
    assert ok is False

    fetched = await storage.get_run(run_id)
    assert fetched is not None
    assert fetched.status == "completed"  # NOT flipped to queued
    assert fetched.fencing_generation == 1  # NOT bumped
