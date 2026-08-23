"""prepare_resume — interrupt resume + re-queue (impost D4)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from impost.coordinator.interrupts import prepare_resume
from impost.storage.sqlite import SQLiteStorage
from tests._helpers import register_worker


@pytest.fixture
async def storage_with_interrupt() -> AsyncIterator[tuple[SQLiteStorage, str, str]]:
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
    # Simulate the middleware's HITL flow: create interrupt + transition status
    interrupt = await storage.create_interrupt(
        run_id=run_id, kind="approve_purchase", payload={"amount": 100}
    )
    await storage.set_run_requires_action(
        run_id=run_id, expected_generation=claimed.fencing_generation
    )
    try:
        yield storage, run_id, interrupt.id
    finally:
        await storage.close()


async def test_prepare_resume_marks_interrupt_and_requeues(
    storage_with_interrupt: tuple[SQLiteStorage, str, str],
) -> None:
    storage, run_id, interrupt_id = storage_with_interrupt
    ok = await prepare_resume(
        storage=storage,
        run_id=run_id,
        interrupt_id=interrupt_id,
        output={"approved": True},
    )
    assert ok is True

    # Run is queued again with bumped generation + cleared worker
    run = await storage.get_run(run_id)
    assert run is not None
    assert run.status == "queued"
    assert run.fencing_generation == 2
    assert run.claimed_by_worker is None

    # Interrupt is no longer pending
    pending = await storage.get_pending_interrupt(run_id=run_id)
    assert pending is None

    # The resume is surfaced as an interrupt_resumed event on the stream.
    events = await storage.read_events(run_id=run_id)
    resumed = [e for e in events if e.kind == "interrupt_resumed"]
    assert len(resumed) == 1
    assert resumed[0].payload_json["interrupt_id"] == interrupt_id
    assert resumed[0].payload_json["kind"] == "approve_purchase"
    assert resumed[0].payload_json["resumed_with"] == {"approved": True}


async def test_prepare_resume_unknown_run_raises_lookup_error(
    storage_with_interrupt: tuple[SQLiteStorage, str, str],
) -> None:
    storage, _, interrupt_id = storage_with_interrupt
    with pytest.raises(LookupError, match="run .* not found"):
        await prepare_resume(
            storage=storage,
            run_id="nonexistent",
            interrupt_id=interrupt_id,
            output={},
        )


async def test_prepare_resume_returns_false_on_concurrent_reclaim(
    storage_with_interrupt: tuple[SQLiteStorage, str, str],
) -> None:
    """If the run's generation got bumped between create_interrupt and
    prepare_resume (rare — would require concurrent coordinator action),
    set_run_queued returns False."""
    storage, run_id, interrupt_id = storage_with_interrupt

    # Simulate a concurrent generation bump. We monkey-patch storage.get_run
    # to return a stale generation so prepare_resume passes the wrong
    # expected_generation to set_run_queued, while the actual DB row has the
    # current generation. This models the race where the row's generation
    # moves between the get_run read and the set_run_queued write.
    real_get_run = storage.get_run

    async def stale_get_run(rid: str) -> object | None:
        row = await real_get_run(rid)
        if row is None:
            return None
        # Return a copy with a stale (zero) generation
        return row.model_copy(update={"fencing_generation": 0})

    storage.get_run = stale_get_run  # type: ignore[method-assign]

    ok = await prepare_resume(
        storage=storage,
        run_id=run_id,
        interrupt_id=interrupt_id,
        output={"approved": True},
    )
    # The requeue (set_run_queued) is fenced and failed first, so the
    # interrupt is left un-resumed rather than half-resumed.
    assert ok is False
    pending = await storage.get_pending_interrupt(run_id=run_id)
    assert pending is not None
    assert pending.id == interrupt_id


async def test_prepare_resume_rejects_wrong_interrupt(
    storage_with_interrupt: tuple[SQLiteStorage, str, str],
) -> None:
    """Resuming a run with an interrupt that doesn't belong to it raises."""
    storage, run_id, _interrupt_id = storage_with_interrupt
    with pytest.raises(LookupError, match="not found or not pending"):
        await prepare_resume(
            storage=storage,
            run_id=run_id,
            interrupt_id="unrelated-interrupt",
            output={"approved": True},
        )
