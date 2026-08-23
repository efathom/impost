"""IStorage.cancel_run + list_checkpoints + replay_from_checkpoint (impost E7)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from impost.errors import StorageError
from impost.storage.sqlite import SQLiteStorage
from tests._helpers import register_worker


@pytest.fixture
async def storage_with_running_run() -> AsyncIterator[tuple[SQLiteStorage, str]]:
    """A SQLiteStorage with one queued-then-claimed (running) run.

    Mirrors the fixture in test_reclaim.py so the E7 storage tests share
    the same shape: one agent + one thread + one run already transitioned
    to ``running`` via claim_next_queued_run (gen=1, claimed_by_worker='w1').
    """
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
        input={"input": "hi"},
        idempotency_key=None,
    )
    gen_w1 = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen_w1)
    assert claimed is not None
    try:
        yield storage, run_id
    finally:
        await storage.close()


# ---------------------------- cancel_run ----------------------------


async def test_cancel_run_transitions_to_cancelled_and_bumps_generation(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    before = await storage.get_run(run_id)
    assert before is not None
    gen_before = before.fencing_generation

    ok = await storage.cancel_run(run_id=run_id)
    assert ok is True

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.status == "cancelled"
    assert after.fencing_generation == gen_before + 1
    assert after.claimed_by_worker is None
    assert after.finished_at is not None


async def test_cancel_run_on_completed_returns_false(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    ok = await storage.complete_run(run_id=run_id, expected_generation=1, result={"output": "done"})
    assert ok

    cancelled = await storage.cancel_run(run_id=run_id)
    assert cancelled is False

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.status == "completed"  # unchanged


async def test_cancel_run_on_failed_returns_false(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    ok = await storage.fail_run(run_id=run_id, expected_generation=1, error={"type": "boom"})
    assert ok

    cancelled = await storage.cancel_run(run_id=run_id)
    assert cancelled is False

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.status == "failed"  # unchanged


async def test_cancel_run_idempotent_on_already_cancelled(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """Re-cancelling an already-cancelled run is a False no-op (no re-bump)."""
    storage, run_id = storage_with_running_run
    first = await storage.cancel_run(run_id=run_id)
    assert first is True

    mid = await storage.get_run(run_id)
    assert mid is not None
    gen_mid = mid.fencing_generation

    second = await storage.cancel_run(run_id=run_id)
    assert second is False

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.fencing_generation == gen_mid  # NOT bumped a second time


async def test_cancel_run_unknown_raises_lookup_error(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, _ = storage_with_running_run
    with pytest.raises(LookupError, match="not found"):
        await storage.cancel_run(run_id="nonexistent")


async def test_cancel_run_bumps_fencing_so_old_worker_fails(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """After cancel, the worker's stale-gen heartbeat returns False.

    This is the safety-net: cancel doesn't have to STOP the worker, it
    only has to invalidate its writes. The fenced UPDATE on heartbeat
    will fail and the worker will release via FencingViolation.
    """
    storage, run_id = storage_with_running_run
    await storage.cancel_run(run_id=run_id)
    ok = await storage.heartbeat_run(run_id=run_id, expected_generation=1)
    assert ok is False


# -------------------------- list_checkpoints --------------------------


async def test_list_checkpoints_empty_when_none(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    checkpoints = await storage.list_checkpoints(run_id=run_id)
    assert checkpoints == []


async def test_list_checkpoints_unknown_run_returns_empty(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """list_checkpoints does not raise on an unknown run_id; returns []."""
    storage, _ = storage_with_running_run
    checkpoints = await storage.list_checkpoints(run_id="no-such-run")
    assert checkpoints == []


async def test_list_checkpoints_returns_all_ordered_by_seq(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """Snapshots are returned oldest-first by after_step_seq, with payloads intact."""
    storage, run_id = storage_with_running_run
    # Seed 3 checkpoints at different after_step_seq values. The current
    # worker holds gen=1 (claim_next_queued_run bumped it).
    cp1 = await storage.write_checkpoint(
        run_id=run_id, expected_generation=1, after_step_seq=10, snapshot={"a": 1}
    )
    cp2 = await storage.write_checkpoint(
        run_id=run_id, expected_generation=1, after_step_seq=20, snapshot={"b": 2}
    )
    cp3 = await storage.write_checkpoint(
        run_id=run_id, expected_generation=1, after_step_seq=30, snapshot={"c": 3}
    )
    assert cp1 is not None and cp2 is not None and cp3 is not None

    checkpoints = await storage.list_checkpoints(run_id=run_id)
    assert len(checkpoints) == 3
    assert [c.after_step_seq for c in checkpoints] == [10, 20, 30]
    assert checkpoints[0].snapshot_json == {"a": 1}
    assert checkpoints[1].snapshot_json == {"b": 2}
    assert checkpoints[2].snapshot_json == {"c": 3}
    # ids match what write_checkpoint returned (oldest -> newest)
    assert checkpoints[0].id == cp1
    assert checkpoints[1].id == cp2
    assert checkpoints[2].id == cp3


# ------------------------ replay_from_checkpoint ------------------------


async def test_replay_from_checkpoint_clones_run_with_step_ledger(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """Replay creates a new run with the step ledger + events copied up to
    the checkpoint's after_step_seq boundary."""
    storage, source_run_id = storage_with_running_run

    # Seed 5 steps + 5 events on the source run. Each step uses a distinct
    # args_hash so find_completed_step can verify the clone short-circuits.
    for i in range(5):
        s = await storage.start_step(
            run_id=source_run_id,
            kind="llm",
            name=f"step-{i}",
            args_hash=f"hash-{i}",
            input={"x": i},
        )
        await storage.complete_step(step_id=s.id, output={"out": i})
        await storage.append_event(run_id=source_run_id, kind="token", payload={"text": f"t{i}"})

    # Snapshot at after_step_seq=3 -> steps 1..3 + events 1..3 copy over.
    cp_id = await storage.write_checkpoint(
        run_id=source_run_id,
        expected_generation=1,
        after_step_seq=3,
        snapshot={"agent_name": "x", "step_count": 3},
    )
    assert cp_id is not None

    source_before = await storage.get_run(source_run_id)
    assert source_before is not None

    new_run_id = str(uuid4())
    new_run = await storage.replay_from_checkpoint(
        source_run_id=source_run_id,
        checkpoint_id=cp_id,
        new_run_id=new_run_id,
    )

    # New run is a fresh queued clone bound to the same thread/agent.
    assert new_run.id == new_run_id
    assert new_run.status == "queued"
    assert new_run.fencing_generation == 0
    assert new_run.thread_id == source_before.thread_id
    assert new_run.agent_id == source_before.agent_id
    assert new_run.agent_version_pin == source_before.agent_version_pin
    assert new_run.input_json == source_before.input_json
    assert new_run.claimed_by_worker is None
    assert new_run.started_at is None
    assert new_run.finished_at is None
    assert new_run.last_checkpoint_id is not None
    # The new checkpoint is a separate row from the source checkpoint.
    assert new_run.last_checkpoint_id != cp_id

    # Verify step ledger: 3 completed steps on the new run with matching
    # args_hash so find_completed_step can short-circuit them.
    for i in range(3):
        step = await storage.find_completed_step(
            run_id=new_run_id, kind="llm", args_hash=f"hash-{i}"
        )
        assert step is not None
        assert step.output_json == {"out": i}
        assert step.seq == i + 1
        assert step.status == "completed"

    # Steps 4 and 5 are NOT cloned (past the checkpoint boundary).
    miss = await storage.find_completed_step(run_id=new_run_id, kind="llm", args_hash="hash-3")
    assert miss is None

    # The new run has its own checkpoint row mirroring after_step_seq=3.
    cps = await storage.list_checkpoints(run_id=new_run_id)
    assert len(cps) == 1
    assert cps[0].id == new_run.last_checkpoint_id
    assert cps[0].after_step_seq == 3
    assert cps[0].snapshot_json == {"agent_name": "x", "step_count": 3}


async def test_replay_unknown_checkpoint_raises_lookup_error(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, source_run_id = storage_with_running_run
    with pytest.raises(LookupError, match="not found"):
        await storage.replay_from_checkpoint(
            source_run_id=source_run_id,
            checkpoint_id="no-such-checkpoint",
            new_run_id=str(uuid4()),
        )


async def test_replay_with_checkpoint_from_different_run_raises(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """If the checkpoint_id belongs to a different run, raise StorageError."""
    storage, source_run_id = storage_with_running_run

    # Seed another agent/thread/run with its own checkpoint.
    other_agent_id = str(uuid4())
    other_thread_id = str(uuid4())
    other_run_id = str(uuid4())
    await storage.create_agent(
        id=other_agent_id, name="y", entry_point="y:y", version="v", config_path=None
    )
    await storage.create_thread(
        id=other_thread_id,
        agent_id=other_agent_id,
        user_id=None,
        principal=None,
        metadata={},
    )
    await storage.create_run(
        id=other_run_id,
        thread_id=other_thread_id,
        agent_id=other_agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    gen_w2 = await register_worker(storage, "w2")
    other_claimed = await storage.claim_next_queued_run(worker_id="w2", expected_generation=gen_w2)
    assert other_claimed is not None
    other_cp_id = await storage.write_checkpoint(
        run_id=other_run_id,
        expected_generation=1,
        after_step_seq=1,
        snapshot={},
    )
    assert other_cp_id is not None

    with pytest.raises(StorageError, match="does not belong"):
        await storage.replay_from_checkpoint(
            source_run_id=source_run_id,
            checkpoint_id=other_cp_id,  # belongs to other_run_id!
            new_run_id=str(uuid4()),
        )


async def test_replay_does_not_copy_steps_past_boundary(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """count_steps on the clone equals after_step_seq, not the source's total."""
    storage, source_run_id = storage_with_running_run
    for i in range(7):
        s = await storage.start_step(
            run_id=source_run_id,
            kind="llm",
            name=f"step-{i}",
            args_hash=f"h-{i}",
            input=None,
        )
        await storage.complete_step(step_id=s.id, output={})

    cp_id = await storage.write_checkpoint(
        run_id=source_run_id,
        expected_generation=1,
        after_step_seq=4,
        snapshot={},
    )
    assert cp_id is not None
    assert await storage.count_steps(run_id=source_run_id) == 7

    new_run_id = str(uuid4())
    await storage.replay_from_checkpoint(
        source_run_id=source_run_id,
        checkpoint_id=cp_id,
        new_run_id=new_run_id,
    )

    # Only steps with seq <= 4 are copied.
    assert await storage.count_steps(run_id=new_run_id) == 4


async def test_replay_does_not_copy_events_from_source(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """Cloned run starts with a fresh event log — source events stay on source.

    Events are intentionally NOT cloned by replay_from_checkpoint: event.seq
    is independent of step.seq (events fire N-per-step), so any bound on
    event-copying is inevitably wrong. The cloned run emits its own events
    as the worker replays the agent loop; SSE viewers attached to the new
    run get a fresh stream.
    """
    storage, source_run_id = storage_with_running_run

    # Seed steps + events on source
    for i in range(3):
        s = await storage.start_step(
            run_id=source_run_id,
            kind="llm",
            name=f"s{i}",
            args_hash=f"h{i}",
            input={"x": i},
        )
        await storage.complete_step(step_id=s.id, output={"y": i})
        await storage.append_event(run_id=source_run_id, kind="token", payload={"t": i})

    cp_id = await storage.write_checkpoint(
        run_id=source_run_id,
        expected_generation=1,
        after_step_seq=3,
        snapshot={},
    )
    assert cp_id is not None

    new_run_id = str(uuid4())
    await storage.replay_from_checkpoint(
        source_run_id=source_run_id,
        checkpoint_id=cp_id,
        new_run_id=new_run_id,
    )

    # Cloned run has step ledger (verified by other tests) but NO events
    new_events = await storage.read_events(run_id=new_run_id, from_seq=0)
    assert new_events == []

    # Source events untouched
    src_events = await storage.read_events(run_id=source_run_id, from_seq=0)
    assert len(src_events) == 3
