"""IStorage.find_stale_runs + reclaim_run (impost C7)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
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
    gen_w1 = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen_w1)
    assert claimed is not None
    assert claimed.status == "running"
    try:
        yield storage, run_id
    finally:
        await storage.close()


async def test_find_stale_runs_empty_when_fresh(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """A run that just heartbeated is not stale."""
    storage, run_id = storage_with_running_run
    # claim_next_queued_run sets last_heartbeat_at to now, so this run is fresh
    stale = await storage.find_stale_runs(heartbeat_timeout_s=30.0)
    assert all(r.id != run_id for r in stale)


async def test_find_stale_runs_returns_old_heartbeat(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """A run with an old heartbeat IS stale."""
    storage, run_id = storage_with_running_run
    # Reach into storage to manually backdate the heartbeat
    from impost.storage.models import Run

    async with storage._session() as session:
        run = await session.get(Run, run_id)
        assert run is not None
        run.last_heartbeat_at = datetime.now(tz=UTC) - timedelta(seconds=60)
        await session.commit()

    stale = await storage.find_stale_runs(heartbeat_timeout_s=30.0)
    assert any(r.id == run_id for r in stale)


async def test_reclaim_run_resets_status_and_bumps_generation(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    before = await storage.get_run(run_id)
    assert before is not None
    assert before.status == "running"
    assert before.fencing_generation == 1
    assert before.claimed_by_worker == "w1"

    await storage.reclaim_run(run_id=run_id)

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.status == "queued"
    assert after.fencing_generation == 2
    assert after.claimed_by_worker is None


async def test_reclaim_run_unknown_raises_lookup_error(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """A non-existent run_id should fail loudly."""
    storage, _ = storage_with_running_run
    with pytest.raises(LookupError, match="not found"):
        await storage.reclaim_run(run_id="nonexistent")


async def test_reclaim_followed_by_claim_uses_new_generation(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """After reclaim, another worker can claim the run with a fresh generation."""
    storage, run_id = storage_with_running_run
    before = await storage.get_run(run_id)
    assert before is not None
    gen_after_first_claim = before.fencing_generation

    await storage.reclaim_run(run_id=run_id)

    gen_w2 = await register_worker(storage, "w2")
    re_claimed = await storage.claim_next_queued_run(worker_id="w2", expected_generation=gen_w2)
    assert re_claimed is not None
    assert re_claimed.id == run_id
    # Reclaim bumps gen; second claim bumps again -> strictly greater than the first claim's gen
    assert re_claimed.fencing_generation > gen_after_first_claim
    assert re_claimed.claimed_by_worker == "w2"


async def test_reclaim_run_on_completed_run_is_noop(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """If the run transitioned to a terminal state between scan + reclaim,
    reclaim_run must NOT resurrect it."""
    storage, run_id = storage_with_running_run
    # Simulate the worker successfully completing between scan and reclaim
    ok = await storage.complete_run(run_id=run_id, expected_generation=1, result={"output": "done"})
    assert ok

    before = await storage.get_run(run_id)
    assert before is not None
    assert before.status == "completed"
    gen_before = before.fencing_generation

    # Coordinator calls reclaim based on stale scan data — must no-op
    await storage.reclaim_run(run_id=run_id)

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.status == "completed"  # NOT queued
    assert after.fencing_generation == gen_before  # NOT bumped


async def test_heartbeat_run_returns_false_on_stale_generation(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """A heartbeat from a stale worker (reclaimed) must return False, not mutate."""
    storage, run_id = storage_with_running_run
    # Capture the timestamp BEFORE reclaim
    before = await storage.get_run(run_id)
    assert before is not None
    ts_before = before.last_heartbeat_at

    # Coordinator reclaims (bumps generation from 1 to 2)
    await storage.reclaim_run(run_id=run_id)

    # Old worker's heartbeat with stale gen=1
    ok = await storage.heartbeat_run(run_id=run_id, expected_generation=1)
    assert ok is False

    # last_heartbeat_at was NOT updated
    after = await storage.get_run(run_id)
    assert after is not None
    assert after.last_heartbeat_at == ts_before  # unchanged


async def test_complete_run_returns_false_on_stale_generation(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """A complete_run with stale generation must not flip status to completed."""
    storage, run_id = storage_with_running_run

    # Coordinator reclaims (bumps generation from 1 to 2)
    await storage.reclaim_run(run_id=run_id)

    # Old worker tries to complete with stale gen=1
    ok = await storage.complete_run(
        run_id=run_id, expected_generation=1, result={"output": "stale"}
    )
    assert ok is False

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.status == "queued"  # reclaim left it queued; complete must not flip it
    assert after.result_json is None
    assert after.finished_at is None


async def test_fail_run_returns_false_on_stale_generation(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """A fail_run with stale generation must not flip status to failed."""
    storage, run_id = storage_with_running_run

    # Coordinator reclaims (bumps generation from 1 to 2)
    await storage.reclaim_run(run_id=run_id)

    # Old worker tries to fail with stale gen=1
    ok = await storage.fail_run(run_id=run_id, expected_generation=1, error={"type": "stale"})
    assert ok is False

    after = await storage.get_run(run_id)
    assert after is not None
    assert after.status == "queued"  # reclaim left it queued; fail must not flip it
    assert after.error_json is None
    assert after.finished_at is None


async def test_heartbeat_run_succeeds_with_new_generation_after_reclaim(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    """After reclaim bumps gen, a new worker claiming the run can heartbeat normally."""
    storage, run_id = storage_with_running_run
    await storage.reclaim_run(run_id=run_id)  # gen 1 -> 2 (status now 'queued')

    # New worker claims the reclaimed run (gen 2 -> 3, status 'running')
    gen_w2 = await register_worker(storage, "w2")
    re_claimed = await storage.claim_next_queued_run(worker_id="w2", expected_generation=gen_w2)
    assert re_claimed is not None
    assert re_claimed.id == run_id

    # Heartbeat with the FRESH generation succeeds
    ok = await storage.heartbeat_run(
        run_id=run_id, expected_generation=re_claimed.fencing_generation
    )
    assert ok is True


async def test_count_steps_returns_zero_for_new_run(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    assert await storage.count_steps(run_id=run_id) == 0


async def test_count_steps_returns_count(
    storage_with_running_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_running_run
    # Start three steps
    s1 = await storage.start_step(run_id=run_id, kind="llm", name="claude", args_hash="a", input={})
    await storage.complete_step(step_id=s1.id, output={})
    s2 = await storage.start_step(
        run_id=run_id, kind="tool", name="search", args_hash="b", input={}
    )
    await storage.complete_step(step_id=s2.id, output={})
    s3 = await storage.start_step(run_id=run_id, kind="tool", name="fetch", args_hash="c", input={})
    await storage.complete_step(step_id=s3.id, output={})

    assert await storage.count_steps(run_id=run_id) == 3
