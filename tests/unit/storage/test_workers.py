"""Worker liveness rows: register / heartbeat / mark-dead (impost C6)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from uuid import uuid4

import pytest
from sqlalchemy import select

from impost.storage.models import Worker
from impost.storage.sqlite import SQLiteStorage


@pytest.fixture
async def storage() -> AsyncIterator[SQLiteStorage]:
    s = SQLiteStorage(":memory:")
    await s.initialize()
    try:
        yield s
    finally:
        await s.close()


async def _workers(storage: SQLiteStorage) -> Sequence[Worker]:
    async with storage._session() as session:
        rows = (await session.execute(select(Worker).order_by(Worker.id))).scalars().all()
    return rows


async def test_register_worker_starts_running(storage: SQLiteStorage) -> None:
    worker_id = str(uuid4())
    gen = await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    assert gen == 0
    rows = await _workers(storage)
    assert [w.id for w in rows] == [worker_id]
    assert rows[0].status == "running"
    assert rows[0].fencing_generation == 0


async def test_mark_worker_dead_flips_status(storage: SQLiteStorage) -> None:
    worker_id = str(uuid4())
    await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    await storage.mark_worker_dead(worker_id=worker_id)
    rows = await _workers(storage)
    assert rows[0].status == "dead"


async def test_mark_worker_dead_missing_row_is_noop(storage: SQLiteStorage) -> None:
    await storage.mark_worker_dead(worker_id=str(uuid4()))
    assert await _workers(storage) == []


async def test_re_register_preserves_fencing_generation(storage: SQLiteStorage) -> None:
    worker_id = str(uuid4())
    await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    await storage.kill_worker(worker_id=worker_id)
    gen = await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    rows = await _workers(storage)
    assert len(rows) == 1
    # Re-registration revives status but never undoes the kill's fence bump.
    assert rows[0].status == "running"
    assert gen == 1
    assert rows[0].fencing_generation == 1


async def test_list_workers_returns_all_sorted_by_start(storage: SQLiteStorage) -> None:
    w1, w2 = str(uuid4()), str(uuid4())
    await storage.register_worker(id=w1, hostname="h1", pid=42)
    await storage.register_worker(id=w2, hostname="h2", pid=43)
    await storage.mark_worker_dead(worker_id=w1)

    rows = await storage.list_workers()
    assert [r.id for r in rows] == [w1, w2]
    assert rows[0].status == "dead"
    assert rows[1].status == "running"
    assert rows[1].current_run_id is None


async def test_list_workers_empty(storage: SQLiteStorage) -> None:
    assert await storage.list_workers() == []


async def test_kill_worker_reclaims_in_flight_runs(storage: SQLiteStorage) -> None:
    worker_id = str(uuid4())
    gen = await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    agent_id, thread_id = str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id, name=f"agent-{agent_id}", entry_point="x:x", version="v", config_path=None
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    run_ids = [str(uuid4()) for _ in range(2)]
    for run_id in run_ids:
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="v",
            input=None,
            idempotency_key=None,
        )
        claimed = await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
        assert claimed is not None and claimed.id == run_id

    # A second worker with its own running run must be untouched.
    other = str(uuid4())
    gen_other = await storage.register_worker(id=other, hostname="h2", pid=43)
    other_run = str(uuid4())
    await storage.create_run(
        id=other_run,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    claimed_other = await storage.claim_next_queued_run(
        worker_id=other, expected_generation=gen_other
    )
    assert claimed_other is not None

    reclaimed = await storage.kill_worker(worker_id=worker_id)

    assert reclaimed == 2
    rows = await _workers(storage)
    by_id = {w.id: w for w in rows}
    assert by_id[worker_id].status == "dead"
    assert by_id[worker_id].fencing_generation == gen + 1
    assert by_id[worker_id].current_run_id is None
    assert by_id[other].status == "running"
    for run_id in run_ids:
        run = await storage.get_run(run_id)
        assert run is not None
        assert run.status == "queued"
        assert run.claimed_by_worker is None
        assert run.fencing_generation == 2  # bumped once on claim, once on reclaim
    other_row = await storage.get_run(other_run)
    assert other_row is not None
    assert other_row.status == "running"
    assert other_row.claimed_by_worker == other


async def test_claim_sets_worker_current_run_id(storage: SQLiteStorage) -> None:
    worker_id = str(uuid4())
    gen = await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    agent_id, thread_id = str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id, name=f"agent-{agent_id}", entry_point="x:x", version="v", config_path=None
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    run_id = str(uuid4())
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    claimed = await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
    assert claimed is not None and claimed.id == run_id

    rows = await storage.list_workers()
    assert rows[0].current_run_id == run_id

    # Completing the run clears the worker's current_run_id.
    assert await storage.complete_run(
        run_id=run_id, expected_generation=claimed.fencing_generation, result={}
    )
    rows = await storage.list_workers()
    assert rows[0].current_run_id is None


async def test_mark_worker_dead_clears_current_run_id(storage: SQLiteStorage) -> None:
    worker_id = str(uuid4())
    gen = await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    agent_id, thread_id = str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id, name=f"agent-{agent_id}", entry_point="x:x", version="v", config_path=None
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    run_id = str(uuid4())
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    claimed = await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
    assert claimed is not None

    await storage.mark_worker_dead(worker_id=worker_id)
    rows = await storage.list_workers()
    assert rows[0].status == "dead"
    assert rows[0].current_run_id is None


async def test_find_stale_workers_returns_stale_running_workers(
    storage: SQLiteStorage,
) -> None:
    from datetime import UTC, datetime, timedelta

    from impost.storage.models import Worker

    fresh, stale = str(uuid4()), str(uuid4())
    await storage.register_worker(id=fresh, hostname="h1", pid=42)
    await storage.register_worker(id=stale, hostname="h2", pid=43)

    # Backdate the stale worker's heartbeat.
    async with storage._session() as session:
        row = await session.get(Worker, stale)
        assert row is not None
        row.last_heartbeat_at = datetime.now(tz=UTC) - timedelta(seconds=60)
        await session.commit()

    found = await storage.find_stale_workers(heartbeat_timeout_s=30.0)
    assert [w.id for w in found] == [stale]


async def test_find_stale_workers_excludes_dead_workers(storage: SQLiteStorage) -> None:
    from datetime import UTC, datetime, timedelta

    from impost.storage.models import Worker

    worker_id = str(uuid4())
    await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    await storage.mark_worker_dead(worker_id=worker_id)

    async with storage._session() as session:
        row = await session.get(Worker, worker_id)
        assert row is not None
        row.last_heartbeat_at = datetime.now(tz=UTC) - timedelta(seconds=60)
        await session.commit()

    assert await storage.find_stale_workers(heartbeat_timeout_s=30.0) == []


async def test_claim_refused_for_unregistered_worker(storage: SQLiteStorage) -> None:
    agent_id, thread_id = str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id, name=f"agent-{agent_id}", entry_point="x:x", version="v", config_path=None
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    run_id = str(uuid4())
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    # No worker row registered → claim refused (worker-level fencing, D2).
    assert await storage.claim_next_queued_run(worker_id="ghost", expected_generation=0) is None
    run = await storage.get_run(run_id)
    assert run is not None and run.status == "queued"


async def test_claim_refused_for_dead_worker(storage: SQLiteStorage) -> None:
    worker_id = str(uuid4())
    gen = await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    await storage.mark_worker_dead(worker_id=worker_id)
    assert await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen) is None


async def test_claim_refused_for_fenced_worker(storage: SQLiteStorage) -> None:
    worker_id = str(uuid4())
    await storage.register_worker(id=worker_id, hostname="h1", pid=42)
    await storage.kill_worker(worker_id=worker_id)
    # The still-alive worker passes its ORIGINAL generation; the kill bumped it.
    assert await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=0) is None


async def test_kill_worker_unknown_worker_raises(storage: SQLiteStorage) -> None:
    with pytest.raises(LookupError, match="not found"):
        await storage.kill_worker(worker_id=str(uuid4()))
