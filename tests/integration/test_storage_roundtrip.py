"""IStorage Protocol — SQLite roundtrip (impost A4)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from impost.errors import StorageError
from impost.storage.factory import build_storage
from impost.storage.protocol import IStorage
from impost.storage.sqlite import SQLiteStorage
from tests._helpers import register_worker

# Same protocol roundtrip against both backends. The ``postgres`` param is
# marker-gated (``-m postgres``) and skips when Docker is unavailable, so the
# default suite stays SQLite-only and Docker-free.
_BACKENDS = [
    "sqlite",
    pytest.param("postgres", marks=pytest.mark.postgres),
]


@pytest.fixture(params=_BACKENDS)
async def storage(request: pytest.FixtureRequest) -> AsyncIterator[IStorage]:
    if request.param == "sqlite":
        s: IStorage = SQLiteStorage(":memory:")
    else:
        s = build_storage(request.getfixturevalue("postgres_dsn"))
    await s.initialize()
    if request.param == "postgres":
        # `:memory:` SQLite gives each test a fresh DB; the shared Postgres
        # container must be truncated so runs left queued by one test can't be
        # claimed by the next. alembic_version is not in the model metadata,
        # so it survives and the migrated schema stays usable.
        await _truncate_postgres(s)
    try:
        yield s
    finally:
        await s.close()


async def _truncate_postgres(s: IStorage) -> None:
    from sqlalchemy import text

    from impost.storage.models import Base
    from impost.storage.postgres import PostgresStorage

    assert isinstance(s, PostgresStorage), "postgres truncate requires PostgresStorage"
    assert s._engine is not None, "storage not initialized"
    tables = ", ".join(Base.metadata.tables.keys())
    async with s._engine.begin() as conn:
        await conn.execute(text(f"TRUNCATE TABLE {tables} CASCADE"))


async def _create_unique_agent(
    storage: IStorage, *, agent_id: str, name: str = "x", version: str = "v"
) -> str:
    """Create an agent with a per-test unique (name, version).

    SQLite `:memory:` gives every test a fresh DB, but the shared Postgres
    container enforces ``uq_agents_name_version`` — hardcoded ``x``/``v``
    would collide across tests. Returns the unique version for the run pin.
    """
    suffix = uuid4().hex[:8]
    version = f"{version}-{suffix}"
    await storage.create_agent(
        id=agent_id,
        name=f"{name}-{suffix}",
        entry_point="x:x",
        version=version,
        config_path=None,
    )
    return version


async def test_agent_create_get(storage: IStorage) -> None:
    agent_id = str(uuid4())
    name = f"research-{uuid4().hex[:8]}"
    await storage.create_agent(
        id=agent_id,
        name=name,
        entry_point="my_pkg:build",
        version="v1.0.0",
        config_path=None,
    )
    fetched = await storage.get_agent(agent_id)
    assert fetched is not None
    assert fetched.name == name


async def test_thread_message_seq_auto_increments(storage: IStorage) -> None:
    agent_id = str(uuid4())
    thread_id = str(uuid4())
    await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id="alice", principal=None, metadata={}
    )

    m1 = await storage.append_message(thread_id=thread_id, role="user", content={"text": "hi"})
    m2 = await storage.append_message(
        thread_id=thread_id, role="assistant", content={"text": "hello"}
    )
    assert m1.seq == 1
    assert m2.seq == 2


async def test_run_claim_increments_fencing(storage: IStorage) -> None:
    agent_id = str(uuid4())
    thread_id = str(uuid4())
    run_id = str(uuid4())
    worker_id = str(uuid4())
    gen = await register_worker(storage, worker_id)
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
    )

    claimed = await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
    assert claimed is not None
    assert claimed.id == run_id
    assert claimed.fencing_generation == 1
    assert claimed.claimed_by_worker == worker_id


async def test_step_append_and_cached_lookup(storage: IStorage) -> None:
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
    )

    step = await storage.start_step(
        run_id=run_id, kind="llm", name="claude-sonnet", args_hash="abc", input={"messages": []}
    )
    await storage.complete_step(step_id=step.id, output={"content": "hi"})

    cached = await storage.find_completed_step(run_id=run_id, kind="llm", args_hash="abc")
    assert cached is not None
    assert cached.output_json == {"content": "hi"}


async def test_event_append_and_stream(storage: IStorage) -> None:
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
    )

    e1 = await storage.append_event(run_id=run_id, kind="token", payload={"text": "h"})
    e2 = await storage.append_event(run_id=run_id, kind="token", payload={"text": "i"})
    events = await storage.read_events(run_id=run_id, from_seq=0)
    assert [e.seq for e in events] == [e1.seq, e2.seq]


async def test_heartbeat_run_returns_false_on_stale_generation(storage: IStorage) -> None:
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
    )
    gen_w1 = await register_worker(storage, "w1")
    await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen_w1)
    # After claim, fencing_generation == 1. A worker still holding gen=0 is stale.
    assert await storage.heartbeat_run(run_id=run_id, expected_generation=0) is False
    assert await storage.heartbeat_run(run_id=run_id, expected_generation=1) is True


async def test_complete_run_with_correct_generation(storage: IStorage) -> None:
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
    )
    gen_w1 = await register_worker(storage, "w1")
    await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen_w1)
    result = await storage.complete_run(
        run_id=run_id, expected_generation=1, result={"output": "done"}
    )
    assert result is True
    fetched = await storage.get_run(run_id)
    assert fetched is not None
    assert fetched.status == "completed"


async def test_complete_run_with_stale_generation_returns_false(storage: IStorage) -> None:
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
    )
    gen_w1 = await register_worker(storage, "w1")
    await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen_w1)
    # Caller asserts gen=0 but actual is 1.
    result = await storage.complete_run(
        run_id=run_id, expected_generation=0, result={"output": "stale"}
    )
    assert result is False
    fetched = await storage.get_run(run_id)
    assert fetched is not None
    assert fetched.status == "running"  # unchanged


async def test_claim_returns_none_when_no_queued_runs(storage: IStorage) -> None:
    """claim_next_queued_run returns None on empty queue (dispatcher backs off)."""
    gen_w1 = await register_worker(storage, "w1")
    result = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen_w1)
    assert result is None


async def test_create_run_idempotency_returns_existing(storage: IStorage) -> None:
    """A duplicate idempotency_key returns the existing run, not an error."""
    agent_id, thread_id = str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    key = "client-generated-key-1"
    first = await storage.create_run(
        id=str(uuid4()),
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input={"input": "hi"},
        idempotency_key=key,
    )
    second = await storage.create_run(
        id=str(uuid4()),
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input={"input": "ignored"},
        idempotency_key=key,
    )
    assert second.id == first.id


async def test_create_run_persists_model_and_temperature(storage: IStorage) -> None:
    """model + temperature are stored on the run row (no silent drop)."""
    agent_id, thread_id = str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    run = await storage.create_run(
        id=str(uuid4()),
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
        model="claude-sonnet-4",
        temperature=0.7,
    )
    fetched = await storage.get_run(run.id)
    assert fetched is not None
    assert fetched.model == "claude-sonnet-4"
    assert fetched.temperature == 0.7


async def test_postgres_storage_constructs_without_db() -> None:
    """Smoke test: PostgresStorage imports cleanly + close() is a no-op pre-init."""
    from impost.storage.postgres import PostgresStorage

    storage = PostgresStorage("postgresql+asyncpg://invalid/invalid")
    # Do not call initialize() -- no Postgres running. Just verify the class
    # constructs and close() handles the uninitialized case gracefully.
    await storage.close()


async def _seed_claimed_run(storage: IStorage, worker_id: str) -> tuple[str, int]:
    """Create + claim a run, returning (run_id, fencing_generation)."""
    agent_id = str(uuid4())
    version = await _create_unique_agent(storage, agent_id=agent_id)
    thread_id = str(uuid4())
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    run_id = str(uuid4())
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=version,
        input=None,
        idempotency_key=None,
        model=None,
        temperature=None,
    )
    gen = await register_worker(storage, worker_id)
    claimed = await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
    assert claimed is not None and claimed.id == run_id
    return run_id, claimed.fencing_generation


async def test_set_run_queued_reports_the_transition_and_clears_the_worker(
    storage: IStorage,
) -> None:
    """Re-queueing a paused run returns True and detaches it from its worker.

    Regression: the Postgres implementation applied
    ``.returning(Run.claimed_by_worker)`` to an UPDATE that sets that column to
    NULL. PostgreSQL RETURNING yields post-update values, so it always read
    None — the method returned False even on success and never cleared the
    worker's ``current_run_id``. ``prepare_resume`` then reported a fencing
    loss and every HITL resume 409'd on Postgres while the run had in fact
    been re-queued. SQLite was correct, so a SQLite-only test could not see it.
    """
    worker_id = f"w-{uuid4().hex[:8]}"
    run_id, gen = await _seed_claimed_run(storage, worker_id)
    assert await storage.set_run_requires_action(run_id=run_id, expected_generation=gen) is True

    ok = await storage.set_run_queued(run_id=run_id, expected_generation=gen)
    assert ok is True

    row = await storage.get_run(run_id)
    assert row is not None
    assert row.status == "queued"
    assert row.claimed_by_worker is None
    assert row.fencing_generation == gen + 1

    workers = {w.id: w for w in await storage.list_workers()}
    assert workers[worker_id].current_run_id is None


async def test_set_run_queued_refuses_a_stale_generation(storage: IStorage) -> None:
    """The fencing guard still rejects, and reports the rejection as False."""
    worker_id = f"w-{uuid4().hex[:8]}"
    run_id, gen = await _seed_claimed_run(storage, worker_id)
    assert await storage.set_run_requires_action(run_id=run_id, expected_generation=gen) is True

    assert await storage.set_run_queued(run_id=run_id, expected_generation=gen + 99) is False
    row = await storage.get_run(run_id)
    assert row is not None
    assert row.status == "requires_action"


async def test_resume_interrupt_and_queue_is_atomic(storage: IStorage) -> None:
    """The payload must be durable before the run becomes claimable.

    Re-queueing fires a NOTIFY that a worker can act on immediately, so a
    separate ``resume_interrupt`` write left a window in which the resumed
    agent saw a still-pending interrupt with a NULL payload.
    """
    worker_id = f"w-{uuid4().hex[:8]}"
    run_id, gen = await _seed_claimed_run(storage, worker_id)
    interrupt = await storage.create_interrupt(
        run_id=run_id, kind="approve", payload={"amount": 10}
    )
    assert await storage.set_run_requires_action(run_id=run_id, expected_generation=gen) is True

    ok = await storage.resume_interrupt_and_queue(
        run_id=run_id,
        interrupt_id=interrupt.id,
        expected_generation=gen,
        resumed_with={"approved": True},
    )
    assert ok is True

    row = await storage.get_run(run_id)
    assert row is not None and row.status == "queued"
    assert await storage.get_pending_interrupt(run_id=run_id) is None
    resumed = await storage.get_last_resumed_interrupt(run_id=run_id)
    assert resumed is not None
    assert resumed.id == interrupt.id
    assert resumed.resumed_with_json == {"approved": True}
    assert await storage.count_interrupts(run_id=run_id) == 1


async def test_resume_interrupt_and_queue_writes_nothing_when_fenced_out(
    storage: IStorage,
) -> None:
    """A rejected requeue must not leave a half-resumed interrupt behind."""
    worker_id = f"w-{uuid4().hex[:8]}"
    run_id, gen = await _seed_claimed_run(storage, worker_id)
    interrupt = await storage.create_interrupt(run_id=run_id, kind="approve", payload={})
    assert await storage.set_run_requires_action(run_id=run_id, expected_generation=gen) is True

    ok = await storage.resume_interrupt_and_queue(
        run_id=run_id,
        interrupt_id=interrupt.id,
        expected_generation=gen + 99,
        resumed_with={"approved": True},
    )
    assert ok is False

    row = await storage.get_run(run_id)
    assert row is not None and row.status == "requires_action"
    still_pending = await storage.get_pending_interrupt(run_id=run_id)
    assert still_pending is not None and still_pending.id == interrupt.id
    assert await storage.get_last_resumed_interrupt(run_id=run_id) is None


async def test_heartbeat_worker_restores_running_status(storage: IStorage) -> None:
    """A falsely-reaped worker recovers on its next heartbeat.

    The reaper marks workers dead on heartbeat age alone, and a dead worker's
    claims are refused by ``claim_next_queued_run``'s status guard. Without
    ``heartbeat_worker`` restoring the status, a worker that merely stalled
    past the timeout would idle silently and never claim again.
    """
    worker_id = f"w-{uuid4().hex[:8]}"
    gen = await register_worker(storage, worker_id)
    await storage.mark_worker_dead(worker_id=worker_id)
    workers = {w.id: w for w in await storage.list_workers()}
    assert workers[worker_id].status == "dead"

    assert await storage.heartbeat_worker(worker_id=worker_id) is True
    workers = {w.id: w for w in await storage.list_workers()}
    assert workers[worker_id].status == "running"

    # And it can claim again.
    agent_id = str(uuid4())
    version = await _create_unique_agent(storage, agent_id=agent_id)
    thread_id = str(uuid4())
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=str(uuid4()),
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=version,
        input=None,
        idempotency_key=None,
        model=None,
        temperature=None,
    )
    assert (
        await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
        is not None
    )


async def test_killed_worker_stays_fenced_out_despite_heartbeat(storage: IStorage) -> None:
    """Restoring status must not resurrect a deliberately killed worker.

    ``kill_worker`` bumps ``fencing_generation``, so the worker's cached
    generation no longer matches and the claim is refused on that guard even
    though its status is back to running.
    """
    worker_id = f"w-{uuid4().hex[:8]}"
    gen = await register_worker(storage, worker_id)
    await storage.kill_worker(worker_id=worker_id)

    assert await storage.heartbeat_worker(worker_id=worker_id) is True
    agent_id = str(uuid4())
    version = await _create_unique_agent(storage, agent_id=agent_id)
    thread_id = str(uuid4())
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=str(uuid4()),
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=version,
        input=None,
        idempotency_key=None,
        model=None,
        temperature=None,
    )
    assert await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen) is None


# ---------------------------------------------------------------- policies


async def _seed_policy(storage: IStorage, name: str, *, enabled: bool = True) -> str:
    row = await storage.create_policy(
        id=str(uuid4()),
        name=name,
        engine="impost-rules",
        source='effect: permit\nactions: ["*"]\n',
        description=None,
        enabled=enabled,
        actor="tester",
    )
    return row.id


async def test_policy_create_and_get_roundtrip(storage: IStorage) -> None:
    name = f"p-{uuid4().hex[:8]}"
    policy_id = await _seed_policy(storage, name)
    fetched = await storage.get_policy(name=name)
    assert fetched is not None
    assert fetched.id == policy_id
    assert fetched.engine == "impost-rules"
    assert fetched.enabled is True


async def test_list_policies_filters_disabled_by_default(storage: IStorage) -> None:
    on = f"on-{uuid4().hex[:8]}"
    off = f"off-{uuid4().hex[:8]}"
    await _seed_policy(storage, on, enabled=True)
    await _seed_policy(storage, off, enabled=False)

    names_enabled = {p.name for p in await storage.list_policies()}
    assert on in names_enabled
    assert off not in names_enabled

    names_all = {p.name for p in await storage.list_policies(enabled_only=False)}
    assert {on, off} <= names_all


async def test_duplicate_policy_name_raises_storage_error(storage: IStorage) -> None:
    name = f"dup-{uuid4().hex[:8]}"
    await _seed_policy(storage, name)
    with pytest.raises(StorageError, match="already exists"):
        await _seed_policy(storage, name)


async def test_update_policy_bumps_revision_and_records_history(storage: IStorage) -> None:
    name = f"upd-{uuid4().hex[:8]}"
    policy_id = await _seed_policy(storage, name)

    updated = await storage.update_policy(
        name=name,
        source='effect: forbid\nactions: ["tool:invoke"]\n',
        enabled=True,
        description="now forbidding",
        actor="tester",
    )
    assert updated.source.startswith("effect: forbid")
    assert updated.description == "now forbidding"

    revisions = await storage.list_policy_revisions(policy_id=policy_id)
    assert [r.revision for r in revisions] == [1, 2]
    assert [r.change for r in revisions] == ["created", "updated"]
    assert revisions[0].source.startswith("effect: permit")
    assert revisions[0].actor == "tester"


async def test_update_unknown_policy_raises_lookup_error(storage: IStorage) -> None:
    with pytest.raises(LookupError, match="not found"):
        await storage.update_policy(
            name="no-such-policy",
            source="x",
            enabled=True,
            description=None,
            actor="tester",
        )


async def test_delete_policy_keeps_its_revision_history(storage: IStorage) -> None:
    """History must outlive the policy — that is when an audit trail matters."""
    name = f"del-{uuid4().hex[:8]}"
    policy_id = await _seed_policy(storage, name)
    await storage.delete_policy(name=name, actor="tester")

    assert await storage.get_policy(name=name) is None
    revisions = await storage.list_policy_revisions(policy_id=policy_id)
    assert [r.change for r in revisions] == ["created", "deleted"]


async def test_delete_unknown_policy_raises_lookup_error(storage: IStorage) -> None:
    with pytest.raises(LookupError, match="not found"):
        await storage.delete_policy(name="no-such-policy", actor="tester")


async def test_wave2_single_in_flight_and_fenced_writes_and_reclaim_cap(
    storage: IStorage,
) -> None:
    """Wave 2 invariants verified across both SQLite and live Postgres."""
    from impost.errors import FencingViolation

    agent_id, thread_id = str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    run = await storage.create_run(
        id=str(uuid4()),
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
        enforce_single_in_flight=True,
    )
    with pytest.raises(StorageError) as exc_info:
        await storage.create_run(
            id=str(uuid4()),
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin=agent_version,
            input=None,
            idempotency_key=None,
            enforce_single_in_flight=True,
        )
    assert exc_info.value.details["code"] == "run_in_progress"

    worker_id = f"w-{uuid4().hex[:8]}"
    gen = await register_worker(storage, worker_id)
    claimed = await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
    assert claimed is not None
    # Claim might pick another queued run in shared Postgres DB if any existed,
    # though tests clean up; verify fencing on our specific run directly.
    if claimed.id == run.id:
        stale_gen = claimed.fencing_generation
        await storage.reclaim_run(run_id=run.id, max_reclaims=2)
        with pytest.raises(FencingViolation):
            await storage.append_event(
                run_id=run.id, kind="token", payload={}, expected_generation=stale_gen
            )
        with pytest.raises(FencingViolation):
            await storage.start_step(
                run_id=run.id,
                kind="tool",
                name="t",
                args_hash="h",
                input={},
                expected_generation=stale_gen,
            )
        with pytest.raises(FencingViolation):
            await storage.create_interrupt(
                run_id=run.id, kind="approval", payload={}, expected_generation=stale_gen
            )
        # Re-claim and hit poison-pill cap on second reclaim.
        c2 = await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
        assert c2 is not None and c2.id == run.id
        await storage.reclaim_run(run_id=run.id, max_reclaims=2)
        failed = await storage.get_run(run.id)
        assert failed is not None
        assert failed.status == "failed"
        assert failed.reclaim_count == 2
        assert failed.error_json is not None
        assert failed.error_json["type"] == "MaxReclaimsExceeded"


async def test_wave2_postgres_multiplexed_listen(storage: IStorage) -> None:
    """Two concurrent Postgres SSE listeners share one asyncpg LISTEN connection."""
    import asyncio

    from impost.storage.postgres import PostgresStorage

    if not isinstance(storage, PostgresStorage):
        return

    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    agent_version = await _create_unique_agent(storage, agent_id=agent_id)
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin=agent_version,
        input=None,
        idempotency_key=None,
    )

    stop = asyncio.Event()
    ready_1 = asyncio.Event()
    ready_2 = asyncio.Event()
    seen_1 = asyncio.Event()
    seen_2 = asyncio.Event()

    async def _watch(ready: asyncio.Event, seen: asyncio.Event) -> None:
        first = True
        async for payload in storage.listen_for_run_events(run_id=run_id, stop=stop):
            if first:
                first = False
                ready.set()
                continue
            if payload:
                seen.set()
                return

    t1 = asyncio.create_task(_watch(ready_1, seen_1))
    t2 = asyncio.create_task(_watch(ready_2, seen_2))
    try:
        await asyncio.wait_for(asyncio.gather(ready_1.wait(), ready_2.wait()), timeout=3.0)
        assert storage._event_mux is not None
        assert storage._event_mux._asyncpg_conn is not None
        assert not storage._event_mux._asyncpg_conn.is_closed()
        channel = f"runs_events_{run_id}"
        assert len(storage._event_mux._channels.get(channel, ())) == 2

        await storage.append_event(run_id=run_id, kind="token", payload={"text": "ping"})
        await asyncio.wait_for(asyncio.gather(seen_1.wait(), seen_2.wait()), timeout=3.0)
    finally:
        stop.set()
        await asyncio.gather(t1, t2)
