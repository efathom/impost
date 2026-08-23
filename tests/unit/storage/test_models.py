"""SQLAlchemy ORM models round-trip through SQLite (impost A3)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from impost.storage.models import (
    Agent,
    Base,
    Checkpoint,
    Compensation,
    Event,
    Interrupt,
    Message,
    Run,
    Saga,
    Step,
    Thread,
    ToolInvocation,
    Worker,
)
from impost.storage.sqlite import SQLiteStorage


@pytest.fixture
async def session() -> AsyncIterator[AsyncSession]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with AsyncSession(engine, expire_on_commit=False) as s:
            yield s
    finally:
        await engine.dispose()


async def test_agent_thread_run_roundtrip(session: AsyncSession) -> None:
    agent = Agent(
        id=str(uuid4()),
        name="research",
        entry_point="my_pkg:build",
        version="v1.0.0",
        registered_at=datetime.now(tz=UTC),
    )
    session.add(agent)
    await session.flush()

    thread = Thread(
        id=str(uuid4()),
        agent_id=agent.id,
        user_id="alice",
        created_at=datetime.now(tz=UTC),
    )
    session.add(thread)
    await session.flush()

    run = Run(
        id=str(uuid4()),
        thread_id=thread.id,
        agent_id=agent.id,
        agent_version_pin="v1.0.0",
        status="queued",
        fencing_generation=0,
        created_at=datetime.now(tz=UTC),
    )
    session.add(run)
    await session.commit()

    fetched = await session.execute(select(Run).where(Run.id == run.id))
    assert fetched.scalar_one().status == "queued"


async def test_step_event_invariants(session: AsyncSession) -> None:
    agent = Agent(
        id=str(uuid4()),
        name="x",
        entry_point="x:x",
        version="v",
        registered_at=datetime.now(tz=UTC),
    )
    thread = Thread(id=str(uuid4()), agent_id=agent.id, created_at=datetime.now(tz=UTC))
    run = Run(
        id=str(uuid4()),
        thread_id=thread.id,
        agent_id=agent.id,
        agent_version_pin="v",
        status="running",
        fencing_generation=1,
        created_at=datetime.now(tz=UTC),
    )
    session.add_all([agent, thread, run])
    await session.flush()

    step = Step(
        id=str(uuid4()),
        run_id=run.id,
        seq=1,
        kind="llm",
        name="claude-sonnet",
        args_hash="abc123",
        status="completed",
        output_json={"content": "hi"},
        started_at=datetime.now(tz=UTC),
    )
    event = Event(
        id=str(uuid4()),
        run_id=run.id,
        seq=1,
        kind="token",
        payload_json={"text": "hi"},
        created_at=datetime.now(tz=UTC),
    )
    session.add_all([step, event])
    await session.commit()


async def test_saga_compensation_link(session: AsyncSession) -> None:
    agent = Agent(
        id=str(uuid4()),
        name="x",
        entry_point="x:x",
        version="v",
        registered_at=datetime.now(tz=UTC),
    )
    thread = Thread(id=str(uuid4()), agent_id=agent.id, created_at=datetime.now(tz=UTC))
    run = Run(
        id=str(uuid4()),
        thread_id=thread.id,
        agent_id=agent.id,
        agent_version_pin="v",
        status="running",
        fencing_generation=1,
        created_at=datetime.now(tz=UTC),
    )
    session.add_all([agent, thread, run])
    await session.flush()

    saga = Saga(id=str(uuid4()), run_id=run.id, status="forward", created_at=datetime.now(tz=UTC))
    session.add(saga)
    await session.flush()

    comp = Compensation(
        saga_id=saga.id,
        step_seq=1,
        compensator="refund_card",
        args_json={"charge_id": "ch_1"},
        status="pending",
    )
    session.add(comp)
    await session.commit()


async def test_worker_fencing_default(session: AsyncSession) -> None:
    worker = Worker(
        id=str(uuid4()),
        hostname="worker-1",
        pid=12345,
        started_at=datetime.now(tz=UTC),
        last_heartbeat_at=datetime.now(tz=UTC),
    )
    session.add(worker)
    await session.commit()
    assert worker.fencing_generation == 0


async def test_message_unique_seq_per_thread(session: AsyncSession) -> None:
    """uq_messages_thread_seq prevents duplicate seq within a thread."""
    agent = Agent(
        id=str(uuid4()),
        name="x",
        entry_point="x:x",
        version="v",
        registered_at=datetime.now(tz=UTC),
    )
    thread = Thread(id=str(uuid4()), agent_id=agent.id, created_at=datetime.now(tz=UTC))
    session.add_all([agent, thread])
    await session.flush()

    msg1 = Message(
        id=str(uuid4()),
        thread_id=thread.id,
        seq=1,
        role="user",
        content_json={"text": "hi"},
        created_at=datetime.now(tz=UTC),
    )
    msg2 = Message(
        id=str(uuid4()),
        thread_id=thread.id,
        seq=1,
        role="user",
        content_json={"text": "hello"},
        created_at=datetime.now(tz=UTC),
    )
    session.add(msg1)
    await session.flush()
    session.add(msg2)
    with pytest.raises(Exception):  # IntegrityError on SQLite + Postgres  # noqa: B017, PT011
        await session.flush()


async def test_interrupt_roundtrip(session: AsyncSession) -> None:
    agent = Agent(
        id=str(uuid4()),
        name="x",
        entry_point="x:x",
        version="v",
        registered_at=datetime.now(tz=UTC),
    )
    thread = Thread(id=str(uuid4()), agent_id=agent.id, created_at=datetime.now(tz=UTC))
    run = Run(
        id=str(uuid4()),
        thread_id=thread.id,
        agent_id=agent.id,
        agent_version_pin="v",
        status="requires_action",
        fencing_generation=1,
        created_at=datetime.now(tz=UTC),
    )
    session.add_all([agent, thread, run])
    await session.flush()

    interrupt = Interrupt(
        id=str(uuid4()),
        run_id=run.id,
        kind="manager_approval_required",
        payload_json={"amount": 10000},
        status="open",
        created_at=datetime.now(tz=UTC),
    )
    session.add(interrupt)
    await session.commit()


async def test_tool_invocation_roundtrip(session: AsyncSession) -> None:
    agent = Agent(
        id=str(uuid4()),
        name="x",
        entry_point="x:x",
        version="v",
        registered_at=datetime.now(tz=UTC),
    )
    thread = Thread(id=str(uuid4()), agent_id=agent.id, created_at=datetime.now(tz=UTC))
    run = Run(
        id=str(uuid4()),
        thread_id=thread.id,
        agent_id=agent.id,
        agent_version_pin="v",
        status="running",
        fencing_generation=1,
        created_at=datetime.now(tz=UTC),
    )
    session.add_all([agent, thread, run])
    await session.flush()

    invocation = ToolInvocation(
        idempotency_key="run_42_step_1_tool_xyz_argshash_abc",
        run_id=run.id,
        step_seq=1,
        tool_name="search",
        args_hash="abc",
        result_json={"hits": 3},
        created_at=datetime.now(tz=UTC),
    )
    session.add(invocation)
    await session.commit()


async def test_checkpoint_roundtrip(session: AsyncSession) -> None:
    agent = Agent(
        id=str(uuid4()),
        name="x",
        entry_point="x:x",
        version="v",
        registered_at=datetime.now(tz=UTC),
    )
    thread = Thread(id=str(uuid4()), agent_id=agent.id, created_at=datetime.now(tz=UTC))
    run = Run(
        id=str(uuid4()),
        thread_id=thread.id,
        agent_id=agent.id,
        agent_version_pin="v",
        status="running",
        fencing_generation=1,
        created_at=datetime.now(tz=UTC),
    )
    session.add_all([agent, thread, run])
    await session.flush()

    checkpoint = Checkpoint(
        id=str(uuid4()),
        run_id=run.id,
        after_step_seq=5,
        snapshot_json={"messages": [], "step_seq": 5},
        created_at=datetime.now(tz=UTC),
    )
    session.add(checkpoint)
    await session.commit()


async def test_sqlite_foreign_keys_are_enforced() -> None:
    """SQLite FK enforcement: inserting a Thread with unknown agent_id must fail.

    The driver-level IntegrityError is wrapped by create_thread into a
    StorageError so HTTP handlers can distinguish user-input errors
    (FK violation = wrong agent_id) from genuine storage faults.
    """
    from impost.errors import StorageError

    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        with pytest.raises(StorageError, match="agent_id"):
            await storage.create_thread(
                id=str(uuid4()),
                agent_id="nonexistent-agent-id",
                user_id=None,
                principal=None,
                metadata={},
            )
    finally:
        await storage.close()


async def test_append_message_on_unknown_thread_raises_storage_error() -> None:
    """append_message translates FK violation to StorageError.

    Parallels the create_thread FK test above so the
    /threads/{tid}/messages route can return 404 instead of leaking a
    500 on unknown thread_id.
    """
    from impost.errors import StorageError

    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        with pytest.raises(StorageError, match="thread_id"):
            await storage.append_message(
                thread_id="nonexistent-thread", role="user", content={"text": "hi"}
            )
    finally:
        await storage.close()


async def test_list_messages_before_cursor_chat_style_backwards_pagination() -> None:
    """list_messages(before=N, limit=K) returns the K NEWEST rows with seq < N.

    Chat-style backwards pagination: ``before`` is a cursor pointing at
    the FIRST seq of the previous page; the response is the page
    immediately preceding it, still in ASC order.
    """
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id = str(uuid4())
        thread_id = str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="a:m", version="v1", config_path=None
        )
        await storage.create_thread(
            id=thread_id,
            agent_id=agent_id,
            user_id=None,
            principal=None,
            metadata={},
        )
        # Append 10 messages — seq assigned 1..10 by SELECT MAX + 1.
        for i in range(10):
            await storage.append_message(thread_id=thread_id, role="user", content={"i": i})

        # No cursor: oldest `limit` rows.
        oldest_two = await storage.list_messages(thread_id, limit=2)
        assert [m.seq for m in oldest_two] == [1, 2]

        # Cursor at 8, limit 3 → the 3 newest rows below 8 = seq 5, 6, 7 (ASC).
        page = await storage.list_messages(thread_id, limit=3, before=8)
        assert [m.seq for m in page] == [5, 6, 7]

        # Walk-back: page-2 passes before=first-seq-of-page-1.
        page2 = await storage.list_messages(thread_id, limit=3, before=page[0].seq)
        assert [m.seq for m in page2] == [2, 3, 4]

        # Cursor wider than available — return everything below it (ASC).
        all_below_100 = await storage.list_messages(thread_id, limit=20, before=100)
        assert [m.seq for m in all_below_100] == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]

        # Cursor at 1 returns [] (no seqs below 1).
        nothing = await storage.list_messages(thread_id, limit=5, before=1)
        assert nothing == []
    finally:
        await storage.close()
