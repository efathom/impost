"""IStorage.purge_before — retention of terminal-run derived logs."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from impost.storage.sqlite import SQLiteStorage
from tests._helpers import register_worker


@pytest.fixture
async def storage() -> AsyncIterator[SQLiteStorage]:
    s = SQLiteStorage(":memory:")
    await s.initialize()
    try:
        yield s
    finally:
        await s.close()


async def _setup_agent_thread(storage: SQLiteStorage) -> tuple[str, str]:
    agent_id, thread_id = str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id,
        name=f"agent-{agent_id}",
        entry_point="x:x",
        version="v",
        config_path=None,
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    return agent_id, thread_id


async def test_purge_before_removes_terminal_logs_keeps_active(
    storage: SQLiteStorage,
) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)

    terminal_id = str(uuid4())
    active_id = str(uuid4())
    await storage.create_run(
        id=terminal_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    await storage.create_run(
        id=active_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )

    # Terminal run: claim, seed derived logs, complete.
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None and claimed.id == terminal_id
    gen = claimed.fencing_generation

    await storage.append_event(run_id=terminal_id, kind="token", payload={"text": "hi"})
    step = await storage.start_step(
        run_id=terminal_id, kind="tool", name="charge", args_hash="h", input={"a": 1}
    )
    await storage.complete_step(step_id=step.id, output={"ok": True})
    await storage.write_checkpoint(
        run_id=terminal_id, expected_generation=gen, after_step_seq=1, snapshot={"n": 1}
    )
    await storage.record_tool_invocation(
        idempotency_key=f"{terminal_id}:h",
        run_id=terminal_id,
        step_seq=step.seq,
        tool_name="charge",
        args_hash="h",
        result={"ok": True},
    )
    saga = await storage.get_or_create_saga(run_id=terminal_id)
    await storage.record_compensation(
        saga_id=saga.id, step_seq=1, compensator="refund", args={"x": 1}
    )
    await storage.create_interrupt(run_id=terminal_id, kind="approve", payload={})
    await storage.complete_run(
        run_id=terminal_id, expected_generation=gen, result={"output": "done"}
    )

    # Active run: one event, still queued.
    await storage.append_event(run_id=active_id, kind="token", payload={"text": "a"})

    before = datetime.now(tz=UTC) + timedelta(days=1)
    result = await storage.purge_before(before=before)

    assert result.runs == 1
    assert result.events == 1
    assert result.steps == 1
    assert result.checkpoints == 1
    assert result.tool_invocations == 1
    assert result.sagas == 1
    assert result.compensations == 1
    assert result.interrupts == 1

    # Terminal run's logs are gone; active run's are retained.
    assert await storage.read_events(run_id=terminal_id, from_seq=0) == []
    assert len(await storage.read_events(run_id=active_id, from_seq=0)) == 1
    assert await storage.list_checkpoints(run_id=terminal_id) == []
    assert await storage.get_pending_interrupt(run_id=terminal_id) is None

    # Run summary rows survive.
    assert await storage.get_run(terminal_id) is not None
    assert await storage.get_run(active_id) is not None


async def test_purge_before_excludes_non_terminal_and_recent(
    storage: SQLiteStorage,
) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)
    run_id = str(uuid4())
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    # Non-terminal run — must never be purged regardless of age.
    await storage.append_event(run_id=run_id, kind="token", payload={"text": "q"})
    result = await storage.purge_before(before=datetime.now(tz=UTC) + timedelta(days=1))
    assert result.runs == 0
    assert len(await storage.read_events(run_id=run_id, from_seq=0)) == 1


async def test_purge_before_recent_terminal_run_untouched(storage: SQLiteStorage) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)
    run_id = str(uuid4())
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
    await storage.append_event(run_id=run_id, kind="token", payload={"text": "x"})
    await storage.complete_run(run_id=run_id, expected_generation=1, result={"output": "d"})

    # Cutoff in the past -> finished_at (now) is NOT before it.
    result = await storage.purge_before(before=datetime.now(tz=UTC) - timedelta(hours=1))
    assert result.runs == 0
    assert len(await storage.read_events(run_id=run_id, from_seq=0)) == 1


async def test_purge_before_dry_run_deletes_nothing(storage: SQLiteStorage) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)
    run_id = str(uuid4())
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
    await storage.append_event(run_id=run_id, kind="token", payload={"text": "x"})
    await storage.complete_run(run_id=run_id, expected_generation=1, result={"output": "d"})

    before = datetime.now(tz=UTC) + timedelta(days=1)
    result = await storage.purge_before(before=before, dry_run=True)
    assert result.runs == 1
    assert result.events == 1
    # Nothing actually deleted.
    assert len(await storage.read_events(run_id=run_id, from_seq=0)) == 1
    assert await storage.get_run(run_id) is not None


async def test_delete_messages_erases_thread_chat_log(storage: SQLiteStorage) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)
    for i in range(3):
        await storage.append_message(
            thread_id=thread_id, role="user" if i % 2 == 0 else "assistant", content={"i": i}
        )
    # A second thread's messages must be untouched.
    other_agent, other_thread = await _setup_agent_thread(storage)
    await storage.append_message(thread_id=other_thread, role="user", content={"i": 99})

    count = await storage.delete_messages(thread_id=thread_id)
    assert count == 3
    assert await storage.list_messages(thread_id=thread_id) == []
    assert len(await storage.list_messages(thread_id=other_thread)) == 1
    # Thread row survives (right-to-erasure removes the text, not the thread).
    assert await storage.get_thread(thread_id) is not None


async def test_delete_messages_dry_run_counts_without_deleting(
    storage: SQLiteStorage,
) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)
    for i in range(2):
        await storage.append_message(thread_id=thread_id, role="user", content={"i": i})

    count = await storage.delete_messages(thread_id=thread_id, dry_run=True)
    assert count == 2
    assert len(await storage.list_messages(thread_id=thread_id)) == 2  # untouched


async def test_delete_messages_unknown_thread_raises(storage: SQLiteStorage) -> None:
    with pytest.raises(LookupError, match="not found"):
        await storage.delete_messages(thread_id=str(uuid4()))
