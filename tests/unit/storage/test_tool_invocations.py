"""IStorage.get_tool_invocation + record_tool_invocation roundtrip (impost FIX-7)."""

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


async def test_get_tool_invocation_returns_none_when_missing(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, _ = storage_with_run
    result = await storage.get_tool_invocation(idempotency_key="never-recorded")
    assert result is None


async def test_record_then_get_roundtrip(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    storage, run_id = storage_with_run
    await storage.record_tool_invocation(
        idempotency_key=f"{run_id}:hash-1",
        run_id=run_id,
        step_seq=1,
        tool_name="search",
        args_hash="hash-1",
        result={"hits": 7},
    )
    cached = await storage.get_tool_invocation(idempotency_key=f"{run_id}:hash-1")
    assert cached == {"hits": 7}


async def test_idempotent_re_insert_identical_result_is_noop(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    """Re-recording the same idempotency_key with the same result is a no-op."""
    storage, run_id = storage_with_run
    key = f"{run_id}:hash-1"
    await storage.record_tool_invocation(
        idempotency_key=key,
        run_id=run_id,
        step_seq=1,
        tool_name="search",
        args_hash="hash-1",
        result={"hits": 7},
    )
    # Same key + same result -- must not raise
    await storage.record_tool_invocation(
        idempotency_key=key,
        run_id=run_id,
        step_seq=1,
        tool_name="search",
        args_hash="hash-1",
        result={"hits": 7},
    )
    cached = await storage.get_tool_invocation(idempotency_key=key)
    assert cached == {"hits": 7}


async def test_re_insert_divergent_result_raises_storage_error(
    storage_with_run: tuple[SQLiteStorage, str],
) -> None:
    """Re-recording the same idempotency_key with a DIFFERENT result must raise."""
    storage, run_id = storage_with_run
    key = f"{run_id}:hash-1"
    await storage.record_tool_invocation(
        idempotency_key=key,
        run_id=run_id,
        step_seq=1,
        tool_name="search",
        args_hash="hash-1",
        result={"hits": 7},
    )
    with pytest.raises(StorageError, match="tool_invocation conflict"):
        await storage.record_tool_invocation(
            idempotency_key=key,
            run_id=run_id,
            step_seq=1,
            tool_name="search",
            args_hash="hash-1",
            result={"hits": 999},
        )
