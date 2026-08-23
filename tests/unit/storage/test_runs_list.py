"""IStorage.list_runs — operator-facing run listing (admin run list)."""

from __future__ import annotations

from collections.abc import AsyncIterator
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


async def _create_run(storage: SQLiteStorage, agent_id: str, thread_id: str) -> str:
    run_id = str(uuid4())
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    return run_id


async def test_list_runs_newest_first(storage: SQLiteStorage) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)
    ids = [await _create_run(storage, agent_id, thread_id) for _ in range(3)]

    rows = await storage.list_runs()
    assert [r.id for r in rows] == list(reversed(ids))[:3]


async def test_list_runs_filters_by_status(storage: SQLiteStorage) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)
    run_id = await _create_run(storage, agent_id, thread_id)
    await storage.create_run(
        id="run-for-complete",
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )

    queued = await storage.list_runs(status="queued")
    assert [r.id for r in queued] == ["run-for-complete", run_id]

    assert await storage.list_runs(status="completed") == []

    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    await storage.complete_run(run_id=claimed.id, expected_generation=1, result={})
    completed = await storage.list_runs(status="completed")
    assert [r.id for r in completed] == [claimed.id]


async def test_list_runs_paginates(storage: SQLiteStorage) -> None:
    agent_id, thread_id = await _setup_agent_thread(storage)
    ids = [await _create_run(storage, agent_id, thread_id) for _ in range(5)]

    page1 = await storage.list_runs(limit=2)
    page2 = await storage.list_runs(limit=2, offset=2)
    assert [r.id for r in page1] == list(reversed(ids))[:2]
    assert [r.id for r in page2] == list(reversed(ids))[2:4]
