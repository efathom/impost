"""ReplayEngine — step lookup wrapper (impost C1)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from impost.replay.engine import ReplayEngine
from impost.replay.inconsistency import ReplayInconsistency
from impost.storage.sqlite import SQLiteStorage


@pytest.fixture
async def engine_with_storage() -> AsyncIterator[tuple[ReplayEngine, SQLiteStorage, str]]:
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
        yield ReplayEngine(storage, run_id=run_id), storage, run_id
    finally:
        await storage.close()


async def test_lookup_returns_none_when_no_step(
    engine_with_storage: tuple[ReplayEngine, SQLiteStorage, str],
) -> None:
    engine, _, _ = engine_with_storage
    result = await engine.lookup(kind="llm", args_hash="abc123")
    assert result is None


async def test_lookup_returns_completed_step_when_matched(
    engine_with_storage: tuple[ReplayEngine, SQLiteStorage, str],
) -> None:
    engine, storage, run_id = engine_with_storage
    step = await storage.start_step(
        run_id=run_id,
        kind="llm",
        name="claude",
        args_hash="abc",
        input={"x": 1},
    )
    await storage.complete_step(step_id=step.id, output={"content": "hi"})

    result = await engine.lookup(kind="llm", args_hash="abc")
    assert result is not None
    assert result.output_json == {"content": "hi"}


async def test_lookup_returns_none_when_args_hash_mismatches(
    engine_with_storage: tuple[ReplayEngine, SQLiteStorage, str],
) -> None:
    engine, storage, run_id = engine_with_storage
    step = await storage.start_step(
        run_id=run_id,
        kind="llm",
        name="claude",
        args_hash="abc",
        input={"x": 1},
    )
    await storage.complete_step(step_id=step.id, output={"content": "hi"})

    result = await engine.lookup(kind="llm", args_hash="WRONG_HASH")
    assert result is None


async def test_lookup_filters_by_kind(
    engine_with_storage: tuple[ReplayEngine, SQLiteStorage, str],
) -> None:
    """A step with kind='tool' and the right args_hash should NOT match a kind='llm' lookup."""
    engine, storage, run_id = engine_with_storage
    step = await storage.start_step(
        run_id=run_id,
        kind="tool",
        name="search",
        args_hash="same_hash",
        input={},
    )
    await storage.complete_step(step_id=step.id, output={"result": "x"})

    result = await engine.lookup(kind="llm", args_hash="same_hash")
    assert result is None


def test_replay_inconsistency_re_export() -> None:
    """impost.replay.ReplayInconsistency is the same class as impost.errors.ReplayInconsistency."""
    from impost.errors import ReplayInconsistency as Canonical

    assert ReplayInconsistency is Canonical
