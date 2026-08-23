"""RuntimeSink.snapshot + middleware snapshot trigger (impost C5)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from voussoir.agent.result import Step

from impost.storage.sqlite import SQLiteStorage
from impost.voussoir_bridge.middleware import (
    _SNAPSHOT_EVERY_N_STEPS,
    RuntimeCheckpointMiddleware,
)
from impost.voussoir_bridge.sink import RuntimeSink
from tests._helpers import register_worker


@pytest.fixture
async def sink() -> AsyncIterator[RuntimeSink]:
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
    try:
        yield RuntimeSink(
            storage=storage,
            run_id=run_id,
            expected_generation=claimed.fencing_generation,
        )
    finally:
        await storage.close()


def _make_step(kind: str = "llm_call", name: str = "claude") -> Step:
    return Step(kind=kind, name=name, duration_ms=12.5, payload={})


def _make_ctx() -> MagicMock:
    ctx = MagicMock()
    ctx.run_id = "r1"
    ctx.trace_id = "t1"
    ctx.session_id = "s1"
    ctx.user_id = "u1"
    ctx.agent_name = "research"
    ctx.parent_run_id = None
    ctx.delegation_depth = 0
    ctx.delegation_chain = []
    ctx.max_delegation_depth = 3
    caps = MagicMock()
    caps.__iter__ = lambda self: iter([])  # empty IntFlag
    ctx.allowed_capabilities = caps
    ctx.taint = set()
    ctx.principal = None
    ctx.skills_active = []
    return ctx


async def test_sink_snapshot_writes_and_returns_id(sink: RuntimeSink) -> None:
    checkpoint_id = await sink.snapshot(
        after_step_seq=3,
        context_subset={"agent_name": "research"},
    )
    assert checkpoint_id

    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id == checkpoint_id


async def test_middleware_snapshots_every_n_steps(sink: RuntimeSink) -> None:
    """Middleware writes a checkpoint after exactly N after_step calls."""
    mw = RuntimeCheckpointMiddleware(sink=sink)
    ctx = _make_ctx()
    step = _make_step()

    # N-1 steps: no checkpoint yet
    for _ in range(_SNAPSHOT_EVERY_N_STEPS - 1):
        await mw.after_step(ctx, step)
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is None

    # N-th step: snapshot fires
    await mw.after_step(ctx, step)
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is not None


async def test_middleware_seeds_step_counter_from_storage_on_resume(
    sink: RuntimeSink,
) -> None:
    """A new middleware instance on a resumed run continues from MAX(steps.seq),
    not from 0."""
    # Pre-seed 3 completed steps in storage to simulate a paused/resumed run
    for i, kind in enumerate(["llm", "tool", "llm"]):
        s = await sink._storage.start_step(
            run_id=sink.run_id, kind=kind, name="n", args_hash=f"h{i}", input={}
        )
        await sink._storage.complete_step(step_id=s.id, output={})

    mw = RuntimeCheckpointMiddleware(sink=sink)
    ctx = _make_ctx()
    step = _make_step()

    # First after_step on the new middleware: seed = 3, increment to 4, no snapshot (4 % 10 != 0)
    await mw.after_step(ctx, step)
    assert mw._last_step_seq == 4
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is None  # no snapshot yet (4 % 10 != 0)

    # Advance to step 10 — snapshot should fire
    for _ in range(6):
        await mw.after_step(ctx, step)
    assert mw._last_step_seq == 10
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is not None  # snapshot at step 10


async def test_middleware_writes_exit_time_snapshot_when_stop_set(sink: RuntimeSink) -> None:
    """Setting the shutdown event fires a snapshot on the next after_step, even
    before the N-step cadence boundary — so a run killed mid-flight resumes
    from the SIGTERM moment rather than the last N-step snapshot."""
    stop = asyncio.Event()
    mw = RuntimeCheckpointMiddleware(sink=sink, stop=stop)
    ctx = _make_ctx()
    step = _make_step()

    # Below the N-step boundary with stop clear: no snapshot.
    for _ in range(_SNAPSHOT_EVERY_N_STEPS - 3):
        await mw.after_step(ctx, step)
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is None

    # SIGTERM arrives; the very next step boundary gets an exit-time snapshot.
    stop.set()
    await mw.after_step(ctx, step)
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is not None
    checkpoint_id = fetched.last_checkpoint_id

    # Only one exit-time snapshot: the next step (still below the N cadence)
    # does not add another checkpoint once the exit snapshot has been written.
    await mw.after_step(ctx, step)
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id == checkpoint_id


async def test_exit_time_snapshot_not_written_without_stop(sink: RuntimeSink) -> None:
    """Without a stop event wired in, shutdown behavior is unchanged — no
    snapshot before the N-step boundary."""
    mw = RuntimeCheckpointMiddleware(sink=sink)
    ctx = _make_ctx()
    step = _make_step()

    for _ in range(_SNAPSHOT_EVERY_N_STEPS - 1):
        await mw.after_step(ctx, step)
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is None
