"""RuntimeMediatedTelemetrySink + RuntimeCheckpointMiddleware (impost B6)."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from voussoir.agent.context import AgentContext
from voussoir.agent.interrupts import InterruptRequest
from voussoir.agent.result import AgentResult, Step

from impost.errors import WorkerShouldReleaseRun
from impost.storage.sqlite import SQLiteStorage
from impost.voussoir_bridge.middleware import RuntimeCheckpointMiddleware
from impost.voussoir_bridge.sink import RuntimeSink
from impost.voussoir_bridge.telemetry import RuntimeMediatedTelemetrySink
from tests._helpers import register_worker


@pytest.fixture
async def sink() -> RuntimeSink:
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


def _make_ctx(agent_name: str = "research") -> AgentContext:
    # AgentContext is a dataclass with several required fields; build a minimal mock.
    # Scalar fields use explicit values so _serialize_context produces a
    # JSON-serializable dict (MagicMock auto-attrs would not encode).
    ctx = MagicMock()
    ctx.run_id = "r1"
    ctx.trace_id = "t1"
    ctx.session_id = "s1"
    ctx.user_id = "u1"
    ctx.agent_name = agent_name
    ctx.parent_run_id = None
    ctx.delegation_depth = 0
    ctx.delegation_chain = []
    ctx.max_delegation_depth = 3
    ctx.allowed_capabilities = []
    ctx.taint = set()
    ctx.principal = None
    ctx.skills_active = []
    return ctx


def _make_result(finish_reason: str = "stop") -> AgentResult[Any]:
    result = MagicMock()
    result.finish_reason = finish_reason  # str-coerce path
    result.tokens_in = 100
    result.tokens_out = 200
    result.cost_usd = 0.005
    return result


# --- Telemetry tests ---


async def _drain_pending_tasks() -> None:
    """Wait for all currently scheduled tasks (flushes fire-and-forget appends)."""
    pending = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


async def test_telemetry_record_llm_call_emits_event(sink: RuntimeSink) -> None:
    telemetry = RuntimeMediatedTelemetrySink(sink=sink)
    telemetry.record_llm_call(
        name="claude",
        tokens_in=10,
        tokens_out=20,
        cost_usd=0.001,
        duration_ms=120.0,
        payload={"model": "claude-3"},
    )
    await _drain_pending_tasks()
    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    assert any(
        e.kind == "llm_call"
        and e.payload_json["name"] == "claude"
        and e.payload_json["tokens_in"] == 10
        and e.payload_json["extra"] == {"model": "claude-3"}
        for e in events
    )


async def test_telemetry_record_step_is_noop(sink: RuntimeSink) -> None:
    """record_step is a no-op — middleware.after_step emits the equivalent
    data as a `checkpoint` event. Telemetry's step emission was a duplicate."""
    telemetry = RuntimeMediatedTelemetrySink(sink=sink)
    telemetry.record_step(kind="llm_call", name="claude", duration_ms=42.0)
    await _drain_pending_tasks()
    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    # Confirm no `step` event was appended (no kind="step" anywhere)
    assert not any(e.kind == "step" for e in events)


def test_telemetry_outside_async_loop_drops_event() -> None:
    """Sync call from non-async context must not raise (silently drops)."""
    mock_sink = MagicMock()
    mock_sink.append_event = MagicMock()
    telemetry = RuntimeMediatedTelemetrySink(sink=mock_sink)
    telemetry.record_llm_call(name="x", tokens_in=0, tokens_out=0, cost_usd=0.0, duration_ms=0.0)
    mock_sink.append_event.assert_not_called()


async def test_telemetry_holds_strong_ref_to_tasks(sink: RuntimeSink) -> None:
    """Pending tasks are held in _pending so GC can't collect them mid-flight."""
    telemetry = RuntimeMediatedTelemetrySink(sink=sink)
    telemetry.record_llm_call(name="x", tokens_in=0, tokens_out=0, cost_usd=0.0, duration_ms=0.0)
    # Strong ref retained even before the task runs — without this the asyncio
    # weak-ref store could let GC collect the task mid-flight.
    assert len(telemetry._pending) == 1
    await telemetry.drain()
    assert len(telemetry._pending) == 0


async def test_telemetry_drain_awaits_pending_tasks(sink: RuntimeSink) -> None:
    """drain() awaits all in-flight tasks so events aren't dropped on shutdown."""
    telemetry = RuntimeMediatedTelemetrySink(sink=sink)
    # Schedule 2 events; record_step is a no-op so it doesn't add a task.
    telemetry.record_llm_call(
        name="claude", tokens_in=1, tokens_out=1, cost_usd=0.0, duration_ms=1.0
    )
    telemetry.record_step(kind="llm_call", name="claude", duration_ms=2.0)  # no-op
    telemetry.record_llm_call(
        name="claude", tokens_in=2, tokens_out=2, cost_usd=0.0, duration_ms=3.0
    )

    # Both llm_call tasks held strongly; record_step adds nothing.
    assert len(telemetry._pending) == 2

    await telemetry.drain()

    # After drain, all llm_call events should be in storage — no step events.
    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    llm_events = [e for e in events if e.kind == "llm_call"]
    assert len(llm_events) == 2
    assert not any(e.kind == "step" for e in events)

    # _pending is empty after drain
    assert len(telemetry._pending) == 0


async def test_telemetry_drain_with_no_pending_tasks_is_noop(sink: RuntimeSink) -> None:
    """drain() on an empty sink returns immediately without error."""
    telemetry = RuntimeMediatedTelemetrySink(sink=sink)
    await telemetry.drain()  # must not raise
    assert len(telemetry._pending) == 0


# --- Middleware tests ---


async def test_middleware_before_run_emits_worker_claimed(sink: RuntimeSink) -> None:
    mw = RuntimeCheckpointMiddleware(sink=sink)
    await mw.before_run(_make_ctx("research"), input="hello")
    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    assert any(
        e.kind == "worker_claimed" and e.payload_json["agent_name"] == "research" for e in events
    )


async def test_middleware_after_step_emits_checkpoint_and_heartbeats(
    sink: RuntimeSink,
) -> None:
    from unittest.mock import patch

    mw = RuntimeCheckpointMiddleware(sink=sink)
    # Spy on sink.heartbeat to confirm it's called (a passing heartbeat is silent)
    with patch.object(sink, "heartbeat", wraps=sink.heartbeat) as spy:
        await mw.after_step(_make_ctx(), _make_step("llm_call", "claude"))
    spy.assert_awaited_once()

    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    assert any(
        e.kind == "checkpoint"
        and e.payload_json["step_kind"] == "llm_call"
        and e.payload_json["step_name"] == "claude"
        for e in events
    )


async def test_middleware_after_run_emits_done(sink: RuntimeSink) -> None:
    mw = RuntimeCheckpointMiddleware(sink=sink)
    await mw.after_run(_make_ctx(), _make_result("stop"))
    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    assert any(e.kind == "done" and e.payload_json["tokens_out"] == 200 for e in events)


async def test_middleware_on_error_interrupt_raises_release(sink: RuntimeSink) -> None:
    mw = RuntimeCheckpointMiddleware(sink=sink)
    exc = InterruptRequest(kind="approve_purchase", payload={"amount": 100})

    with pytest.raises(WorkerShouldReleaseRun, match="approve_purchase"):
        await mw.on_error(_make_ctx(), exc)

    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    assert any(
        e.kind == "requires_action" and e.payload_json["kind"] == "approve_purchase" for e in events
    )

    # InterruptRequest path also forces a snapshot so the resumer has fresh context (C5)
    fetched = await sink._storage.get_run(sink.run_id)
    assert fetched is not None
    assert fetched.last_checkpoint_id is not None

    # D4: interrupt row was created + run transitioned to requires_action
    pending = await sink._storage.get_pending_interrupt(run_id=sink.run_id)
    assert pending is not None
    assert pending.kind == "approve_purchase"
    assert pending.payload_json == {"amount": 100}

    run = await sink._storage.get_run(sink.run_id)
    assert run is not None
    assert run.status == "requires_action"


async def test_middleware_on_error_other_emits_run_failed(sink: RuntimeSink) -> None:
    mw = RuntimeCheckpointMiddleware(sink=sink)
    await mw.on_error(_make_ctx(), ValueError("boom"))
    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    assert any(
        e.kind == "run_failed"
        and e.payload_json["error_type"] == "ValueError"
        and e.payload_json["message"] == "boom"
        for e in events
    )


async def test_middleware_on_error_interrupt_raises_release_even_if_event_append_fails(
    sink: RuntimeSink,
) -> None:
    """If sink.append_event raises during InterruptRequest handling, the
    WorkerShouldReleaseRun signal MUST still escape — otherwise the run gets
    fail_run'd instead of preserved in requires_action."""
    from unittest.mock import patch

    mw = RuntimeCheckpointMiddleware(sink=sink)
    exc = InterruptRequest(kind="approve_purchase", payload={"amount": 100})

    async def boom_append(*, kind: str, payload: dict[str, Any]) -> None:
        raise RuntimeError("storage hiccup")

    with (
        patch.object(sink, "append_event", side_effect=boom_append),
        pytest.raises(WorkerShouldReleaseRun, match="approve_purchase"),
    ):
        await mw.on_error(_make_ctx(), exc)
    # Test passes if WorkerShouldReleaseRun was raised despite the append failure.
