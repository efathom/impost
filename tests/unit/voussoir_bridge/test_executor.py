"""RuntimeMediatedExecutor — checkpoints + replays tool dispatches (impost B5)."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from pydantic import BaseModel

from impost.errors import ToolDispatchError
from impost.storage.sqlite import SQLiteStorage
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.voussoir_bridge.executor import RuntimeMediatedExecutor
from impost.voussoir_bridge.sink import RuntimeSink
from impost.wire.tools import ToolError, ToolResult
from tests._helpers import register_worker


class EchoArgs(BaseModel):
    text: str


@pytest.fixture
async def sink():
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


def _make_tool(name: str = "echo") -> MagicMock:
    """Build a minimal framework-agnostic tool mock: only `name` and `capability`."""
    tool = MagicMock()
    tool.name = name
    tool.capability = "READ_PUBLIC"
    return tool


def _build_executor(*, gateway: ToolGateway, sink: RuntimeSink) -> RuntimeMediatedExecutor:
    registry = ToolRegistry()
    registry.register(name="echo", module="my_pkg.tools", attr="echo_fn")
    return RuntimeMediatedExecutor(gateway=gateway, sink=sink, registry=registry)


async def test_first_call_hits_gateway_and_caches(sink):
    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"echoed": "hi"}))

    executor = _build_executor(gateway=gateway, sink=sink)
    result = await executor.invoke(_make_tool(), EchoArgs(text="hi"), ctx=None)
    assert result == {"echoed": "hi"}
    gateway.dispatch.assert_called_once()


async def test_second_call_returns_cached_without_gateway(sink):
    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"echoed": "hi"}))

    executor = _build_executor(gateway=gateway, sink=sink)
    tool = _make_tool()
    args = EchoArgs(text="hi")
    await executor.invoke(tool, args, ctx=None)
    gateway.dispatch.reset_mock()

    result = await executor.invoke(tool, args, ctx=None)
    assert result == {"echoed": "hi"}
    gateway.dispatch.assert_not_called()


async def test_non_cacheable_tool_always_dispatches(sink):
    """cacheable=False skips the idempotency cache + the invocation record, so
    the tool re-executes on every call (no replay short-circuit)."""
    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"echoed": "hi"}))

    registry = ToolRegistry()
    registry.register(name="clock", module="my_pkg.tools", attr="read_clock", cacheable=False)
    executor = RuntimeMediatedExecutor(gateway=gateway, sink=sink, registry=registry)

    tool = _make_tool(name="clock")
    args = EchoArgs(text="hi")
    await executor.invoke(tool, args, ctx=None)
    await executor.invoke(tool, args, ctx=None)

    assert gateway.dispatch.call_count == 2

    # No tool_invocations row was recorded (idempotency dedup bypassed).
    storage = sink._storage  # noqa: SLF001 — test inspection
    assert await storage.get_tool_invocation(idempotency_key=f"{sink.run_id}:") is None


async def test_non_cacheable_tool_still_writes_step_ledger(sink):
    """A non-cacheable tool still writes its step row so replay positions stay
    aligned and downstream drift detection doesn't false-positive."""
    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"echoed": "hi"}))

    registry = ToolRegistry()
    registry.register(name="clock", module="m", attr="read_clock", cacheable=False)
    executor = RuntimeMediatedExecutor(gateway=gateway, sink=sink, registry=registry)

    await executor.invoke(_make_tool(name="clock"), EchoArgs(text="hi"), ctx=None)

    assert await sink.count_steps_so_far() == 1


async def test_tool_error_raises_and_writes_failed_event(sink):
    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(
        return_value=ToolResult(error=ToolError(code="boom", message="kaboom"))
    )

    executor = _build_executor(gateway=gateway, sink=sink)
    with pytest.raises(ToolDispatchError, match="kaboom"):
        await executor.invoke(_make_tool(), EchoArgs(text="hi"), ctx=None)

    events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
    assert any(
        e.kind == "tool_finished" and e.payload_json.get("status") == "failed" for e in events
    )


async def test_capability_intflag_uses_symbolic_name(sink: RuntimeSink) -> None:
    """voussoir's @tool decorator sets capability as Capability(IntFlag); the
    wire envelope must use the symbolic name not the integer value."""
    from enum import IntFlag

    class FakeCap(IntFlag):
        READ_PUBLIC = 1
        READ_PRIVATE = 2

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"ok": True}))

    tool = _make_tool()
    tool.capability = FakeCap.READ_PRIVATE

    executor = _build_executor(gateway=gateway, sink=sink)
    await executor.invoke(tool, EchoArgs(text="hi"), ctx=None)

    call_kwargs = gateway.dispatch.call_args.kwargs
    assert call_kwargs["capability"] == "READ_PRIVATE"


async def test_handle_result_raises_not_implemented(sink: RuntimeSink) -> None:
    """v1 reserves the ToolResultHandle slot; executor must refuse it."""
    from impost.wire.tools import ToolResultHandle

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(
        return_value=ToolResult(handle=ToolResultHandle(handle_id="h_1", type_hint="pd.DataFrame"))
    )

    executor = _build_executor(gateway=gateway, sink=sink)
    with pytest.raises(NotImplementedError, match="handle"):
        await executor.invoke(_make_tool(), EchoArgs(text="hi"), ctx=None)


async def test_unregistered_tool_raises_tool_dispatch_error(sink: RuntimeSink) -> None:
    """Tool not in registry must fail loudly, not silently dispatch wrong module."""
    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock()

    registry = ToolRegistry()  # empty
    executor = RuntimeMediatedExecutor(gateway=gateway, sink=sink, registry=registry)

    with pytest.raises(ToolDispatchError, match="not registered"):
        await executor.invoke(_make_tool(), EchoArgs(text="hi"), ctx=None)

    gateway.dispatch.assert_not_called()


async def test_executor_records_compensation_when_compensator_registered(
    sink: RuntimeSink,
) -> None:
    """A successful tool with a registered @compensator writes a compensation row."""
    from impost.sagas.registry import clear_registry, compensator

    clear_registry()
    try:

        async def charge_card_fn(args: Any, ctx: Any = None) -> dict[str, Any]:
            return {"charge_id": "ch_1"}

        @compensator(forward=charge_card_fn)
        async def refund_card(args: Any, ctx: Any = None) -> dict[str, Any]:
            return {"refunded": True}

        gateway = MagicMock(spec=ToolGateway)
        gateway.dispatch = AsyncMock(return_value=ToolResult(value={"charge_id": "ch_1"}))

        registry = ToolRegistry()
        registry.register(name="charge_card_fn", module="m", attr="charge_card_fn")
        executor = RuntimeMediatedExecutor(gateway=gateway, sink=sink, registry=registry)

        tool = _make_tool(name="charge_card_fn")
        await executor.invoke(tool, EchoArgs(text="x"), ctx=None)

        # A saga + compensation should exist now.
        saga = await sink.get_or_create_saga()
        pending = await sink._storage.list_pending_compensations(saga_id=saga.id)
        assert len(pending) == 1
        assert pending[0].compensator == "charge_card_fn"  # forward name
        assert pending[0].args_json["forward_args"] == {"text": "x"}
        assert pending[0].args_json["forward_result"] == {"charge_id": "ch_1"}

        # saga_started event must land before the final tool_finished.
        events = await sink._storage.read_events(run_id=sink.run_id, from_seq=0)
        kinds = [e.kind for e in events]
        assert "saga_started" in kinds
        saga_idx = kinds.index("saga_started")
        # The last tool_finished comes after saga_started.
        assert kinds.index("tool_finished", saga_idx) > saga_idx
    finally:
        clear_registry()


async def test_cached_tool_result_still_reconciles_its_compensation(sink: RuntimeSink) -> None:
    """A replayed cache hit must not drop the step from saga rollback.

    The forward path writes complete_step / record_tool_invocation /
    record_compensation as separate, non-atomic statements. A crash between
    the invocation-cache write and the compensation write leaves a cacheable
    step whose compensation was never recorded — and the replay used to return
    straight from the cache, so that step vanished from the rollback set while
    ``compensate_saga`` still reported success.
    """
    from impost.sagas.registry import clear_registry, compensator

    clear_registry()
    try:

        async def charge_card_fn(args: Any, ctx: Any = None) -> dict[str, Any]:
            return {"charge_id": "ch_1"}

        @compensator(forward=charge_card_fn)
        async def refund_card(args: Any, ctx: Any = None) -> dict[str, Any]:
            return {"refunded": True}

        gateway = MagicMock(spec=ToolGateway)
        gateway.dispatch = AsyncMock(return_value=ToolResult(value={"charge_id": "ch_1"}))
        registry = ToolRegistry()
        registry.register(name="charge_card_fn", module="m", attr="charge_card_fn")
        executor = RuntimeMediatedExecutor(gateway=gateway, sink=sink, registry=registry)
        tool = _make_tool(name="charge_card_fn")

        # Forward pass, then simulate the crash window: drop the compensation
        # row while KEEPING the completed step + the invocation-cache entry.
        await executor.invoke(tool, EchoArgs(text="x"), ctx=None)
        saga = await sink.get_or_create_saga()
        from sqlalchemy import delete

        from impost.storage.models import Compensation

        async with sink._storage._session() as session:  # type: ignore[attr-defined]
            await session.execute(delete(Compensation).where(Compensation.saga_id == saga.id))
            await session.commit()
        assert await sink._storage.list_pending_compensations(saga_id=saga.id) == []

        # Replay: the cache short-circuits the dispatch...
        gateway.dispatch.reset_mock()
        result = await executor.invoke(tool, EchoArgs(text="x"), ctx=None)
        assert result == {"charge_id": "ch_1"}
        gateway.dispatch.assert_not_called()

        # ...but the compensation is back, anchored at the recorded step.
        pending = await sink._storage.list_pending_compensations(saga_id=saga.id)
        assert len(pending) == 1
        assert pending[0].compensator == "charge_card_fn"
        assert pending[0].args_json["forward_result"] == {"charge_id": "ch_1"}
        assert pending[0].step_seq == 1
    finally:
        clear_registry()


async def test_cached_tool_without_compensator_is_untouched(sink: RuntimeSink) -> None:
    """The reconcile is a no-op for tools that have no registered compensator."""
    from impost.sagas.registry import clear_registry

    clear_registry()
    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"v": 1}))
    registry = ToolRegistry()
    registry.register(name="echo", module="m", attr="echo")
    executor = RuntimeMediatedExecutor(gateway=gateway, sink=sink, registry=registry)

    await executor.invoke(_make_tool(), EchoArgs(text="hi"), ctx=None)
    gateway.dispatch.reset_mock()
    await executor.invoke(_make_tool(), EchoArgs(text="hi"), ctx=None)
    gateway.dispatch.assert_not_called()

    saga = await sink.get_or_create_saga()
    assert await sink._storage.list_pending_compensations(saga_id=saga.id) == []


async def test_denied_tool_raises_and_audits_policy_denied(sink):
    """P1-01: denial short-circuits dispatch and appends a policy_denied event."""
    from types import SimpleNamespace

    from impost.auth import Principal
    from impost.errors import PolicyDenied
    from tests.unit.tools.test_gateway import _DenyAll

    gateway = ToolGateway(policy=_DenyAll())
    executor = _build_executor(gateway=gateway, sink=sink)
    ctx = SimpleNamespace(principal=Principal(sub="u1"))
    with pytest.raises(PolicyDenied):
        await executor.invoke(_make_tool(), EchoArgs(text="hi"), ctx=ctx)
    events = await sink._storage.read_events(run_id=sink.run_id)
    denied = [e for e in events if e.kind == "policy_denied"]
    assert len(denied) == 1
    assert denied[0].payload_json["name"] == "echo"


async def test_ctx_without_principal_proceeds_ungated(sink):
    """Framework ctx without principal keeps pre-4.4 behaviour."""
    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"echoed": "hi"}))

    executor = _build_executor(gateway=gateway, sink=sink)
    result = await executor.invoke(_make_tool(), EchoArgs(text="hi"), ctx=None)
    assert result == {"echoed": "hi"}
    _, kwargs = gateway.dispatch.call_args
    assert kwargs.get("principal") is None
