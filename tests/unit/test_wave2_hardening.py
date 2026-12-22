"""Regression tests for Wave 2 architectural hardening."""

from __future__ import annotations

import textwrap
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from click.testing import CliRunner
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel
from sqlalchemy import update

import impost
from impost.api.app import SSEStreamLimiter, create_app
from impost.api.deps import set_global_storage
from impost.cli.main import cli
from impost.coordinator.liveness import liveness_scan_once
from impost.errors import FencingViolation, PolicyConfigError, PolicyDenied, StorageError
from impost.observability import metrics as metrics_mod
from impost.observability.otel import flush_and_shutdown_otel
from impost.sagas.registry import clear_registry, compensator
from impost.storage.models import Interrupt, Saga
from impost.storage.postgres import _EventNotifyMultiplexer
from impost.storage.protocol import IStorage
from impost.storage.sqlite import SQLiteStorage
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.voussoir_bridge.container import build_runtime_container
from impost.voussoir_bridge.executor import RuntimeMediatedExecutor
from impost.voussoir_bridge.sink import RuntimeSink
from impost.wire.status import RunStatus
from impost.wire.tools import ToolInterrupt, ToolResult
from tests._helpers import register_worker

# ---------------------------------------------------------------------------
# 1. Multiplexed Postgres LISTEN + SSE connection cap
# ---------------------------------------------------------------------------


class _FakeAsyncpgConn:
    """In-memory fake matching the asyncpg.Connection methods used by the multiplexer."""

    def __init__(self) -> None:
        self.listeners: dict[str, list[Any]] = {}
        self.termination_listeners: list[Any] = []
        self.closed = False

    def is_closed(self) -> bool:
        return self.closed

    async def add_listener(self, channel: str, cb: Any) -> None:
        self.listeners.setdefault(channel, []).append(cb)

    async def remove_listener(self, channel: str, cb: Any) -> None:
        if channel in self.listeners and cb in self.listeners[channel]:
            self.listeners[channel].remove(cb)
            if not self.listeners[channel]:
                del self.listeners[channel]

    def add_termination_listener(self, cb: Any) -> None:
        self.termination_listeners.append(cb)

    def remove_termination_listener(self, cb: Any) -> None:
        if cb in self.termination_listeners:
            self.termination_listeners.remove(cb)

    def emit(self, channel: str, payload: str = "1") -> None:
        for cb in list(self.listeners.get(channel, ())):
            cb(self, 1234, channel, payload)

    def simulate_disconnect(self) -> None:
        self.closed = True
        for cb in list(self.termination_listeners):
            cb(self)


class _FakeRawConn:
    def __init__(self, driver_connection: _FakeAsyncpgConn) -> None:
        self.driver_connection = driver_connection
        self.closed = False
        self.invalidated = False

    def invalidate(self) -> None:
        self.invalidated = True

    def close(self) -> None:
        self.closed = True
        self.driver_connection.closed = True


class _FakeEngine:
    def __init__(self) -> None:
        self.created_conns: list[_FakeAsyncpgConn] = []

    async def raw_connection(self) -> _FakeRawConn:
        conn = _FakeAsyncpgConn()
        self.created_conns.append(conn)
        return _FakeRawConn(conn)


async def test_event_notify_multiplexer_shares_one_connection() -> None:
    import asyncio

    engine = _FakeEngine()
    mux = _EventNotifyMultiplexer(engine)  # type: ignore[arg-type]
    chan_a = "impost_events_run_a"
    chan_b = "impost_events_run_b"

    q1 = await mux.subscribe(chan_a)
    q2 = await mux.subscribe(chan_a)
    q3 = await mux.subscribe(chan_b)

    # All three subscribers share ONE underlying connection.
    assert len(engine.created_conns) == 1
    conn = engine.created_conns[0]
    assert set(conn.listeners.keys()) == {chan_a, chan_b}
    # Only ONE Postgres LISTEN registered for chan_a despite two local subscribers.
    assert len(conn.listeners[chan_a]) == 1

    conn.emit(chan_a, "evt-1")
    assert q1.get_nowait() == "evt-1"
    assert q2.get_nowait() == "evt-1"
    assert q3.empty()

    # Unsubscribing one subscriber keeps LISTEN active; unsubscribing the second removes it.
    await mux.unsubscribe(chan_a, q1)
    assert chan_a in conn.listeners
    await mux.unsubscribe(chan_a, q2)
    assert chan_a not in conn.listeners

    # Connection termination reconnects on a fresh conn and wakes remaining subscribers.
    conn.simulate_disconnect()
    await asyncio.wait_for(q3.get(), timeout=2.0)
    assert len(engine.created_conns) == 2
    assert chan_b in engine.created_conns[1].listeners

    await mux.unsubscribe(chan_b, q3)
    await mux.close()
    assert engine.created_conns[1].closed


async def test_sse_stream_limiter_caps_concurrency_and_returns_503() -> None:
    limiter = SSEStreamLimiter(max_streams=2)
    assert limiter.try_acquire() is True
    assert limiter.try_acquire() is True
    assert limiter.try_acquire() is False
    assert limiter.active == 2
    limiter.release()
    assert limiter.active == 1
    assert limiter.try_acquire() is True

    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    set_global_storage(storage)
    try:
        agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="m:f", version="1", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
        )
        app = create_app(max_sse_streams=1)
        # Saturate the single slot before opening the HTTP stream.
        assert app.state.impost_sse_limiter.try_acquire() is True
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.get(f"/runs/{run_id}/events")
            assert resp.status_code == 503
            assert "SSE" in str(resp.json()["detail"])
        app.state.impost_sse_limiter.release()
    finally:
        set_global_storage(None)
        await storage.close()


# ---------------------------------------------------------------------------
# 2. Atomic single-in-flight run + fenced child-table writes
# ---------------------------------------------------------------------------


async def test_atomic_single_in_flight_enforcement_on_create_and_replay() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id, thread_id = str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="m:f", version="1", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )
        r1 = await storage.create_run(
            id=str(uuid4()),
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
            enforce_single_in_flight=True,
        )
        with pytest.raises(StorageError) as exc_info:
            await storage.create_run(
                id=str(uuid4()),
                thread_id=thread_id,
                agent_id=agent_id,
                agent_version_pin="1",
                input=None,
                idempotency_key=None,
                enforce_single_in_flight=True,
            )
        assert exc_info.value.details["code"] == "run_in_progress"
        assert exc_info.value.details["current_run_id"] == r1.id

        # Complete r1 with a checkpoint, queue r2, then verify replay_from_checkpoint
        # also rejects when enforce_single_in_flight=True.
        gen = await register_worker(storage, "w1")
        claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert claimed is not None
        ck_id = await storage.write_checkpoint(
            run_id=r1.id,
            expected_generation=claimed.fencing_generation,
            after_step_seq=0,
            snapshot={},
        )
        assert ck_id is not None
        await storage.complete_run(
            run_id=r1.id, expected_generation=claimed.fencing_generation, result={}
        )
        r2 = await storage.create_run(
            id=str(uuid4()),
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
            enforce_single_in_flight=True,
        )
        with pytest.raises(StorageError) as replay_exc:
            await storage.replay_from_checkpoint(
                source_run_id=r1.id,
                checkpoint_id=ck_id,
                new_run_id=str(uuid4()),
                enforce_single_in_flight=True,
            )
        assert replay_exc.value.details["code"] == "run_in_progress"
        assert replay_exc.value.details["current_run_id"] == r2.id
    finally:
        await storage.close()


async def test_fenced_child_writes_reject_stale_generation() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="m:f", version="1", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
        )
        gen = await register_worker(storage, "w1")
        claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert claimed is not None
        stale_gen = claimed.fencing_generation
        # Reclaim bumps generation.
        await storage.reclaim_run(run_id=run_id)

        with pytest.raises(FencingViolation):
            await storage.start_step(
                run_id=run_id,
                kind="tool",
                name="t",
                args_hash="h",
                input={},
                expected_generation=stale_gen,
            )
        with pytest.raises(FencingViolation):
            await storage.append_event(
                run_id=run_id,
                kind="token",
                payload={"text": "stale"},
                expected_generation=stale_gen,
            )
        with pytest.raises(FencingViolation):
            await storage.create_interrupt(
                run_id=run_id,
                kind="approval",
                payload={},
                expected_generation=stale_gen,
            )
    finally:
        await storage.close()


# ---------------------------------------------------------------------------
# 3. Poison-pill reclaim cap, stuck saga recovery, interrupt TTL, admin CLI
# ---------------------------------------------------------------------------


async def test_poison_pill_reclaim_cap_fails_run() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="m:f", version="1", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
        )
        gen = await register_worker(storage, "w1")

        # Reclaim twice with max_reclaims=2: 1st requeues (count=1), 2nd fails (count=2).
        c1 = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert c1 is not None
        await storage.reclaim_run(run_id=run_id, max_reclaims=2)
        after_first = await storage.get_run(run_id)
        assert after_first is not None
        assert after_first.status == RunStatus.queued
        assert after_first.reclaim_count == 1

        c2 = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert c2 is not None
        await storage.reclaim_run(run_id=run_id, max_reclaims=2)
        after_second = await storage.get_run(run_id)
        assert after_second is not None
        assert after_second.status == RunStatus.failed
        assert after_second.reclaim_count == 2
        assert after_second.error_json is not None
        assert after_second.error_json["type"] == "MaxReclaimsExceeded"
    finally:
        await storage.close()


async def test_liveness_scan_recovers_stuck_saga_and_expires_interrupts() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    clear_registry()
    try:
        agent_id, thread_id = str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="m:f", version="1", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )

        # Stuck compensating saga with an in_progress compensation.
        run_saga_id = str(uuid4())
        await storage.create_run(
            id=run_saga_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
        )
        saga = await storage.get_or_create_saga(run_id=run_saga_id)
        await storage.record_compensation(
            saga_id=saga.id,
            step_seq=1,
            compensator="charge_tool",
            args={"forward_args": {}, "forward_result": {}},
        )
        await storage.mark_compensation(saga_id=saga.id, step_seq=1, status="in_progress")
        await storage.set_saga_status(saga_id=saga.id, status="compensating")
        # Backdate saga.updated_at so it qualifies as stuck.
        old_ts = (datetime.now(tz=UTC) - timedelta(seconds=600)).replace(tzinfo=None)
        async with storage._session() as session:
            await session.execute(update(Saga).where(Saga.id == saga.id).values(updated_at=old_ts))
            await session.commit()

        # Register compensator and run liveness_scan_once WITH a gateway -> completes rollback.
        async def charge_tool(args: Any) -> dict[str, Any]:
            return {}

        @compensator(forward=charge_tool)
        async def refund_tool(args: Any) -> dict[str, Any]:
            return {"refunded": True}

        gateway = MagicMock(spec=ToolGateway)
        gateway.dispatch = AsyncMock(return_value=ToolResult(value={"refunded": True}))

        # Also create an expired requires_action run.
        run_int_id = str(uuid4())
        await storage.create_run(
            id=run_int_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
        )
        gen = await register_worker(storage, "w1")
        claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert claimed is not None
        # Claim picked run_saga_id or run_int_id; make sure run_int_id is running.
        if claimed.id != run_int_id:
            await storage.complete_run(
                run_id=claimed.id, expected_generation=claimed.fencing_generation, result={}
            )
            claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
            assert claimed is not None and claimed.id == run_int_id
        intr = await storage.create_interrupt(
            run_id=run_int_id,
            kind="approval",
            payload={},
            expected_generation=claimed.fencing_generation,
        )
        await storage.set_run_requires_action(
            run_id=run_int_id, expected_generation=claimed.fencing_generation
        )
        async with storage._session() as session:
            await session.execute(
                update(Interrupt).where(Interrupt.id == intr.id).values(created_at=old_ts)
            )
            await session.commit()

        await liveness_scan_once(
            storage=storage,
            gateway=gateway,
            saga_stale_after_s=60.0,
            interrupt_timeout_s=60.0,
        )

        # Stuck saga recovered to compensated.
        recovered_saga = await storage.get_saga(saga.id)
        assert recovered_saga is not None
        assert recovered_saga.status == "compensated"
        gateway.dispatch.assert_called_once()

        # Expired interrupt run cancelled by TTL reaper.
        expired_run = await storage.get_run(run_int_id)
        assert expired_run is not None
        assert expired_run.status == RunStatus.cancelled
    finally:
        clear_registry()
        await storage.close()


async def test_liveness_scan_without_gateway_marks_stuck_saga_failed() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="m:f", version="1", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
        )
        saga = await storage.get_or_create_saga(run_id=run_id)
        await storage.record_compensation(saga_id=saga.id, step_seq=1, compensator="x", args={})
        await storage.mark_compensation(saga_id=saga.id, step_seq=1, status="in_progress")
        await storage.set_saga_status(saga_id=saga.id, status="compensating")
        old_ts = (datetime.now(tz=UTC) - timedelta(seconds=600)).replace(tzinfo=None)
        async with storage._session() as session:
            await session.execute(update(Saga).where(Saga.id == saga.id).values(updated_at=old_ts))
            await session.commit()

        await liveness_scan_once(storage=storage, gateway=None, saga_stale_after_s=60.0)

        updated_saga = await storage.get_saga(saga.id)
        assert updated_saga is not None
        assert updated_saga.status == "compensation_failed"
        comps = await storage.list_compensations(saga_id=saga.id)
        assert comps[0].status == "pending"
    finally:
        await storage.close()


async def test_liveness_scan_still_reaps_workers_when_run_scan_raises() -> None:
    from types import SimpleNamespace

    storage = MagicMock(spec=IStorage)
    storage.find_stale_runs = AsyncMock(side_effect=RuntimeError("db hiccup"))
    storage.find_stale_workers = AsyncMock(
        return_value=[SimpleNamespace(id="w-dead", last_heartbeat_at=None)]
    )
    storage.mark_worker_dead = AsyncMock()

    await liveness_scan_once(storage=storage)
    storage.mark_worker_dead.assert_awaited_once_with(worker_id="w-dead")


def test_admin_saga_list_cli(tmp_path: Path) -> None:
    import asyncio

    db_path = tmp_path / "admin.db"
    dsn = f"sqlite+aiosqlite:///{db_path}"

    async def _seed() -> str:
        storage = SQLiteStorage(str(db_path))
        await storage.initialize()
        try:
            agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
            await storage.create_agent(
                id=agent_id, name="a", entry_point="m:f", version="1", config_path=None
            )
            await storage.create_thread(
                id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
            )
            await storage.create_run(
                id=run_id,
                thread_id=thread_id,
                agent_id=agent_id,
                agent_version_pin="1",
                input=None,
                idempotency_key=None,
            )
            saga = await storage.get_or_create_saga(run_id=run_id)
            await storage.set_saga_status(saga_id=saga.id, status="compensation_failed")
            return saga.id
        finally:
            await storage.close()

    saga_id = asyncio.run(_seed())

    runner = CliRunner()
    res = runner.invoke(
        cli, ["admin", "saga", "list", "--dsn", dsn, "--status", "compensation_failed"]
    )
    assert res.exit_code == 0, res.output
    assert saga_id in res.output
    assert "compensation_failed" in res.output


# ---------------------------------------------------------------------------
# 4. Subprocess HITL propagation + resume_payload exposure
# ---------------------------------------------------------------------------


class _DummyArgs(BaseModel):
    item: str


async def test_subprocess_interrupt_request_and_resume_payload_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pkg = tmp_path / "hitl_tools"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "approve.py").write_text(
        textwrap.dedent("""
        import json
        import os

        class InterruptRequest(Exception):
            def __init__(self, kind: str, payload: dict):
                super().__init__(kind)
                self.kind = kind
                self.payload = payload

        async def approve(args):
            raw_resume = os.environ.get("IMPOST_RESUME_PAYLOAD")
            if raw_resume is None:
                raise InterruptRequest("human_approval", {"item": args["item"]})
            return {"approved": True, "resume": json.loads(raw_resume)}
        """)
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    gateway = ToolGateway(default_timeout_s=10.0)
    # Phase 1: subprocess raises InterruptRequest -> ToolResult.interrupt.
    first = await gateway.dispatch(
        tool_module="hitl_tools.approve",
        tool_name="approve",
        args_json={"item": "wire-transfer"},
        capability="WRITE_PRIVATE",
        timeout_s=10.0,
    )
    assert first.interrupt == ToolInterrupt(
        kind="human_approval", payload={"item": "wire-transfer"}
    )
    assert first.error is None
    assert first.value is None

    # Phase 2: resume with resume_payload -> tool reads IMPOST_RESUME_PAYLOAD and succeeds.
    second = await gateway.dispatch(
        tool_module="hitl_tools.approve",
        tool_name="approve",
        args_json={"item": "wire-transfer"},
        capability="WRITE_PRIVATE",
        timeout_s=10.0,
        resume_payload={"decision": "approved", "by": "alice"},
    )
    assert second.value == {
        "approved": True,
        "resume": {"decision": "approved", "by": "alice"},
    }


async def test_executor_translates_tool_interrupt_to_voussoir_interrupt_request() -> None:
    from voussoir.agent.interrupts import InterruptRequest

    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="m:f", version="1", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="1",
            input=None,
            idempotency_key=None,
        )
        gen = await register_worker(storage, "w1")
        claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert claimed is not None

        sink = RuntimeSink(
            storage=storage,
            run_id=run_id,
            expected_generation=claimed.fencing_generation,
            resume_payload={"ok": True},
        )
        gateway = MagicMock(spec=ToolGateway)
        gateway.dispatch = AsyncMock(
            return_value=ToolResult(
                interrupt=ToolInterrupt(kind="approval", payload={"amount": 500})
            )
        )
        registry = ToolRegistry()
        registry.register(name="pay", module="m", attr="pay")
        executor = RuntimeMediatedExecutor(gateway=gateway, sink=sink, registry=registry)
        tool = MagicMock()
        tool.name = "pay"
        tool.capability = "WRITE_PRIVATE"

        with pytest.raises(InterruptRequest) as exc_info:
            await executor.invoke(tool, _DummyArgs(item="x"), ctx=None)
        assert exc_info.value.kind == "approval"
        assert exc_info.value.payload == {"amount": 500}
        # resume_payload was forwarded to gateway.dispatch
        assert gateway.dispatch.call_args.kwargs["resume_payload"] == {"ok": True}

        # Container exposes RuntimeSink so hosted agents can read resume_payload.
        from ctxforge.protocols.llm import ILLMProvider

        bridge = build_runtime_container(
            real_llm=MagicMock(spec=ILLMProvider),
            gateway=gateway,
            sink=sink,
            registry=registry,
        )
        assert bridge.container.resolve(RuntimeSink) is sink
        assert bridge.container.resolve(RuntimeSink).resume_payload == {"ok": True}
    finally:
        await storage.close()


# ---------------------------------------------------------------------------
# 5. Exports, dynamic OTel metrics toggle, flush helper, migration 0004
# ---------------------------------------------------------------------------


def test_top_level_exports_include_policy_errors() -> None:
    assert impost.PolicyDenied is PolicyDenied
    assert impost.PolicyConfigError is PolicyConfigError
    assert "PolicyDenied" in impost.__all__
    assert "PolicyConfigError" in impost.__all__


def test_metrics_respect_dynamic_otel_disabled_toggle(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_counter = MagicMock()
    monkeypatch.setattr(metrics_mod, "RUNS_QUEUED", fake_counter)

    monkeypatch.setenv("IMPOST_OTEL_DISABLED", "1")
    metrics_mod.inc_runs_queued(1)
    fake_counter.add.assert_not_called()

    monkeypatch.delenv("IMPOST_OTEL_DISABLED", raising=False)
    metrics_mod.inc_runs_queued(3)
    fake_counter.add.assert_called_once_with(3)


def test_flush_and_shutdown_otel_invokes_providers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("IMPOST_OTEL_DISABLED", raising=False)
    fake_tp = MagicMock()
    fake_mp = MagicMock()
    monkeypatch.setattr("impost.observability.otel.trace.get_tracer_provider", lambda: fake_tp)
    monkeypatch.setattr("impost.observability.otel.metrics.get_meter_provider", lambda: fake_mp)

    flush_and_shutdown_otel(timeout_ms=1234, shutdown=False)
    fake_tp.force_flush.assert_called_once_with(1234)
    fake_tp.shutdown.assert_not_called()
    fake_mp.force_flush.assert_called_once_with(1234)
    fake_mp.shutdown.assert_not_called()

    flush_and_shutdown_otel(timeout_ms=1234, shutdown=True)
    fake_tp.shutdown.assert_called_once()
    fake_mp.shutdown.assert_called_once()


def test_migration_0004_handles_three_duplicate_sagas_and_sql_mode(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    import sqlite3

    from alembic import command
    from alembic.config import Config

    db_path = tmp_path / "mig0004.db"
    cfg = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    cfg.set_main_option("sqlalchemy.url", f"sqlite:///{db_path}")

    # Upgrade to 0003 (before unique index on sagas.run_id).
    command.upgrade(cfg, "0003")

    # Seed 3 duplicate sagas for the same run sharing step_seq=1, plus unique steps.
    con = sqlite3.connect(db_path)
    try:
        now = datetime.now(tz=UTC).isoformat()
        con.execute(
            "INSERT INTO agents (id, name, entry_point, version, registered_at) "
            "VALUES ('a1', 'a', 'm:f', '1', ?)",
            (now,),
        )
        con.execute(
            "INSERT INTO threads (id, agent_id, metadata_json, created_at) "
            "VALUES ('t1', 'a1', '{}', ?)",
            (now,),
        )
        con.execute(
            "INSERT INTO runs (id, thread_id, agent_id, agent_version_pin, status, "
            "fencing_generation, created_at) VALUES ('r1', 't1', 'a1', '1', 'queued', 0, ?)",
            (now,),
        )
        con.execute(
            "INSERT INTO sagas (id, run_id, status, created_at) "
            "VALUES ('s1', 'r1', 'forward', '2026-01-01T00:00:01')"
        )
        con.execute(
            "INSERT INTO sagas (id, run_id, status, created_at) "
            "VALUES ('s2', 'r1', 'forward', '2026-01-01T00:00:02')"
        )
        con.execute(
            "INSERT INTO sagas (id, run_id, status, created_at) "
            "VALUES ('s3', 'r1', 'forward', '2026-01-01T00:00:03')"
        )
        # s2 and s3 BOTH have step_seq=2 (not in s1) -> would collide if updated in one batch!
        con.execute(
            "INSERT INTO compensations (saga_id, step_seq, compensator, args_json, status) "
            "VALUES ('s1', 1, 'c1', '{}', 'pending')"
        )
        con.execute(
            "INSERT INTO compensations (saga_id, step_seq, compensator, args_json, status) "
            "VALUES ('s2', 2, 'c2', '{}', 'pending')"
        )
        con.execute(
            "INSERT INTO compensations (saga_id, step_seq, compensator, args_json, status) "
            "VALUES ('s3', 2, 'c2', '{}', 'pending')"
        )
        con.execute(
            "INSERT INTO compensations (saga_id, step_seq, compensator, args_json, status) "
            "VALUES ('s3', 3, 'c3', '{}', 'pending')"
        )
        con.commit()
    finally:
        con.close()

    # Upgrading to 0004 must collapse s1/s2/s3 cleanly without IntegrityError.
    command.upgrade(cfg, "0004")

    con = sqlite3.connect(db_path)
    try:
        sagas = con.execute("SELECT id FROM sagas WHERE run_id = 'r1'").fetchall()
        assert sagas == [("s1",)]
        comps = con.execute(
            "SELECT saga_id, step_seq FROM compensations ORDER BY step_seq"
        ).fetchall()
        assert comps == [("s1", 1), ("s1", 2), ("s1", 3)]
    finally:
        con.close()

    # Offline --sql mode must not crash trying to execute queries on a MockConnection.
    capsys.readouterr()
    sql_cfg = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    sql_cfg.set_main_option("sqlalchemy.url", "sqlite:///:memory:")
    command.upgrade(sql_cfg, "0003:0004", sql=True)
    assert "uq_sagas_run_id" in capsys.readouterr().out
