"""WorkerProcess scaffold (impost C2)."""

from __future__ import annotations

import asyncio
from unittest.mock import MagicMock, patch
from uuid import uuid4

from impost.errors import FencingViolation
from impost.llm.registry import LLMProviderRegistry
from impost.storage.protocol import IStorage
from impost.storage.sqlite import SQLiteStorage
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.worker.process import WorkerProcess
from impost.worker.registry import AgentRegistry


def test_worker_process_new_generates_unique_ids() -> None:
    storage = MagicMock(spec=IStorage)
    registry = AgentRegistry()
    gateway = ToolGateway(default_timeout_s=10.0)
    llm_providers = LLMProviderRegistry()
    w1 = WorkerProcess.new(
        storage=storage,
        registry=registry,
        gateway=gateway,
        llm_providers=llm_providers,
    )
    w2 = WorkerProcess.new(
        storage=storage,
        registry=registry,
        gateway=gateway,
        llm_providers=llm_providers,
    )
    assert w1.worker_id != w2.worker_id


def test_worker_process_holds_dependencies() -> None:
    storage = MagicMock(spec=IStorage)
    registry = AgentRegistry()
    gateway = ToolGateway(default_timeout_s=10.0)
    llm_providers = LLMProviderRegistry()
    w = WorkerProcess.new(
        storage=storage,
        registry=registry,
        gateway=gateway,
        llm_providers=llm_providers,
    )
    assert w.storage is storage
    assert w.registry is registry
    assert w.gateway is gateway
    assert w.llm_providers is llm_providers
    assert w.poll_interval_s == 5.0


async def test_run_forever_swallows_fencing_violation_from_heartbeat_task() -> None:
    """If the heartbeat task raises FencingViolation (coordinator reclaimed),
    run_forever must not crash — log + continue.
    """
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        # Seed: one queued run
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

        worker = WorkerProcess.new(
            storage=storage,
            registry=AgentRegistry(),
            gateway=ToolGateway(default_timeout_s=1.0),
            llm_providers=LLMProviderRegistry(),
            tool_registry=ToolRegistry(),
        )
        await worker.register()  # worker fencing (D2) requires a registered row

        async def boom_heartbeat(**kwargs: object) -> None:
            raise FencingViolation(
                "reclaimed by coordinator",
                details={"run_id": kwargs["run_id"]},
            )

        async def noop_execute(**kwargs: object) -> None:
            return None

        stop = asyncio.Event()
        original_claim = storage.claim_next_queued_run
        call_count = [0]

        async def claim_then_stop(*, worker_id: str, expected_generation: int) -> object:
            call_count[0] += 1
            result = await original_claim(
                worker_id=worker_id, expected_generation=expected_generation
            )
            if call_count[0] >= 2:
                stop.set()  # exit after second poll
            return result

        with (
            patch("impost.worker.heartbeat.heartbeat_loop", boom_heartbeat),
            patch("impost.worker.execute.execute_run", noop_execute),
            patch.object(storage, "claim_next_queued_run", side_effect=claim_then_stop),
        ):
            # Must NOT raise FencingViolation
            await asyncio.wait_for(worker.run_forever(stop), timeout=5.0)
    finally:
        await storage.close()
