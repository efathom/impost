"""build_runtime_container — wires runtime-mediated Protocol impls (impost B7)."""

from __future__ import annotations

from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from ctxforge.protocols.llm import ILLMProvider
from voussoir.auth.protocol import Authorizer
from voussoir.executors import IToolExecutor
from voussoir.observability.sink import ITelemetrySink

from impost.storage.sqlite import SQLiteStorage
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.voussoir_bridge.container import build_runtime_container
from impost.voussoir_bridge.executor import RuntimeMediatedExecutor
from impost.voussoir_bridge.llm import RuntimeMediatedLLMProvider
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


def _build(sink: RuntimeSink):
    real_llm = MagicMock(spec=ILLMProvider)
    gateway = ToolGateway(default_timeout_s=10.0)
    registry = ToolRegistry()
    return build_runtime_container(
        real_llm=real_llm,
        gateway=gateway,
        sink=sink,
        registry=registry,
    )


async def test_container_binds_runtime_mediated_llm(sink: RuntimeSink) -> None:
    bridge = _build(sink)
    bound = bridge.container.resolve(ILLMProvider)
    assert isinstance(bound, RuntimeMediatedLLMProvider)


async def test_container_binds_runtime_mediated_executor(sink: RuntimeSink) -> None:
    bridge = _build(sink)
    bound = bridge.container.resolve(IToolExecutor)
    assert isinstance(bound, RuntimeMediatedExecutor)


async def test_container_binds_runtime_mediated_telemetry(sink: RuntimeSink) -> None:
    bridge = _build(sink)
    bound = bridge.container.resolve(ITelemetrySink)
    assert isinstance(bound, RuntimeMediatedTelemetrySink)


async def test_container_binds_default_authorizer(sink: RuntimeSink) -> None:
    bridge = _build(sink)
    bound = bridge.container.resolve(Authorizer)
    # AllowAllAuthorizer concrete instance — class name check avoids importing it here
    assert bound.__class__.__name__ == "AllowAllAuthorizer"


async def test_returns_checkpoint_middleware(sink: RuntimeSink) -> None:
    bridge = _build(sink)
    assert isinstance(bridge.middleware, RuntimeCheckpointMiddleware)


async def test_returns_telemetry_sink(sink: RuntimeSink) -> None:
    """RuntimeBridge.telemetry is the same instance bound into the container."""
    bridge = _build(sink)
    assert isinstance(bridge.telemetry, RuntimeMediatedTelemetrySink)
    # Bound telemetry in the container must be the same object the worker drains
    assert bridge.container.resolve(ITelemetrySink) is bridge.telemetry


async def test_extra_bindings_override_defaults(sink: RuntimeSink) -> None:
    """User-supplied extra_bindings should override impost's defaults (e.g. custom Authorizer)."""
    custom_authorizer = MagicMock(spec=Authorizer)

    real_llm = MagicMock(spec=ILLMProvider)
    gateway = ToolGateway(default_timeout_s=10.0)
    registry = ToolRegistry()
    bridge = build_runtime_container(
        real_llm=real_llm,
        gateway=gateway,
        sink=sink,
        registry=registry,
        extra_bindings={Authorizer: custom_authorizer},
    )
    bound = bridge.container.resolve(Authorizer)
    assert bound is custom_authorizer
