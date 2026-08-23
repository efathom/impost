"""execute_run — bridge between voussoir Agent and impost run lifecycle (impost C4)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest

from impost.errors import FencingViolation, WorkerShouldReleaseRun
from impost.llm.registry import LLMProviderRegistry
from impost.storage.protocol import RunRow
from impost.storage.sqlite import SQLiteStorage
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.voussoir_bridge import RuntimeBridge, RuntimeMediatedTelemetrySink
from impost.worker.execute import execute_run
from impost.worker.registry import AgentRegistry, AgentSpec
from tests._helpers import register_worker


def _make_bridge() -> RuntimeBridge:
    """Build a RuntimeBridge with all-mock members. The telemetry mock exposes
    an AsyncMock drain() so execute_run's finally-block can await it."""
    telemetry = MagicMock(spec=RuntimeMediatedTelemetrySink)
    telemetry.drain = AsyncMock(return_value=None)
    return RuntimeBridge(
        container=MagicMock(),
        middleware=MagicMock(),
        telemetry=telemetry,
    )


@pytest.fixture
async def storage_with_run() -> AsyncIterator[tuple[SQLiteStorage, RunRow]]:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id,
        name="research",
        entry_point="x:x",
        version="v1",
        config_path=None,
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v1",
        input={"input": "hi"},
        idempotency_key=None,
    )
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    try:
        yield storage, claimed
    finally:
        await storage.close()


def _make_fake_agent(
    *,
    run_result: object | None = None,
    run_exc: Exception | None = None,
) -> MagicMock:
    """Build a MagicMock that quacks like a voussoir.Agent for execute_run's purposes."""
    agent = MagicMock()
    agent.middleware = []
    if run_exc is not None:
        agent.run = AsyncMock(side_effect=run_exc)
    else:
        result = MagicMock()
        result.model_dump = MagicMock(return_value={"output": run_result})
        agent.run = AsyncMock(return_value=result)
    return agent


def _build_agent_registry(*, factory: MagicMock) -> AgentRegistry:
    """Wire a single agent into a fresh registry. `factory` is invoked as
    factory(container) and should return the fake agent."""
    registry = AgentRegistry()
    spec = AgentSpec(
        id="a1",
        name="research",
        entry_point="my_pkg:build",
        version="v1",
        llm_provider="stub",
        config_path=None,
    )
    registry.register(spec, factory)
    return registry


class _StubProvider:
    name = "stub"


def _build_llm_providers_with_one() -> LLMProviderRegistry:
    """Build an LLM provider registry with one 'stub' provider matching the
    `llm_provider="stub"` field on the registered agent."""
    registry = LLMProviderRegistry()
    registry.register(name="stub", factory=_StubProvider)
    return registry


async def test_execute_run_threads_model_and_temperature_into_container(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    """The run's persisted model/temperature are forwarded to the container
    build so the mediated LLM provider applies them as per-run overrides."""
    storage, run = storage_with_run
    run = run.model_copy(update={"model": "claude-sonnet-4", "temperature": 0.0})
    agent = _make_fake_agent(run_result="hi")
    factory = MagicMock(return_value=agent)
    registry = _build_agent_registry(factory=factory)

    bridge = _make_bridge()
    with patch("impost.worker.execute.build_runtime_container") as build_mock:
        build_mock.return_value = bridge
        await execute_run(
            run=run,
            registry=registry,
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    build_mock.assert_called_once()
    assert build_mock.call_args.kwargs["model"] == "claude-sonnet-4"
    assert build_mock.call_args.kwargs["temperature"] == 0.0


async def test_execute_run_completes_run_on_success(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    storage, run = storage_with_run
    agent = _make_fake_agent(run_result="hi")
    factory = MagicMock(return_value=agent)
    registry = _build_agent_registry(factory=factory)

    bridge = _make_bridge()
    with patch("impost.worker.execute.build_runtime_container") as build_mock:
        build_mock.return_value = bridge
        await execute_run(
            run=run,
            registry=registry,
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    # Factory was called with the container build_runtime_container returned
    factory.assert_called_once()
    container_arg = factory.call_args.args[0]
    assert container_arg is bridge.container

    # Telemetry is drained in the finally block before returning
    bridge.telemetry.drain.assert_awaited_once()

    fetched = await storage.get_run(run.id)
    assert fetched is not None
    assert fetched.status == "completed"
    assert fetched.result_json == {"output": "hi"}


async def test_execute_run_calls_fail_run_on_generic_exception(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    storage, run = storage_with_run
    agent = _make_fake_agent(run_exc=ValueError("boom"))
    registry = _build_agent_registry(factory=MagicMock(return_value=agent))

    bridge = _make_bridge()
    with patch("impost.worker.execute.build_runtime_container") as build_mock:
        build_mock.return_value = bridge
        await execute_run(
            run=run,
            registry=registry,
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    # Drain runs even on the fail_run path
    bridge.telemetry.drain.assert_awaited_once()

    fetched = await storage.get_run(run.id)
    assert fetched is not None
    assert fetched.status == "failed"
    assert fetched.error_json is not None
    assert fetched.error_json["type"] == "ValueError"
    assert fetched.error_json["message"] == "boom"


async def test_execute_run_returns_silently_on_worker_should_release_run(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    storage, run = storage_with_run
    agent = _make_fake_agent(run_exc=WorkerShouldReleaseRun("hitl pause"))
    registry = _build_agent_registry(factory=MagicMock(return_value=agent))

    bridge = _make_bridge()
    with patch("impost.worker.execute.build_runtime_container") as build_mock:
        build_mock.return_value = bridge
        await execute_run(
            run=run,
            registry=registry,
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    # Drain runs even on the release-run early-return path
    bridge.telemetry.drain.assert_awaited_once()

    fetched = await storage.get_run(run.id)
    assert fetched is not None
    assert fetched.status not in ("completed", "failed")

    # The clean release is surfaced as a worker_released event on the stream.
    events = await storage.read_events(run_id=run.id)
    released = [e for e in events if e.kind == "worker_released"]
    assert len(released) == 1
    assert released[0].payload_json["reason"] == "interrupt"


async def test_execute_run_returns_silently_on_fencing_violation(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    storage, run = storage_with_run
    agent = _make_fake_agent(run_exc=FencingViolation("reclaimed"))
    registry = _build_agent_registry(factory=MagicMock(return_value=agent))

    bridge = _make_bridge()
    with patch("impost.worker.execute.build_runtime_container") as build_mock:
        build_mock.return_value = bridge
        await execute_run(
            run=run,
            registry=registry,
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    # Drain runs even on the fencing-violation early-return path
    bridge.telemetry.drain.assert_awaited_once()

    fetched = await storage.get_run(run.id)
    assert fetched is not None
    assert fetched.status not in ("completed", "failed")

    # A fencing violation is surfaced as a worker_released event (reason=reclaimed).
    events = await storage.read_events(run_id=run.id)
    released = [e for e in events if e.kind == "worker_released"]
    assert len(released) == 1
    assert released[0].payload_json["reason"] == "reclaimed"


async def test_execute_run_raises_on_unknown_agent_id(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    storage, run = storage_with_run
    bogus_run = run.model_copy(update={"agent_id": str(uuid4())})
    registry = _build_agent_registry(factory=MagicMock())

    with pytest.raises(LookupError, match="not registered"):
        await execute_run(
            run=bogus_run,
            registry=registry,
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )


async def test_execute_run_triggers_saga_compensation_on_failure(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    """A failing agent run with recorded compensations triggers compensate_saga."""
    storage, run = storage_with_run

    # Pre-record a saga + compensation for this run
    saga = await storage.get_or_create_saga(run_id=run.id)
    await storage.record_compensation(
        saga_id=saga.id,
        step_seq=1,
        compensator="refund_card",
        args={"k": "v"},
    )

    agent = _make_fake_agent(run_exc=ValueError("boom"))
    registry = _build_agent_registry(factory=MagicMock(return_value=agent))

    compensate_calls: list[dict[str, str]] = []

    async def fake_compensate(
        *, saga_id: str, run_id: str, storage: object, gateway: object
    ) -> bool:
        compensate_calls.append({"saga_id": saga_id, "run_id": run_id})
        return True

    bridge = _make_bridge()
    with (
        patch("impost.worker.execute.build_runtime_container") as build_mock,
        patch(
            "impost.coordinator.saga_replay.compensate_saga",
            side_effect=fake_compensate,
        ),
    ):
        build_mock.return_value = bridge
        await execute_run(
            run=run,
            registry=registry,
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    # Saga compensation was invoked
    assert len(compensate_calls) == 1
    assert compensate_calls[0]["saga_id"] == saga.id
    assert compensate_calls[0]["run_id"] == run.id


# --------------------------- run input resolution ---------------------------


@pytest.mark.parametrize(
    ("input_json", "expected"),
    [
        ({"input": "Say hi."}, "Say hi."),
        ({"prompt": "Say hi."}, "Say hi."),
        (None, ""),
        ({}, ""),
        ({"input": ""}, ""),
        ({"topic": "arches"}, '{"topic": "arches"}'),
        ({"input": {"nested": 1}}, '{"nested": 1}'),
    ],
)
def test_resolve_text_input(input_json: dict[str, object] | None, expected: str) -> None:
    """Structured input must reach the agent instead of collapsing to "".

    Regression: the old projection was ``input_json.get("input")`` with no
    fallback, so the shape the README and quickstart both documented —
    ``{"input": {"prompt": "Say hi."}}`` — produced ``None`` and the agent ran
    on an empty string.
    """
    from impost.worker.execute import resolve_text_input

    assert resolve_text_input(input_json, run_id="r1") == expected


async def test_execute_run_passes_resolved_prompt_to_the_agent(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    storage, run = storage_with_run
    agent = _make_fake_agent(run_result="ok")
    factory = MagicMock(return_value=agent)

    with patch("impost.worker.execute.build_runtime_container", return_value=_make_bridge()):
        await execute_run(
            run=run,
            registry=_build_agent_registry(factory=factory),
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    # Fixture seeds input={"input": "hi"}.
    assert agent.run.await_args.args[0] == "hi"


# ------------------------------ HITL loop guard -----------------------------


async def test_execute_run_fails_a_run_that_keeps_re_interrupting(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    """A deterministic interrupt must fail the run, not loop forever.

    Without a cap the cycle is requires_action -> operator resume -> re-claim
    -> same interrupt, appending an interrupt row and a fencing bump each
    time, with the run never reaching a terminal state.
    """
    from impost.worker.execute import MAX_INTERRUPTS_PER_RUN

    storage, run = storage_with_run
    for _ in range(MAX_INTERRUPTS_PER_RUN + 1):
        await storage.create_interrupt(run_id=run.id, kind="approve", payload={})

    factory = MagicMock(return_value=_make_fake_agent(run_result="ok"))
    with patch("impost.worker.execute.build_runtime_container", return_value=_make_bridge()):
        await execute_run(
            run=run,
            registry=_build_agent_registry(factory=factory),
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    # The agent is never constructed, let alone run.
    factory.assert_not_called()
    row = await storage.get_run(run.id)
    assert row is not None
    assert row.status == "failed"
    assert row.error_json is not None
    assert row.error_json["type"] == "InterruptLimitExceeded"


async def test_execute_run_threads_the_resume_payload_into_the_sink(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    """The operator's resume payload must reach the agent's runtime container.

    Regression: ``resumed_with_json`` was written by ``prepare_resume`` and
    read by nothing, so a resumed agent had no way to observe that the
    operator had answered.
    """
    storage, run = storage_with_run
    interrupt = await storage.create_interrupt(run_id=run.id, kind="approve", payload={})
    assert await storage.set_run_requires_action(
        run_id=run.id, expected_generation=run.fencing_generation
    )
    assert await storage.resume_interrupt_and_queue(
        run_id=run.id,
        interrupt_id=interrupt.id,
        expected_generation=run.fencing_generation,
        resumed_with={"approved": True},
    )
    refreshed = await storage.get_run(run.id)
    assert refreshed is not None

    captured: dict[str, object] = {}

    def _capture(**kwargs: object) -> RuntimeBridge:
        sink = kwargs["sink"]
        captured["payload"] = sink.resume_payload  # type: ignore[union-attr]
        return _make_bridge()

    with patch("impost.worker.execute.build_runtime_container", side_effect=_capture):
        await execute_run(
            run=refreshed,
            registry=_build_agent_registry(factory=MagicMock(return_value=_make_fake_agent())),
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    assert captured["payload"] == {"approved": True}


async def test_execute_run_sees_no_resume_payload_on_a_first_claim(
    storage_with_run: tuple[SQLiteStorage, RunRow],
) -> None:
    storage, run = storage_with_run
    captured: dict[str, object] = {}

    def _capture(**kwargs: object) -> RuntimeBridge:
        captured["payload"] = kwargs["sink"].resume_payload  # type: ignore[union-attr]
        return _make_bridge()

    with patch("impost.worker.execute.build_runtime_container", side_effect=_capture):
        await execute_run(
            run=run,
            registry=_build_agent_registry(factory=MagicMock(return_value=_make_fake_agent())),
            tool_registry=ToolRegistry(),
            gateway=MagicMock(spec=ToolGateway),
            storage=storage,
            llm_providers=_build_llm_providers_with_one(),
        )

    assert captured["payload"] is None
