"""execute_run — runs one voussoir agent against one impost run (impost C4).

Factory contract: registered agent factories receive a `Container` argument
and return an Agent built with that container. impost owns container
construction; the factory configures tools/instructions/policy.

Per-run LLM resolution: the run's `agent_version_pin` -> registered agent
spec -> `agent_spec.llm_provider` -> LLMProviderRegistry.lookup() yields the
real LLM provider for THIS run. Different agents on the same worker can
use different providers. The run's persisted `model` / `temperature` are
threaded into the runtime-mediated provider as per-run overrides (run wins
over the agent's configured defaults; see container.py / llm.py).
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import structlog

from impost.auth.protocol import ANONYMOUS_PRINCIPAL_SUB, Principal
from impost.errors import FencingViolation
from impost.llm.registry import LLMProviderRegistry
from impost.observability.metrics import (
    inc_runs_completed,
    record_run_duration_ms,
)
from impost.observability.otel import otel_span
from impost.storage.protocol import IStorage, RunRow
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.worker.registry import AgentRegistry

try:
    from impost.voussoir_bridge import (
        RELEASE_RUN_EXCEPTIONS,
        RuntimeSink,
        build_runtime_container,
    )
except ImportError:  # pragma: no cover -- optional `voussoir` extra not installed
    RELEASE_RUN_EXCEPTIONS = ()
    RuntimeSink = None  # type: ignore[assignment,misc]
    build_runtime_container = None  # type: ignore[assignment]

_LOG = structlog.get_logger(__name__)

# Maximum times one run may pause for human input before the worker fails it.
# See the loop guard in ``execute_run``.
MAX_INTERRUPTS_PER_RUN = 32

# Keys checked, in order, when projecting a run's ``input`` object onto the
# single text prompt the agent loop takes. ``input`` is the canonical key;
# ``prompt`` is accepted because it reads naturally and appeared in impost's
# own quickstart for several releases.
_TEXT_INPUT_KEYS = ("input", "prompt")


def resolve_text_input(input_json: dict[str, Any] | None, *, run_id: str) -> str:
    """Project a run's stored ``input`` object onto the agent's text prompt.

    The wire accepts ``input`` as a free-form object so callers can attach
    structured data, but ``Agent.run`` takes a single string. Resolution order:

    1. ``{"input": "..."}`` or ``{"prompt": "..."}`` — the text is used directly.
       A non-string value under either key is JSON-encoded.
    2. Any other non-empty object — JSON-encoded whole. Previously this silently
       produced an empty prompt, so the documented
       ``{"input": {"prompt": "Say hi."}}`` ran the agent on ``""``.
    3. ``None`` / ``{}`` — empty string, which is legitimate for agents driven
       entirely by their instructions.

    Never returns ``None``; callers can pass the result straight to the agent.
    """
    if not input_json:
        return ""
    if not isinstance(input_json, dict):
        return str(input_json)
    for key in _TEXT_INPUT_KEYS:
        if key in input_json:
            value = input_json[key]
            return value if isinstance(value, str) else json.dumps(value, default=str)
    # No recognised key: serialise the whole object rather than dropping it.
    _LOG.info(
        "run_input_serialized_whole",
        run_id=run_id,
        keys=sorted(input_json),
        hint="use {'input': '...'} to pass a plain text prompt",
    )
    return json.dumps(input_json, default=str)


async def execute_run(
    *,
    run: RunRow,
    registry: AgentRegistry,
    tool_registry: ToolRegistry,
    gateway: ToolGateway,
    storage: IStorage,
    llm_providers: LLMProviderRegistry,
    stop: asyncio.Event | None = None,
) -> None:
    """Run one voussoir agent against one impost run.

    Resolves the agent's declared LLM provider for THIS run, builds the
    runtime-mediated container, invokes the registered factory with that
    container, appends the checkpoint middleware, and routes the four
    outcomes to storage + log.

    ``stop`` is the worker's SIGTERM event (optional — tests omit it). It is
    threaded into the checkpoint middleware so the in-flight run writes one
    exit-time snapshot on shutdown (see middleware.py), keeping reclaim
    resumes as fresh as the SIGTERM moment.
    """
    started = time.monotonic()
    if build_runtime_container is None or RuntimeSink is None:
        raise ImportError(
            "impost.worker.execute requires the optional 'voussoir' extra "
            "(install with `pip install 'impost[voussoir]'`)"
        )

    agent_name = await _agent_name_for_run(run, storage)
    bridge: Any = None
    try:
        loaded = registry.lookup(agent_name, run.agent_version_pin)

        # HITL loop guard. An agent that raises the same InterruptRequest
        # deterministically would otherwise cycle requires_action -> operator
        # resume -> re-claim -> requires_action without bound, appending an
        # interrupt row and a fencing bump each time. Fail the run loudly instead
        # so operators see a real error rather than a run that never finishes.
        interrupt_count = await storage.count_interrupts(run_id=run.id)
        if interrupt_count > MAX_INTERRUPTS_PER_RUN:
            _LOG.error(
                "interrupt_limit_exceeded",
                run_id=run.id,
                interrupts=interrupt_count,
                limit=MAX_INTERRUPTS_PER_RUN,
            )
            failed_ok = await storage.fail_run(
                run_id=run.id,
                expected_generation=run.fencing_generation,
                error={
                    "type": "InterruptLimitExceeded",
                    "message": (
                        f"run paused for human input {interrupt_count} times "
                        f"(limit {MAX_INTERRUPTS_PER_RUN}); the agent is re-raising the same "
                        "interrupt instead of consuming the resumed payload"
                    ),
                },
            )
            inc_runs_completed(1)
            record_run_duration_ms((time.monotonic() - started) * 1000)
            if failed_ok:
                await _compensate_if_needed(run_id=run.id, storage=storage, gateway=gateway)
            return

        # Operator's resume payload, if this claim follows a HITL resume. Threaded
        # into the sink so bridge components can hand it back to the agent that
        # requested the pause.
        resumed = await storage.get_last_resumed_interrupt(run_id=run.id)

        # Resolve the owning thread's principal so tool:invoke policy checks
        # always receive an impost Principal in production (never None).
        run_principal = await _principal_for_run(run, storage)

        sink = RuntimeSink(
            storage=storage,
            run_id=run.id,
            expected_generation=run.fencing_generation,
            resume_payload=resumed.resumed_with_json if resumed is not None else None,
            principal=run_principal,
        )

        # Resolve the agent's declared LLM provider for this run.
        real_llm = llm_providers.lookup(loaded.spec.llm_provider)

        # impost's marker protocol carries only `name: str`; the bridge requires
        # the richer ctxforge.protocols.llm.ILLMProvider surface. mypy treats
        # ctxforge as Any (ignore_missing_imports), so this passes without a
        # cast — the boundary is enforced at runtime by the bridge.
        bridge = build_runtime_container(
            real_llm=real_llm,
            gateway=gateway,
            sink=sink,
            registry=tool_registry,
            model=run.model,
            temperature=run.temperature,
            stop=stop,
        )

        # Factory contract: receives the runtime-mediated container, returns a
        # fresh Agent built with it. impost never touches agent.container after.
        agent = loaded.factory(bridge.container)
        agent.middleware.append(bridge.middleware)

        text_input = resolve_text_input(run.input_json, run_id=run.id)
    except Exception as setup_exc:  # noqa: BLE001
        _LOG.error(
            "run_setup_failed",
            run_id=run.id,
            error_type=type(setup_exc).__name__,
            error=str(setup_exc),
        )
        failed_ok = await storage.fail_run(
            run_id=run.id,
            expected_generation=run.fencing_generation,
            error={"type": type(setup_exc).__name__, "message": str(setup_exc)},
        )
        inc_runs_completed(1)
        record_run_duration_ms((time.monotonic() - started) * 1000)
        if failed_ok:
            await _compensate_if_needed(run_id=run.id, storage=storage, gateway=gateway)
        return

    with otel_span("impost.run.execute", run_id=run.id, agent=agent_name):
        try:
            try:
                result = await agent.run(
                    text_input,
                    session_id=run.thread_id,
                    user_id="impost-runtime",
                )
            except RELEASE_RUN_EXCEPTIONS:
                # WorkerShouldReleaseRun: explicit signal from the bridge's
                # middleware (saga handoff, graceful shutdown, etc.).
                # InterruptRequest: voussoir's ``_safe_hook_fanout`` swallows
                # ``Exception`` raised by middleware ``on_error`` hooks, then
                # re-raises the original loop exception. So when
                # ``RuntimeCheckpointMiddleware.on_error`` converts
                # InterruptRequest -> WorkerShouldReleaseRun, the conversion
                # is dropped by fanout and the InterruptRequest re-raises
                # here. Treat both as the same release signal -- the
                # middleware has already persisted the durable Interrupt row
                # + transitioned the run to ``requires_action``, so failing
                # the run now would clobber that state.
                _LOG.info("run_paused_for_action", run_id=run.id)
                try:
                    await sink.append_event(kind="worker_released", payload={"reason": "interrupt"})
                except Exception as evt_exc:  # noqa: BLE001
                    _LOG.warning("worker_released_event_failed", run_id=run.id, error=str(evt_exc))
                return
            except FencingViolation:
                _LOG.warning("fencing_violation", run_id=run.id)
                try:
                    await sink.append_event(
                        kind="worker_released",
                        payload={"reason": "reclaimed"},
                        fenced=False,
                    )
                except Exception as evt_exc:  # noqa: BLE001
                    _LOG.warning("worker_released_event_failed", run_id=run.id, error=str(evt_exc))
                return
            except Exception as exc:
                failed_ok = await storage.fail_run(
                    run_id=run.id,
                    expected_generation=run.fencing_generation,
                    error={"type": type(exc).__name__, "message": str(exc)},
                )
                if not failed_ok:
                    # Stale worker lost fencing (run was reclaimed, cancelled, or
                    # already finished) — MUST NOT run saga compensation against a
                    # live or completed run!
                    _LOG.warning("fail_run_rejected_by_fencing", run_id=run.id)
                    return
                inc_runs_completed(1)
                record_run_duration_ms((time.monotonic() - started) * 1000)
                await _compensate_if_needed(run_id=run.id, storage=storage, gateway=gateway)
                return

            # AgentResult carries a ``taint: set[Trust]`` field; the default
            # ``model_dump()`` leaves Python sets as-is, which SQLAlchemy's JSON
            # column serializer rejects. ``mode="json"`` forces sets to lists
            # and coerces other non-JSON-native types (datetimes, enums) to
            # their JSON-compatible repr.
            result_payload = (
                result.model_dump(mode="json")
                if hasattr(result, "model_dump")
                else {"output": str(result)}
            )
            ok = await storage.complete_run(
                run_id=run.id,
                expected_generation=run.fencing_generation,
                result=result_payload,
            )
            if not ok:
                _LOG.warning("complete_run_rejected_by_fencing", run_id=run.id)
            inc_runs_completed(1)
            record_run_duration_ms((time.monotonic() - started) * 1000)
        finally:
            # Drain telemetry before returning; otherwise pending fire-and-forget
            # appends get cancelled when the next run claims storage or pool
            # shutdown closes the engine. Bridge owns the sink, so this stays
            # decoupled from voussoir types in this module.
            if bridge is not None:
                await bridge.telemetry.drain()


async def _compensate_if_needed(*, run_id: str, storage: IStorage, gateway: ToolGateway) -> None:
    """Trigger reverse-order saga compensation only if a saga with pending rows exists."""
    try:
        from impost.coordinator.saga_replay import compensate_saga

        if hasattr(storage, "get_saga_for_run"):
            saga = await storage.get_saga_for_run(run_id=run_id)
            if saga is None:
                return
        else:
            saga = await storage.get_or_create_saga(run_id=run_id)
        pending = await storage.list_pending_compensations(saga_id=saga.id)
        if pending:
            await compensate_saga(
                saga_id=saga.id,
                run_id=run_id,
                storage=storage,
                gateway=gateway,
            )
    except Exception as saga_exc:  # noqa: BLE001
        _LOG.error(
            "saga_compensation_setup_failed",
            run_id=run_id,
            error=str(saga_exc),
        )


async def _principal_for_run(run: RunRow, storage: IStorage) -> Principal:
    """Reconstruct the impost Principal from the run's owning thread."""
    thread = await storage.get_thread(run.thread_id)
    raw = thread.principal_json if thread is not None else None
    if isinstance(raw, dict) and isinstance(raw.get("sub"), str) and raw["sub"]:
        raw_claims = raw.get("claims")
        claims: dict[str, Any] = dict(raw_claims) if isinstance(raw_claims, dict) else {}
        iss = raw.get("iss") if isinstance(raw.get("iss"), str) else None
        raw_aud = raw.get("aud")
        aud: str | list[str] | None = (
            raw_aud
            if isinstance(raw_aud, str)
            or (isinstance(raw_aud, list) and all(isinstance(x, str) for x in raw_aud))
            else None
        )
        return Principal(sub=raw["sub"], iss=iss, aud=aud, claims=claims)
    return Principal(sub=ANONYMOUS_PRINCIPAL_SUB)


async def _agent_name_for_run(run: RunRow, storage: IStorage) -> str:
    agent = await storage.get_agent(run.agent_id)
    if agent is None:
        raise LookupError(f"agent {run.agent_id} not registered")
    return agent.name
