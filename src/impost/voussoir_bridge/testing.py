"""make_impost_container — runtime-mediated voussoir Container for tests (impost F2).

A drop-in replacement for ``voussoir.testing.make_container`` that wraps the
caller-supplied stub LLM with impost's ``RuntimeMediatedLLMProvider`` and
binds impost's ``RuntimeMediatedTelemetrySink``, while leaving tool dispatch
on voussoir's in-process ``StandardExecutor`` (no executor override).

This is the seam used by the F2 e2e wrap (success criterion #1): we prove
that the runtime-mediated container can host voussoir's existing test suite
without altering tool-dispatch semantics or requiring an impost ToolRegistry
registration per voussoir tool.

Mediating LLM + telemetry through a no-op ``RuntimeSink`` is intentional:
voussoir tests don't need persistence, but the bridge components must still
be exercised (they wrap every LLM call + telemetry record). The no-op sink
satisfies the ``RuntimeSink`` shape without hitting a real ``IStorage``, so
the suite stays in-process and per-test-fast.

This module also hosts F3 (crash + resume e2e) fixtures: ``make_stub_token_llm``,
``make_crash_resume_agent``, and ``signal_and_block_dispatch``. They live here
(inside ``voussoir_bridge/``) to keep voussoir / ctxforge imports inside the
bridge boundary; the e2e test itself imports nothing from voussoir or ctxforge.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ctxforge.protocols.llm import ChatMessage, LLMResponse
from voussoir.agent.agent import Agent
from voussoir.agent.interrupts import InterruptRequest
from voussoir.testing import make_runtime_container
from voussoir.tools.decorator import tool
from voussoir.tools.protocol import Capability

from impost.sagas import compensator
from impost.storage.protocol import EventRow, InterruptRow, SagaRow, StepRow
from impost.tools.registry import ToolRegistry
from impost.voussoir_bridge.llm import RuntimeMediatedLLMProvider
from impost.voussoir_bridge.sink import RuntimeSink
from impost.voussoir_bridge.telemetry import RuntimeMediatedTelemetrySink

if TYPE_CHECKING:
    from ctxforge.protocols.llm import ILLMProvider
    from voussoir.container import Container

NOOP_RUN_ID = "impost-testing-noop"
NOOP_GENERATION = 0

# F3 fixtures — deterministic token + tool-call counts. Used by the crash+resume
# e2e to assert token-cost parity between baseline and resumed runs.
# Any nonzero values — F3 asserts parity, not magnitude.
STUB_INPUT_TOKENS = 42
STUB_OUTPUT_TOKENS = 23
STUB_TOOL_CALL_ID = "stub-tool-call-1"
STUB_TOOL_NAME = "signal_and_block_tool"
F3_SIGNAL_ENV = "IMPOST_F3_SIGNAL_PATH"
F3_RELEASE_ENV = "IMPOST_F3_RELEASE_PATH"
F3_POLL_INTERVAL_S = 0.1
F3_TOOL_TIMEOUT_S = 60.0

# F4 fixtures — saga compensation e2e. The forward (``charge_card_tool``)
# touches a "charged" file and returns; the stub LLM then RAISES on its
# next chat() turn so the run hits ``fail_run`` + the saga coordinator's
# replay path. The compensator (``refund_card_dispatch``) increments a
# counter file so the test can assert exactly-once invocation.
#
# An earlier draft used a second "boom" tool to fail the run, but
# voussoir's dispatch.py catches plain Exceptions from executor.invoke and
# surfaces them to the LLM as ``TOOL_ERROR: ...`` strings (only
# PolicyViolationError + CancelledError escape the catch). Raising from
# the LLM's chat() — which the agent loop re-raises through its BaseException
# guard — is the simplest way to fail the run from operator-controlled stub
# code without coupling F4 to voussoir-internal exception types.
F4_CHARGED_ENV = "IMPOST_F4_CHARGED_PATH"
F4_REFUND_COUNT_ENV = "IMPOST_F4_REFUND_COUNT_PATH"
F4_CHARGE_TOOL_NAME = "charge_card_tool"
F4_CHARGE_TOOL_CALL_ID = "stub-f4-charge-call"
F4_FAILURE_MESSAGE = "deliberate F4 failure (LLM turn 2) — see test_saga.py contract"
F4_STUB_INPUT_TOKENS = 11
F4_STUB_OUTPUT_TOKENS = 7

# F6 fixtures — HITL roundtrip e2e (success criterion #5). The stub LLM
# raises ``InterruptRequest`` from ``chat()`` on its first call, which
# propagates through voussoir's agent loop into impost's middleware
# ``on_error`` hook — the same path a real ``ctx.interrupt(...)`` call
# inside a tool would take. The middleware persists a durable interrupt
# row, transitions the run to ``requires_action``, and raises
# ``WorkerShouldReleaseRun`` so the worker releases the run cleanly.
#
# Why not call ``ctx.interrupt(...)`` from a tool subprocess: impost's
# tool dispatch path (``RuntimeMediatedExecutor`` -> subprocess RPC) does
# NOT propagate the per-invocation ``ToolContext`` across the process
# boundary, so the subprocess-side tool callable cannot reach
# ``ctx.interrupt``. Raising from the LLM exercises the same
# middleware-driven interrupt machinery without coupling F6 to a future
# subprocess-side interrupt protocol.
#
# Resume detection uses a filesystem marker (``F6_APPROVED_ENV``). The
# test creates the empty marker file at setup, polls until the run hits
# ``requires_action``, writes ``"approved"`` to the marker, and then
# POSTs ``submit_tool_output``. When the worker re-claims the run, the
# stub LLM's second invocation sees the marker contents and returns an
# ``end_turn`` response so the agent completes.
F6_APPROVED_ENV = "IMPOST_F6_APPROVED_PATH"
F6_APPROVED_MARKER = "approved"
F6_INTERRUPT_KIND = "approval_required"
F6_INTERRUPT_PAYLOAD_ITEM = "high-cost-purchase"
F6_STUB_INPUT_TOKENS = 9
F6_STUB_OUTPUT_TOKENS = 5


class NoopRuntimeSink(RuntimeSink):
    """RuntimeSink that satisfies the surface without touching storage.

    Used by ``make_impost_container`` so the runtime-mediated LLM + telemetry
    wrappers can be exercised under voussoir's test suite without spinning up
    a real ``IStorage`` per test. Every method either returns a stub row, a
    cache-miss sentinel, or completes without side effects.

    NOT a production type — tests only. ``run_id`` is the hard-coded
    ``NOOP_RUN_ID`` so the telemetry sink's failure-log path still has a value
    to surface.
    """

    def __init__(self) -> None:
        # Deliberately do NOT call super().__init__: that would require a
        # real IStorage. Set the underscored attrs by hand so the parent's
        # ``run_id`` property still works. If a future change adds new
        # private attrs to RuntimeSink.__init__, mirror them here.
        self._storage = None  # type: ignore[assignment]  # noop sink — no real storage
        self._run_id = NOOP_RUN_ID
        self._gen = NOOP_GENERATION
        self._resume_payload: dict[str, Any] | None = None
        self._principal = None
        self._session_calls = 0
        self._initial_completed_steps: int | None = None

    async def find_recorded_step(self, *, kind: str, args_hash: str) -> StepRow | None:
        return None

    async def start_step(
        self,
        *,
        kind: str,
        name: str,
        args_hash: str | None,
        input: dict[str, Any] | None,
    ) -> StepRow:
        return StepRow(
            id="noop-step",
            run_id=self._run_id,
            seq=0,
            kind=kind,
            name=name,
            args_hash=args_hash,
            input_json=input,
            output_json=None,
            error_json=None,
            status="running",
            started_at=datetime.now(UTC),
            finished_at=None,
        )

    async def complete_step(self, *, step_id: str, output: dict[str, Any]) -> None:
        return

    async def fail_step(self, *, step_id: str, error: dict[str, Any]) -> None:
        return

    async def find_completed_step(self, *, kind: str, args_hash: str) -> StepRow | None:
        # Always cache-miss so tests don't accidentally replay each other.
        return None

    async def append_event(
        self, *, kind: str, payload: dict[str, Any], fenced: bool = True
    ) -> EventRow:
        return EventRow(
            id="noop-event",
            run_id=self._run_id,
            seq=0,
            kind=kind,
            payload_json=payload,
            created_at=datetime.now(UTC),
        )

    async def get_cached_tool_invocation(
        self, *, idempotency_key: str, args_hash: str, cacheable: bool = True
    ) -> dict[str, Any] | None:
        return None

    async def record_tool_invocation(
        self,
        *,
        idempotency_key: str,
        step_seq: int,
        tool_name: str,
        args_hash: str,
        result: dict[str, Any],
    ) -> None:
        return

    async def count_steps_so_far(self) -> int:
        return 0

    async def heartbeat(self) -> None:
        return

    async def get_or_create_saga(self) -> SagaRow:
        return SagaRow(
            id="noop-saga",
            run_id=self._run_id,
            status="forward",
            created_at=datetime.now(UTC),
        )

    async def record_compensation(
        self,
        *,
        saga_id: str,
        step_seq: int,
        compensator: str,
        args: dict[str, Any],
    ) -> None:
        return

    async def create_interrupt(self, *, kind: str, payload: dict[str, Any]) -> InterruptRow:
        return InterruptRow(
            id="noop-interrupt",
            run_id=self._run_id,
            kind=kind,
            payload_json=payload,
            created_at=datetime.now(UTC),
            resumed_at=None,
            resumed_with_json=None,
        )

    async def set_run_requires_action(self) -> bool:
        return True

    async def snapshot(self, *, after_step_seq: int, context_subset: dict[str, Any]) -> str | None:
        return None


def make_impost_container(llm: ILLMProvider | None = None) -> Container:
    """Drop-in shim for ``voussoir.testing.make_container`` (impost F2).

    Returns a runtime-mediated voussoir Container suitable for hosting
    voussoir's test suite. Wraps the caller-supplied LLM with
    ``RuntimeMediatedLLMProvider`` and binds ``RuntimeMediatedTelemetrySink``;
    tool dispatch falls through to voussoir's ``StandardExecutor`` (no
    executor override) so existing in-process tools work unchanged.

    A no-op ``RuntimeSink`` backs both wrappers so tests need no real
    ``IStorage`` setup. Cache-lookup paths always miss; step + event writes
    are no-ops.
    """
    sink = NoopRuntimeSink()
    mediated_llm = RuntimeMediatedLLMProvider(delegate=llm, sink=sink) if llm is not None else None
    telemetry = RuntimeMediatedTelemetrySink(sink=sink)
    return make_runtime_container(llm=mediated_llm, telemetry_sink=telemetry)


def install_pytest_shim() -> None:
    """Patch voussoir.testing.make_container -> make_impost_container.

    Used by the F2 pytest plugin to swap the helper at plugin-configure
    time so voussoir's test fixtures land on impost's runtime-mediated
    container. Lives inside voussoir_bridge so no caller needs to
    import voussoir directly.
    """
    import voussoir.testing
    import voussoir.testing.containers

    voussoir.testing.make_container = make_impost_container
    voussoir.testing.containers.make_container = make_impost_container


__all__ = [
    "NoopRuntimeSink",
    "charge_card_dispatch",
    "install_pytest_shim",
    "make_crash_resume_agent",
    "make_hitl_agent",
    "make_impost_container",
    "make_saga_agent",
    "make_stub_hitl_llm",
    "make_stub_saga_llm",
    "make_stub_token_llm",
    "refund_card_dispatch",
    "signal_and_block_dispatch",
]


# ---------------------------------------------------------------------------
# F3 — crash + resume fixtures
# ---------------------------------------------------------------------------


class _StubTokenLLM:
    """Deterministic ILLMProvider for the F3 crash + resume e2e.

    Behaviour:
      * First chat() turn (no prior tool result in messages) → returns a
        tool_use response invoking ``signal_and_block_tool`` with ``arg="kick"``.
      * Subsequent turn (tool_result observed in messages) → returns an
        end_turn response with content="done".

    Token counts on each LLMResponse are fixed (``STUB_INPUT_TOKENS`` /
    ``STUB_OUTPUT_TOKENS``) so baseline and resumed runs accumulate identical
    totals when the same number of chat() calls fire end-to-end. Replay
    short-circuits the first turn on resume — its cached LLMResponse carries
    those same token counts, so the agent's running totals match the baseline.

    ``name = "anthropic"`` so voussoir's ``adapter_for(llm)`` picks
    ``AnthropicToolCalls``; the stub's tool-call shape matches that adapter's
    ``extract_tool_calls`` contract (``raw_response["tool_calls"]``).

    No call counter is kept — turn selection is driven entirely off the
    ``messages`` argument so replay (which skips the first turn) and baseline
    (which runs every turn) produce the same per-turn output. A counter would
    diverge: in the resumed run, the first stub call is actually the second
    logical turn (LLM1 came from cache).
    """

    # voussoir.adapter_for(llm) routes by name; using a real provider id is the cheapest seam
    name = "anthropic"
    default_model = "stub"

    async def chat(
        self,
        messages: list[ChatMessage],
        *,
        model: str | None = None,
        temperature: float | None = None,
        functions: list[dict[str, Any]] | None = None,
        **kwargs: Any,
    ) -> LLMResponse:
        del model, temperature, functions, kwargs
        # If any tool result has already landed in the message history, the
        # tool ran — emit the final end_turn response. Otherwise emit the
        # tool_use turn that drives the run into the tool.
        has_tool_result = any(m.role == "function" for m in messages)
        if has_tool_result:
            return LLMResponse(
                content="done",
                model="stub",
                input_tokens=STUB_INPUT_TOKENS,
                output_tokens=STUB_OUTPUT_TOKENS,
                finish_reason="end_turn",
                raw_response={},
            )
        return LLMResponse(
            content="",
            model="stub",
            input_tokens=STUB_INPUT_TOKENS,
            output_tokens=STUB_OUTPUT_TOKENS,
            finish_reason="tool_use",
            raw_response={
                "tool_calls": [
                    {
                        "id": STUB_TOOL_CALL_ID,
                        "name": STUB_TOOL_NAME,
                        "arguments": {"arg": "kick"},
                    }
                ]
            },
        )

    async def stream(
        self,
        messages: list[ChatMessage],
        *,
        model: str | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[str]:
        del messages, model, kwargs
        # Not used by F3 (Agent.run path), but voussoir's adapter occasionally
        # touches stream — yield the end_turn content once to keep the
        # Protocol surface complete.
        yield "done"

    def count_tokens(self, text: str, model: str | None = None) -> int:
        del model
        return len(text)


def make_stub_token_llm() -> _StubTokenLLM:
    """Factory registered in impost.yaml as the F3 e2e's LLM provider.

    Returns a fresh ``_StubTokenLLM`` per call (one per worker run). The stub
    is stateless w.r.t. call count — turn selection is driven by the messages
    argument — so a resumed run's first stub invocation (which is actually
    the second logical turn, since LLM1 was replayed from cache) behaves
    correctly without coordinating state across worker processes.
    """
    return _StubTokenLLM()


@tool(capability=Capability.READ_PUBLIC)
async def signal_and_block_tool(arg: str) -> str:
    """Schema-only — dispatched via impost subprocess; see signal_and_block_dispatch.

    voussoir-side Tool entry: invoked via ``Agent.tools``. The voussoir Tool
    is constructed for schema/validation only; the actual dispatch path goes
    through impost's subprocess gateway via ``signal_and_block_dispatch``
    below (which is what ``ToolRegistry.register(..., attr=...)`` points at).

    Raising loudly here prevents a future accidental in-process call from
    silently blocking on the release file. Only the bare dispatch is
    exercised in F3 — the @tool body exists so the Tool object has a valid
    input_schema for voussoir's args validation in dispatch.py.
    """
    del arg
    raise NotImplementedError(
        "signal_and_block_tool dispatched via impost subprocess RPC; "
        "in-process invocation is not supported in F3."
    )


async def signal_and_block_dispatch(args: dict[str, Any]) -> dict[str, Any]:
    """Subprocess-side entry point — what ``impost.tools.subprocess_main`` imports.

    The first invocation touches the signal file (``IMPOST_F3_SIGNAL_PATH``)
    so the test process can observe that the tool has started, then blocks
    polling for the release file (``IMPOST_F3_RELEASE_PATH``). When release
    appears, returns ``{"value": "released"}``.

    On a worker crash: the dead worker's orphaned subprocess continues to
    block here until the test process touches the release file (cleanup),
    at which point it returns and exits — but the orphan's stdout pipe is
    already broken so its result is discarded harmlessly.

    Uses ``await asyncio.sleep`` rather than ``time.sleep`` so this coroutine
    is well-behaved in any async context that might multiplex other tasks —
    today's subprocess host runs only this coroutine, but the async sleep
    keeps it safe for future callers.
    """
    del args
    signal_path = os.environ.get(F3_SIGNAL_ENV)
    release_path = os.environ.get(F3_RELEASE_ENV)
    if signal_path is None or release_path is None:
        raise RuntimeError(
            f"F3 tool missing env vars: {F3_SIGNAL_ENV}={signal_path!r} "
            f"{F3_RELEASE_ENV}={release_path!r}"
        )
    signal = Path(signal_path)
    release = Path(release_path)
    # Wrap blocking filesystem ops in to_thread so this coroutine plays nicely
    # in any host event loop. Today the subprocess runner runs only this
    # coroutine, but the to_thread wrapping keeps it safe for future callers.
    await asyncio.to_thread(signal.parent.mkdir, parents=True, exist_ok=True)
    await asyncio.to_thread(signal.touch)
    deadline = time.monotonic() + F3_TOOL_TIMEOUT_S
    while not await asyncio.to_thread(release.exists):
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"F3 tool timed out after {F3_TOOL_TIMEOUT_S}s waiting on {release_path}"
            )
        await asyncio.sleep(F3_POLL_INTERVAL_S)
    return {"value": "released"}


def make_crash_resume_agent(container: Container) -> Agent:
    """Factory registered in impost.yaml as the F3 e2e's agent.

    Constructs a voussoir Agent with one tool (``signal_and_block_tool``)
    bound to the supplied runtime-mediated Container. The function ALSO
    registers the tool's impost dispatch path on the container's
    ``ToolRegistry`` (bound by the bridge in ``build_runtime_container``),
    so the worker's ``RuntimeMediatedExecutor`` can resolve
    ``tool.name`` -> ``(module, attr)`` for subprocess dispatch.

    Tool registration is idempotent per ToolRegistry instance — re-running
    the factory on the same Container (e.g. multiple runs on one worker)
    is safe.
    """
    tool_registry = container.resolve(ToolRegistry)
    tool_registry.register(
        name=STUB_TOOL_NAME,
        module="impost.voussoir_bridge.testing",
        attr="signal_and_block_dispatch",
    )
    return Agent(
        name="crash-resume",
        instructions="F3 crash + resume test agent. Call the tool once, then stop.",
        tools=[signal_and_block_tool],
        container=container,
    )


# ---------------------------------------------------------------------------
# F4 — saga compensation fixtures
# ---------------------------------------------------------------------------


@tool(capability=Capability.WRITE_PRIVATE, name=F4_CHARGE_TOOL_NAME)
async def charge_card_tool(amount: int) -> dict[str, Any]:
    """Schema-only — dispatched via impost subprocess; see charge_card_dispatch.

    The voussoir Tool is constructed for schema/validation only; the actual
    dispatch goes through impost's subprocess gateway via
    ``charge_card_dispatch`` (registered on ``ToolRegistry`` in
    ``make_saga_agent``). Raising here prevents accidental in-process calls
    from silently bypassing the subprocess + saga-recording path.
    """
    del amount
    raise NotImplementedError(
        "charge_card_tool dispatched via impost subprocess RPC; "
        "in-process invocation is not supported in F4."
    )


async def charge_card_dispatch(args: dict[str, Any]) -> dict[str, Any]:
    """Subprocess-side entry point for the forward ``charge_card_tool``.

    Touches the "charged" file (so the test can observe the forward fired)
    and returns a fake receipt. Has a registered compensator
    (``refund_card_dispatch``) — the impost executor records a pending
    compensation row when this tool succeeds.
    """
    charged_path = os.environ.get(F4_CHARGED_ENV)
    if charged_path is None:
        raise RuntimeError(f"F4 charge_card missing env var: {F4_CHARGED_ENV}")
    charged = Path(charged_path)
    await asyncio.to_thread(charged.parent.mkdir, parents=True, exist_ok=True)
    await asyncio.to_thread(charged.touch)
    return {"receipt": "fake-receipt", "amount": args.get("amount", 0)}


@compensator(forward=charge_card_tool)
async def refund_card_dispatch(args: dict[str, Any]) -> dict[str, Any]:
    """Compensator for ``charge_card_tool``. Increments the refund-count file.

    The ``@compensator(forward=charge_card_tool)`` decoration registers this
    function in the process-global saga registry at module import time. The
    worker subprocess imports this module (the agent factory lives here), so
    every worker sees the same binding without explicit registration.

    Increments a counter file at ``F4_REFUND_COUNT_ENV`` so the test can
    assert exactly-once invocation. Read-modify-write is safe here — only
    one compensator dispatch fires per saga and the file lives in a
    test-owned tmp_path.

    ``args`` carries the executor's compensation payload
    (``{"forward_result": ..., "forward_args": ...}`` — see
    ``RuntimeMediatedExecutor`` D2 path); F4 ignores the content and just
    counts invocations.
    """
    del args
    count_path = os.environ.get(F4_REFUND_COUNT_ENV)
    if count_path is None:
        raise RuntimeError(f"F4 refund_card missing env var: {F4_REFUND_COUNT_ENV}")
    counter = Path(count_path)
    await asyncio.to_thread(counter.parent.mkdir, parents=True, exist_ok=True)
    current_text = await asyncio.to_thread(_read_text_or_zero, counter)
    next_value = int(current_text) + 1
    await asyncio.to_thread(counter.write_text, str(next_value))
    return {"refunded": True, "count": next_value}


def _read_text_or_zero(path: Path) -> str:
    """Return ``path``'s text content, or ``'0'`` if missing.

    Used by ``refund_card_dispatch`` so the first compensator invocation
    starts the counter at 1 (0 baseline + 1).
    """
    try:
        return path.read_text() or "0"
    except FileNotFoundError:
        return "0"


class _StubSagaLLM:
    """Deterministic ILLMProvider for the F4 saga compensation e2e.

    Drives a two-turn agent loop:
      * Turn 1 (no tool results in messages) → emit ``tool_use`` for
        ``charge_card_tool(amount=100)``. The executor records a pending
        compensation row keyed on ``charge_card_tool``'s name.
      * Turn 2 (tool result observed) → RAISE ``RuntimeError``. voussoir's
        Agent loop re-raises BaseExceptions (only ``CancelledError`` and
        ``PolicyViolationError`` get special handling), so this propagates
        out of ``agent.run`` and lands in ``execute_run``'s generic
        Exception branch — which calls ``fail_run`` then ``compensate_saga``.

    Failing from the LLM (rather than from a second "boom" tool) sidesteps
    voussoir's dispatch.py ``TOOL_ERROR`` swallow on tool exceptions. The
    invariant under test ("forward tool ran → run failed → compensator
    dispatched once") is unchanged.

    State is derived from the messages argument (count of role='function'
    entries) — same approach as ``_StubTokenLLM`` — so replay paths that
    skip turns produce consistent outputs.

    ``name = "anthropic"`` so voussoir's ``adapter_for(llm)`` picks
    ``AnthropicToolCalls``; the stub's tool-call shape matches that
    adapter's ``extract_tool_calls`` contract.
    """

    name = "anthropic"
    default_model = "stub-saga"

    async def chat(
        self,
        messages: list[ChatMessage],
        *,
        model: str | None = None,
        temperature: float | None = None,
        functions: list[dict[str, Any]] | None = None,
        **kwargs: Any,
    ) -> LLMResponse:
        del model, temperature, functions, kwargs
        if not any(m.role == "function" for m in messages):
            return LLMResponse(
                content="",
                model="stub-saga",
                input_tokens=F4_STUB_INPUT_TOKENS,
                output_tokens=F4_STUB_OUTPUT_TOKENS,
                finish_reason="tool_use",
                raw_response={
                    "tool_calls": [
                        {
                            "id": F4_CHARGE_TOOL_CALL_ID,
                            "name": F4_CHARGE_TOOL_NAME,
                            "arguments": {"amount": 100},
                        }
                    ]
                },
            )
        # Turn 2+ — charge has succeeded; force the run to fail so the
        # saga coordinator picks up the pending compensation row.
        raise RuntimeError(F4_FAILURE_MESSAGE)

    async def stream(
        self,
        messages: list[ChatMessage],
        *,
        model: str | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[str]:
        del messages, model, kwargs
        # Not used by F4 (Agent.run path), but the Protocol surface requires it.
        yield "saga"

    def count_tokens(self, text: str, model: str | None = None) -> int:
        del model
        return len(text)


def make_stub_saga_llm() -> _StubSagaLLM:
    """Factory registered in impost.yaml as the F4 e2e's LLM provider.

    Returns a fresh ``_StubSagaLLM`` per call. Stateless w.r.t. call count —
    turn selection is driven entirely by the messages argument.
    """
    return _StubSagaLLM()


def make_saga_agent(container: Container) -> Agent:
    """Factory registered in impost.yaml as the F4 e2e's agent.

    Constructs a voussoir Agent with one tool (``charge_card_tool``) bound
    to the supplied runtime-mediated Container. Also registers the tool's
    impost dispatch path on the container's ``ToolRegistry`` so the worker's
    ``RuntimeMediatedExecutor`` can resolve ``tool.name`` -> ``(module, attr)``
    for subprocess dispatch.

    The compensator (``refund_card_dispatch``) does NOT need ToolRegistry
    registration — the saga coordinator dispatches it directly via the
    gateway from its module + attr (read off
    ``CompensatorBinding.compensator.__module__`` + ``.__name__``). Just
    importing this module is enough to register the binding (via the
    ``@compensator`` decorator at import time).

    Tool registration is idempotent per ToolRegistry instance.
    """
    tool_registry = container.resolve(ToolRegistry)
    tool_registry.register(
        name=F4_CHARGE_TOOL_NAME,
        module="impost.voussoir_bridge.testing",
        attr="charge_card_dispatch",
    )
    return Agent(
        name="saga",
        instructions="F4 saga compensation test agent. Call charge_card_tool once.",
        tools=[charge_card_tool],
        container=container,
    )


# ---------------------------------------------------------------------------
# F6 — HITL roundtrip fixtures
# ---------------------------------------------------------------------------


class _StubHITLLLM:
    """Deterministic ILLMProvider for the F6 HITL roundtrip e2e.

    Behaviour:
      * First chat() turn (approval marker file empty / absent) → RAISE
        ``InterruptRequest(kind=F6_INTERRUPT_KIND, payload=...)``. This
        propagates through voussoir's agent loop into the impost
        middleware's ``on_error`` hook, which persists an Interrupt row,
        transitions the run to ``requires_action``, and raises
        ``WorkerShouldReleaseRun`` so the worker releases the run.
      * Second chat() turn (after operator approval — marker file
        contains ``F6_APPROVED_MARKER``) → return an ``end_turn``
        response with content="approved".

    State is derived entirely from the marker file's contents (the test
    writes ``F6_APPROVED_MARKER`` after observing the
    ``requires_action`` status and BEFORE calling
    ``POST /runs/{id}/submit_tool_output``). The stub itself is
    stateless across calls so replay paths produce consistent outputs.

    Why raise InterruptRequest from chat() rather than from a
    subprocess-dispatched tool: impost's tool subprocess gateway does
    not propagate ``ToolContext`` across the process boundary, so a
    subprocess-side tool callable cannot invoke ``ctx.interrupt(...)``.
    The middleware-driven interrupt path is identical regardless of
    whether the exception originated from the LLM or a (hypothetical)
    in-process tool — the F6 contract under test is the
    middleware -> storage -> REST -> resume roundtrip, not the tool's
    surface.

    ``name = "anthropic"`` so voussoir's ``adapter_for(llm)`` picks
    ``AnthropicToolCalls``; F6 doesn't actually emit tool_use, but the
    adapter is required for any agent loop.
    """

    name = "anthropic"
    default_model = "stub-hitl"

    async def chat(
        self,
        messages: list[ChatMessage],
        *,
        model: str | None = None,
        temperature: float | None = None,
        functions: list[dict[str, Any]] | None = None,
        **kwargs: Any,
    ) -> LLMResponse:
        del messages, model, temperature, functions, kwargs
        approved_path = os.environ.get(F6_APPROVED_ENV)
        if approved_path is None:
            raise RuntimeError(f"F6 stub LLM missing env var: {F6_APPROVED_ENV}")
        contents = await asyncio.to_thread(_read_text_or_empty, Path(approved_path))
        if contents.strip() != F6_APPROVED_MARKER:
            # Operator has not yet approved — raise InterruptRequest. The
            # middleware catches this in on_error and parks the run.
            raise InterruptRequest(
                kind=F6_INTERRUPT_KIND,
                payload={"item": F6_INTERRUPT_PAYLOAD_ITEM},
            )
        return LLMResponse(
            content="approved",
            model="stub-hitl",
            input_tokens=F6_STUB_INPUT_TOKENS,
            output_tokens=F6_STUB_OUTPUT_TOKENS,
            finish_reason="end_turn",
            raw_response={},
        )

    async def stream(
        self,
        messages: list[ChatMessage],
        *,
        model: str | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[str]:
        del messages, model, kwargs
        # Not used by F6 (Agent.run path), but the Protocol surface requires it.
        yield "approved"

    def count_tokens(self, text: str, model: str | None = None) -> int:
        del model
        return len(text)


def _read_text_or_empty(path: Path) -> str:
    """Return ``path``'s text content, or empty string if missing.

    Used by ``_StubHITLLLM.chat`` so the first invocation (marker file
    not yet present or empty) treats the run as un-approved and raises
    InterruptRequest.
    """
    try:
        return path.read_text()
    except FileNotFoundError:
        return ""


def make_stub_hitl_llm() -> _StubHITLLLM:
    """Factory registered in impost.yaml as the F6 e2e's LLM provider.

    Returns a fresh ``_StubHITLLLM`` per call. Stateless across calls —
    turn selection is driven entirely by the marker file's contents so
    the resumed worker's invocation behaves correctly without
    coordinating in-process state across worker restarts.
    """
    return _StubHITLLLM()


def make_hitl_agent(container: Container) -> Agent:
    """Factory registered in impost.yaml as the F6 e2e's agent.

    Constructs a minimal voussoir Agent bound to the supplied
    runtime-mediated Container. F6 doesn't exercise the tool dispatch
    path (the InterruptRequest is raised from the LLM stub directly —
    see ``_StubHITLLLM`` docstring), so no tools are registered.

    The agent's only purpose is to host the stub LLM under impost's
    middleware so the interrupt + resume machinery fires end-to-end.
    """
    return Agent(
        name="hitl",
        instructions="F6 HITL roundtrip test agent. Defers to operator approval.",
        tools=[],
        container=container,
    )
