"""RuntimeCheckpointMiddleware — fires checkpoint events at run boundaries (impost B6)."""

from __future__ import annotations

import asyncio
from typing import Any

import structlog
from voussoir.agent.context import AgentContext
from voussoir.agent.interrupts import InterruptRequest
from voussoir.agent.result import AgentResult, Step
from voussoir.tools.protocol import Capability

from impost.errors import FencingViolation, WorkerShouldReleaseRun
from impost.voussoir_bridge.sink import RuntimeSink

_MAX_INPUT_PREVIEW_BYTES = 200
_SNAPSHOT_EVERY_N_STEPS = 10
_LOG = structlog.get_logger(__name__)


def _capability_to_names(cap: Capability) -> list[str]:
    """Decompose a Capability IntFlag into its constituent flag names."""
    return [m.name for m in cap if m.name is not None]


def _serialize_context(ctx: AgentContext) -> dict[str, Any]:
    """Extract a JSON-serializable subset of AgentContext for checkpointing.

    Drops non-serializable fields (container, engine, _stack) and coerces
    enums (Capability IntFlag -> name) and sets (taint -> sorted list of
    Trust values) into JSON-friendly forms.

    Intentionally omits `guardrail_decisions` and `authz_decisions` — those
    audit trails are reconstructed by replay (each step re-emits them), so
    snapshotting would just stale-duplicate the data.
    """
    return {
        "run_id": ctx.run_id,
        "trace_id": ctx.trace_id,
        "session_id": ctx.session_id,
        "user_id": ctx.user_id,
        "agent_name": ctx.agent_name,
        "parent_run_id": ctx.parent_run_id,
        "delegation_depth": ctx.delegation_depth,
        "delegation_chain": list(ctx.delegation_chain),
        "max_delegation_depth": ctx.max_delegation_depth,
        "allowed_capabilities": _capability_to_names(ctx.allowed_capabilities),
        "taint": sorted(str(t) for t in ctx.taint),
        # ``mode="json"`` coerces datetimes / enums to JSON-native types so the
        # snapshot survives ``json.dumps`` in the storage layer. Without this,
        # Pydantic's default dump keeps ``datetime`` objects which SQLAlchemy's
        # JSON column serializer rejects with ``TypeError: Object of type
        # datetime is not JSON serializable``.
        "principal": (ctx.principal.model_dump(mode="json") if ctx.principal is not None else None),
        "skills_active": list(ctx.skills_active),
    }


class RuntimeCheckpointMiddleware:
    """Voussoir Middleware that pumps run-lifecycle events into impost storage.

    before_run -> worker_claimed event
    after_step -> checkpoint event + heartbeat (raises FencingViolation if reclaimed)
                  Also writes a snapshot every _SNAPSHOT_EVERY_N_STEPS calls, plus
                  one exit-time snapshot on the first after_step after ``stop`` is
                  set so a run killed mid-flight (SIGTERM then SIGKILL after the
                  orchestrator's grace period) resumes from the freshest boundary.
    after_run  -> done event
    on_error   -> requires_action + snapshot + WorkerShouldReleaseRun on InterruptRequest;
                  run_failed event otherwise.

    Caveat: voussoir's Middleware Protocol documents that re-raising a different
    exception from on_error is "undefined" (see voussoir.middleware.protocol).
    Our on_error substitutes WorkerShouldReleaseRun for InterruptRequest so the
    worker can release the run cleanly. This relies on voussoir's current
    behavior — if voussoir 1.3+ tightens the Protocol contract, re-evaluate
    this hook.
    """

    def __init__(self, *, sink: RuntimeSink, stop: asyncio.Event | None = None) -> None:
        self._sink = sink
        # Optional worker-shutdown event. When set, the next after_step writes an
        # exit-time snapshot (once) so a reclaiming worker resumes from the moment
        # of SIGTERM instead of the last N-step boundary.
        self._stop = stop
        self._exit_snapshot_written = False
        # Per-middleware-instance step counter. Lazily seeded from storage's
        # MAX(steps.seq) on first after_step so Checkpoint.after_step_seq
        # stays monotonic across worker restarts (a resumed run on a fresh
        # worker continues from N instead of restarting at 0).
        self._last_step_seq = 0
        self._seeded = False

    async def _ensure_seeded(self) -> None:
        if not self._seeded:
            self._last_step_seq = await self._sink.count_steps_so_far()
            self._seeded = True

    async def before_run(self, ctx: AgentContext, input: Any) -> Any | None:
        await self._sink.append_event(
            kind="worker_claimed",
            payload={"agent_name": ctx.agent_name, "input": str(input)[:_MAX_INPUT_PREVIEW_BYTES]},
        )
        return None

    async def after_step(self, ctx: AgentContext, step: Step) -> None:
        await self._sink.append_event(
            kind="checkpoint",
            payload={
                "step_kind": step.kind,
                "step_name": step.name,
                "duration_ms": step.duration_ms,
            },
        )
        await self._sink.heartbeat()

        await self._ensure_seeded()
        self._last_step_seq += 1
        exit_due = (
            self._stop is not None and self._stop.is_set() and not self._exit_snapshot_written
        )
        if self._last_step_seq % _SNAPSHOT_EVERY_N_STEPS == 0 or exit_due:
            # Anchor the persisted checkpoint to actual DB steps when present
            # so replay ticks never push after_step_seq past recorded steps.
            actual_steps = await self._sink.count_steps_so_far()
            snapshot_seq = actual_steps if actual_steps > 0 else self._last_step_seq
            if exit_due:
                self._exit_snapshot_written = True
                _LOG.info(
                    "exit_time_snapshot",
                    run_id=self._sink.run_id,
                    after_step_seq=snapshot_seq,
                )
            # Returns checkpoint id on success; None means we've been reclaimed —
            # the next heartbeat will raise FencingViolation and unwind cleanly.
            await self._sink.snapshot(
                after_step_seq=snapshot_seq,
                context_subset=_serialize_context(ctx),
            )

    async def after_run(self, ctx: AgentContext, result: AgentResult[Any]) -> Any:
        await self._sink.append_event(
            kind="done",
            payload={
                "finish_reason": str(result.finish_reason),
                "tokens_in": result.tokens_in,
                "tokens_out": result.tokens_out,
                "cost_usd": result.cost_usd,
            },
        )
        return result

    async def on_error(self, ctx: AgentContext, exc: BaseException) -> Any:
        if isinstance(exc, FencingViolation):
            # Reclaimed run — do NOT emit a spurious `run_failed` event onto the
            # live run's SSE stream.
            return
        if isinstance(exc, InterruptRequest):
            await self._ensure_seeded()
            actual_steps = await self._sink.count_steps_so_far()
            actual_seq = actual_steps if actual_steps > 0 else self._last_step_seq
            # Best-effort snapshot — a failure here must not swallow the release signal.
            try:
                await self._sink.snapshot(
                    after_step_seq=actual_seq,
                    context_subset=_serialize_context(ctx),
                )
            except Exception as snap_exc:
                _LOG.warning(
                    "hitl_snapshot_failed",
                    run_id=self._sink.run_id,
                    error=str(snap_exc),
                )
            # Persist the durable Interrupt row BEFORE transitioning the run to
            # requires_action. If create_interrupt fails, do NOT transition the
            # run to requires_action (otherwise the run would be wedged forever
            # with no interrupt_id to resume against).
            interrupt_created = False
            try:
                await self._sink.create_interrupt(kind=exc.kind, payload=dict(exc.payload))
                interrupt_created = True
            except Exception as int_exc:
                _LOG.error(
                    "hitl_interrupt_create_failed",
                    run_id=self._sink.run_id,
                    error=str(int_exc),
                )
            if interrupt_created:
                transitioned = False
                try:
                    transitioned = await self._sink.set_run_requires_action()
                except Exception as set_exc:
                    _LOG.warning(
                        "hitl_set_requires_action_failed",
                        run_id=self._sink.run_id,
                        error=str(set_exc),
                    )
                if transitioned:
                    try:
                        await self._sink.append_event(
                            kind="requires_action",
                            payload={"kind": exc.kind, "payload": dict(exc.payload)},
                        )
                    except Exception as evt_exc:
                        _LOG.warning(
                            "hitl_event_append_failed",
                            run_id=self._sink.run_id,
                            error=str(evt_exc),
                        )
            raise WorkerShouldReleaseRun(
                f"interrupt {exc.kind} from run {self._sink.run_id}",
                details={"interrupt_kind": exc.kind, "payload": dict(exc.payload)},
            ) from exc

        await self._sink.append_event(
            kind="run_failed",
            payload={"error_type": type(exc).__name__, "message": str(exc)},
        )
