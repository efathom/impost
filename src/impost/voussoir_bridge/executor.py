"""RuntimeMediatedExecutor — routes IToolExecutor.invoke through ToolGateway (impost B5)."""

from __future__ import annotations

import time
from typing import Any

from pydantic import BaseModel
from voussoir.agent.interrupts import InterruptRequest

from impost.auth.protocol import Principal
from impost.errors import PolicyDenied, ToolDispatchError
from impost.observability.metrics import (
    inc_replay_steps_short_circuited,
    record_step_duration_ms,
)
from impost.observability.otel import otel_span
from impost.sagas import lookup_compensator
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.voussoir_bridge.sink import RuntimeSink, compute_args_hash
from impost.wire.tools import ToolResult


class RuntimeMediatedExecutor:
    """Framework-agnostic IToolExecutor that checkpoints + sandboxes tool dispatch.

    Reads only `tool.name` from the framework's tool object (universally
    available across voussoir, CrewAI, LangChain, etc.); resolves the
    subprocess import path via the impost ToolRegistry. Use registry.register()
    at startup to map tool names to their (module, attr) dispatch path.
    """

    name = "impost"

    def __init__(self, *, gateway: ToolGateway, sink: RuntimeSink, registry: ToolRegistry) -> None:
        self._gateway = gateway
        self._sink = sink
        self._registry = registry

    async def invoke(self, tool: Any, args: BaseModel, ctx: Any) -> Any:
        spec = self._registry.lookup(tool.name)

        args_dict = args.model_dump(mode="json")
        ah = compute_args_hash({"tool": tool.name, "args": args_dict})
        idempotency_key = f"{self._sink.run_id}:{ah}"

        cached = await self._sink.get_cached_tool_invocation(
            idempotency_key=idempotency_key, args_hash=ah, cacheable=spec.cacheable
        )
        if cached is not None:
            inc_replay_steps_short_circuited(1)
            # Reconcile the saga BEFORE returning. The forward tool's four
            # writes (complete_step / record_tool_invocation /
            # record_compensation) are not atomic, so a crash between the
            # invocation-cache write and the compensation write leaves a
            # cacheable step whose compensation was never recorded. Replaying
            # straight past this point would drop that step from rollback
            # entirely — the side effect stays committed while
            # compensate_saga reports success. record_compensation is
            # idempotent on (saga_id, step_seq), so re-running it on every
            # cache hit is safe.
            await self._record_compensation_if_any(
                tool_name=tool.name, args_dict=args_dict, value=cached
            )
            return cached

        await self._sink.append_event(
            kind="tool_started",
            payload={"name": tool.name, "args": args_dict},
        )

        step = await self._sink.start_step(
            kind="tool",
            name=tool.name,
            args_hash=ah,
            input=args_dict,
        )

        # voussoir's Capability is an IntFlag; str() returns the int value ("1"),
        # but the subprocess wire envelope wants the symbolic name ("READ_PUBLIC").
        # Plain string capabilities (e.g. "WRITE_PRIVATE") have no .name and
        # must be preserved rather than downgraded to "READ_PUBLIC".
        raw_cap = getattr(tool, "capability", None)
        if isinstance(raw_cap, str) and raw_cap:
            capability = raw_cap
        else:
            capability = getattr(raw_cap, "name", None) or "READ_PUBLIC"
        started = time.monotonic()
        # Prefer an impost Principal on the framework ctx; fall back to the
        # run's thread principal carried by RuntimeSink so policy evaluation is
        # never silently skipped in production when ctx.principal is unset.
        ctx_principal = getattr(ctx, "principal", None)
        principal: Principal | None = (
            ctx_principal if isinstance(ctx_principal, Principal) else self._sink.principal
        )
        dispatch_kwargs: dict[str, Any] = {
            "tool_module": spec.module,
            "tool_name": spec.attr,
            "logical_tool_name": spec.name,
            "args_json": args_dict,
            "capability": capability,
            "principal": principal,
            "run_id": self._sink.run_id,
        }
        if self._sink.resume_payload is not None:
            dispatch_kwargs["resume_payload"] = self._sink.resume_payload

        with otel_span("impost.tool.invoke", tool=tool.name):
            try:
                result: ToolResult = await self._gateway.dispatch(**dispatch_kwargs)
            except PolicyDenied as denied:
                await self._sink.fail_step(
                    step_id=step.id,
                    error={
                        "code": "policy_denied",
                        "message": str(denied),
                        "details": dict(denied.details),
                    },
                )
                await self._sink.append_event(
                    kind="policy_denied",
                    payload={
                        "name": tool.name,
                        "policy_id": denied.details.get("policy_id"),
                        "reason": denied.details.get("reason"),
                    },
                )
                await self._sink.append_event(
                    kind="tool_finished",
                    payload={
                        "name": tool.name,
                        "status": "failed",
                        "error": {"code": "policy_denied", "message": str(denied)},
                    },
                )
                record_step_duration_ms((time.monotonic() - started) * 1000)
                raise
            except Exception as dispatch_exc:
                await self._sink.fail_step(
                    step_id=step.id,
                    error={
                        "code": type(dispatch_exc).__name__,
                        "message": str(dispatch_exc),
                    },
                )
                await self._sink.append_event(
                    kind="tool_finished",
                    payload={
                        "name": tool.name,
                        "status": "failed",
                        "error": {
                            "code": type(dispatch_exc).__name__,
                            "message": str(dispatch_exc),
                        },
                    },
                )
                record_step_duration_ms((time.monotonic() - started) * 1000)
                raise
        record_step_duration_ms((time.monotonic() - started) * 1000)

        if result.interrupt is not None:
            await self._sink.fail_step(
                step_id=step.id,
                error={
                    "code": "interrupted",
                    "message": result.interrupt.kind,
                    "details": dict(result.interrupt.payload),
                },
            )
            await self._sink.append_event(
                kind="tool_finished",
                payload={
                    "name": tool.name,
                    "status": "interrupted",
                    "interrupt": result.interrupt.model_dump(),
                },
            )
            raise InterruptRequest(
                kind=result.interrupt.kind,
                payload=dict(result.interrupt.payload),
            )

        if result.error is not None:
            await self._sink.fail_step(step_id=step.id, error=result.error.model_dump())
            await self._sink.append_event(
                kind="tool_finished",
                payload={
                    "name": tool.name,
                    "status": "failed",
                    "error": result.error.model_dump(),
                },
            )
            raise ToolDispatchError(
                f"tool {tool.name} failed: {result.error.message}",
                details=result.error.model_dump(),
            ) from None

        if result.handle is not None:
            await self._sink.fail_step(
                step_id=step.id,
                error={"code": "handle_unsupported", "message": "handle results unsupported in v1"},
            )
            raise NotImplementedError(
                f"tool {tool.name} returned a handle; impost v1 executor does not "
                "support handle results (reserved for v2)"
            )

        value = result.value or {}
        await self._sink.complete_step(step_id=step.id, output=value)
        if spec.cacheable:
            await self._sink.record_tool_invocation(
                idempotency_key=idempotency_key,
                step_seq=step.seq,
                tool_name=tool.name,
                args_hash=ah,
                result=value,
            )

        # Saga recording: if the forward tool has a registered compensator,
        # attach a pending compensation row to this run's saga so D3 can
        # replay it in reverse on run failure.
        await self._record_compensation_if_any(
            tool_name=tool.name, args_dict=args_dict, value=value, step_seq=step.seq
        )

        await self._sink.append_event(
            kind="tool_finished",
            payload={"name": tool.name, "status": "completed", "result": value},
        )
        return value

    async def _record_compensation_if_any(
        self,
        *,
        tool_name: str,
        args_dict: dict[str, Any],
        value: dict[str, Any],
        step_seq: int | None = None,
    ) -> None:
        """Attach a pending compensation row for ``tool_name``, if it has one.

        Called on both the fresh-dispatch path (with the step's ``seq`` in
        hand) and the replay cache-hit path (where ``step_seq`` is None and we
        recover it from the recorded step). Storage makes this idempotent on
        an identical ``(saga_id, step_seq, compensator, args)``, so calling it
        again for an already-recorded compensation is a no-op.
        """
        binding = lookup_compensator(tool_name)
        if binding is None:
            return
        # Cache-hit reconciliation: skip emitting a duplicate `saga_started`
        # event when this is a replay cache hit (step_seq is None).
        is_replay_reconcile = step_seq is None
        if step_seq is None:
            recorded = await self._sink.find_recorded_step(
                kind="tool", args_hash=compute_args_hash({"tool": tool_name, "args": args_dict})
            )
            if recorded is None:
                # No ledger row to anchor the compensation to. Shouldn't happen
                # (the cache entry implies a completed step) but don't guess a
                # seq — a wrong one would compensate out of order.
                return
            step_seq = recorded.seq
        saga = await self._sink.get_or_create_saga()
        await self._sink.record_compensation(
            saga_id=saga.id,
            step_seq=step_seq,
            compensator=tool_name,
            args={"forward_result": value, "forward_args": args_dict},
        )
        if not is_replay_reconcile:
            await self._sink.append_event(
                kind="saga_started",
                payload={"forward": tool_name, "saga_id": saga.id},
            )
