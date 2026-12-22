"""Saga compensation replay — runs compensators in reverse order on run failure (impost D3).

When a run fails (generic Exception path in execute_run), the saga coordinator
lists all pending compensations attached to the run's saga, sorts by step_seq
DESC (most-recent forward first), and dispatches each compensator through the
ToolGateway. The saga's status transitions forward -> compensating ->
compensated (all succeeded) or compensation_failed (any failed).

Compensators run in a fresh subprocess via ToolGateway — same isolation
guarantees as forward tools. A failed compensator does NOT abort the replay;
the saga continues to the next compensation and ends in
compensation_failed status so operators can intervene.
"""

from __future__ import annotations

import structlog

from impost.observability.metrics import inc_saga_compensations_fired
from impost.sagas.registry import lookup_compensator
from impost.storage.protocol import IStorage
from impost.tools.gateway import ToolGateway

_LOG = structlog.get_logger(__name__)


async def _safe_append_event(
    storage: IStorage, *, run_id: str, kind: str, payload: dict[str, object]
) -> None:
    try:
        await storage.append_event(run_id=run_id, kind=kind, payload=payload)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning(
            "compensation_event_append_failed",
            run_id=run_id,
            kind=kind,
            error=str(exc),
        )


async def _safe_mark_compensation(
    storage: IStorage, *, saga_id: str, step_seq: int, status: str
) -> bool:
    try:
        await storage.mark_compensation(saga_id=saga_id, step_seq=step_seq, status=status)
        return True
    except Exception as exc:  # noqa: BLE001
        _LOG.error(
            "compensation_mark_failed",
            saga_id=saga_id,
            step_seq=step_seq,
            target_status=status,
            error=str(exc),
        )
        return False


async def compensate_saga(
    *,
    saga_id: str,
    run_id: str,
    storage: IStorage,
    gateway: ToolGateway,
) -> bool:
    """Dispatch all pending compensations for a saga in reverse step_seq order.

    Returns True if every compensator completed successfully; False if any
    failed (saga status set to compensation_failed). The replay does NOT
    short-circuit on failure — every pending compensation is attempted so
    operators see the full picture in the events stream.

    Side effects:
    - saga.status transitions to "compensating" at start, then to
      "compensated" / "compensation_failed" at end.
    - Each compensation row's status transitions to "in_progress" before
      dispatch, then "completed" or "failed".
    - compensation_started + compensation_completed events written per row
      via storage.append_event(run_id=...). Failed compensators also write a
      compensation_failed event carrying the failure mode + step_seq so the
      failure is visible on the SSE stream without log-grepping.
    """
    existing = await storage.get_saga(saga_id)
    if existing is not None and existing.status == "compensated":
        return True

    await storage.set_saga_status(saga_id=saga_id, status="compensating")
    pending = await storage.list_pending_compensations(saga_id=saga_id)
    # Reverse-order: undo most-recent first
    pending.sort(key=lambda c: c.step_seq, reverse=True)

    all_ok = True
    for comp in pending:
        binding = lookup_compensator(comp.compensator)
        if binding is None:
            # Operator removed the compensator between when it was recorded
            # and now. Mark failed + continue — partial compensation is
            # still better than crashing.
            _LOG.error(
                "compensator_not_registered",
                saga_id=saga_id,
                compensator=comp.compensator,
                step_seq=comp.step_seq,
            )
            await _safe_mark_compensation(
                storage, saga_id=saga_id, step_seq=comp.step_seq, status="failed"
            )
            await _safe_append_event(
                storage,
                run_id=run_id,
                kind="compensation_failed",
                payload={
                    "compensator": comp.compensator,
                    "step_seq": comp.step_seq,
                    "reason": "not_registered",
                },
            )
            all_ok = False
            continue

        # Claim the compensation row as in_progress before dispatch so a
        # concurrent list_pending_compensations will not pick it up twice.
        if not await _safe_mark_compensation(
            storage, saga_id=saga_id, step_seq=comp.step_seq, status="in_progress"
        ):
            all_ok = False
            continue

        await _safe_append_event(
            storage,
            run_id=run_id,
            kind="compensation_started",
            payload={
                "compensator": comp.compensator,
                "step_seq": comp.step_seq,
            },
        )

        try:
            module_name = binding.compensator.__module__
            attr = binding.compensator.__name__
            result = await gateway.dispatch(
                tool_module=module_name,
                tool_name=attr,
                args_json=comp.args_json,
                capability="WRITE_PRIVATE",
            )
        except Exception as exc:  # noqa: BLE001
            _LOG.warning(
                "compensator_dispatch_failed",
                saga_id=saga_id,
                compensator=comp.compensator,
                step_seq=comp.step_seq,
                error=str(exc),
            )
            await _safe_mark_compensation(
                storage, saga_id=saga_id, step_seq=comp.step_seq, status="failed"
            )
            await _safe_append_event(
                storage,
                run_id=run_id,
                kind="compensation_failed",
                payload={
                    "compensator": comp.compensator,
                    "step_seq": comp.step_seq,
                    "reason": "dispatch_failed",
                    "error": str(exc),
                },
            )
            all_ok = False
            continue

        if result.error is not None:
            _LOG.warning(
                "compensator_returned_error",
                saga_id=saga_id,
                compensator=comp.compensator,
                step_seq=comp.step_seq,
                code=result.error.code,
                message=result.error.message,
            )
            await _safe_mark_compensation(
                storage, saga_id=saga_id, step_seq=comp.step_seq, status="failed"
            )
            await _safe_append_event(
                storage,
                run_id=run_id,
                kind="compensation_failed",
                payload={
                    "compensator": comp.compensator,
                    "step_seq": comp.step_seq,
                    "reason": "returned_error",
                    "code": result.error.code,
                    "error": result.error.message,
                },
            )
            all_ok = False
        else:
            marked = await _safe_mark_compensation(
                storage, saga_id=saga_id, step_seq=comp.step_seq, status="completed"
            )
            if not marked:
                all_ok = False
                continue
            inc_saga_compensations_fired(1)
            await _safe_append_event(
                storage,
                run_id=run_id,
                kind="compensation_completed",
                payload={
                    "compensator": comp.compensator,
                    "step_seq": comp.step_seq,
                },
            )

    # Derive the terminal status from what is actually left on the saga, not
    # from this invocation's outcome. A per-row retry
    # (``impost admin saga compensate --step-seq N``) resets exactly one row to
    # pending, so ``all_ok`` covers only that row — reporting "compensated"
    # off it would mark the saga clean while sibling rows are still failed,
    # losing the operator's only signal that rollback is incomplete.
    unfinished = [
        c for c in await storage.list_compensations(saga_id=saga_id) if c.status != "completed"
    ]
    await storage.set_saga_status(
        saga_id=saga_id,
        status="compensated" if all_ok and not unfinished else "compensation_failed",
    )
    return all_ok and not unfinished
