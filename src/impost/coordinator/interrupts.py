"""Interrupt resume helper — operator-supplied output + re-queue (impost D4).

When an agent raises InterruptRequest, RuntimeCheckpointMiddleware writes
a durable Interrupt row + transitions the run to status='requires_action'.
The REST API (E-tranche) calls prepare_resume to:
  1. Write the operator's output into the interrupt row (resumed_at +
     resumed_with_json).
  2. Re-queue the run (status='queued', clears claimed_by_worker, bumps
     fencing_generation so any leftover state from the previous claim
     is invalidated).

The worker's claim loop then re-claims the run. On re-claim the worker reads
the resumed interrupt back (``IStorage.get_last_resumed_interrupt``) and
threads the operator's payload into the runtime container, so the bridge can
hand it to the agent that requested the pause — see
``impost.worker.execute.execute_run`` and ``RuntimeSink.resume_payload``.

Both writes land in one transaction (``resume_interrupt_and_queue``): the
requeue fires a NOTIFY that a worker may act on immediately, so the payload
must already be durable when the run becomes claimable.
"""

from __future__ import annotations

from typing import Any

import structlog

from impost.storage.protocol import IStorage

_LOG = structlog.get_logger(__name__)


async def prepare_resume(
    *,
    storage: IStorage,
    run_id: str,
    interrupt_id: str,
    output: dict[str, Any],
) -> bool:
    """Mark the interrupt resumed + re-queue the run for re-claim.

    Returns True if the run was successfully re-queued, False if the
    run's fencing has been bumped between when the interrupt fired and
    this call (rare — would require a coordinator reclaim during the
    HITL pause, which shouldn't happen because requires_action runs
    aren't subject to liveness scans).

    Raises LookupError if interrupt_id or run is unknown, or if the
    interrupt does not belong to the run (cross-run resume rejected).
    """
    # Get the run's current fencing generation; we need it to fence the
    # resume_interrupt_and_queue call below.
    run = await storage.get_run(run_id)
    if run is None:
        raise LookupError(f"run {run_id!r} not found; cannot resume interrupt")

    # The interrupt must be the run's currently-pending interrupt. This
    # closes the IDOR where a caller could resume an arbitrary interrupt
    # (potentially a different run's) while re-queuing their own run.
    pending = await storage.get_pending_interrupt(run_id=run_id)
    if pending is None or pending.id != interrupt_id:
        raise LookupError(f"interrupt {interrupt_id!r} not found or not pending for run {run_id!r}")

    # Requeue + resume in ONE transaction. Doing them separately opened a
    # window where the requeue's NOTIFY had already fired and a worker could
    # claim the run before the operator's payload was durable — the resumed
    # agent would then read a still-pending interrupt with a NULL payload.
    # The combined call keeps the original fencing guarantee: if the
    # generation has moved on, nothing is written at all.
    ok = await storage.resume_interrupt_and_queue(
        run_id=run_id,
        interrupt_id=interrupt_id,
        expected_generation=run.fencing_generation,
        resumed_with=output,
    )
    if not ok:
        _LOG.warning(
            "prepare_resume_fencing_lost",
            run_id=run_id,
            interrupt_id=interrupt_id,
            expected_generation=run.fencing_generation,
        )
        return False
    # Best-effort observability: an `interrupt_resumed` SSE event so the stream
    # reflects the HITL resume. A storage hiccup here must not fail the resume —
    # the durable interrupt row + re-queue already landed above.
    try:
        await storage.append_event(
            run_id=run_id,
            kind="interrupt_resumed",
            payload={
                "interrupt_id": interrupt_id,
                "kind": pending.kind,
                "resumed_with": output,
            },
        )
    except Exception as evt_exc:  # noqa: BLE001
        _LOG.warning(
            "interrupt_resumed_event_failed",
            run_id=run_id,
            interrupt_id=interrupt_id,
            error=str(evt_exc),
        )
    return True
