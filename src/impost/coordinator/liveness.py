"""Liveness watcher — reclaims runs from dead workers (impost C7).

Periodically scans for runs whose heartbeat has gone stale (default 30s).
Each stale run is reclaimed: status reset to 'queued', fencing generation
bumped (so the dead worker's next heartbeat/write fails with
FencingViolation if it's actually alive), claimed_by_worker cleared so
another worker can pick it up.

Mirror of worker/heartbeat.py's loop shape — runs until ``stop.set()``,
ticks every ``LIVENESS_SCAN_INTERVAL_S`` seconds.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import structlog

from impost.storage.protocol import IStorage

if TYPE_CHECKING:
    from impost.tools.gateway import ToolGateway

LIVENESS_SCAN_INTERVAL_S = 10.0
HEARTBEAT_TIMEOUT_S = 30.0
DEFAULT_SAGA_STALE_AFTER_S = 120.0

_LOG = structlog.get_logger(__name__)


async def liveness_loop(
    *,
    storage: IStorage,
    stop: asyncio.Event,
    gateway: ToolGateway | None = None,
    saga_stale_after_s: float | None = DEFAULT_SAGA_STALE_AFTER_S,
    interrupt_timeout_s: float | None = None,
) -> None:
    """Run until ``stop.set()``.

    On each tick, scans for stale runs and reclaims them, scans for stale
    ``status='running'`` workers and marks them ``dead``, recovers sagas stuck
    in ``compensating`` after a mid-rollback crash, and optionally expires
    abandoned ``requires_action`` runs past ``interrupt_timeout_s``.
    """
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=LIVENESS_SCAN_INTERVAL_S)
        except TimeoutError:
            await liveness_scan_once(
                storage=storage,
                gateway=gateway,
                saga_stale_after_s=saga_stale_after_s,
                interrupt_timeout_s=interrupt_timeout_s,
            )


async def liveness_scan_once(
    *,
    storage: IStorage,
    gateway: ToolGateway | None = None,
    saga_stale_after_s: float | None = DEFAULT_SAGA_STALE_AFTER_S,
    interrupt_timeout_s: float | None = None,
) -> None:
    """One reclaim + reap + saga-recovery pass. Never raises on transient storage errors.

    Split out of ``liveness_loop`` so a caller that owns its own cadence can
    drive a single pass — ``run_reaper_when_leader`` does exactly one scan per
    coordinator-lease tick, which is what lets it notice the moment it stops
    being leader (see ``IStorage.acquire_coordinator_lease``).
    """
    # 1) Stale running runs -> reclaim (with poison-pill cap in storage).
    try:
        stale = await storage.find_stale_runs(heartbeat_timeout_s=HEARTBEAT_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("liveness_scan_failed", error=str(exc))
        stale = []
    for run in stale:
        _LOG.warning(
            "reclaim_stale_run_attempt",
            run_id=run.id,
            last_heartbeat=run.last_heartbeat_at.isoformat() if run.last_heartbeat_at else None,
            previous_generation=run.fencing_generation,
        )
        try:
            await storage.reclaim_run(run_id=run.id)
        except Exception as exc:  # noqa: BLE001
            _LOG.warning("reclaim_failed", run_id=run.id, error=str(exc))

    # 2) Stale workers -> mark dead (runs even if stale-run scan failed).
    try:
        stale_workers = await storage.find_stale_workers(heartbeat_timeout_s=HEARTBEAT_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("worker_scan_failed", error=str(exc))
        stale_workers = []
    for worker in stale_workers:
        _LOG.warning(
            "reap_stale_worker_attempt",
            worker_id=worker.id,
            last_heartbeat=worker.last_heartbeat_at.isoformat()
            if worker.last_heartbeat_at
            else None,
        )
        try:
            await storage.mark_worker_dead(worker_id=worker.id)
        except Exception as exc:  # noqa: BLE001
            _LOG.warning("worker_reap_failed", worker_id=worker.id, error=str(exc))

    # 3) Stuck compensating sagas (worker crashed mid-rollback).
    if saga_stale_after_s is not None and hasattr(storage, "find_stuck_compensating_sagas"):
        await _recover_stuck_sagas(
            storage=storage, gateway=gateway, stale_after_s=saga_stale_after_s
        )

    # 4) Optional HITL interrupt TTL expiration.
    if interrupt_timeout_s is not None and hasattr(storage, "find_expired_interrupt_runs"):
        await _expire_abandoned_interrupts(storage=storage, interrupt_timeout_s=interrupt_timeout_s)


async def _recover_stuck_sagas(
    *, storage: Any, gateway: ToolGateway | None, stale_after_s: float
) -> None:
    try:
        stuck = await storage.find_stuck_compensating_sagas(stale_after_s=stale_after_s)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("stuck_saga_scan_failed", error=str(exc))
        return
    for saga in stuck:
        _LOG.warning("stuck_compensating_saga_detected", saga_id=saga.id, run_id=saga.run_id)
        try:
            if hasattr(storage, "reset_stale_in_progress_compensations"):
                await storage.reset_stale_in_progress_compensations(saga_id=saga.id)
            if gateway is not None:
                from impost.coordinator.saga_replay import compensate_saga

                await compensate_saga(
                    saga_id=saga.id,
                    run_id=saga.run_id,
                    storage=storage,
                    gateway=gateway,
                )
            else:
                # Lightweight standalone coordinator has no ToolGateway: surface
                # the stuck saga as compensation_failed so operators can inspect
                # and retry via `impost admin saga list` / `compensate`.
                await storage.set_saga_status(saga_id=saga.id, status="compensation_failed")
                await storage.append_event(
                    run_id=saga.run_id,
                    kind="compensation_failed",
                    payload={
                        "saga_id": saga.id,
                        "reason": "stuck_compensating_timeout",
                    },
                )
        except Exception as exc:  # noqa: BLE001
            _LOG.warning("stuck_saga_recovery_failed", saga_id=saga.id, error=str(exc))


async def _expire_abandoned_interrupts(*, storage: Any, interrupt_timeout_s: float) -> None:
    try:
        expired = await storage.find_expired_interrupt_runs(interrupt_timeout_s=interrupt_timeout_s)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("interrupt_ttl_scan_failed", error=str(exc))
        return
    for run in expired:
        _LOG.warning(
            "interrupt_ttl_expired",
            run_id=run.id,
            interrupt_timeout_s=interrupt_timeout_s,
        )
        try:
            await storage.cancel_run(run_id=run.id)
            await storage.append_event(
                run_id=run.id,
                kind="run_failed",
                payload={
                    "error_type": "InterruptTimeoutError",
                    "message": f"HITL interrupt timed out after {interrupt_timeout_s}s",
                },
            )
        except Exception as exc:  # noqa: BLE001
            _LOG.warning("interrupt_ttl_cancel_failed", run_id=run.id, error=str(exc))
