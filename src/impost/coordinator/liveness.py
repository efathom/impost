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

import structlog

from impost.storage.protocol import IStorage

LIVENESS_SCAN_INTERVAL_S = 10.0
HEARTBEAT_TIMEOUT_S = 30.0

_LOG = structlog.get_logger(__name__)


async def liveness_loop(*, storage: IStorage, stop: asyncio.Event) -> None:
    """Run until ``stop.set()``.

    On each tick, scans for stale runs and reclaims them, then scans for
    stale ``status='running'`` workers and marks them ``dead`` (observability
    nicety; run reclaim already covers correctness). Transient storage
    errors during scan are logged + retried on the next tick; only
    programming bugs raise.
    """
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=LIVENESS_SCAN_INTERVAL_S)
        except TimeoutError:
            await liveness_scan_once(storage=storage)


async def liveness_scan_once(*, storage: IStorage) -> None:
    """One reclaim + reap pass. Never raises on transient storage errors.

    Split out of ``liveness_loop`` so a caller that owns its own cadence can
    drive a single pass — ``run_reaper_when_leader`` does exactly one scan per
    coordinator-lease tick, which is what lets it notice the moment it stops
    being leader (see ``IStorage.acquire_coordinator_lease``).
    """
    try:
        stale = await storage.find_stale_runs(heartbeat_timeout_s=HEARTBEAT_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("liveness_scan_failed", error=str(exc))
        return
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

    try:
        stale_workers = await storage.find_stale_workers(heartbeat_timeout_s=HEARTBEAT_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("worker_scan_failed", error=str(exc))
        return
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
