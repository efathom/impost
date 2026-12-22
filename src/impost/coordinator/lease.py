"""Coordinator leader election + standalone coordinator runner (design 4.2, D1).

D1 makes the liveness reaper a single-leader job. ``run_reaper_when_leader``
is the shared primitive used by both the standalone ``impost coordinator``
command and the embedded reapers inside ``impost worker``/``impost serve``:
it iterates the storage lease (Postgres session advisory lock; SQLite is
trivially the only process) and runs the reaper only while holding it.

The coordinator process deliberately does NOT import voussoir, agent
entry-points, LLM registries, or tools — it only needs storage + the
coordinator package, so it stays lightweight and fast to fail over.
"""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

import structlog

from impost.coordinator.liveness import LIVENESS_SCAN_INTERVAL_S, liveness_scan_once
from impost.logging_setup import configure_logging
from impost.observability.otel import flush_and_shutdown_otel
from impost.shutdown import install_shutdown
from impost.storage.factory import build_storage, redact_dsn
from impost.storage.protocol import IStorage

if TYPE_CHECKING:
    from impost.tools.gateway import ToolGateway

_LOG = structlog.get_logger(__name__)


async def run_reaper_when_leader(
    *,
    storage: IStorage,
    stop: asyncio.Event,
    gateway: ToolGateway | None = None,
) -> None:
    """Run the liveness reaper only while this process holds the lease.

    Elects a single reaper among all coordinator instances / embedded
    reapers sharing the same Postgres: exactly one holds the advisory lock
    at a time. Standbys poll on the lease's tick and take over automatically
    when the leader's session drops. Reclaim is idempotent (status-guarded),
    so the brief overlap during failover is safe.

    Runs until ``stop.set()``.

    One scan per lease tick, deliberately. Blocking inside a single ``True``
    yield (running the whole ``liveness_loop`` there) meant the lease was
    never re-checked once won: if the leader's connection dropped, Postgres
    released the advisory lock and a standby took over while the old leader
    kept right on reaping. Draining the lease iterator instead means the tick
    that reports ``False`` is the tick we stop scanning on.

    ``LIVENESS_SCAN_INTERVAL_S`` is enforced here rather than by the lease,
    whose tick is the faster failover poll (``COORDINATOR_POLL_S``).
    """
    leading = False
    last_scan: float | None = None
    async for is_leader in storage.acquire_coordinator_lease(stop=stop):
        if not is_leader:
            if leading:
                _LOG.info("reaper_stepped_down")
                leading = False
                last_scan = None
            continue
        if not leading:
            _LOG.info("reaper_leader")
            leading = True
        now = time.monotonic()
        # Scan immediately on winning the lease (fast recovery after a
        # failover), then no more often than the scan interval.
        if last_scan is not None and now - last_scan < LIVENESS_SCAN_INTERVAL_S:
            continue
        last_scan = now
        if gateway is not None:
            await liveness_scan_once(storage=storage, gateway=gateway)
        else:
            await liveness_scan_once(storage=storage)


async def run_coordinator(*, dsn: str) -> None:
    """Run a standalone coordinator until SIGTERM.

    Mirrors ``impost worker``'s process shape but is dramatically lighter:
    builds storage, installs signal handlers, then elects a leader and runs
    the reaper. No workers, no API, no agent registries.
    """
    configure_logging()
    storage = build_storage(dsn)
    await storage.initialize()
    _LOG.info("coordinator_started", dsn=redact_dsn(dsn))

    stop = asyncio.Event()
    install_shutdown(stop)

    try:
        await run_reaper_when_leader(storage=storage, stop=stop)
    finally:
        await storage.close()
        flush_and_shutdown_otel()
        _LOG.info("coordinator_stopped")
