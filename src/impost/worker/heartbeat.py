"""Heartbeat loop — bumps last_heartbeat_at every N seconds (impost C3)."""

from __future__ import annotations

import asyncio

import structlog

from impost.errors import FencingViolation
from impost.storage.protocol import IStorage

HEARTBEAT_INTERVAL_S = 5.0

_LOG = structlog.get_logger(__name__)


async def heartbeat_loop(
    *,
    storage: IStorage,
    run_id: str,
    expected_generation: int,
    stop: asyncio.Event,
) -> None:
    """Run until ``stop.set()`` OR a `FencingViolation` is raised.

    Bumps ``last_heartbeat_at`` every ``HEARTBEAT_INTERVAL_S`` seconds.
    Transient storage errors are logged + retried on the next tick;
    only a False return from ``heartbeat_run`` (fencing mismatch) raises.
    """
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=HEARTBEAT_INTERVAL_S)
        except TimeoutError:
            # N seconds elapsed, time to heartbeat
            try:
                ok = await storage.heartbeat_run(
                    run_id=run_id,
                    expected_generation=expected_generation,
                )
            except Exception as exc:  # noqa: BLE001
                _LOG.warning(
                    "heartbeat_failed",
                    run_id=run_id,
                    error=str(exc),
                )
                continue
            if not ok:
                raise FencingViolation(
                    f"lost fencing on run {run_id}",
                    details={"expected_generation": expected_generation},
                ) from None
