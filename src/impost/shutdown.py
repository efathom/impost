"""SIGTERM-aware shutdown coordination.

Relocated from ``impost.worker.shutdown`` (design 4.2, D1): the standalone
coordinator needs signal handling but must NOT import the worker package
(which pulls in pools, tools, registries). Neutral home so both workers and
the coordinator can use it without coupling.
"""

from __future__ import annotations

import asyncio
import signal

import structlog

_LOG = structlog.get_logger(__name__)


def install_shutdown(stop: asyncio.Event) -> None:
    """Install SIGINT + SIGTERM handlers that call ``stop.set()``.

    Use this at worker/coordinator startup so external SIGTERM (Kubernetes
    pod terminate, systemd stop) gracefully drains the claim loop and
    closes storage instead of dropping a run mid-execution.

    On platforms where ``loop.add_signal_handler`` isn't implemented
    (Windows), the failing signal is logged + skipped — the caller
    must use another shutdown signal there.
    """
    loop = asyncio.get_running_loop()
    installed: list[str] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            _LOG.warning("signal_handler_unsupported", sig=sig.name)
            continue
        installed.append(sig.name)
    _LOG.info("shutdown_handlers_installed", signals=installed)
