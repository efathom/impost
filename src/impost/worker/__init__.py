"""impost worker subsystem."""

from __future__ import annotations

from impost.worker.pool import run_one_worker, spawn_pool
from impost.worker.process import WorkerProcess
from impost.worker.registry import AgentRegistry, AgentSpec, LoadedAgent
from impost.worker.shutdown import install_shutdown

__all__ = [
    "AgentRegistry",
    "AgentSpec",
    "LoadedAgent",
    "WorkerProcess",
    "install_shutdown",
    "run_one_worker",
    "spawn_pool",
]
