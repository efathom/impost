"""Worker process — orchestrates the claim/execute/release loop (impost C2)."""

from __future__ import annotations

import asyncio
import os
import socket
from dataclasses import dataclass, field
from uuid import uuid4

import structlog

from impost.errors import FencingViolation
from impost.llm.registry import LLMProviderRegistry
from impost.observability.metrics import inc_runs_running
from impost.storage.protocol import IStorage
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.worker.registry import AgentRegistry

_LOG = structlog.get_logger(__name__)


@dataclass
class WorkerProcess:
    """One Python process; one current run at a time.

    `llm_providers` resolves the agent-specific LLM provider per run.
    Different registered agents on the same worker can use different
    providers via their `llm_provider:` yaml field.

    `tool_registry` defaults to empty; production deployments populate via
    impost.yaml's tools section (``ToolRegistry.from_yaml`` in
    ``run_one_worker``).
    """

    worker_id: str
    storage: IStorage
    registry: AgentRegistry
    gateway: ToolGateway
    llm_providers: LLMProviderRegistry
    tool_registry: ToolRegistry = field(default_factory=ToolRegistry)
    poll_interval_s: float = 5.0
    worker_generation: int = 0

    async def register(self) -> None:
        """Register this worker's liveness row.

        Populates the ``workers`` table so operator tooling (``impost admin
        worker list``, future worker-level reclaim) has an inventory. Run
        reclaim continues to be driven by per-run heartbeats; this row is
        advisory.
        """
        self.worker_generation = await self.storage.register_worker(
            id=self.worker_id,
            hostname=socket.gethostname(),
            pid=os.getpid(),
        )
        _LOG.info(
            "worker_register",
            worker_id=self.worker_id,
            fencing_generation=self.worker_generation,
        )

    @classmethod
    def new(
        cls,
        *,
        storage: IStorage,
        registry: AgentRegistry,
        gateway: ToolGateway,
        llm_providers: LLMProviderRegistry,
        tool_registry: ToolRegistry | None = None,
    ) -> WorkerProcess:
        """Convenience constructor that generates a fresh worker_id."""
        return cls(
            worker_id=str(uuid4()),
            storage=storage,
            registry=registry,
            gateway=gateway,
            llm_providers=llm_providers,
            tool_registry=tool_registry or ToolRegistry(),
        )

    async def run_forever(self, stop: asyncio.Event) -> None:
        """Claim → execute → release loop. Exits when ``stop.set()``."""
        from impost.worker.claim import claim_forever
        from impost.worker.heartbeat import heartbeat_loop

        async for run in claim_forever(
            storage=self.storage,
            worker_id=self.worker_id,
            expected_generation=self.worker_generation,
            stop=stop,
        ):
            inc_runs_running(1)
            hb_stop = asyncio.Event()
            hb_task = asyncio.create_task(
                heartbeat_loop(
                    storage=self.storage,
                    run_id=run.id,
                    expected_generation=run.fencing_generation,
                    stop=hb_stop,
                )
            )
            try:
                from impost.worker.execute import execute_run

                await execute_run(
                    run=run,
                    registry=self.registry,
                    tool_registry=self.tool_registry,
                    gateway=self.gateway,
                    storage=self.storage,
                    llm_providers=self.llm_providers,
                    stop=stop,
                )
            finally:
                hb_stop.set()
                try:
                    await hb_task
                except FencingViolation:
                    # Coordinator reclaimed the run; this heartbeat task's failure
                    # is expected, not a worker-level bug.
                    _LOG.warning("heartbeat_observed_fencing_violation", run_id=run.id)
                inc_runs_running(-1)
