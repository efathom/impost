"""Worker pool — spawns N WorkerProcess instances + waits for shutdown (impost C6)."""

from __future__ import annotations

import asyncio
import multiprocessing
import os
from pathlib import Path
from typing import cast

import structlog

from impost.coordinator.lease import run_reaper_when_leader
from impost.llm.registry import LLMProviderRegistry
from impost.logging_setup import configure_logging
from impost.policy.config import load_policy_config
from impost.policy.registry import build_engine
from impost.storage.factory import build_storage
from impost.storage.protocol import IStorage
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.tools.sandbox import ToolSandboxPolicy, load_sandbox_policy
from impost.worker.process import WorkerProcess
from impost.worker.registry import AgentRegistry
from impost.worker.shutdown import install_shutdown

_LOG = structlog.get_logger(__name__)

WORKER_HEARTBEAT_INTERVAL_S = 10.0

# Env keys that most often carry credentials. Used only to size the warning
# below -- the sandbox policy itself is unchanged.
_SECRET_HINTS = ("SECRET", "TOKEN", "PASSWORD", "PASSWD", "API_KEY", "APIKEY", "CREDENTIAL", "DSN")


def _warn_if_sandbox_is_permissive(sandbox: ToolSandboxPolicy) -> None:
    """Log once at startup when tool subprocesses inherit the whole environment.

    The default policy is a blocklist with a single ``IMPOST_SECRET_`` prefix,
    kept as the default so upgrades don't break existing deployments. It is
    the permissive mode though: every other credential in the worker's
    environment reaches every tool subprocess. Operators should set
    ``tool_sandbox.env_allowlist``; saying so at boot, with a count of what is
    actually exposed, beats hoping they read that section of the docs.
    """
    if sandbox.env_allowlist is not None:
        return
    exposed = sandbox.apply(os.environ)
    likely_secret = sorted(k for k in exposed if any(h in k.upper() for h in _SECRET_HINTS))
    _LOG.warning(
        "tool_sandbox_permissive",
        mode="blocklist",
        env_vars_exposed=len(exposed),
        likely_secret_vars=likely_secret,
        hint=(
            "tool subprocesses inherit these; set tool_sandbox.env_allowlist in "
            "impost.yaml to pass only what each tool needs"
        ),
    )


async def run_one_worker(*, dsn: str, registry_path: Path) -> None:
    """Run a single worker until SIGTERM.

    Initializes storage + agent registry + LLM provider registry + tool
    gateway, installs signal handlers, then runs BOTH the claim loop and
    the coordinator's liveness scan loop concurrently until shutdown.

    The liveness scan runs in-process so a single-deployment setup (one
    worker pool) still gets stale-run reclamation. With N workers in a
    pool, each competes for the coordinator lease (design 4.2, D1) and only
    the leader runs the scan — ``reclaim_run``'s status-guard makes the
    brief overlap during failover idempotent.
    """
    configure_logging()
    storage = build_storage(dsn)
    await storage.initialize()
    agent_registry = AgentRegistry.from_yaml(registry_path)
    llm_providers = LLMProviderRegistry.from_yaml(registry_path)
    _LOG.info(
        "registries_loaded",
        agents=len(agent_registry.names()),
        providers=len(llm_providers.names()),
        path=str(registry_path),
    )
    sandbox = load_sandbox_policy(registry_path)
    policy_config = load_policy_config(registry_path)
    policy_engine = (
        build_engine(policy_config.engine, default_effect=policy_config.default_effect)
        if policy_config.enabled
        else None
    )
    gateway = ToolGateway(sandbox=sandbox, policy=policy_engine, policies=sandbox.policies)
    tool_registry = ToolRegistry.from_yaml(registry_path)
    _LOG.info("tools_loaded", tools=tool_registry.names())
    _warn_if_sandbox_is_permissive(sandbox)

    worker = WorkerProcess.new(
        storage=storage,
        registry=agent_registry,
        gateway=gateway,
        llm_providers=llm_providers,
        tool_registry=tool_registry,
    )
    _LOG.info("worker_started", worker_id=worker.worker_id, dsn=dsn)
    await worker.register()

    stop = asyncio.Event()
    install_shutdown(stop)

    liveness_task = asyncio.create_task(
        run_reaper_when_leader(storage=storage, stop=stop),
        name="impost-liveness",
    )
    heartbeat_task = asyncio.create_task(
        _worker_heartbeat_loop(storage=storage, worker_id=worker.worker_id, stop=stop),
        name="impost-worker-heartbeat",
    )

    try:
        await worker.run_forever(stop)
    finally:
        # liveness + worker-heartbeat share the same stop event, so they are
        # already winding down by the time we reach here. Drain both explicitly
        # so we don't leak the task across storage.close().
        #
        # Every failure mode is contained: ``wait_for`` re-raises whatever the
        # task raised, and letting that escape would abandon the rest of this
        # finally — the second task undrained, the worker row never marked
        # dead (operators then wait out the full heartbeat timeout), and the
        # engine's connection pool leaked.
        for task in (liveness_task, heartbeat_task):
            try:
                await asyncio.wait_for(task, timeout=5.0)
            except TimeoutError:
                _LOG.warning(
                    "background_task_did_not_stop",
                    worker_id=worker.worker_id,
                    task=task.get_name(),
                )
                task.cancel()
            except asyncio.CancelledError:
                _LOG.warning(
                    "background_task_cancelled",
                    worker_id=worker.worker_id,
                    task=task.get_name(),
                )
            except Exception as exc:  # noqa: BLE001
                _LOG.error(
                    "background_task_failed",
                    worker_id=worker.worker_id,
                    task=task.get_name(),
                    error=str(exc),
                    exc_info=exc,
                )
        _LOG.info("worker_stopped", worker_id=worker.worker_id)
        # Explicit dead-write so ``impost admin worker list`` / reclaim sees a
        # cleanly shut-down worker without waiting out the heartbeat timeout.
        # Best-effort: storage may already be torn down by an external kill.
        try:
            await storage.mark_worker_dead(worker_id=worker.worker_id)
        except Exception as exc:  # noqa: BLE001
            _LOG.warning(
                "worker_dead_write_failed",
                worker_id=worker.worker_id,
                error=str(exc),
            )
        await storage.close()


async def _worker_heartbeat_loop(*, storage: IStorage, worker_id: str, stop: asyncio.Event) -> None:
    """Bump the worker's liveness row every ``WORKER_HEARTBEAT_INTERVAL_S`` seconds.

    Advisory only — run reclaim is driven by per-run heartbeats. Runs until
    ``stop.set()``; a missing row (e.g. storage was reset) is logged and
    re-registered on the next tick.
    """
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=WORKER_HEARTBEAT_INTERVAL_S)
        except TimeoutError:
            try:
                ok = await storage.heartbeat_worker(worker_id=worker_id)
                if not ok:
                    _LOG.warning("worker_heartbeat_row_missing", worker_id=worker_id)
            except Exception as exc:  # noqa: BLE001
                _LOG.warning("worker_heartbeat_failed", worker_id=worker_id, error=str(exc))


def _worker_entrypoint(dsn: str, registry_path: str) -> None:
    """multiprocessing.Process target. Args must be picklable so registry_path
    is a str — re-parsed to Path inside."""
    asyncio.run(run_one_worker(dsn=dsn, registry_path=Path(registry_path)))


def spawn_pool(*, n: int, dsn: str, registry_path: Path) -> list[multiprocessing.Process]:
    """Spawn N worker processes. Each runs its own claim/execute loop.

    Uses the ``spawn`` start method explicitly for consistent behavior
    across platforms (Linux defaults to ``fork`` which inherits unsafe
    parent state — file descriptors, OpenSSL contexts, asyncio loop
    state; macOS/Windows default to ``spawn``).

    Returns the started Process handles so the caller can join/terminate
    them. Caller MUST p.join() (or p.terminate()) each returned process.
    Each process gets its own asyncio loop, storage connection pool,
    and signal handlers.
    """
    ctx = multiprocessing.get_context("spawn")
    # ctx.Process returns SpawnProcess, which is a subclass of
    # multiprocessing.Process — cast keeps the public API stable.
    procs = [
        ctx.Process(
            target=_worker_entrypoint,
            args=(dsn, str(registry_path)),
            name=f"impost-worker-{i}",
        )
        for i in range(n)
    ]
    for p in procs:
        p.start()
    _LOG.info("pool_spawned", n=n)
    return cast("list[multiprocessing.Process]", procs)
