"""Worker pool — spawns N WorkerProcess instances + waits for shutdown (impost C6)."""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import multiprocessing
import os
from pathlib import Path
from typing import cast

import structlog

from impost.coordinator.lease import run_reaper_when_leader
from impost.llm.registry import LLMProviderRegistry
from impost.logging_setup import configure_logging
from impost.observability.otel import flush_and_shutdown_otel
from impost.policy.cache import PolicyCache
from impost.policy.config import load_policy_config
from impost.policy.registry import build_engine
from impost.storage.factory import build_storage, redact_dsn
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
    worker: WorkerProcess | None = None
    liveness_task: asyncio.Task[None] | None = None
    heartbeat_task: asyncio.Task[None] | None = None
    policy_cache: PolicyCache | None = None
    llm_providers: LLMProviderRegistry | None = None
    stop = asyncio.Event()
    try:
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
        if policy_config.enabled:
            policy_engine = build_engine(
                policy_config.engine, default_effect=policy_config.default_effect
            )
            policy_cache = PolicyCache(storage=storage, engine=policy_engine, config=policy_config)
            await policy_cache.start()
        gateway = ToolGateway(sandbox=sandbox, policy=policy_cache, policies=sandbox.policies)
        tool_registry = ToolRegistry.from_yaml(registry_path)
        # Import tool modules so any @compensator decorators register in the
        # worker process's saga registry before runs begin executing.
        for tool_name in tool_registry.names():
            spec = tool_registry.lookup(tool_name)
            try:
                importlib.import_module(spec.module)
            except Exception as imp_exc:  # noqa: BLE001
                _LOG.warning(
                    "tool_module_import_failed",
                    tool=tool_name,
                    module=spec.module,
                    error=str(imp_exc),
                )
        _LOG.info("tools_loaded", tools=tool_registry.names())
        _warn_if_sandbox_is_permissive(sandbox)

        worker = WorkerProcess.new(
            storage=storage,
            registry=agent_registry,
            gateway=gateway,
            llm_providers=llm_providers,
            tool_registry=tool_registry,
        )
        _LOG.info("worker_started", worker_id=worker.worker_id, dsn=redact_dsn(dsn))
        await worker.register()

        install_shutdown(stop)

        liveness_task = asyncio.create_task(
            run_reaper_when_leader(storage=storage, stop=stop, gateway=gateway),
            name="impost-liveness",
        )
        heartbeat_task = asyncio.create_task(
            _worker_heartbeat_loop(
                storage=storage,
                worker_id=worker.worker_id,
                expected_generation=worker.worker_generation,
                stop=stop,
            ),
            name="impost-worker-heartbeat",
        )

        await worker.run_forever(stop)
    finally:
        # Ensure background loops are signalled even if run_forever exited on an
        # unexpected exception rather than SIGTERM.
        stop.set()
        for task in (t for t in (liveness_task, heartbeat_task) if t is not None):
            try:
                await asyncio.wait_for(task, timeout=5.0)
            except TimeoutError:
                _LOG.warning(
                    "background_task_did_not_stop",
                    worker_id=worker.worker_id if worker is not None else None,
                    task=task.get_name(),
                )
                task.cancel()
                with contextlib.suppress(TimeoutError, asyncio.CancelledError, Exception):
                    await asyncio.wait_for(task, timeout=2.0)
            except asyncio.CancelledError:
                _LOG.warning(
                    "background_task_cancelled",
                    worker_id=worker.worker_id if worker is not None else None,
                    task=task.get_name(),
                )
            except Exception as exc:  # noqa: BLE001
                _LOG.error(
                    "background_task_failed",
                    worker_id=worker.worker_id if worker is not None else None,
                    task=task.get_name(),
                    error=str(exc),
                    exc_info=exc,
                )
        if worker is not None:
            _LOG.info("worker_stopped", worker_id=worker.worker_id)
            try:
                await storage.mark_worker_dead(worker_id=worker.worker_id)
            except Exception as exc:  # noqa: BLE001
                _LOG.warning(
                    "worker_dead_write_failed",
                    worker_id=worker.worker_id,
                    error=str(exc),
                )
        if policy_cache is not None:
            try:
                await policy_cache.stop()
            except Exception as exc:  # noqa: BLE001
                _LOG.warning("policy_cache_stop_failed", error=str(exc))
        if llm_providers is not None:
            try:
                await llm_providers.aclose()
            except Exception as exc:  # noqa: BLE001
                _LOG.warning("llm_providers_close_failed", error=str(exc))
        await storage.close()
        flush_and_shutdown_otel()


async def _worker_heartbeat_loop(
    *,
    storage: IStorage,
    worker_id: str,
    stop: asyncio.Event,
    expected_generation: int | None = None,
) -> None:
    """Bump the worker's liveness row every ``WORKER_HEARTBEAT_INTERVAL_S`` seconds.

    Passes ``expected_generation`` when provided so an operator ``kill_worker``
    cannot be undone by a heartbeat: on a fencing mismatch (``ok is False``),
    this loop sets ``stop`` so the killed worker exits cleanly.
    """
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=WORKER_HEARTBEAT_INTERVAL_S)
        except TimeoutError:
            try:
                ok = await storage.heartbeat_worker(
                    worker_id=worker_id, expected_generation=expected_generation
                )
                if not ok:
                    _LOG.warning(
                        "worker_heartbeat_rejected_stopping",
                        worker_id=worker_id,
                        expected_generation=expected_generation,
                    )
                    stop.set()
                    return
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
