#!/usr/bin/env python3
"""Local distributed end-to-end driver for impost, on a real Postgres.

Spins up a disposable Postgres (testcontainers) — or uses an external one via
``IMPOST_TEST_POSTGRES_DSN`` — applies Alembic migrations, then exercises the
multi-host DoD (docs/design/4.2-multi-host-workers.md) with real worker and
coordinator subprocesses:

  1. two_workers_disjoint_claims  — two workers claim disjoint runs.
  2. killed_worker_run_reclaimed  — SIGKILL mid-run; the run is reclaimed and
     completed by another worker (fencing_generation proves one reclaim).
  3. fenced_worker_cannot_claim   — a dead / generation-bumped worker cannot
     claim; an alive worker rescues the run.
  4. coordinator_leader_failover  — exactly one coordinator leads; killing it
     fails over to the standby within one poll tick.

Runs are deterministic and offline via the F3 crash-resume stub agent. Each
scenario prints PASS/FAIL with timing; the script exits non-zero if any fail.

Under Colima (and other rootless Docker daemons) testcontainers' Ryuk reaper
can't mount the Docker socket, so it's disabled here by default; point
``TESTCONTAINERS_RYUK_DISABLED`` at anything truthy to override that choice.

Usage:
    python scripts/distributed_e2e.py [--keep] [--filter NAME]

Env:
    IMPOST_TEST_POSTGRES_DSN   external Postgres DSN to test against instead
                               of a testcontainers container (migrated to head).
    TESTCONTAINERS_RYUK_DISABLED   set truthy to run testcontainers without Ryuk.
"""

from __future__ import annotations

import argparse
import asyncio
import multiprocessing
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

POLL_S = 0.1
SIGNAL_TIMEOUT_S = 30.0
RUN_COMPLETION_TIMEOUT_S = 60.0
COORDINATOR_LEADER_TIMEOUT_S = 15.0
COORDINATOR_JOIN_S = 5.0
WORKER_JOIN_S = 5.0
LOG_TAIL_LINES = 50

INPUT_TEXT = "kick the tool"
AGENT_VERSION = "v1"

F3_SIGNAL_ENV = "IMPOST_F3_SIGNAL_PATH"
F3_RELEASE_ENV = "IMPOST_F3_RELEASE_PATH"


# ---------------------------------------------------------------------------
# Subprocess harness (mirrors tests/e2e/_helpers.py, kept self-contained so
# this driver has no dependency on the pytest tree).
# ---------------------------------------------------------------------------


def entrypoint_with_log(dsn: str, registry_path: str, log_path: str) -> None:
    """Picklable worker shim — redirect stdout/stderr to log_path, then run.

    Must live at module top level so multiprocessing 'spawn' can re-import +
    pickle it. Line-buffered so a crashing worker still flushes diagnostics.
    """
    log = open(log_path, "w", buffering=1)  # noqa: SIM115 — process-lifetime fd
    sys.stdout = log
    sys.stderr = log
    from impost.worker.pool import _worker_entrypoint

    _worker_entrypoint(dsn, registry_path)


def spawn_worker(
    dsn: str,
    registry_path: Path,
    *,
    name: str,
    work_dir: Path,
) -> multiprocessing.Process:
    """Spawn a worker subprocess, capturing output to ``work_dir/worker-{name}.log``."""
    log_path = work_dir / f"worker-{name}.log"
    ctx = multiprocessing.get_context("spawn")
    proc = ctx.Process(
        target=entrypoint_with_log,
        args=(dsn, str(registry_path), str(log_path)),
        name=f"impost-distributed-worker-{name}",
    )
    proc.start()
    return proc


def stop_worker(proc: multiprocessing.Process, *, kill: bool) -> None:
    """Terminate (SIGTERM) or SIGKILL a worker and reap it."""
    if not proc.is_alive():
        return
    if kill:
        os.kill(proc.pid, signal.SIGKILL)
    else:
        proc.terminate()
    proc.join(timeout=WORKER_JOIN_S)
    if proc.is_alive():
        proc.kill()
        proc.join(timeout=WORKER_JOIN_S)


def start_coordinator(dsn: str, work_dir: Path, name: str) -> subprocess.Popen:
    """Start ``impost coordinator``, capturing its JSON (stderr) log."""
    log_path = work_dir / f"coordinator-{name}.log"
    log_file = open(log_path, "w", buffering=1)  # noqa: SIM115 — process-lifetime fd
    return subprocess.Popen(
        [sys.executable, "-m", "impost", "coordinator", "--dsn", dsn],
        stdout=subprocess.DEVNULL,
        stderr=log_file,
    )


def stop_coordinator(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=COORDINATOR_JOIN_S)
    except subprocess.TimeoutExpired:
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=COORDINATOR_JOIN_S)


async def wait_for_run_status(
    storage: Any,
    *,
    run_id: str,
    target: set[str],
    timeout_s: float,
) -> str:
    """Poll ``storage.get_run`` until ``status`` is in ``target``; return it."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        run = await storage.get_run(run_id)
        if run is not None and run.status in target:
            return run.status
        await asyncio.sleep(POLL_S)
    run = await storage.get_run(run_id)
    raise AssertionError(
        f"run {run_id} did not reach {target} within {timeout_s}s "
        f"(last status: {run.status if run else '<missing>'})"
    )


def wait_for_signal_file(signal_path: Path) -> None:
    """Sync — block until the F3 tool signal file appears (call via to_thread)."""
    deadline = time.monotonic() + SIGNAL_TIMEOUT_S
    while time.monotonic() < deadline:
        if signal_path.exists():
            return
        time.sleep(POLL_S)
    raise AssertionError(
        f"tool signal file {signal_path} never appeared within {SIGNAL_TIMEOUT_S}s"
    )


def wait_for_log_line(log_path: Path, needle: str, timeout_s: float) -> None:
    """Sync — poll a JSON stderr log for ``needle`` (call via to_thread)."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if log_path.exists() and needle in log_path.read_text():
            return
        time.sleep(POLL_S)
    tail = log_path.read_text().splitlines()[-LOG_TAIL_LINES:] if log_path.exists() else []
    raise AssertionError(
        f"log {log_path} never contained {needle!r} within {timeout_s}s\n"
        f"last lines:\n" + "\n".join(tail)
    )


def dump_logs(work_dir: Path) -> str:
    """Tail every worker-/coordinator-*.log in work_dir (for failure reports)."""
    chunks: list[str] = []
    worker_logs = sorted(work_dir.glob("worker-*.log"))
    coordinator_logs = sorted(work_dir.glob("coordinator-*.log"))
    for log_file in worker_logs + coordinator_logs:
        try:
            lines = log_file.read_text().splitlines()
        except OSError as exc:
            chunks.append(f"--- {log_file.name} (read failed: {exc}) ---")
            continue
        tail = lines[-LOG_TAIL_LINES:]
        chunks.append(f"--- {log_file.name} (last {len(tail)} lines) ---")
        chunks.extend(tail)
    return "\n".join(chunks) if chunks else "(no logs found)"


# ---------------------------------------------------------------------------
# Postgres bootstrap + seeding
# ---------------------------------------------------------------------------


def to_asyncpg_dsn(dsn: str) -> str:
    """Rewrite any ``postgres[:driver]://`` variant to ``postgresql+asyncpg://``."""
    return re.sub(r"^postgres(?:ql)?(?:\+\w+)?://", "postgresql+asyncpg://", dsn, count=1)


def apply_migrations(dsn: str) -> None:
    """Run alembic to head against *dsn* on a thread (env.py calls asyncio.run)."""
    failure: list[BaseException] = []

    def _target() -> None:
        try:
            from alembic import command as alembic_command

            from impost.cli.db import _build_config, _resolve_alembic_ini

            cfg = _build_config(dsn=dsn, ini_path=_resolve_alembic_ini(None))
            alembic_command.upgrade(cfg, "head")
        except BaseException as exc:  # noqa: BLE001 — re-raised on the caller thread
            failure.append(exc)

    thread = threading.Thread(target=_target)
    thread.start()
    thread.join()
    if failure:
        raise failure[0]


def boot_postgres() -> str:
    """Start a testcontainers Postgres, apply migrations, return the asyncpg DSN."""
    override = os.environ.get("IMPOST_TEST_POSTGRES_DSN")
    if override:
        dsn = to_asyncpg_dsn(override)
        apply_migrations(dsn)
        return dsn

    os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")  # Colima compat
    try:
        from testcontainers.community.postgres import PostgresContainer
    except ImportError as exc:
        raise SystemExit(
            f"testcontainers[postgres] not installed (pip install -e '.[dev]'): {exc}"
        ) from exc

    postgres = PostgresContainer("postgres:16-alpine")
    postgres.start()
    dsn = to_asyncpg_dsn(postgres.get_connection_url())
    try:
        apply_migrations(dsn)
    except BaseException:
        postgres.stop()
        raise
    _REGISTRY["postgres"] = postgres
    return dsn


_REGISTRY: dict[str, Any] = {}


IMPOST_YAML = """\
llm_providers:
  - name: stub-token
    factory: "impost.voussoir_bridge.testing:make_stub_token_llm"

agents:
  - id: {agent_id}
    name: {agent_name}
    entry_point: "impost.voussoir_bridge.testing:make_crash_resume_agent"
    version: {version}
    llm_provider: stub-token
"""


def write_registry(work_dir: Path) -> tuple[Path, str, str]:
    """Write the stub crash-resume agent registry; return (path, agent_id, agent_name)."""
    agent_id = f"agent-distributed-{uuid4()}"
    agent_name = f"distributed-{uuid4().hex[:8]}"
    registry_path = work_dir / "impost.yaml"
    registry_path.write_text(
        IMPOST_YAML.format(agent_id=agent_id, agent_name=agent_name, version=AGENT_VERSION)
    )
    return registry_path, agent_id, agent_name


async def seed_run(storage: Any, *, agent_id: str, agent_name: str) -> str:
    """Insert one queued run for the crash-resume agent; return its (short) id.

    Keep the id short: migration 0007's NOTIFY channel is
    ``runs_events_<run_id>`` and Postgres caps channel names at 63 bytes.
    """
    run_id = f"run-{uuid4().hex}"
    if await storage.get_agent(agent_id) is None:
        await storage.create_agent(
            id=agent_id,
            name=agent_name,
            entry_point="impost.voussoir_bridge.testing:make_crash_resume_agent",
            version=AGENT_VERSION,
            config_path=None,
        )
    await storage.create_thread(
        id=f"thread-{run_id}",
        agent_id=agent_id,
        user_id="impost-distributed",
        principal=None,
        metadata={},
    )
    await storage.create_run(
        id=run_id,
        thread_id=f"thread-{run_id}",
        agent_id=agent_id,
        agent_version_pin=AGENT_VERSION,
        input={"input": INPUT_TEXT},
        idempotency_key=None,
    )
    return run_id


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

ScenarioFn = Callable[[Any, str, Path], Awaitable[None]]


@dataclass
class Scenario:
    name: str
    run: ScenarioFn


async def two_workers_disjoint_claims(storage: Any, dsn: str, work_dir: Path) -> None:
    registry_path, agent_id, agent_name = write_registry(work_dir)
    signal_path = work_dir / "disjoint_signal"
    release_path = work_dir / "disjoint_release"
    os.environ[F3_SIGNAL_ENV] = str(signal_path)
    os.environ[F3_RELEASE_ENV] = str(release_path)

    run_ids = [await seed_run(storage, agent_id=agent_id, agent_name=agent_name) for _ in range(2)]

    proc_a = await asyncio.to_thread(spawn_worker, dsn, registry_path, name="a", work_dir=work_dir)
    proc_b = await asyncio.to_thread(spawn_worker, dsn, registry_path, name="b", work_dir=work_dir)
    try:
        await _wait_for_both_workers_holding_runs(storage, pid_a=proc_a.pid, pid_b=proc_b.pid)
        workers_before = await storage.list_workers()
        release_path.touch()
        for run_id in run_ids:
            await wait_for_run_status(
                storage,
                run_id=run_id,
                target={"completed", "failed"},
                timeout_s=RUN_COMPLETION_TIMEOUT_S,
            )
    finally:
        await asyncio.to_thread(stop_worker, proc_a, kill=False)
        await asyncio.to_thread(stop_worker, proc_b, kill=False)

    w_a = next(w for w in workers_before if w.pid == proc_a.pid)
    w_b = next(w for w in workers_before if w.pid == proc_b.pid)
    assert w_a.id != w_b.id, "both processes registered under the same worker_id"
    for run_id in run_ids:
        run = await storage.get_run(run_id)
        assert run is not None and run.status == "completed", (
            f"run {run_id}: status={run.status if run else '<missing>'}, "
            f"error={run.error_json if run else None}"
        )
        assert run.fencing_generation == 1, (
            f"run {run_id} claimed {run.fencing_generation} times — expected 1 "
            f"(disjoint claim proof violated)"
        )


async def _wait_for_both_workers_holding_runs(
    storage: Any, *, pid_a: int, pid_b: int, timeout_s: float = SIGNAL_TIMEOUT_S
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        workers = await storage.list_workers()
        holding = {
            w.pid for w in workers if w.current_run_id is not None and w.pid in (pid_a, pid_b)
        }
        if {pid_a, pid_b} <= holding:
            return
        await asyncio.sleep(POLL_S)
    raise AssertionError(f"workers {pid_a}/{pid_b} did not both claim a run within {timeout_s}s")


async def killed_worker_run_reclaimed(storage: Any, dsn: str, work_dir: Path) -> None:
    registry_path, agent_id, agent_name = write_registry(work_dir)
    signal_path = work_dir / "kill_signal"
    release_path = work_dir / "kill_release"
    os.environ[F3_SIGNAL_ENV] = str(signal_path)
    os.environ[F3_RELEASE_ENV] = str(release_path)

    run_id = await seed_run(storage, agent_id=agent_id, agent_name=agent_name)

    proc_a = await asyncio.to_thread(spawn_worker, dsn, registry_path, name="a", work_dir=work_dir)
    try:
        # Wait until A's tool has started (LLM step persisted, tool mid-run).
        await asyncio.to_thread(wait_for_signal_file, signal_path)
        await asyncio.to_thread(stop_worker, proc_a, kill=True)  # SIGKILL — simulates a crash
    finally:
        if proc_a.is_alive():
            await asyncio.to_thread(stop_worker, proc_a, kill=True)

    # Let the orphaned tool subprocess exit cleanly.
    release_path.touch()

    # The leader reaper would reach this via find_stale_workers + reclaim_run
    # (heartbeat timeout is 30s — too slow here, so perform the write directly).
    await storage.reclaim_run(run_id=run_id)

    proc_b = await asyncio.to_thread(spawn_worker, dsn, registry_path, name="b", work_dir=work_dir)
    try:
        await wait_for_run_status(
            storage,
            run_id=run_id,
            target={"completed", "failed"},
            timeout_s=RUN_COMPLETION_TIMEOUT_S,
        )
    finally:
        await asyncio.to_thread(stop_worker, proc_b, kill=False)

    run = await storage.get_run(run_id)
    assert run is not None and run.status == "completed", (
        f"reclaimed run did not complete: status={run.status if run else '<missing>'}, "
        f"error={run.error_json if run else None}"
    )
    assert run.fencing_generation == 3, (
        f"reclaimed run claimed {run.fencing_generation} times — expected exactly 3 "
        f"(A's claim 1, test reclaim 2, B's claim 3 — one reclaim)"
    )


async def fenced_worker_cannot_claim(storage: Any, dsn: str, work_dir: Path) -> None:
    agent_id = f"agent-fence-{uuid4()}"
    thread_id = f"thread-fence-{uuid4()}"
    run_id = f"run-fence-{uuid4()}"
    await storage.create_agent(
        id=agent_id, name="fence", entry_point="x:x", version="v1", config_path=None
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v1",
        input=None,
        idempotency_key=None,
    )

    worker_id = f"worker-fenced-{uuid4()}"
    gen = await storage.register_worker(id=worker_id, hostname="h", pid=1)
    claimed = await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
    assert claimed is not None and claimed.id == run_id

    # Operator kills the worker: status dead, generation bumped, run reclaimed.
    assert await storage.kill_worker(worker_id=worker_id) == 1, "kill_worker reclaimed != 1 run"

    # The fenced worker is refused with BOTH the pre-kill and post-kill
    # generations — dead workers never claim again.
    assert await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen) is None
    assert (
        await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen + 1)
        is None
    )

    # An alive worker can claim the reclaimed run.
    alive = f"worker-alive-{uuid4()}"
    alive_gen = await storage.register_worker(id=alive, hostname="h", pid=2)
    rescued = await storage.claim_next_queued_run(worker_id=alive, expected_generation=alive_gen)
    assert rescued is not None and rescued.id == run_id
    assert rescued.fencing_generation == 3  # claim(1) + kill reclaim(2) + claim(3)


async def coordinator_leader_failover(storage: Any, dsn: str, work_dir: Path) -> None:
    proc_a = await asyncio.to_thread(start_coordinator, dsn, work_dir, "a")
    proc_b = await asyncio.to_thread(start_coordinator, dsn, work_dir, "b")
    try:
        # A is the first to acquire the advisory lock.
        await asyncio.to_thread(
            wait_for_log_line,
            work_dir / "coordinator-a.log",
            "reaper_leader",
            COORDINATOR_LEADER_TIMEOUT_S,
        )

        # B started while A holds the lock, so it must remain a standby.
        await asyncio.sleep(2.5)  # > COORDINATOR_POLL_S (1s)
        log_b = (work_dir / "coordinator-b.log").read_text()
        assert "reaper_leader" not in log_b, f"standby unexpectedly became leader:\n{log_b}"

        # Kill A; its session drops and Postgres releases the advisory lock.
        os.kill(proc_a.pid, signal.SIGKILL)
        proc_a.wait(timeout=COORDINATOR_JOIN_S)

        # B takes over on its next poll tick (COORDINATOR_POLL_S = 1s).
        await asyncio.to_thread(
            wait_for_log_line,
            work_dir / "coordinator-b.log",
            "reaper_leader",
            COORDINATOR_LEADER_TIMEOUT_S,
        )
    finally:
        await asyncio.to_thread(stop_coordinator, proc_a)
        await asyncio.to_thread(stop_coordinator, proc_b)


SCENARIOS: list[Scenario] = [
    Scenario("two_workers_disjoint_claims", two_workers_disjoint_claims),
    Scenario("killed_worker_run_reclaimed", killed_worker_run_reclaimed),
    Scenario("fenced_worker_cannot_claim", fenced_worker_cannot_claim),
    Scenario("coordinator_leader_failover", coordinator_leader_failover),
]


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------


async def _run_scenario(
    scenario: Scenario, storage: Any, dsn: str, work_dir: Path
) -> tuple[bool, float, str]:
    started = time.monotonic()
    try:
        await scenario.run(storage, dsn, work_dir)
        return True, time.monotonic() - started, ""
    except Exception as exc:  # noqa: BLE001 — report any scenario failure
        return False, time.monotonic() - started, f"{exc}\n\nLogs:\n{dump_logs(work_dir)}"


async def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--keep", action="store_true", help="keep the temp work dir on success")
    parser.add_argument(
        "--filter",
        metavar="NAME",
        help="run only scenarios whose name contains NAME",
    )
    args = parser.parse_args()

    if not shutil.which("docker"):
        print("error: docker/colima not found on PATH", file=sys.stderr)
        return 2
    try:
        import voussoir  # noqa: F401

        import impost  # noqa: F401
    except ImportError as exc:
        print(
            f"error: missing runtime dependency (pip install -e '.[voussoir,dev]'): {exc}",
            file=sys.stderr,
        )
        return 2

    print("booting Postgres + migrating to head ...")
    dsn = await asyncio.to_thread(boot_postgres)
    print(f"  dsn: {dsn}")

    from impost.storage.factory import build_storage

    storage = build_storage(dsn)
    await storage.initialize()

    work_dir = Path(tempfile.mkdtemp(prefix="impost-distributed-e2e-"))
    print(f"work dir: {work_dir}")

    selected = [s for s in SCENARIOS if args.filter is None or args.filter in s.name]
    results: list[tuple[str, bool, float, str]] = []
    try:
        for scenario in selected:
            print(f"[RUN ] {scenario.name} ...")
            ok, elapsed, detail = await _run_scenario(scenario, storage, dsn, work_dir)
            results.append((scenario.name, ok, elapsed, detail))
            print(f"  -> {'PASS' if ok else 'FAIL'} ({elapsed:.1f}s)")
    finally:
        await storage.close()
        postgres = _REGISTRY.get("postgres")
        if postgres is not None:
            await asyncio.to_thread(postgres.stop)

    print()
    width = max(len(name) for name, *_ in results)
    for name, ok, elapsed, _detail in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name:<{width}}  ({elapsed:.1f}s)")
    passed = sum(1 for _, ok, *_ in results if ok)
    total = len(results)
    print(f"\n{passed}/{total} scenarios passed")
    for name, ok, _elapsed, detail in results:
        if not ok:
            print(f"\n===== {name} FAILURE =====")
            print(detail)

    if not args.keep:
        shutil.rmtree(work_dir, ignore_errors=True)
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
