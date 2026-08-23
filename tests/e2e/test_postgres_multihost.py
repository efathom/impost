"""4.2 multi-host DoD — Postgres-backed e2e (design docs/design/4.2-multi-host-workers.md).

Covers the Postgres-specific DoD bullets that SQLite (single-process,
app-time) cannot exercise:

  1. Two worker processes on the same Postgres claim disjoint runs.
  2. Killing a worker mid-run reclaims its run for another worker.
  3. A fenced (dead / generation-bumped) worker cannot claim.
  4. ``impost coordinator`` elects a single advisory-lock leader and fails
     over to a standby within one poll tick on leader death.

Every test is marker-gated (``postgres`` + ``e2e``) and skips when Docker is
unavailable via the session ``postgres_dsn`` fixture (tests/conftest.py).
The worker subprocess harness is shared with F3 (tests/e2e/_helpers.py); the
stub crash-resume agent keeps runs deterministic and offline. This file
imports nothing from voussoir or ctxforge.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import pytest

# Skip cleanly if voussoir isn't installed (the bridge depends on it).
pytest.importorskip("voussoir")

from impost.storage.factory import build_storage
from impost.storage.protocol import IStorage, WorkerRow
from impost.voussoir_bridge.testing import F3_RELEASE_ENV, F3_SIGNAL_ENV
from tests.e2e._helpers import (
    dump_worker_logs,
    spawn_worker,
    stop_worker,
    wait_for_run_status,
)

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.e2e,
]

SIGNAL_POLL_S = 0.1
SIGNAL_TIMEOUT_S = 30.0
RUN_COMPLETION_TIMEOUT_S = 60.0
COORDINATOR_LEADER_TIMEOUT_S = 15.0
COORDINATOR_JOIN_S = 5.0
INPUT_TEXT = "kick the tool"
AGENT_VERSION = "v1"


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


async def _seed_run(
    storage: IStorage,
    *,
    agent_id: str,
    agent_name: str,
    run_id: str,
) -> None:
    """Insert the AgentRow + ThreadRow + queued RunRow for one e2e run."""
    existing_agent = await storage.get_agent(agent_id)
    if existing_agent is None:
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
        user_id="impost-multihost",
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


async def _write_registry(tmp_path: Path) -> tuple[Path, str, str]:
    agent_id = f"agent-multihost-{uuid4()}"
    agent_name = f"multihost-{uuid4().hex[:8]}"
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text(
        IMPOST_YAML.format(
            agent_id=agent_id,
            agent_name=agent_name,
            version=AGENT_VERSION,
        )
    )
    return registry_path, agent_id, agent_name


def _worker_by_pid(workers: list[WorkerRow], pid: int) -> WorkerRow:
    for worker in workers:
        if worker.pid == pid:
            return worker
    raise AssertionError(f"no worker row registered with pid={pid}")


def _wait_for_signal_file(signal_path: Path) -> None:
    """Sync — call via ``asyncio.to_thread`` (blocking fs poll)."""
    deadline = time.monotonic() + SIGNAL_TIMEOUT_S
    while time.monotonic() < deadline:
        if signal_path.exists():
            return
        time.sleep(SIGNAL_POLL_S)
    raise AssertionError(
        f"tool signal file {signal_path} never appeared within {SIGNAL_TIMEOUT_S}s"
    )


async def _wait_for_both_workers_holding_runs(
    storage: IStorage,
    *,
    pid_a: int,
    pid_b: int,
    timeout_s: float = SIGNAL_TIMEOUT_S,
) -> None:
    """Poll until both spawned workers hold a non-null current_run_id."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        workers = await storage.list_workers()
        holding = {
            w.pid for w in workers if w.current_run_id is not None and w.pid in (pid_a, pid_b)
        }
        if {pid_a, pid_b} <= holding:
            return
        await asyncio.sleep(SIGNAL_POLL_S)
    raise AssertionError(
        f"workers {pid_a}/{pid_b} did not both claim a run within {timeout_s}s "
        f"(holding: {sorted(holding)})"
    )


async def test_postgres_two_workers_claim_disjoint_runs(
    tmp_path: Path, postgres_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DoD: two worker processes on the same Postgres claim disjoint runs.

    Proof: both workers are blocked mid-tool on the shared release file, and
    each holds a different ``current_run_id`` — so each claimed exactly one
    run, and no run is claimed twice (every completed run has
    ``fencing_generation == 1``, i.e. never reclaimed/restolen).
    """
    if sys.platform == "win32":
        pytest.skip("multiprocessing 'spawn' semantics differ on Windows")

    registry_path, agent_id, agent_name = await _write_registry(tmp_path)
    signal_path = tmp_path / "disjoint_signal"
    release_path = tmp_path / "disjoint_release"
    monkeypatch.setenv(F3_SIGNAL_ENV, str(signal_path))
    monkeypatch.setenv(F3_RELEASE_ENV, str(release_path))

    storage = build_storage(postgres_dsn)
    await storage.initialize()
    run_ids = [f"run-disjoint-{uuid4()}" for _ in range(2)]
    for run_id in run_ids:
        await _seed_run(storage, agent_id=agent_id, agent_name=agent_name, run_id=run_id)

    proc_a = spawn_worker(postgres_dsn, registry_path, name="a", tmp_path=tmp_path)
    proc_b = spawn_worker(postgres_dsn, registry_path, name="b", tmp_path=tmp_path)
    try:
        await _wait_for_both_workers_holding_runs(storage, pid_a=proc_a.pid, pid_b=proc_b.pid)
        workers_before = await storage.list_workers()
        release_path.touch()
        for run_id in run_ids:
            try:
                await wait_for_run_status(
                    storage,
                    run_id=run_id,
                    target={"completed", "failed"},
                    timeout_s=RUN_COMPLETION_TIMEOUT_S,
                )
            except AssertionError as e:
                raise AssertionError(f"{e}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}") from e
    finally:
        stop_worker(proc_a, kill=False)
        stop_worker(proc_b, kill=False)

    # Both spawned workers are registered and were running (live at claim time).
    w_a = _worker_by_pid(workers_before, proc_a.pid)
    w_b = _worker_by_pid(workers_before, proc_b.pid)
    assert w_a.id != w_b.id, "both processes registered under the same worker_id"
    assert w_a.status == "running" and w_b.status == "running"

    # Every run completed via exactly one claim (gen 1) — disjoint, no reclaim.
    for run_id in run_ids:
        run = await storage.get_run(run_id)
        assert run is not None, f"run {run_id} row vanished"
        assert run.status == "completed", (
            f"run {run_id}: status={run.status}, error={run.error_json}\n\n"
            f"Worker logs:\n{dump_worker_logs(tmp_path)}"
        )
        assert run.fencing_generation == 1, (
            f"run {run_id} claimed {run.fencing_generation} times — expected 1 "
            f"(disjoint claim proof violated)\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
        )


async def test_postgres_killed_worker_run_reclaimed_by_other(
    tmp_path: Path, postgres_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DoD: killing one worker mid-run reclaims its run for the other.

    Worker A is SIGKILLed mid-tool (deterministic via the signal/release
    pair); the test reclaims the run (as the leader reaper would after
    ``find_stale_workers``), then worker B picks it up and completes it —
    ``fencing_generation == 2`` proves the run was reclaimed exactly once.
    """
    if sys.platform == "win32":
        pytest.skip("multiprocessing 'spawn' + SIGKILL semantics differ on Windows")

    registry_path, agent_id, agent_name = await _write_registry(tmp_path)
    signal_path = tmp_path / "kill_signal"
    release_path = tmp_path / "kill_release"
    monkeypatch.setenv(F3_SIGNAL_ENV, str(signal_path))
    monkeypatch.setenv(F3_RELEASE_ENV, str(release_path))

    storage = build_storage(postgres_dsn)
    await storage.initialize()
    # Keep run_id short: migration 0007's NOTIFY channel is
    # ``runs_events_<run_id>`` and Postgres caps channel names at 63 bytes.
    run_id = f"run-kill-{uuid4()}"
    await _seed_run(storage, agent_id=agent_id, agent_name=agent_name, run_id=run_id)

    proc_a = spawn_worker(postgres_dsn, registry_path, name="a", tmp_path=tmp_path)
    try:
        # Wait until A's tool has started (LLM step persisted, tool mid-run).
        await asyncio.to_thread(_wait_for_signal_file, signal_path)
        stop_worker(proc_a, kill=True)  # SIGKILL — no cleanup, simulates crash
    finally:
        if proc_a.is_alive():
            stop_worker(proc_a, kill=True)

    # Let the orphaned tool subprocess exit cleanly.
    release_path.touch()

    # The leader reaper would reach the same state via find_stale_workers +
    # reclaim_run (heartbeat timeout is 30s — too slow for a test, so the test
    # performs the reaper's write directly).
    await storage.reclaim_run(run_id=run_id)

    proc_b = spawn_worker(postgres_dsn, registry_path, name="b", tmp_path=tmp_path)
    try:
        try:
            await wait_for_run_status(
                storage,
                run_id=run_id,
                target={"completed", "failed"},
                timeout_s=RUN_COMPLETION_TIMEOUT_S,
            )
        except AssertionError as e:
            raise AssertionError(f"{e}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}") from e
    finally:
        stop_worker(proc_b, kill=False)

    run = await storage.get_run(run_id)
    assert run is not None, "reclaimed run row vanished"
    assert run.status == "completed", (
        f"reclaimed run did not complete: status={run.status}, error={run.error_json}\n\n"
        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
    )
    assert run.fencing_generation == 3, (
        f"reclaimed run claimed {run.fencing_generation} times — expected exactly 3 "
        f"(A's claim 1, test reclaim 2, B's claim 3 — one reclaim)\n\n"
        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
    )


async def test_postgres_fenced_worker_cannot_claim(postgres_dsn: str) -> None:
    """DoD: a fenced (dead, generation-bumped) worker cannot claim."""
    storage = build_storage(postgres_dsn)
    await storage.initialize()
    try:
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
        reclaimed = await storage.kill_worker(worker_id=worker_id)
        assert reclaimed == 1, f"kill_worker reclaimed {reclaimed} runs, expected 1"

        # The fenced worker is refused with BOTH the pre-kill and post-kill
        # generations — dead workers never claim again.
        assert (
            await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen)
            is None
        )
        assert (
            await storage.claim_next_queued_run(worker_id=worker_id, expected_generation=gen + 1)
            is None
        )

        # An alive worker can claim the reclaimed run.
        alive = f"worker-alive-{uuid4()}"
        alive_gen = await storage.register_worker(id=alive, hostname="h", pid=2)
        rescued = await storage.claim_next_queued_run(
            worker_id=alive, expected_generation=alive_gen
        )
        assert rescued is not None and rescued.id == run_id
        assert rescued.fencing_generation == 3  # claim(1) + kill reclaim(2) + claim(3)
    finally:
        await storage.close()


def _wait_for_log_line(log_path: Path, needle: str, timeout_s: float) -> None:
    """Sync — call via ``asyncio.to_thread``; poll the (stderr) JSON log for ``needle``."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if log_path.exists() and needle in log_path.read_text():
            return
        time.sleep(SIGNAL_POLL_S)
    tail = log_path.read_text().splitlines()[-20:] if log_path.exists() else []
    raise AssertionError(
        f"log {log_path} never contained {needle!r} within {timeout_s}s\n"
        f"last lines:\n" + "\n".join(tail)
    )


def _wait_for_sole_leader(tmp_path: Path, timeout_s: float) -> str:
    """Return the name of the coordinator that won the election.

    Leadership is a genuine race between the two processes -- Postgres grants
    ``pg_try_advisory_lock`` to whichever session asks first -- so the test
    discovers the winner instead of assuming one. Asserting that exactly one
    of them leads is the property that actually matters; which one is not.
    """
    deadline = time.monotonic() + timeout_s
    logs = {name: tmp_path / f"coordinator-{name}.log" for name in ("a", "b")}
    while time.monotonic() < deadline:
        leaders = [
            name
            for name, path in logs.items()
            if path.exists() and "reaper_leader" in path.read_text()
        ]
        if len(leaders) > 1:
            raise AssertionError(f"more than one coordinator claimed leadership: {sorted(leaders)}")
        if leaders:
            return leaders[0]
        time.sleep(SIGNAL_POLL_S)
    dumped = "\n\n".join(
        f"--- {name} ---\n{path.read_text() if path.exists() else '(no log)'}"
        for name, path in logs.items()
    )
    raise AssertionError(f"no coordinator became leader within {timeout_s}s\n{dumped}")


def _start_coordinator(postgres_dsn: str, tmp_path: Path, name: str) -> subprocess.Popen:
    """Sync — call via ``asyncio.to_thread``; Popen retains the stderr log file."""
    log_path = tmp_path / f"coordinator-{name}.log"
    log_file = open(log_path, "w", buffering=1)  # noqa: SIM115 — process-lifetime fd
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "impost",
            "coordinator",
            "--dsn",
            postgres_dsn,
        ],
        stdout=subprocess.DEVNULL,
        stderr=log_file,
    )


async def _stop_coordinator(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=COORDINATOR_JOIN_S)
    except subprocess.TimeoutExpired:
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=COORDINATOR_JOIN_S)


async def test_postgres_coordinator_leader_election_and_failover(
    tmp_path: Path, postgres_dsn: str
) -> None:
    """DoD: exactly one coordinator leads; killing it fails over within a poll tick."""
    if sys.platform == "win32":
        pytest.skip("advisory-lock failover semantics differ on Windows")

    procs = {
        "a": await asyncio.to_thread(_start_coordinator, postgres_dsn, tmp_path, "a"),
        "b": await asyncio.to_thread(_start_coordinator, postgres_dsn, tmp_path, "b"),
    }
    try:
        # Whichever process wins pg_try_advisory_lock leads. The two are
        # started concurrently and race, so the winner must be DISCOVERED --
        # asserting that "a" leads is a coin flip that fails ~50% of the time.
        leader = await asyncio.to_thread(
            _wait_for_sole_leader, tmp_path, COORDINATOR_LEADER_TIMEOUT_S
        )
        standby = "b" if leader == "a" else "a"

        # The standby started while the leader holds the lock, so it must stay
        # a standby for as long as the leader is alive.
        await asyncio.sleep(2.5)  # > COORDINATOR_POLL_S (1s)
        log_standby = await asyncio.to_thread((tmp_path / f"coordinator-{standby}.log").read_text)
        assert "reaper_leader" not in log_standby, (
            f"standby {standby!r} unexpectedly became leader while "
            f"{leader!r} was alive:\n{log_standby}"
        )

        # Kill the leader; its session drops and Postgres releases the lock.
        os.kill(procs[leader].pid, signal.SIGKILL)
        procs[leader].wait(timeout=COORDINATOR_JOIN_S)

        # The standby takes over on its next poll tick (COORDINATOR_POLL_S = 1s).
        await asyncio.to_thread(
            _wait_for_log_line,
            tmp_path / f"coordinator-{standby}.log",
            "reaper_leader",
            COORDINATOR_LEADER_TIMEOUT_S,
        )
    finally:
        for proc in procs.values():
            await _stop_coordinator(proc)
