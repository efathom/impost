"""Crash + resume preserves LLM cost (impost F3, success criterion #2).

Spec claim under test: when a worker dies AFTER the LLM step has been
recorded to storage but BEFORE the tool step completes, a fresh worker that
picks up the reclaimed run MUST short-circuit the LLM via the replay engine
and re-execute only the unfinished tool. The run's accumulated token totals
on the resumed-and-completed run MUST equal the totals on a baseline
(single-worker, no-crash) run.

Architecture sketch
-------------------
Kill point: K1 — kill worker mid-tool, AFTER the LLM step has completed +
been persisted. The signal-file mechanism is the deterministic kill window:
the tool subprocess touches a signal file at the start of its body and then
blocks polling a release file. The test process polls the signal file; once
it sees the touch, it knows the LLM step has been persisted (it ran before
the tool) and the tool step is mid-execution. It then SIGKILLs the worker.

Resume flow:
  1. Test process directly calls ``storage.reclaim_run`` (bypassing the 30s
     liveness-loop wait) to transition the killed run back to ``queued``.
  2. Test process touches the release file so the dead worker's orphaned
     tool subprocess unblocks + exits (the orphan's broken stdout pipe means
     its result is discarded — only matters for cleanliness).
  3. Test spawns worker2. Worker2 claims the queued run.
  4. The voussoir Agent loop re-runs. ``RuntimeMediatedLLMProvider.chat``
     sees the LLM1 step in the ledger with matching args_hash + status
     'succeeded' — returns the cached ``LLMResponse`` without calling the
     stub. Tool dispatch re-fires (tool step had been ``running``, not
     ``succeeded``). The fresh tool subprocess sees release_path already
     present + returns immediately. LLM2 (end_turn) fires fresh.

Token-cost parity proof:
  baseline total: LLM1.tokens + LLM2.tokens
  resumed total:  (cached LLM1.tokens, same value because cached
                   LLMResponse carries the original input/output tokens)
                  + LLM2.tokens
  → totals match by construction.

Replay-correctness proof:
  The number of ``steps`` rows with ``kind='llm'`` for the resumed run
  must be exactly 2. If replay had failed and the stub had been called
  again for LLM1, ``find_completed_step`` would have short-circuited the
  cache lookup but the path through ``start_step`` would not have created
  a duplicate (the cache hit returns BEFORE start_step). So the proof is
  encoded in the count.

Two factory paths used:
  - ``impost.voussoir_bridge.testing:make_stub_token_llm``  — F3 LLM provider
  - ``impost.voussoir_bridge.testing:make_crash_resume_agent`` — F3 agent

Both live inside ``voussoir_bridge/`` per the framework-decoupling rule;
this test file imports nothing from voussoir or ctxforge.
"""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from uuid import uuid4

import pytest

# Skip cleanly if voussoir isn't installed (the bridge depends on it).
pytest.importorskip("voussoir")

from sqlalchemy import func, select

from impost.storage.factory import build_storage
from impost.storage.models import Step
from impost.storage.protocol import IStorage
from impost.voussoir_bridge.testing import F3_RELEASE_ENV, F3_SIGNAL_ENV
from tests.e2e._helpers import (
    dump_worker_logs,
    make_dsn,
    spawn_worker,
    stop_worker,
    wait_for_run_status,
)

SIGNAL_POLL_S = 0.1
SIGNAL_TIMEOUT_S = 30.0
RUN_COMPLETION_TIMEOUT_S = 30.0
KILL_DRAIN_S = 0.5
INPUT_TEXT = "kick the tool"
AGENT_ID = "agent-crash-resume-v1"
AGENT_NAME = "crash-resume"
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


async def _seed_agent_thread_run(
    storage: IStorage,
    *,
    run_id: str,
    thread_id: str,
) -> None:
    """Insert the AgentRow + ThreadRow + queued RunRow for one e2e run.

    Idempotent on the agent row: if AGENT_ID already exists (baseline run
    previously inserted it), the create_agent call is skipped.
    """
    existing_agent = await storage.get_agent(AGENT_ID)
    if existing_agent is None:
        await storage.create_agent(
            id=AGENT_ID,
            name=AGENT_NAME,
            entry_point="impost.voussoir_bridge.testing:make_crash_resume_agent",
            version=AGENT_VERSION,
            config_path=None,
        )
    await storage.create_thread(
        id=thread_id,
        agent_id=AGENT_ID,
        user_id="impost-f3",
        principal=None,
        metadata={},
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=AGENT_ID,
        agent_version_pin=AGENT_VERSION,
        input={"input": INPUT_TEXT},
        idempotency_key=None,
    )


def _wait_for_signal_file(signal_path: Path, *, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if signal_path.exists():
            return
        time.sleep(SIGNAL_POLL_S)
    raise AssertionError(
        f"tool signal file {signal_path} never appeared within {timeout_s}s — "
        "the worker may have failed to claim or the tool subprocess never started"
    )


async def _count_llm_steps(storage: IStorage, *, run_id: str) -> int:
    """Count succeeded ``steps`` rows with kind='llm' for a given run via raw SQL.

    Read-only inspection — uses the SQLiteStorage internal engine. This is
    deliberately invasive (no public IStorage method enumerates steps),
    since the proof-of-replay assertion needs the raw count.

    Filters to ``status='completed'`` so a future change that records
    failed-and-retried LLM steps as ``status='failed'`` + a fresh successful
    one doesn't spuriously fail the test. The proof we want is "no DUPLICATE
    completed LLM step on resume", not "no extra step rows at all".
    """
    engine = storage._engine  # noqa: SLF001 — test inspection only
    assert engine is not None, "storage not initialized"
    async with engine.connect() as conn:
        result = await conn.execute(
            select(func.count())
            .select_from(Step)
            .where(Step.run_id == run_id)
            .where(Step.kind == "llm")
            .where(Step.status == "completed")
        )
        return int(result.scalar_one())


async def _run_baseline(
    *,
    dsn: str,
    registry_path: Path,
    storage: IStorage,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, int]:
    """Run one end-to-end run with no crash; return ``{tokens_in, tokens_out, llm_steps}``."""
    signal_path = tmp_path / "baseline_signal"
    release_path = tmp_path / "baseline_release"
    # Pre-touch release so the tool returns immediately on first poll —
    # baseline doesn't need the kill window.
    release_path.touch()
    # monkeypatch restores os.environ on test teardown, preventing the env
    # vars from leaking across tests.
    monkeypatch.setenv(F3_SIGNAL_ENV, str(signal_path))
    monkeypatch.setenv(F3_RELEASE_ENV, str(release_path))

    run_id = f"run-baseline-{uuid4()}"
    thread_id = f"thread-baseline-{uuid4()}"
    await _seed_agent_thread_run(storage, run_id=run_id, thread_id=thread_id)

    proc = spawn_worker(dsn, registry_path, name="baseline", tmp_path=tmp_path)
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
        stop_worker(proc, kill=False)

    run = await storage.get_run(run_id)
    if run is None:
        raise AssertionError(
            f"baseline run row vanished\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
        )
    if run.status != "completed":
        raise AssertionError(
            f"baseline did not complete: status={run.status}\n\n"
            f"Worker logs:\n{dump_worker_logs(tmp_path)}"
        )
    assert run.result_json is not None, "baseline result_json missing"
    llm_steps = await _count_llm_steps(storage, run_id=run_id)
    return {
        "tokens_in": int(run.result_json["tokens_in"]),
        "tokens_out": int(run.result_json["tokens_out"]),
        "llm_steps": llm_steps,
    }


async def _run_crash_resume(
    *,
    dsn: str,
    registry_path: Path,
    storage: IStorage,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, int]:
    """Run a crash + resume scenario; return ``{tokens_in, tokens_out, llm_steps}``."""
    signal_path = tmp_path / "crash_signal"
    release_path = tmp_path / "crash_release"
    # monkeypatch restores os.environ on test teardown, preventing the env
    # vars from leaking across tests.
    monkeypatch.setenv(F3_SIGNAL_ENV, str(signal_path))
    monkeypatch.setenv(F3_RELEASE_ENV, str(release_path))

    run_id = f"run-crash-{uuid4()}"
    thread_id = f"thread-crash-{uuid4()}"
    await _seed_agent_thread_run(storage, run_id=run_id, thread_id=thread_id)

    proc1 = spawn_worker(dsn, registry_path, name="crash1", tmp_path=tmp_path)
    # Outer try/finally guarantees release_path.touch() fires no matter what
    # raises between SIGKILL and worker2 spawn — without it, an exception in
    # the await between would leak the orphan tool subprocess for up to
    # F3_TOOL_TIMEOUT_S (60s). Path.touch() is idempotent so the explicit
    # touch in the success path remains correct.
    try:
        try:
            # Wait for the tool subprocess to touch the signal file. By the
            # time this fires, the LLM step has been persisted (it ran before
            # the tool) and the tool step is in 'running' state inside the
            # worker.
            _wait_for_signal_file(signal_path, timeout_s=SIGNAL_TIMEOUT_S)
            # Hard-kill worker1; the orphaned tool subprocess will continue
            # to block on release_path until we touch it below.
            stop_worker(proc1, kill=True)
        except BaseException:
            stop_worker(proc1, kill=True)
            raise

        # Manually reclaim the run (bypassing the 30s liveness scan) so
        # worker2 can pick it up immediately. This isolates the F3 assertion
        # from the liveness-loop timing (which is exercised separately in F5).
        await storage.reclaim_run(run_id=run_id)
        # Unblock the orphan + the fresh worker's tool subprocess. The orphan
        # writes to a broken stdout pipe and dies harmlessly; worker2's tool
        # returns immediately.
        release_path.touch()
        # Brief settle so the orphan exits before worker2 spawns its own
        # subprocess (avoids any SQLite write contention).
        await asyncio.sleep(KILL_DRAIN_S)
    finally:
        # Idempotent — safe to touch a file that may already exist. Ensures
        # any orphan tool subprocess unblocks even if the try-block raised
        # before reaching the in-success-path touch above.
        release_path.touch()

    proc2 = spawn_worker(dsn, registry_path, name="crash2", tmp_path=tmp_path)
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
        stop_worker(proc2, kill=False)

    run = await storage.get_run(run_id)
    if run is None:
        raise AssertionError(
            f"resumed run row vanished\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
        )
    if run.status != "completed":
        raise AssertionError(
            f"resumed run did not complete: status={run.status}, error={run.error_json}\n\n"
            f"Worker logs:\n{dump_worker_logs(tmp_path)}"
        )
    assert run.result_json is not None, "resumed result_json missing"
    llm_steps = await _count_llm_steps(storage, run_id=run_id)
    return {
        "tokens_in": int(run.result_json["tokens_in"]),
        "tokens_out": int(run.result_json["tokens_out"]),
        "llm_steps": llm_steps,
    }


@pytest.mark.e2e
async def test_crash_resume_preserves_llm_cost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spec criterion #2 — replay short-circuits the LLM step on resume.

    Runs the baseline first to capture the expected token totals, then runs
    the crash scenario. Three assertions:
      1. Crash survival — the resumed run reaches ``status='completed'``.
      2. Replay correctness — the resumed run has exactly 2 ``llm`` step
         rows (LLM1 from before crash, LLM2 from after resume), matching
         the baseline count of 2. A third llm step would indicate replay
         re-executed instead of short-circuiting.
      3. Token-cost parity — the resumed run's ``tokens_in`` / ``tokens_out``
         match the baseline run's totals exactly.
    """
    if sys.platform == "win32":
        pytest.skip("multiprocessing 'spawn' + SIGKILL semantics differ on Windows")

    db_path = tmp_path / "impost-f3.db"
    dsn = make_dsn(db_path)
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text(
        IMPOST_YAML.format(
            agent_id=AGENT_ID,
            agent_name=AGENT_NAME,
            version=AGENT_VERSION,
        )
    )

    storage = build_storage(dsn)
    await storage.initialize()
    try:
        baseline = await _run_baseline(
            dsn=dsn,
            registry_path=registry_path,
            storage=storage,
            tmp_path=tmp_path,
            monkeypatch=monkeypatch,
        )
        crashed = await _run_crash_resume(
            dsn=dsn,
            registry_path=registry_path,
            storage=storage,
            tmp_path=tmp_path,
            monkeypatch=monkeypatch,
        )
    finally:
        await storage.close()

    # 1. Crash survival is asserted inside _run_crash_resume (status check).
    # 2. Replay correctness — equal llm step count proves LLM1 was NOT
    #    re-executed on resume; it was short-circuited by the replay cache.
    if baseline["llm_steps"] != 2:
        raise AssertionError(
            f"baseline must record exactly 2 llm steps (LLM1 + LLM2); "
            f"got {baseline['llm_steps']}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
        )
    if crashed["llm_steps"] != 2:
        raise AssertionError(
            f"resumed run must record exactly 2 llm steps "
            f"(cached LLM1 from before crash + fresh LLM2 after resume); "
            f"got {crashed['llm_steps']} — replay short-circuit did NOT fire\n\n"
            f"Worker logs:\n{dump_worker_logs(tmp_path)}"
        )
    # 3. Token parity — cached LLMResponse carries the original token counts.
    if crashed["tokens_in"] != baseline["tokens_in"]:
        raise AssertionError(
            f"tokens_in mismatch: baseline={baseline['tokens_in']} "
            f"crashed={crashed['tokens_in']}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
        )
    if crashed["tokens_out"] != baseline["tokens_out"]:
        raise AssertionError(
            f"tokens_out mismatch: baseline={baseline['tokens_out']} "
            f"crashed={crashed['tokens_out']}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
        )
