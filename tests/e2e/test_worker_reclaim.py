"""Worker reclaim via the liveness loop (impost F5, success criterion #4).

Spec claim under test: when a worker dies mid-run, the coordinator's
LIVENESS LOOP (running in every other live worker) MUST detect the dead
worker's stale heartbeat within the configured ``HEARTBEAT_TIMEOUT_S`` (30s)
window, reclaim the run back to ``queued``, and a fresh worker MUST then
claim and complete the run — all WITHOUT any external/test-controlled
``storage.reclaim_run`` call.

This is the contrast test to F3:
  * F3 bypasses the liveness wait by calling ``storage.reclaim_run``
    directly so the crash + resume + token-parity invariant is asserted
    independently of the liveness loop timing.
  * F5 exercises the liveness path end-to-end. No direct reclaim call.

Architecture sketch
-------------------
1. Worker1 spawned; queued run submitted; tool subprocess touches the
   signal file (driven by the F3 crash-resume agent + ``signal_and_block_
   dispatch`` — same fixture, no new factories needed).
2. SIGKILL worker1. Record ``t_kill = time.monotonic()``.
3. Touch the release file IMMEDIATELY so the dead worker's orphaned tool
   subprocess unblocks (and worker2's subsequent re-dispatch returns fast
   on the same release-file presence).
4. Spawn worker2. Its liveness scan runs every
   ``LIVENESS_SCAN_INTERVAL_S`` (10s) ticks. The first tick that sees
   ``last_heartbeat_at`` older than ``HEARTBEAT_TIMEOUT_S`` (30s) calls
   ``storage.reclaim_run`` — the run transitions from ``running`` →
   ``queued``; worker2's claim loop picks it up on its next poll.
5. Poll for ``run.status == 'completed'``. Hard ceiling: 60s.

Timing budget
-------------
Worst-case latency from SIGKILL → reclaim → claim → completion:

  * 5s slack: worker1 may have died right after a heartbeat tick so
    ``last_heartbeat_at`` is up to ``HEARTBEAT_INTERVAL_S`` (5s) old at
    the moment of SIGKILL.
  * 30s ``HEARTBEAT_TIMEOUT_S``: the staleness threshold.
  * 10s ``LIVENESS_SCAN_INTERVAL_S``: worst-case wait for worker2's next
    scan tick after the heartbeat goes stale.
  * + a few seconds for worker2's claim loop + LLM2 + tool re-dispatch
    (which returns immediately since the release file was pre-touched).
  * Total: ~50s worst case, ~30-45s typical.

The plan's "within 35s" is a stretch target; this test uses a 60s hard
ceiling so transient scheduler jitter on a loaded CI box doesn't flake.
Elapsed time is printed for visibility — if it consistently exceeds 50s
that's a real signal worth investigating.

Reuses F3 fixtures wholesale:
  * ``make_stub_token_llm`` / ``make_crash_resume_agent``
  * ``signal_and_block_dispatch`` + ``F3_SIGNAL_ENV`` / ``F3_RELEASE_ENV``
  * ``tests.e2e._helpers`` spawn/stop/poll helpers

This test file imports nothing from voussoir or ctxforge.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path
from uuid import uuid4

import pytest

# Skip cleanly if voussoir isn't installed (the bridge depends on it).
pytest.importorskip("voussoir")

from impost.storage.factory import build_storage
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
# Hard ceiling for the full kill -> reclaim -> claim -> completion cycle.
# See docstring "Timing budget" — typical 30-45s, worst case ~50s.
RECLAIM_COMPLETION_TIMEOUT_S = 60.0
INPUT_TEXT = "kick the tool"
AGENT_ID = "agent-reclaim-v1"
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
    """Insert AgentRow + ThreadRow + queued RunRow for the F5 reclaim run.

    Mirrors F3's seeder but uses an F5-specific agent id so a future test
    sharing tmp_path or DB state doesn't see a collision.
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
        user_id="impost-f5",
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
    """Poll for ``signal_path`` to appear — set by ``signal_and_block_dispatch``."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if signal_path.exists():
            return
        time.sleep(SIGNAL_POLL_S)
    raise AssertionError(
        f"tool signal file {signal_path} never appeared within {timeout_s}s — "
        "the worker may have failed to claim or the tool subprocess never started"
    )


@pytest.mark.e2e
async def test_worker_reclaim_via_liveness_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spec criterion #4 — the liveness loop reclaims runs from dead workers.

    End-to-end timing assertion: from SIGKILL of worker1 to completion of
    the resumed run by worker2, total elapsed time must be under the hard
    ceiling (``RECLAIM_COMPLETION_TIMEOUT_S``, 60s). The actual elapsed
    time is reported via ``print`` for visibility — a value consistently
    above 50s would signal a regression in the liveness timing budget.
    """
    if sys.platform == "win32":
        pytest.skip("multiprocessing 'spawn' + SIGKILL semantics differ on Windows")

    db_path = tmp_path / "impost-f5.db"
    dsn = make_dsn(db_path)
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text(
        IMPOST_YAML.format(
            agent_id=AGENT_ID,
            agent_name=AGENT_NAME,
            version=AGENT_VERSION,
        )
    )

    signal_path = tmp_path / "reclaim_signal"
    release_path = tmp_path / "reclaim_release"
    # monkeypatch restores os.environ on test teardown so the env vars
    # don't leak across tests.
    monkeypatch.setenv(F3_SIGNAL_ENV, str(signal_path))
    monkeypatch.setenv(F3_RELEASE_ENV, str(release_path))

    storage = build_storage(dsn)
    await storage.initialize()
    elapsed: float | None = None
    try:
        run_id = f"run-reclaim-{uuid4()}"
        thread_id = f"thread-reclaim-{uuid4()}"
        await _seed_agent_thread_run(storage, run_id=run_id, thread_id=thread_id)

        proc1 = spawn_worker(dsn, registry_path, name="reclaim1", tmp_path=tmp_path)
        proc2 = None
        # Outer try/finally guarantees release_path.touch() fires and both
        # worker processes get reaped no matter where this raises.
        try:
            try:
                # Wait until the tool subprocess touches the signal file —
                # by then LLM1 has been persisted and the tool step is in
                # 'running' state inside worker1.
                _wait_for_signal_file(signal_path, timeout_s=SIGNAL_TIMEOUT_S)
                # Hard-kill worker1; the orphan tool subprocess will continue
                # to block on release_path until we touch it just below.
                stop_worker(proc1, kill=True)
                t_kill = time.monotonic()
            except BaseException:
                stop_worker(proc1, kill=True)
                raise

            # Unblock the orphan tool subprocess so it doesn't sit on the
            # release-file poll for ``F3_TOOL_TIMEOUT_S`` (60s). When worker2
            # eventually re-dispatches the same tool after the liveness
            # reclaim, its subprocess sees release_path present and returns
            # immediately — so the reclaim-to-completion latency is dominated
            # by the liveness loop, not by tool wall-clock.
            release_path.touch()

            # NOTE: no manual ``storage.reclaim_run`` call here — F5 relies
            # entirely on the coordinator's liveness loop (running in worker2)
            # to detect worker1's stale heartbeat and reclaim the run. This
            # is the entire point of the test vs F3.
            proc2 = spawn_worker(dsn, registry_path, name="reclaim2", tmp_path=tmp_path)
            try:
                await wait_for_run_status(
                    storage,
                    run_id=run_id,
                    target={"completed", "failed"},
                    timeout_s=RECLAIM_COMPLETION_TIMEOUT_S,
                )
            except AssertionError as e:
                raise AssertionError(f"{e}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}") from e
            elapsed = time.monotonic() - t_kill
        finally:
            # Idempotent — safe to touch a file that may already exist.
            # Ensures any orphan tool subprocess unblocks even if the try
            # raised before the in-success-path touch above.
            release_path.touch()
            if proc2 is not None:
                stop_worker(proc2, kill=False)
            # proc1 was already SIGKILLed in the success path; the
            # except-branch above also ensures it's been reaped if the
            # signal-wait raised. stop_worker is a no-op on a dead process.
            stop_worker(proc1, kill=True)

        run = await storage.get_run(run_id)
        if run is None:
            raise AssertionError(
                f"reclaimed run row vanished\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
            )
        if run.status != "completed":
            raise AssertionError(
                f"reclaimed run did not complete: status={run.status}, "
                f"error={run.error_json}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
            )
    finally:
        await storage.close()

    # Visibility: print the observed elapsed time so a CI run logs it.
    # The plan's "within 35s" target should land here on a healthy box;
    # if it doesn't, the printed number is the diagnostic.
    assert elapsed is not None  # guarded by the run-status check above
    print(f"\n[F5] kill-to-completion elapsed: {elapsed:.2f}s")
    if elapsed >= RECLAIM_COMPLETION_TIMEOUT_S:
        # Belt-and-braces — wait_for_run_status already caps at this value,
        # but a clearer message helps if the order of operations ever shifts.
        raise AssertionError(
            f"reclaim+completion took {elapsed:.2f}s, exceeds hard ceiling "
            f"{RECLAIM_COMPLETION_TIMEOUT_S:.2f}s"
        )
