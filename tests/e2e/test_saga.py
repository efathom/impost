"""Saga compensation fires on run failure (impost F4, success criterion #3).

Spec claim under test: when an agent invokes a tool that has a registered
compensator (``charge_card_tool``) and the run subsequently fails, the saga
coordinator MUST dispatch the compensator (``refund_card_dispatch``) exactly
once and transition the saga's status to ``"compensated"``.

Architecture sketch
-------------------
Single worker. The stub LLM drives the agent through two turns:

  1. Turn 1 — emit ``tool_use`` for ``charge_card_tool``. The tool's
     subprocess dispatch succeeds; the impost executor records a pending
     compensation row keyed on the forward's name; the saga coordinator
     reads this row on replay to dispatch the compensator.
  2. Turn 2 — the stub LLM RAISES ``RuntimeError``. voussoir's Agent loop
     re-raises BaseExceptions (only ``CancelledError`` /
     ``PolicyViolationError`` get special handling), so this propagates
     out of ``agent.run`` and lands in ``execute_run``'s generic-Exception
     branch.

An earlier design used a second "boom" tool to fail the run, but
voussoir's ``dispatch.py`` catches plain Exceptions from ``executor.invoke``
and surfaces them to the LLM as ``TOOL_ERROR: ...`` strings — the agent
loop never sees a tool exception as a failure signal. Raising from the
LLM is the simplest way to fail the run from stub code without coupling
this test to voussoir-internal exception types. The compensation contract
under test is unchanged.

The generic-Exception branch in ``worker/execute.py`` then:
  * ``storage.fail_run`` → run.status = "failed"
  * imports ``compensate_saga`` and dispatches every pending compensation
    in reverse step_seq order through the same ToolGateway used for
    forward tools

``refund_card_dispatch`` is registered via ``@compensator(forward=
charge_card_tool)`` at module import time (the worker imports
``impost.voussoir_bridge.testing`` via the agent-factory entry point, so
the registration is in place by the time the executor records the
compensation row).

Assertions
----------
1. The run reaches ``status='failed'`` (LLM-raise surfaces).
2. The saga reaches ``status='compensated'`` (every compensation
   succeeded — only refund_card here).
3. The refund-count file's contents are exactly ``"1"`` — proving the
   compensator ran exactly once.

Two factory paths used:
  - ``impost.voussoir_bridge.testing:make_stub_saga_llm``
  - ``impost.voussoir_bridge.testing:make_saga_agent``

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

from sqlalchemy import select

from impost.storage.factory import build_storage
from impost.storage.models import Saga
from impost.storage.protocol import IStorage
from impost.voussoir_bridge.testing import F4_CHARGED_ENV, F4_REFUND_COUNT_ENV
from tests.e2e._helpers import (
    POLL_INTERVAL_S,
    dump_worker_logs,
    make_dsn,
    spawn_worker,
    stop_worker,
    wait_for_run_status,
)

RUN_COMPLETION_TIMEOUT_S = 30.0
SAGA_COMPENSATION_TIMEOUT_S = 30.0
INPUT_TEXT = "charge then fail"
AGENT_ID = "agent-saga-v1"
AGENT_NAME = "saga"
AGENT_VERSION = "v1"


IMPOST_YAML = """\
llm_providers:
  - name: stub-saga
    factory: "impost.voussoir_bridge.testing:make_stub_saga_llm"

agents:
  - id: {agent_id}
    name: {agent_name}
    entry_point: "impost.voussoir_bridge.testing:make_saga_agent"
    version: {version}
    llm_provider: stub-saga
"""


async def seed_agent_thread_run(
    storage: IStorage,
    *,
    run_id: str,
    thread_id: str,
) -> None:
    """Insert the AgentRow + ThreadRow + queued RunRow for the F4 e2e run.

    The CLI's serve path performs the equivalent inserts via the registry
    auto-registration shim; here we go direct so the test stays
    self-contained (no uvicorn needed for F4).
    """
    await storage.create_agent(
        id=AGENT_ID,
        name=AGENT_NAME,
        entry_point="impost.voussoir_bridge.testing:make_saga_agent",
        version=AGENT_VERSION,
        config_path=None,
    )
    await storage.create_thread(
        id=thread_id,
        agent_id=AGENT_ID,
        user_id="impost-f4",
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


async def fetch_saga_status(storage: IStorage, *, run_id: str) -> str | None:
    """Return the saga's status for ``run_id`` via raw SQL, or None if missing.

    No public IStorage method exposes saga-by-run lookup (only
    ``get_or_create_saga``, which we deliberately avoid here so we don't
    accidentally create the saga row before the worker has). Same SLF001
    inspection pattern F3 uses for ``count_steps``.
    """
    engine = storage._engine  # noqa: SLF001 — test inspection only
    assert engine is not None, "storage not initialized"
    async with engine.connect() as conn:
        result = await conn.execute(select(Saga.status).where(Saga.run_id == run_id))
        return result.scalar_one_or_none()


async def wait_for_saga_status(
    storage: IStorage,
    *,
    run_id: str,
    target: set[str],
    timeout_s: float,
) -> str:
    """Poll the saga row for ``run_id`` until its status lands in ``target``."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        status = await fetch_saga_status(storage, run_id=run_id)
        if status is not None and status in target:
            return status
        await asyncio.sleep(POLL_INTERVAL_S)
    final = await fetch_saga_status(storage, run_id=run_id)
    raise AssertionError(
        f"saga for run {run_id} did not reach {target} within {timeout_s}s (last status: {final!r})"
    )


@pytest.mark.e2e
async def test_saga_compensation_fires_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spec criterion #3 — saga compensator runs exactly once on run failure.

    Wires up a worker, a stub LLM, and one tool (charge_card_tool). The
    agent calls charge (which records a pending compensation), then the
    stub LLM raises on its next turn. The worker's failure branch must
    dispatch the compensator and transition the saga to ``"compensated"``.
    """
    if sys.platform == "win32":
        pytest.skip("multiprocessing 'spawn' semantics differ on Windows")

    db_path = tmp_path / "impost-f4.db"
    dsn = make_dsn(db_path)
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text(
        IMPOST_YAML.format(
            agent_id=AGENT_ID,
            agent_name=AGENT_NAME,
            version=AGENT_VERSION,
        )
    )

    charged_path = tmp_path / "charged"
    refund_count_path = tmp_path / "refund_count"
    # monkeypatch restores os.environ on test teardown. These env vars are
    # read inside the worker subprocess (which inherits the test process
    # environment via ToolGateway's env-passthrough).
    monkeypatch.setenv(F4_CHARGED_ENV, str(charged_path))
    monkeypatch.setenv(F4_REFUND_COUNT_ENV, str(refund_count_path))

    storage = build_storage(dsn)
    await storage.initialize()
    try:
        run_id = f"run-saga-{uuid4()}"
        thread_id = f"thread-saga-{uuid4()}"
        await seed_agent_thread_run(storage, run_id=run_id, thread_id=thread_id)

        proc = spawn_worker(dsn, registry_path, name="saga", tmp_path=tmp_path)
        try:
            try:
                await wait_for_run_status(
                    storage,
                    run_id=run_id,
                    target={"failed", "completed"},
                    timeout_s=RUN_COMPLETION_TIMEOUT_S,
                )
            except AssertionError as e:
                raise AssertionError(f"{e}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}") from e

            run = await storage.get_run(run_id)
            if run is None:
                raise AssertionError(
                    f"saga run row vanished\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
                )
            if run.status != "failed":
                raise AssertionError(
                    f"expected run.status='failed' (LLM-raise surface); "
                    f"got {run.status!r} result={run.result_json}\n\n"
                    f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                )

            # Saga compensation is best-effort + fires AFTER fail_run, so the
            # run hitting 'failed' doesn't guarantee compensation has completed
            # yet. Poll the saga row separately.
            try:
                saga_status = await wait_for_saga_status(
                    storage,
                    run_id=run_id,
                    target={"compensated", "compensation_failed"},
                    timeout_s=SAGA_COMPENSATION_TIMEOUT_S,
                )
            except AssertionError as e:
                raise AssertionError(f"{e}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}") from e

            if saga_status != "compensated":
                raise AssertionError(
                    f"expected saga.status='compensated'; got {saga_status!r}\n\n"
                    f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                )

            # The forward (charge_card_tool) must have actually fired before
            # boom — otherwise no compensation row was recorded and the
            # 'compensated' status above would be a false positive on an
            # empty saga.
            if not charged_path.exists():
                raise AssertionError(
                    f"charge_card_tool never executed (charged file missing at "
                    f"{charged_path})\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
                )

            # The compensator must have run exactly once. Reading
            # ``refund_count`` (not file count) so a future change that uses
            # idempotent increments still proves single invocation.
            if not refund_count_path.exists():
                raise AssertionError(
                    f"refund_card_dispatch never invoked (counter file missing at "
                    f"{refund_count_path})\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
                )
            refund_count_text = refund_count_path.read_text().strip()
            if refund_count_text != "1":
                raise AssertionError(
                    f"refund_card_dispatch was invoked {refund_count_text} time(s); "
                    f"expected exactly 1\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
                )
        finally:
            stop_worker(proc, kill=False)
    finally:
        await storage.close()
