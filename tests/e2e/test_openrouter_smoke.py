"""Real-LLM smoke test over OpenRouter (impost, opt-in e2e).

Proves the full impost path — registry yaml -> subprocess worker ->
``RuntimeMediatedLLMProvider`` -> OpenRouter (deepseek/deepseek-v4-flash-0731)
-> step ledger -> ``complete_run`` — against a live, nondeterministic model.

The stub-based e2e tests (F3 crash+resume, F4 saga, HITL) assert exact
token/step/tool-call sequences, which a live model cannot reproduce. This test
deliberately asserts only what a real model can promise: the run reaches
``completed`` and produces a non-empty reply with real output tokens.

Opt-in by design: skipped unless ``OPENROUTER_API_KEY`` is set, so the default
``pytest -m e2e`` run stays deterministic, offline, and free. Factories live in
``impost.voussoir_bridge.openrouter``; this test file imports nothing from
voussoir or ctxforge.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from uuid import uuid4

import pytest

# Skip cleanly if voussoir isn't installed (the bridge depends on it).
pytest.importorskip("voussoir")

from impost.storage.factory import build_storage
from impost.storage.protocol import IStorage
from tests.e2e._helpers import (
    dump_worker_logs,
    make_dsn,
    spawn_worker,
    stop_worker,
    wait_for_run_status,
)

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(
        not os.environ.get("OPENROUTER_API_KEY"),
        reason="OPENROUTER_API_KEY not set — opt-in real-LLM e2e smoke test",
    ),
]

RUN_COMPLETION_TIMEOUT_S = 60.0
INPUT_TEXT = "Say hello in exactly two words, no punctuation."
AGENT_ID = "agent-openrouter-smoke-v1"
AGENT_NAME = "openrouter-smoke"
AGENT_VERSION = "v1"


IMPOST_YAML = """\
llm_providers:
  - name: openrouter
    factory: "impost.voussoir_bridge.openrouter:make_openrouter_provider"

agents:
  - id: {agent_id}
    name: {agent_name}
    entry_point: "impost.voussoir_bridge.openrouter:make_openrouter_smoke_agent"
    version: {version}
    llm_provider: openrouter
"""


async def _seed_agent_thread_run(
    storage: IStorage,
    *,
    run_id: str,
    thread_id: str,
) -> None:
    """Insert the AgentRow + ThreadRow + queued RunRow for the smoke run."""
    existing_agent = await storage.get_agent(AGENT_ID)
    if existing_agent is None:
        await storage.create_agent(
            id=AGENT_ID,
            name=AGENT_NAME,
            entry_point="impost.voussoir_bridge.openrouter:make_openrouter_smoke_agent",
            version=AGENT_VERSION,
            config_path=None,
        )
    await storage.create_thread(
        id=thread_id,
        agent_id=AGENT_ID,
        user_id="impost-openrouter",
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


async def test_openrouter_smoke_completes(tmp_path: Path) -> None:
    if sys.platform == "win32":
        pytest.skip("multiprocessing 'spawn' semantics differ on Windows")

    db_path = tmp_path / "impost-openrouter.db"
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
    run_id = f"run-openrouter-{uuid4()}"
    thread_id = f"thread-openrouter-{uuid4()}"
    await _seed_agent_thread_run(storage, run_id=run_id, thread_id=thread_id)

    proc = spawn_worker(dsn, registry_path, name="openrouter", tmp_path=tmp_path)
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
            f"smoke run row vanished\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
        )
    if run.status != "completed":
        raise AssertionError(
            f"smoke run did not complete: status={run.status}, "
            f"error={run.error_json}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
        )
    assert run.result_json is not None, "smoke run result_json missing"
    output = run.result_json.get("output")
    assert isinstance(output, str) and output.strip(), (
        f"live model returned empty output: {output!r}\n\n"
        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
    )
    assert int(run.result_json["tokens_out"]) > 0, (
        f"no output tokens recorded\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
    )
