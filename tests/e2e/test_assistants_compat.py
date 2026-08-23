"""OpenAI Assistants v2 SDK compatibility (impost F7, success criterion #6).

Spec claim under test: an OpenAI Assistants v2 SDK client pointed at
impost (``openai.OpenAI(base_url="http://localhost:8000")``) MUST be
able to drive a thread to completion via the standard
``threads.create()`` / ``messages.create()`` / ``runs.create_and_stream()``
flow without modification on the client side. impost MUST translate
between the OpenAI wire vocabulary and its native REST schema such that
the SDK's pydantic validators accept the responses and the
``AssistantStreamManager`` consumes the SSE stream cleanly to a
terminal ``thread.run.completed`` event.

Architecture sketch
-------------------
Same in-process ASGI + worker-subprocess pattern as F6. The OpenAI SDK's
``AsyncOpenAI`` accepts a custom ``httpx.AsyncClient``; we hand it one
backed by ``ASGITransport(app=app)`` so the SDK's HTTP calls land
directly on impost's FastAPI app -- no uvicorn, no port binding.

Compat surface
--------------
The F7 e2e exercises the ``impost.api.compat.assistants`` router, which
mounts ``/v1/threads/...`` endpoints translating OpenAI Assistants v2
shapes onto impost's storage layer. The router is opt-in via the
``assistants_compat_default_agent_id`` arg to ``create_app`` -- this
test passes the F6 HITL agent id so the same worker that handles
normal runs handles compat runs.

Agent + LLM reuse
-----------------
F7 reuses the F6 HITL stub LLM and agent:

* The stub LLM reads ``F6_APPROVED_ENV`` on every chat() call. If the
  marker file contains ``F6_APPROVED_MARKER``, it returns an end_turn
  response immediately; otherwise it raises InterruptRequest.
* F7 pre-writes the marker file BEFORE creating the run, so the stub
  returns end_turn on its first invocation and the run completes
  without ever hitting requires_action.

Reusing F6 fixtures avoids adding a new "trivial completion" stub to
the voussoir_bridge testing module solely for F7. The same code path
exercised by F6 (interrupt -> resume -> completion) is exercised here
in its short-circuited "already approved" form (-> completion). The
agent itself has no tools and no special behavior; the LLM is the
entire test surface.

Assertions
----------
1. ``client.beta.threads.create()`` returns a Thread object with
   ``object="thread"`` and a valid id.
2. ``client.beta.threads.messages.create()`` returns a Message object
   shaped according to the SDK's pydantic model.
3. ``client.beta.threads.runs.create_and_stream()`` streams events and
   ``get_final_run()`` returns a Run with ``status="completed"``.
4. The SDK observes both ``thread.run.created`` and
   ``thread.run.completed`` events (verified via an event handler that
   tallies the stream).

This test imports nothing from voussoir or ctxforge directly; the agent
factory + stub LLM live inside ``impost.voussoir_bridge.testing`` per
the framework-decoupling rule.
"""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

import pytest

# Skip cleanly if either of the dependencies the e2e needs is missing.
# The compat shim itself does NOT depend on openai -- only the test
# driver does, so this importorskip is the right place to gate the suite.
pytest.importorskip("openai")
pytest.importorskip("voussoir")

import httpx
from httpx import ASGITransport
from openai import AsyncOpenAI

from impost.api.app import create_app
from impost.api.auth import init_auth
from impost.api.deps import init_storage, reset_storage_for_tests
from impost.storage.factory import build_storage
from impost.storage.protocol import IStorage
from impost.voussoir_bridge.testing import F6_APPROVED_ENV, F6_APPROVED_MARKER
from tests.e2e._helpers import dump_worker_logs, make_dsn, spawn_worker, stop_worker

AGENT_ID = "agent-f7-compat-v1"
AGENT_NAME = "f7-compat"
AGENT_VERSION = "v1"
HEALTHZ_TIMEOUT_S = 5.0
RUN_COMPLETE_TIMEOUT_S = 30.0
POLL_INTERVAL_S = 0.1

# Same YAML scaffolding as F6 -- reuse the HITL agent + stub LLM. F7
# pre-writes the approval marker so the stub returns end_turn on its
# first call (no interrupt fires).
IMPOST_YAML = """\
llm_providers:
  - name: stub-f7
    factory: "impost.voussoir_bridge.testing:make_stub_hitl_llm"

agents:
  - id: {agent_id}
    name: {agent_name}
    entry_point: "impost.voussoir_bridge.testing:make_hitl_agent"
    version: {version}
    llm_provider: stub-f7
"""


async def _seed_agent(storage: IStorage) -> None:
    """Insert the AgentRow for the F7 e2e (thread + run come from the SDK)."""
    existing = await storage.get_agent(AGENT_ID)
    if existing is None:
        await storage.create_agent(
            id=AGENT_ID,
            name=AGENT_NAME,
            entry_point="impost.voussoir_bridge.testing:make_hitl_agent",
            version=AGENT_VERSION,
            config_path=None,
        )


async def _wait_for_terminal_status(storage: IStorage, *, run_id: str, deadline_s: float) -> str:
    """Poll storage directly until the run reaches a terminal status.

    Used as a backstop in case the SSE stream hangs -- the worker is
    independent of the test event loop, so its writes to storage are
    the authoritative source of truth for run progress.
    """
    deadline = time.monotonic() + deadline_s
    while time.monotonic() < deadline:
        run = await storage.get_run(run_id)
        if run is not None and run.status in {"completed", "failed", "cancelled"}:
            return run.status
        await asyncio.sleep(POLL_INTERVAL_S)
    raise AssertionError(f"run {run_id} did not reach terminal status within {deadline_s}s")


@pytest.mark.e2e
async def test_assistants_sdk_roundtrip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec criterion #6 -- OpenAI Assistants SDK drives impost end-to-end.

    Asserts:
      1. threads.create() returns a Thread object with object="thread".
      2. messages.create() returns a Message with the SDK-shaped content list.
      3. runs.create_and_stream() streams to completion and the final
         Run has status="completed".
      4. The SDK observes thread.run.created + thread.run.completed events.
    """
    if sys.platform == "win32":
        pytest.skip("multiprocessing 'spawn' + signal semantics differ on Windows")

    db_path = tmp_path / "impost-f7.db"
    dsn = make_dsn(db_path)
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text(
        IMPOST_YAML.format(agent_id=AGENT_ID, agent_name=AGENT_NAME, version=AGENT_VERSION)
    )

    # Pre-write the approval marker so the F6 HITL stub returns end_turn
    # immediately on its first chat() invocation -- no interrupt path.
    approved_path = tmp_path / "f7_approved"
    approved_path.write_text(F6_APPROVED_MARKER)
    monkeypatch.setenv(F6_APPROVED_ENV, str(approved_path))

    storage = build_storage(dsn)
    await storage.initialize()
    try:
        await _seed_agent(storage)

        worker = spawn_worker(dsn, registry_path, name="f7", tmp_path=tmp_path)
        try:
            await init_storage(dsn)
            init_auth(key_provider=None, strict=False)
            # Mount the OpenAI compat router bound to the F7 agent id so
            # the SDK's POST /v1/threads creates impost threads scoped to
            # the right agent (divergence #1 in the compat shim).
            app = create_app(
                dsn=None,
                assistants_compat_default_agent_id=AGENT_ID,
            )
            transport = ASGITransport(app=app)
            # Smoke check the assembled app responds (the SDK requires a
            # live server -- if /healthz fails the next call would
            # surface as a confusing pydantic ValidationError on a 404
            # body).
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as smoke:
                health = await smoke.get("/healthz", timeout=HEALTHZ_TIMEOUT_S)
                assert health.status_code == 200, (
                    f"healthz failed: {health.status_code} {health.text}"
                )

            # Drive the SDK against the ASGI transport. The SDK expects a
            # bearer token; impost runs in anonymous mode so any string
            # works -- we pass "dummy" per the conventional placeholder.
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as http_client:
                client = AsyncOpenAI(
                    base_url="http://test/v1",
                    api_key="dummy",
                    http_client=http_client,
                )

                # 1. Create thread via the SDK.
                thread = await client.beta.threads.create()
                assert thread.object == "thread", (
                    f"thread.object should be 'thread'; got {thread.object!r}"
                )
                assert thread.id, "thread id missing"

                # 2. Create a user message via the SDK.
                message = await client.beta.threads.messages.create(
                    thread_id=thread.id,
                    role="user",
                    content="please approve",
                )
                assert message.object == "thread.message", (
                    f"message.object should be 'thread.message'; got {message.object!r}"
                )
                assert message.thread_id == thread.id, (
                    f"message thread_id {message.thread_id!r} != thread {thread.id!r}"
                )
                # Pydantic-validated content list -- the SDK exposes
                # ``content[0].text.value`` only when the type
                # discriminator matches "text".
                assert len(message.content) == 1
                first_block = message.content[0]
                assert first_block.type == "text", f"expected text block; got {first_block.type!r}"

                # 3. Create + stream the run, asserting the SDK
                #    accepts the SSE event vocabulary and reaches a
                #    terminal completed state.
                observed_event_types: list[str] = []
                final_run = None

                stream_manager = client.beta.threads.runs.create_and_stream(
                    thread_id=thread.id,
                    assistant_id=AGENT_ID,
                )
                try:
                    # The ``async with`` yields the EVENT HANDLER (not the
                    # manager); ``current_run`` + ``get_final_run`` live on
                    # the handler, not on the outer manager. See
                    # openai/lib/streaming/_assistants.py:AsyncAssistantStreamManager.__aenter__.
                    async with stream_manager as stream:
                        async for event in stream:
                            observed_event_types.append(event.event)
                        final_run = stream.current_run
                except Exception as exc:
                    raise AssertionError(
                        f"create_and_stream raised: {exc!r}\n\n"
                        f"observed events so far: {observed_event_types}\n\n"
                        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                    ) from exc

                if final_run is None:
                    # Fall back to a direct storage poll -- if the SDK
                    # didn't capture a final run snapshot the test would
                    # otherwise hang on an unhelpful NoneType error.
                    raise AssertionError(
                        f"stream did not capture a final run object\n"
                        f"observed events: {observed_event_types}\n\n"
                        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                    )

                # Defensive backstop -- if the stream closed before
                # impost transitioned the run to completed, poll storage
                # to confirm. Should not fire on a healthy run.
                if final_run.status != "completed":
                    await _wait_for_terminal_status(
                        storage,
                        run_id=final_run.id,
                        deadline_s=RUN_COMPLETE_TIMEOUT_S,
                    )

                # 4. Assert the SDK observed both creation + completion.
                assert "thread.run.created" in observed_event_types, (
                    f"missing thread.run.created event\n"
                    f"observed: {observed_event_types}\n\n"
                    f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                )
                assert "thread.run.completed" in observed_event_types, (
                    f"missing thread.run.completed event\n"
                    f"observed: {observed_event_types}\n\n"
                    f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                )
                assert final_run.status == "completed", (
                    f"final run status {final_run.status!r} != 'completed'\n\n"
                    f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                )

                # 5. Verify get_run still works on the completed run
                #    (the SDK's retrieve path is the polling fallback
                #    consumers might use if they skip streaming).
                refetched = await client.beta.threads.runs.retrieve(
                    run_id=final_run.id, thread_id=thread.id
                )
                assert refetched.status == "completed", (
                    f"refetched run status {refetched.status!r} != 'completed'"
                )
        finally:
            stop_worker(worker, kill=False)
    finally:
        await reset_storage_for_tests()
        await storage.close()
