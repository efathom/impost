"""HITL roundtrip via REST + SSE + storage (impost F6, success criterion #5).

Spec claim under test: an agent that requests human-in-the-loop approval
(via the InterruptRequest machinery) MUST pause durably, expose itself to
operators through the REST API (status=requires_action + pending
Interrupt row), accept an operator-supplied output via
``POST /runs/{id}/submit_tool_output``, and then resume + complete on
the next worker claim. The SSE event stream MUST emit a
``requires_action`` event before the pause and continue streaming
events through to a ``done`` terminal event after resume.

Architecture sketch
-------------------
Single worker subprocess + an in-process httpx ASGI client. The HTTP
handlers run on the test event loop against the same file-backed SQLite
database the worker writes to (``sqlite+aiosqlite:///<tmp_path>/impost-f6.db``).

This avoids spawning uvicorn (a known source of port-binding flake) while
still exercising the full ASGI middleware stack. httpx's ``ASGITransport``
does NOT fire the FastAPI lifespan, so the test pre-invokes
``init_storage(dsn)`` + ``init_auth(...)`` manually before constructing
the AsyncClient, then issues a ``GET /healthz`` as a smoke check that the
assembled app responds.

Interrupt path
--------------
The stub LLM (``_StubHITLLLM``) reads a marker file from
``F6_APPROVED_ENV``. On its first invocation the marker is empty / absent,
so the stub raises ``InterruptRequest`` directly from ``chat()``. This
propagates through voussoir's agent loop into
``RuntimeCheckpointMiddleware.on_error``, which persists an Interrupt
row, transitions the run to ``requires_action``, appends a
``requires_action`` event to the run's event log (consumed by the SSE
stream), and raises ``WorkerShouldReleaseRun`` so the worker releases
the run without ``fail_run``.

Why raise from the LLM rather than from a tool: impost's tool subprocess
gateway does NOT propagate ``ToolContext`` across the subprocess
boundary, so a tool callable cannot reach ``ctx.interrupt(...)``. The
middleware-driven interrupt path is identical regardless of where the
``InterruptRequest`` originates -- F6 verifies the
middleware -> storage -> REST -> resume contract, not the tool's
in-subprocess surface.

Resume path
-----------
1. Test polls ``GET /runs/{run_id}`` until status == "requires_action"
   and captures the pending interrupt's id from the hydrated
   ``requires_action`` block.
2. Test writes ``F6_APPROVED_MARKER`` to the marker file BEFORE calling
   submit_tool_output -- this avoids a race where the worker reclaims
   the run faster than the test process writes the marker.
3. Test POSTs ``/runs/{run_id}/submit_tool_output`` with the
   interrupt_id + operator output. ``prepare_resume`` writes the
   resumed payload onto the interrupt row and transitions the run to
   ``queued`` (bumping fencing_generation).
4. Worker re-claims the queued run. The agent loop restarts; the LLM
   step from the previous attempt is in status="failed" (the stub's
   InterruptRequest raised through ``RuntimeMediatedLLMProvider.chat``
   which records fail_step before re-raising), so the replay cache
   misses and the stub LLM is invoked again. The marker file now
   contains the approved sentinel; the stub returns an end_turn
   response with content="approved" and the agent completes.

SSE event-kind contract
-----------------------
``RuntimeCheckpointMiddleware.on_error`` appends an event with
``kind="requires_action"`` (see middleware.py L144-149). The SSE stream
forwards every events-table row to the client verbatim (see
events.py L80-91), so the test asserts:

  * ``requires_action`` arrives before the pause.
  * At least one additional event arrives after the resume.
  * A terminal ``done`` event arrives before the stream closes.

Two factory paths used:
  - ``impost.voussoir_bridge.testing:make_stub_hitl_llm``
  - ``impost.voussoir_bridge.testing:make_hitl_agent``

Both live inside ``voussoir_bridge/`` per the framework-decoupling rule;
this test file imports nothing from voussoir or ctxforge.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
import time
from pathlib import Path
from typing import Any

import pytest

# Skip cleanly if voussoir isn't installed (the bridge depends on it).
pytest.importorskip("voussoir")

from httpx import ASGITransport, AsyncClient

from impost.api.app import create_app
from impost.api.auth import init_auth
from impost.api.deps import init_storage, reset_storage_for_tests
from impost.storage.factory import build_storage
from impost.storage.protocol import IStorage
from impost.voussoir_bridge.testing import (
    F6_APPROVED_ENV,
    F6_APPROVED_MARKER,
    F6_INTERRUPT_KIND,
)
from tests.e2e._helpers import (
    POLL_INTERVAL_S,
    dump_worker_logs,
    make_dsn,
    spawn_worker,
    stop_worker,
)

AGENT_ID = "agent-hitl-v1"
AGENT_NAME = "hitl"
AGENT_VERSION = "v1"
INPUT_TEXT = "please approve the purchase"
HEALTHZ_TIMEOUT_S = 5.0
REQUIRES_ACTION_TIMEOUT_S = 30.0
COMPLETION_TIMEOUT_S = 30.0
SSE_READ_TIMEOUT_S = 60.0
SSE_TERMINAL_KIND = "done"

IMPOST_YAML = """\
llm_providers:
  - name: stub-hitl
    factory: "impost.voussoir_bridge.testing:make_stub_hitl_llm"

agents:
  - id: {agent_id}
    name: {agent_name}
    entry_point: "impost.voussoir_bridge.testing:make_hitl_agent"
    version: {version}
    llm_provider: stub-hitl
"""


async def _seed_agent(storage: IStorage) -> None:
    """Insert the AgentRow for the F6 e2e (thread + run are created via REST)."""
    existing = await storage.get_agent(AGENT_ID)
    if existing is None:
        await storage.create_agent(
            id=AGENT_ID,
            name=AGENT_NAME,
            entry_point="impost.voussoir_bridge.testing:make_hitl_agent",
            version=AGENT_VERSION,
            config_path=None,
        )


async def _warm_up_app(client: AsyncClient) -> None:
    """Smoke-check the assembled app responds before issuing real requests.

    httpx's ``ASGITransport`` does NOT fire the FastAPI lifespan, so the
    caller already invoked ``init_storage(dsn)`` + ``init_auth(...)``
    explicitly before entering the AsyncClient context. This call just
    confirms the app routes are wired correctly and storage answers.
    """
    response = await client.get("/healthz", timeout=HEALTHZ_TIMEOUT_S)
    assert response.status_code == 200, f"healthz failed: {response.status_code} {response.text}"


async def _poll_for_requires_action(client: AsyncClient, *, run_id: str) -> str:
    """Poll GET /runs/{id} until status='requires_action'. Return interrupt_id.

    The hydrated ``requires_action`` block (see runs.py ``_hydrate_requires_action``)
    carries the pending Interrupt's id + kind + payload -- the test needs
    the id to thread back through submit_tool_output.
    """
    deadline = time.monotonic() + REQUIRES_ACTION_TIMEOUT_S
    last_status = "<unset>"
    while time.monotonic() < deadline:
        response = await client.get(f"/runs/{run_id}")
        if response.status_code == 200:
            body = response.json()
            last_status = body["status"]
            if last_status == "requires_action":
                ra = body.get("requires_action")
                if ra is None:
                    raise AssertionError(
                        f"run {run_id} in requires_action but no requires_action block: {body}"
                    )
                kind = ra["kind"]
                if kind != F6_INTERRUPT_KIND:
                    raise AssertionError(
                        f"expected interrupt kind {F6_INTERRUPT_KIND!r}, got {kind!r}"
                    )
                return str(ra["interrupt_id"])
        await asyncio.sleep(POLL_INTERVAL_S)
    raise AssertionError(
        f"run {run_id} did not reach requires_action within {REQUIRES_ACTION_TIMEOUT_S}s "
        f"(last status: {last_status})"
    )


async def _poll_for_completion(client: AsyncClient, *, run_id: str) -> dict[str, Any]:
    """Poll GET /runs/{id} until status='completed' (or 'failed'). Return the run body."""
    deadline = time.monotonic() + COMPLETION_TIMEOUT_S
    last_status = "<unset>"
    while time.monotonic() < deadline:
        response = await client.get(f"/runs/{run_id}")
        if response.status_code == 200:
            body = response.json()
            last_status = body["status"]
            if last_status in {"completed", "failed"}:
                return dict(body)
        await asyncio.sleep(POLL_INTERVAL_S)
    raise AssertionError(
        f"run {run_id} did not complete within {COMPLETION_TIMEOUT_S}s (last status: {last_status})"
    )


def _parse_sse_event(buffer: list[str]) -> dict[str, str]:
    """Parse a single SSE message from the buffered lines.

    SSE message format (one message per call):
      id: <seq>
      event: <kind>
      data: <json>

    Returns the parsed fields as a dict. Empty / unknown lines are
    skipped silently (sse-starlette occasionally emits keepalive comments
    starting with ':').
    """
    parsed: dict[str, str] = {}
    for line in buffer:
        if not line or line.startswith(":"):
            continue
        if ":" not in line:
            continue
        field, _, value = line.partition(":")
        # SSE allows a leading space after the colon.
        if value.startswith(" "):
            value = value[1:]
        parsed[field] = value
    return parsed


async def _consume_sse_stream(
    client: AsyncClient,
    *,
    run_id: str,
    collected: list[dict[str, str]],
    stop_event: asyncio.Event,
) -> None:
    """Background task: open the SSE stream and append each event to ``collected``.

    Terminates when:
      * The server closes the stream (run reached a terminal status), or
      * ``stop_event`` is set by the test driver (defensive timeout), or
      * A line read times out.

    Manual parsing keeps the test in single-source dependency territory
    (no sseclient-py) -- the SSE wire format is simple enough that a
    ~30-line parser is cheaper than an extra dep.
    """
    try:
        async with client.stream(
            "GET", f"/runs/{run_id}/events", timeout=SSE_READ_TIMEOUT_S
        ) as response:
            if response.status_code != 200:
                raise AssertionError(f"SSE stream open failed: {response.status_code}")
            current: list[str] = []
            async for raw_line in response.aiter_lines():
                if stop_event.is_set():
                    return
                if raw_line == "":
                    # Blank line terminates an SSE message.
                    if current:
                        evt = _parse_sse_event(current)
                        if "event" in evt:
                            collected.append(evt)
                        current = []
                    continue
                current.append(raw_line)
    except Exception as exc:
        # Don't let SSE failures break the test cleanup path; record the
        # failure in ``collected`` so the main test body can assert on it
        # if needed.
        collected.append({"event": "_stream_error", "data": repr(exc)})


@pytest.mark.e2e
async def test_hitl_roundtrip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec criterion #5 -- HITL pause + REST resume + SSE event continuity.

    Asserts:
      1. POST /threads + POST /threads/{tid}/runs return successfully.
      2. The run reaches status='requires_action' within the timeout, with
         a hydrated requires_action.interrupt_id.
      3. The SSE stream emits at least one event with kind='requires_action'
         before the pause.
      4. POST /runs/{id}/submit_tool_output returns 200 with the updated run.
      5. The run reaches status='completed' within the timeout.
      6. The SSE stream emits additional events after the resume (proving
         the stream survived the requires_action -> queued -> running
         transition).
      7. The SSE stream emits a terminal 'done' event before closing.
    """
    if sys.platform == "win32":
        pytest.skip("multiprocessing 'spawn' + signal semantics differ on Windows")

    db_path = tmp_path / "impost-f6.db"
    dsn = make_dsn(db_path)
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text(
        IMPOST_YAML.format(
            agent_id=AGENT_ID,
            agent_name=AGENT_NAME,
            version=AGENT_VERSION,
        )
    )

    # Approval marker -- the stub LLM polls this on every chat() call.
    # Empty / absent => raise InterruptRequest; contains
    # ``F6_APPROVED_MARKER`` => return end_turn response.
    approved_path = tmp_path / "f6_approved"
    monkeypatch.setenv(F6_APPROVED_ENV, str(approved_path))

    storage = build_storage(dsn)
    await storage.initialize()
    try:
        await _seed_agent(storage)

        worker = spawn_worker(dsn, registry_path, name="hitl", tmp_path=tmp_path)
        try:
            # httpx's ASGITransport does NOT fire the FastAPI lifespan, so
            # pre-init the request-handler globals (storage + auth) directly.
            # Pass dsn=None to create_app so the (un-invoked) lifespan would
            # be a no-op if it ever fired.
            await init_storage(dsn)
            init_auth(key_provider=None, strict=False)
            app = create_app(dsn=None)
            transport = ASGITransport(app=app)
            async with AsyncClient(transport=transport, base_url="http://test") as client:
                await _warm_up_app(client)

                # 1. Create thread + run via REST.
                thread_resp = await client.post(
                    "/threads",
                    json={"agent_id": AGENT_ID, "metadata": {}},
                )
                assert thread_resp.status_code == 201, (
                    f"thread create failed: {thread_resp.status_code} {thread_resp.text}\n\n"
                    f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                )
                thread_id = thread_resp.json()["id"]

                run_resp = await client.post(
                    f"/threads/{thread_id}/runs",
                    json={"input": {"input": INPUT_TEXT}},
                )
                assert run_resp.status_code == 201, (
                    f"run create failed: {run_resp.status_code} {run_resp.text}\n\n"
                    f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                )
                run_id = run_resp.json()["id"]

                # 2. Start consuming the SSE stream in the background.
                sse_events: list[dict[str, str]] = []
                stop_event = asyncio.Event()
                sse_task = asyncio.create_task(
                    _consume_sse_stream(
                        client,
                        run_id=run_id,
                        collected=sse_events,
                        stop_event=stop_event,
                    )
                )

                try:
                    # 3. Poll until the run hits requires_action; capture interrupt_id.
                    try:
                        interrupt_id = await _poll_for_requires_action(client, run_id=run_id)
                    except AssertionError as e:
                        raise AssertionError(
                            f"{e}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
                        ) from e

                    # 4. Write the approval marker BEFORE submit_tool_output --
                    #    the worker will reclaim the run as soon as
                    #    prepare_resume re-queues it, and the stub LLM polls
                    #    the marker on its next chat() call. Avoid the race
                    #    by writing the marker first.
                    approved_path.write_text(F6_APPROVED_MARKER)

                    submit_resp = await client.post(
                        f"/runs/{run_id}/submit_tool_output",
                        json={
                            "interrupt_id": interrupt_id,
                            "output": {"approved": True},
                        },
                    )
                    assert submit_resp.status_code == 200, (
                        f"submit_tool_output failed: "
                        f"{submit_resp.status_code} {submit_resp.text}\n\n"
                        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                    )
                    submit_body = submit_resp.json()
                    assert submit_body["status"] == "queued", (
                        f"after submit_tool_output, run should be queued; got "
                        f"{submit_body['status']!r}"
                    )

                    # 5. Poll until the run completes (or fails).
                    try:
                        final_body = await _poll_for_completion(client, run_id=run_id)
                    except AssertionError as e:
                        raise AssertionError(
                            f"{e}\n\nWorker logs:\n{dump_worker_logs(tmp_path)}"
                        ) from e
                    if final_body["status"] != "completed":
                        raise AssertionError(
                            f"run failed instead of completing: {final_body}\n\n"
                            f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                        )

                    # 6. Wait for the SSE stream to drain. The server closes
                    #    after the run reaches a terminal status + one drain
                    #    poll -- typically <200ms. Bound the wait so a stuck
                    #    stream surfaces as a clear failure.
                    try:
                        await asyncio.wait_for(sse_task, timeout=5.0)
                    except TimeoutError:
                        stop_event.set()
                        sse_task.cancel()
                        # Ensure cancellation propagates before we
                        # inspect ``sse_events``.
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await sse_task
                finally:
                    stop_event.set()
                    if not sse_task.done():
                        sse_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await sse_task

                # 7. Assertions on the collected SSE events.
                event_kinds = [e["event"] for e in sse_events]
                if "requires_action" not in event_kinds:
                    raise AssertionError(
                        f"SSE stream did not emit a requires_action event\n"
                        f"collected events: {event_kinds}\n\n"
                        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                    )
                # requires_action arrives during the pause; at least one event
                # must arrive AFTER it (proving the stream continued past the
                # resume). The terminal 'done' event satisfies this.
                ra_index = event_kinds.index("requires_action")
                after_resume = event_kinds[ra_index + 1 :]
                if not after_resume:
                    raise AssertionError(
                        f"no events arrived after requires_action -- stream "
                        f"may have closed prematurely\n"
                        f"collected events: {event_kinds}\n\n"
                        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                    )
                if SSE_TERMINAL_KIND not in after_resume:
                    raise AssertionError(
                        f"SSE stream did not emit terminal {SSE_TERMINAL_KIND!r} "
                        f"event after resume\n"
                        f"collected events: {event_kinds}\n\n"
                        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                    )
                # 8. Defensive: the durable interrupt row should be marked resumed.
                pending_after = await storage.get_pending_interrupt(run_id=run_id)
                if pending_after is not None:
                    raise AssertionError(
                        f"interrupt {interrupt_id} still pending after resume: "
                        f"{pending_after}\n\n"
                        f"Worker logs:\n{dump_worker_logs(tmp_path)}"
                    )

                # 9. Verify the 'done' event payload looks sane (defensive --
                #    sanity-check the SSE data field is valid JSON).
                done_events = [e for e in sse_events if e["event"] == SSE_TERMINAL_KIND]
                done_payload = json.loads(done_events[-1]["data"])
                assert isinstance(done_payload, dict), (
                    f"done event payload should be a dict; got {done_payload!r}"
                )
        finally:
            stop_worker(worker, kill=False)
    finally:
        # Reset the global storage singleton so subsequent tests in the
        # same process see a clean slate (init_storage stashed it on a
        # module-level global).
        await reset_storage_for_tests()
        await storage.close()
