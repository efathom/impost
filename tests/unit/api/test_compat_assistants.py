"""OpenAI Assistants compat router — tenancy + run-input wiring (impost F7).

These cover the compat-specific hazards the e2e suite does not: it drives a
single well-behaved SDK client through the happy path, so it never attempts a
cross-thread run reference and never asserts that the agent actually received
the message it posted.
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from impost.api.app import create_app
from impost.api.auth import reset_auth_for_tests
from impost.api.deps import get_storage, reset_storage_for_tests

AGENT_ID = "agent-compat-v1"


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    """App with the /v1 compat router mounted and a pre-registered agent."""
    await reset_storage_for_tests()
    reset_auth_for_tests()
    tmpdir = tempfile.mkdtemp()
    dsn = f"sqlite+aiosqlite:///{Path(tmpdir) / 'compat.db'}"
    app = create_app(dsn=dsn, assistants_compat_default_agent_id=AGENT_ID)
    try:
        async with (
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac,
            app.router.lifespan_context(app),
        ):
            storage = await get_storage()
            await storage.create_agent(
                id=AGENT_ID,
                name="compat",
                entry_point="x:y",
                version="v1",
                config_path=None,
            )
            yield ac
    finally:
        await reset_storage_for_tests()
        reset_auth_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


async def _thread(client: AsyncClient) -> str:
    resp = await client.post("/v1/threads", json={})
    assert resp.status_code == 200, resp.text
    return str(resp.json()["id"])


async def _run(client: AsyncClient, thread_id: str) -> str:
    resp = await client.post(f"/v1/threads/{thread_id}/runs", json={"assistant_id": AGENT_ID})
    assert resp.status_code == 200, resp.text
    return str(resp.json()["id"])


# --------------------------- run / thread binding ---------------------------


async def test_get_run_404s_a_run_from_another_thread(client: AsyncClient) -> None:
    """A run must be reachable only under the thread it belongs to.

    Regression: the handler authorized the URL's thread and then fetched a
    caller-supplied ``run_id`` with no check that the two are related. Compat
    threads carry ``principal=None``, so the ownership guard passes for anyone
    on a thread they just created — making that thread a skeleton key for any
    run id in the deployment.
    """
    victim_thread = await _thread(client)
    victim_run = await _run(client, victim_thread)
    attacker_thread = await _thread(client)

    resp = await client.get(f"/v1/threads/{attacker_thread}/runs/{victim_run}")
    assert resp.status_code == 404

    # Still reachable under its own thread.
    ok = await client.get(f"/v1/threads/{victim_thread}/runs/{victim_run}")
    assert ok.status_code == 200
    assert ok.json()["id"] == victim_run


async def test_cancel_404s_a_run_from_another_thread(client: AsyncClient) -> None:
    """Force-cancelling someone else's run must not be reachable this way."""
    victim_thread = await _thread(client)
    victim_run = await _run(client, victim_thread)
    attacker_thread = await _thread(client)

    resp = await client.post(f"/v1/threads/{attacker_thread}/runs/{victim_run}/cancel")
    assert resp.status_code == 404

    storage = await get_storage()
    row = await storage.get_run(victim_run)
    assert row is not None
    assert row.status == "queued"  # untouched


async def test_submit_tool_outputs_404s_a_run_from_another_thread(
    client: AsyncClient,
) -> None:
    """Injecting tool output into another thread's run must not be reachable."""
    victim_thread = await _thread(client)
    victim_run = await _run(client, victim_thread)
    attacker_thread = await _thread(client)

    resp = await client.post(
        f"/v1/threads/{attacker_thread}/runs/{victim_run}/submit_tool_outputs",
        json={"tool_outputs": [{"tool_call_id": "whatever", "output": "pwned"}]},
    )
    assert resp.status_code == 404


async def test_unknown_run_404s(client: AsyncClient) -> None:
    thread_id = await _thread(client)
    resp = await client.get(f"/v1/threads/{thread_id}/runs/no-such-run")
    assert resp.status_code == 404


# ------------------------------- run input ---------------------------------


async def test_run_carries_the_threads_latest_user_message(client: AsyncClient) -> None:
    """The posted message must reach the run, not be silently dropped.

    Regression: compat ``create_run`` passed ``input=None``, and the worker
    builds a fresh in-memory session store per run — so the agent was invoked
    with an empty prompt and never saw anything the SDK posted.
    """
    thread_id = await _thread(client)
    for text in ("first question", "second question"):
        posted = await client.post(
            f"/v1/threads/{thread_id}/messages",
            json={"role": "user", "content": text},
        )
        assert posted.status_code == 200, posted.text

    run_id = await _run(client, thread_id)

    storage = await get_storage()
    row = await storage.get_run(run_id)
    assert row is not None
    assert row.input_json == {"input": "second question"}

    from impost.worker.execute import resolve_text_input

    assert resolve_text_input(row.input_json, run_id=run_id) == "second question"


async def test_run_on_an_empty_thread_has_no_input(client: AsyncClient) -> None:
    """No user messages -> no input; valid for an instructions-only agent."""
    thread_id = await _thread(client)
    run_id = await _run(client, thread_id)

    storage = await get_storage()
    row = await storage.get_run(run_id)
    assert row is not None
    assert row.input_json is None


async def test_run_flattens_content_block_messages(client: AsyncClient) -> None:
    """The SDK's content-block form round-trips back to plain prompt text."""
    thread_id = await _thread(client)
    posted = await client.post(
        f"/v1/threads/{thread_id}/messages",
        json={
            "role": "user",
            "content": [{"type": "text", "text": {"value": "block form", "annotations": []}}],
        },
    )
    assert posted.status_code == 200, posted.text

    run_id = await _run(client, thread_id)
    storage = await get_storage()
    row = await storage.get_run(run_id)
    assert row is not None
    assert row.input_json == {"input": "block form"}


# ------------------------------ SSE lifecycle -------------------------------


async def test_stream_closes_cleanly_when_the_consumer_disconnects() -> None:
    """Closing the stream mid-flight must not raise.

    Regression: the ``[DONE]`` sentinel was emitted from a ``finally``. When
    sse_starlette finalises the body iterator — ``aclose()`` on send-timeout,
    task-group cancellation on client disconnect — the generator receives
    ``GeneratorExit``, and yielding while unwinding one is illegal:
    ``RuntimeError: async generator ignored GeneratorExit``. Every client that
    closed a streamed compat run therefore logged an unhandled error.
    """
    from impost.api.compat.assistants import _stream_run_events
    from impost.storage.sqlite import SQLiteStorage

    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id, thread_id, run_id = "a", "t", "r"
        await storage.create_agent(
            id=agent_id, name="a", entry_point="x:y", version="v", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="v",
            input=None,
            idempotency_key=None,
            model=None,
            temperature=None,
        )

        # The run stays `queued`, so the generator is parked mid-poll when we
        # close it — exactly the disconnect shape.
        gen = _stream_run_events(storage, thread_id=thread_id, run_id=run_id, assistant_id=agent_id)
        first = await gen.__anext__()
        assert first["event"] == "thread.run.created"
        await gen.aclose()  # must not raise
    finally:
        await storage.close()


async def test_stream_emits_done_once_on_normal_completion() -> None:
    """A run that is already terminal streams its events and one [DONE]."""
    from impost.api.compat.assistants import _stream_run_events
    from impost.storage.sqlite import SQLiteStorage

    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id, thread_id, run_id = "a", "t", "r"
        await storage.create_agent(
            id=agent_id, name="a", entry_point="x:y", version="v", config_path=None
        )
        await storage.create_thread(
            id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
        )
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="v",
            input=None,
            idempotency_key=None,
            model=None,
            temperature=None,
        )
        await storage.cancel_run(run_id=run_id)

        events = [
            e
            async for e in _stream_run_events(
                storage, thread_id=thread_id, run_id=run_id, assistant_id=agent_id
            )
        ]
        assert [e for e in events if e.get("data") == "[DONE]"] == [{"data": "[DONE]"}]
        assert events[-1] == {"data": "[DONE]"}
    finally:
        await storage.close()
