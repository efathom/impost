"""POST/GET /threads/{tid}/runs + /runs/{id} + submit_tool_output (impost E5)."""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from impost.api.app import create_app
from impost.api.deps import reset_storage_for_tests
from impost.storage.sqlite import SQLiteStorage
from tests._helpers import register_worker


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    """Yield an ASGI-bound httpx client backed by a tmpfile SQLite DSN.

    Mirrors the messages fixture: resets the module-singleton storage at
    both setup and teardown so test ordering can't leak rows; rmtree
    handles SQLite's -wal/-shm sidecars created by aiosqlite.
    """
    await reset_storage_for_tests()
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "runs.db"
    dsn = f"sqlite+aiosqlite:///{db_path}"
    app = create_app(dsn=dsn)
    try:
        async with (
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac,
            app.router.lifespan_context(app),
        ):
            yield ac
    finally:
        await reset_storage_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


async def _setup_thread_and_agent(client: AsyncClient) -> tuple[str, str]:
    """Helper: register an agent + thread, return (agent_id, thread_id)."""
    agent_resp = await client.post(
        "/agents",
        json={"name": "demo", "entry_point": "demo:m", "version": "v1"},
    )
    agent_id = agent_resp.json()["id"]
    thread_resp = await client.post("/threads", json={"agent_id": agent_id})
    return agent_id, thread_resp.json()["id"]


async def test_post_run_returns_201_with_queued_status_and_version_pin(
    client: AsyncClient,
) -> None:
    agent_id, thread_id = await _setup_thread_and_agent(client)
    resp = await client.post(
        f"/threads/{thread_id}/runs",
        json={"input": {"q": "hello"}},
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["thread_id"] == thread_id
    assert body["agent_id"] == agent_id
    assert body["status"] == "queued"
    assert body["agent_version_pin"] == "v1"  # pinned from agent's current version
    assert body["input"] == {"q": "hello"}
    assert body["result"] is None
    assert body["error"] is None
    assert body["requires_action"] is None
    assert body["id"]  # server-assigned UUID
    assert body["created_at"]  # ISO-8601


async def test_post_run_unknown_thread_returns_404(client: AsyncClient) -> None:
    resp = await client.post(
        "/threads/no-such-thread/runs",
        json={"input": None},
    )
    assert resp.status_code == 404
    assert "no-such-thread" in resp.json()["detail"]


async def test_post_run_concurrent_returns_409(client: AsyncClient) -> None:
    """A second POST while a run is in-flight (queued/running/...) is 409."""
    _, thread_id = await _setup_thread_and_agent(client)
    first = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    assert first.status_code == 201
    first_run_id = first.json()["id"]

    second = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    assert second.status_code == 409
    detail = second.json()["detail"]
    assert detail["code"] == "run_in_progress"
    assert detail["current_run_id"] == first_run_id
    assert detail["status"] == "queued"


async def test_post_run_after_completion_succeeds(client: AsyncClient) -> None:
    """Once the prior run is terminal, a new run on the same thread is allowed.

    Drives the run to ``completed`` via storage primitives — there's no
    worker in the unit-test scope.
    """
    _, thread_id = await _setup_thread_and_agent(client)
    first = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    first_run_id = first.json()["id"]

    # Drive the run to a terminal state out-of-band.
    from impost.api.deps import get_storage

    storage = await get_storage()
    gen = await register_worker(storage, "test-worker")
    claimed = await storage.claim_next_queued_run(worker_id="test-worker", expected_generation=gen)
    assert claimed is not None and claimed.id == first_run_id
    ok = await storage.complete_run(
        run_id=first_run_id, expected_generation=1, result={"output": "done"}
    )
    assert ok

    # Second POST should now succeed.
    second = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    assert second.status_code == 201
    assert second.json()["id"] != first_run_id


async def test_get_run_returns_row(client: AsyncClient) -> None:
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": {"x": 1}})
    run_id = post.json()["id"]
    get = await client.get(f"/runs/{run_id}")
    assert get.status_code == 200
    body = get.json()
    assert body["id"] == run_id
    assert body["thread_id"] == thread_id
    assert body["status"] == "queued"
    assert body["requires_action"] is None


async def test_get_run_missing_returns_404(client: AsyncClient) -> None:
    resp = await client.get("/runs/no-such-run")
    assert resp.status_code == 404
    assert resp.json()["detail"] == "run not found"


async def test_get_run_in_requires_action_hydrates_pending_interrupt(
    client: AsyncClient,
) -> None:
    """When the run is parked at requires_action, GET hydrates the interrupt."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    # Transition: queued -> running (claim) -> requires_action; attach interrupt.
    from impost.api.deps import get_storage

    storage = await get_storage()
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    interrupt = await storage.create_interrupt(
        run_id=run_id, kind="approve_purchase", payload={"amount": 100}
    )
    ok = await storage.set_run_requires_action(
        run_id=run_id, expected_generation=claimed.fencing_generation
    )
    assert ok

    get = await client.get(f"/runs/{run_id}")
    assert get.status_code == 200
    body = get.json()
    assert body["status"] == "requires_action"
    assert body["requires_action"] is not None
    assert body["requires_action"]["interrupt_id"] == interrupt.id
    assert body["requires_action"]["kind"] == "approve_purchase"
    assert body["requires_action"]["payload"] == {"amount": 100}


async def test_submit_tool_output_resumes_run_to_queued(client: AsyncClient) -> None:
    """submit_tool_output on a requires_action run flips it back to queued."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    from impost.api.deps import get_storage

    storage = await get_storage()
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    interrupt = await storage.create_interrupt(run_id=run_id, kind="approve", payload={})
    await storage.set_run_requires_action(
        run_id=run_id, expected_generation=claimed.fencing_generation
    )

    resp = await client.post(
        f"/runs/{run_id}/submit_tool_output",
        json={"interrupt_id": interrupt.id, "output": {"approved": True}},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "queued"
    assert body["requires_action"] is None


async def test_submit_tool_output_on_queued_run_returns_409(client: AsyncClient) -> None:
    """Submitting tool output on a run that's not awaiting input is 409."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]
    resp = await client.post(
        f"/runs/{run_id}/submit_tool_output",
        json={"interrupt_id": "irrelevant", "output": {}},
    )
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["code"] == "run_not_awaiting_input"
    assert detail["status"] == "queued"


async def test_submit_tool_output_unknown_run_returns_404(client: AsyncClient) -> None:
    resp = await client.post(
        "/runs/no-such-run/submit_tool_output",
        json={"interrupt_id": "x", "output": {}},
    )
    assert resp.status_code == 404
    assert resp.json()["detail"] == "run not found"


async def test_submit_tool_output_unknown_interrupt_returns_404(client: AsyncClient) -> None:
    """An interrupt_id that doesn't match any interrupt row must 404, not 500.

    prepare_resume raises LookupError on unknown interrupt_id; the route
    catches it and surfaces a 404 instead of leaking a server error.
    """
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    from impost.api.deps import get_storage

    storage = await get_storage()
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    await storage.create_interrupt(run_id=run_id, kind="approve", payload={})
    await storage.set_run_requires_action(
        run_id=run_id, expected_generation=claimed.fencing_generation
    )

    resp = await client.post(
        f"/runs/{run_id}/submit_tool_output",
        json={"interrupt_id": "no-such-interrupt", "output": {"approved": True}},
    )
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"]


async def test_post_run_rejects_extra_field(client: AsyncClient) -> None:
    _, thread_id = await _setup_thread_and_agent(client)
    resp = await client.post(
        f"/threads/{thread_id}/runs",
        json={"input": None, "bogus": "x"},
    )
    assert resp.status_code == 422


async def test_get_in_flight_run_for_thread_storage_layer() -> None:
    """Direct storage-layer probe: returns the queued run; None after terminal."""
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=agent_id, name="a", entry_point="a:a", version="v", config_path=None
        )
        await storage.create_thread(
            id=thread_id,
            agent_id=agent_id,
            user_id=None,
            principal=None,
            metadata={},
        )

        # No runs: None.
        in_flight = await storage.get_in_flight_run_for_thread(thread_id)
        assert in_flight is None

        # Queued run: returned.
        await storage.create_run(
            id=run_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_version_pin="v",
            input=None,
            idempotency_key=None,
        )
        in_flight = await storage.get_in_flight_run_for_thread(thread_id)
        assert in_flight is not None
        assert in_flight.id == run_id
        assert in_flight.status == "queued"

        # After terminal: None.
        gen = await register_worker(storage, "w1")
        claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert claimed is not None
        ok = await storage.complete_run(
            run_id=run_id, expected_generation=1, result={"output": "done"}
        )
        assert ok
        in_flight = await storage.get_in_flight_run_for_thread(thread_id)
        assert in_flight is None
    finally:
        await storage.close()
