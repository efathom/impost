"""/runs/{id}/events SSE stream (impost E6)."""

from __future__ import annotations

import asyncio
import json
import shutil
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from impost.api.app import create_app
from impost.api.deps import get_storage, reset_storage_for_tests
from tests._helpers import register_worker


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    """Yield an ASGI-bound httpx client backed by a tmpfile SQLite DSN.

    Mirrors the pattern in test_runs_endpoint.py: resets the
    module-singleton storage at both setup and teardown so test ordering
    can't leak rows; rmtree handles SQLite's -wal/-shm sidecars created
    by aiosqlite.
    """
    await reset_storage_for_tests()
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "events.db"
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


async def _seed_run_with_events(*, events: list[tuple[str, dict[str, object]]]) -> tuple[str, str]:
    """Create an agent/thread/run via storage primitives and append events.

    Returns ``(thread_id, run_id)``. The run is created via
    ``storage.create_run`` (queued status); the caller is expected to
    drive it to terminal before opening the SSE stream so the generator
    exits.
    """
    storage = await get_storage()
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id, name="x", entry_point="x:x", version="v", config_path=None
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
    )
    for kind, payload in events:
        await storage.append_event(run_id=run_id, kind=kind, payload=payload)
    return thread_id, run_id


async def _drive_run_to_completed(run_id: str) -> None:
    """Claim + complete the run so the SSE generator's terminal check trips."""
    storage = await get_storage()
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None and claimed.id == run_id
    ok = await storage.complete_run(
        run_id=run_id,
        expected_generation=claimed.fencing_generation,
        result={"output": "ok"},
    )
    assert ok


def _parse_sse(text: str) -> list[dict[str, str]]:
    """Parse SSE wire bytes into a list of ``{id, event, data}`` dicts.

    Each block is separated by a blank line; each line within a block
    is ``key: value``. ``sse-starlette`` uses CRLF separators
    (``\\r\\n``) so we strip trailing ``\\r`` from each split line.
    Comment lines (starting with ``:``) — used by the ping mechanism —
    are ignored.
    """
    blocks: list[dict[str, str]] = []
    current: dict[str, str] = {}
    for raw in text.split("\n"):
        line = raw.rstrip("\r")
        if line == "":
            if current:
                blocks.append(current)
                current = {}
            continue
        if line.startswith(":"):
            # SSE comment / ping — skip.
            continue
        if ":" in line:
            key, _, value = line.partition(":")
            current[key.strip()] = value.lstrip()
    if current:
        blocks.append(current)
    return blocks


async def test_stream_events_404_when_run_missing(client: AsyncClient) -> None:
    response = await client.get(f"/runs/{uuid4()}/events")
    assert response.status_code == 404
    assert response.json()["detail"] == "run not found"


async def test_stream_events_yields_all_events_then_closes_on_terminal(
    client: AsyncClient,
) -> None:
    """Submit 3 events + mark the run done; stream should emit all 3 and close."""
    _, run_id = await _seed_run_with_events(
        events=[
            ("token", {"text": "hel"}),
            ("token", {"text": "lo"}),
            ("done", {"finish_reason": "stop"}),
        ],
    )
    await _drive_run_to_completed(run_id)

    response = await asyncio.wait_for(
        client.get(f"/runs/{run_id}/events"),
        timeout=10.0,
    )
    assert response.status_code == 200
    blocks = _parse_sse(response.text)

    # All 3 events should be present in order.
    assert len(blocks) >= 3
    kinds = [b.get("event") for b in blocks[:3]]
    assert kinds == ["token", "token", "done"]
    assert blocks[0]["id"] == "1"
    assert blocks[1]["id"] == "2"
    assert blocks[2]["id"] == "3"
    assert json.loads(blocks[0]["data"]) == {"text": "hel"}
    assert json.loads(blocks[2]["data"]) == {"finish_reason": "stop"}


async def test_stream_events_resumes_via_last_event_id(
    client: AsyncClient,
) -> None:
    """A client setting Last-Event-Id: 1 receives only events with seq > 1."""
    _, run_id = await _seed_run_with_events(
        events=[
            ("token", {"text": "a"}),
            ("token", {"text": "b"}),
            ("done", {"finish_reason": "stop"}),
        ],
    )
    await _drive_run_to_completed(run_id)

    response = await asyncio.wait_for(
        client.get(
            f"/runs/{run_id}/events",
            headers={"Last-Event-Id": "1"},
        ),
        timeout=10.0,
    )
    assert response.status_code == 200
    blocks = _parse_sse(response.text)

    # First event (seq=1) skipped; we should see seq=2 and seq=3.
    assert len(blocks) >= 2
    kinds = [b.get("event") for b in blocks[:2]]
    assert kinds == ["token", "done"]
    assert blocks[0]["id"] == "2"
    assert blocks[1]["id"] == "3"
    assert json.loads(blocks[0]["data"]) == {"text": "b"}


async def test_stream_events_empty_log_still_closes_on_terminal(
    client: AsyncClient,
) -> None:
    """A run that completes without ever appending an event still closes the stream.

    Locks in that the drain-poll counter advances even when batch is always [],
    so the terminal check unconditionally fires after _TERMINAL_GRACE_POLLS cycles.
    """
    _, run_id = await _seed_run_with_events(events=[])  # no events ever
    await _drive_run_to_completed(run_id)

    response = await asyncio.wait_for(
        client.get(f"/runs/{run_id}/events"),
        timeout=10.0,
    )
    assert response.status_code == 200
    blocks = _parse_sse(response.text)
    # Stream should have closed with zero event blocks (only ping/comment lines, if any).
    event_blocks = [b for b in blocks if b.get("event")]
    assert event_blocks == []
