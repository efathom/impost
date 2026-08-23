"""POST/GET /threads/{tid}/messages (impost E4)."""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from impost.api.app import create_app
from impost.api.deps import reset_storage_for_tests


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    """Yield an ASGI-bound httpx client backed by a tmpfile SQLite DSN.

    Mirrors the threads fixture: resets the module-singleton storage at
    both setup and teardown so test ordering can't leak rows; rmtree
    handles SQLite's -wal/-shm sidecars created by aiosqlite.
    """
    await reset_storage_for_tests()
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "messages.db"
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


async def _setup_thread(client: AsyncClient) -> tuple[str, str]:
    """Helper: register an agent + thread, return (agent_id, thread_id).

    Messages need a real thread_id; SQLite FK enforcement (PRAGMA
    foreign_keys=ON in SQLiteStorage.initialize) rejects orphaned
    messages, so every POST that should succeed needs an upstream
    agent + thread.
    """
    agent_resp = await client.post(
        "/agents",
        json={"name": "demo", "entry_point": "demo:m", "version": "v1"},
    )
    agent_id = agent_resp.json()["id"]
    thread_resp = await client.post("/threads", json={"agent_id": agent_id})
    return agent_id, thread_resp.json()["id"]


async def test_post_message_returns_201_with_seq_one(client: AsyncClient) -> None:
    _, thread_id = await _setup_thread(client)
    resp = await client.post(
        f"/threads/{thread_id}/messages",
        json={"role": "user", "content": {"text": "hi"}},
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["thread_id"] == thread_id
    assert body["seq"] == 1
    assert body["role"] == "user"
    assert body["content"] == {"text": "hi"}
    assert body["id"]  # server-assigned UUID
    assert body["created_at"]  # ISO-8601


async def test_post_three_messages_then_get_returns_them_in_seq_order(
    client: AsyncClient,
) -> None:
    _, thread_id = await _setup_thread(client)
    for i in range(3):
        await client.post(
            f"/threads/{thread_id}/messages",
            json={"role": "user", "content": {"i": i}},
        )
    resp = await client.get(f"/threads/{thread_id}/messages")
    assert resp.status_code == 200
    body = resp.json()
    assert [m["seq"] for m in body] == [1, 2, 3]
    assert [m["content"]["i"] for m in body] == [0, 1, 2]


async def test_get_messages_limit_caps_response(client: AsyncClient) -> None:
    _, thread_id = await _setup_thread(client)
    for i in range(3):
        await client.post(
            f"/threads/{thread_id}/messages",
            json={"role": "user", "content": {"i": i}},
        )
    resp = await client.get(f"/threads/{thread_id}/messages?limit=2")
    assert resp.status_code == 200
    body = resp.json()
    assert [m["seq"] for m in body] == [1, 2]


async def test_get_messages_before_cursor_filters_by_seq(client: AsyncClient) -> None:
    """?before=3 returns the messages immediately before seq=3 (i.e. seq 1, 2)."""
    _, thread_id = await _setup_thread(client)
    for i in range(3):
        await client.post(
            f"/threads/{thread_id}/messages",
            json={"role": "user", "content": {"i": i}},
        )
    resp = await client.get(f"/threads/{thread_id}/messages?before=3")
    assert resp.status_code == 200
    body = resp.json()
    assert [m["seq"] for m in body] == [1, 2]


async def test_get_messages_before_and_limit_combined(client: AsyncClient) -> None:
    """?before=3&limit=1 returns seq=2 — the newest row with seq < 3 (chat-style)."""
    _, thread_id = await _setup_thread(client)
    for i in range(3):
        await client.post(
            f"/threads/{thread_id}/messages",
            json={"role": "user", "content": {"i": i}},
        )
    resp = await client.get(f"/threads/{thread_id}/messages?before=3&limit=1")
    assert resp.status_code == 200
    body = resp.json()
    assert [m["seq"] for m in body] == [2]


async def test_post_message_on_unknown_thread_returns_404(client: AsyncClient) -> None:
    """FK violation on thread_id should return 404, not 500."""
    resp = await client.post(
        "/threads/no-such-thread/messages",
        json={"role": "user", "content": {"text": "hi"}},
    )
    assert resp.status_code == 404
    assert "no-such-thread" in resp.json()["detail"]


async def test_post_message_rejects_extra_field(client: AsyncClient) -> None:
    _, thread_id = await _setup_thread(client)
    resp = await client.post(
        f"/threads/{thread_id}/messages",
        json={"role": "user", "content": {"text": "hi"}, "bogus": "x"},
    )
    assert resp.status_code == 422


async def test_post_message_missing_content_returns_422(client: AsyncClient) -> None:
    _, thread_id = await _setup_thread(client)
    resp = await client.post(f"/threads/{thread_id}/messages", json={"role": "user"})
    assert resp.status_code == 422


async def test_get_messages_on_unknown_thread_returns_200_empty(
    client: AsyncClient,
) -> None:
    """No pre-check on GET — unknown thread yields 200 with []."""
    resp = await client.get("/threads/no-such-thread/messages")
    assert resp.status_code == 200
    assert resp.json() == []
