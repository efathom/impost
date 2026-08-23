"""POST/GET /threads (impost E3)."""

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

    Resets the module-singleton storage at both setup and teardown so
    test ordering can't leak rows; rmtree handles SQLite's -wal/-shm
    sidecars created by aiosqlite.
    """
    await reset_storage_for_tests()
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "threads.db"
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


async def _register_agent(client: AsyncClient) -> str:
    """Helper: register an agent and return its id.

    Threads need a real agent_id; SQLite FK enforcement (PRAGMA
    foreign_keys=ON in SQLiteStorage.initialize) rejects orphaned
    threads, so every POST /threads test that should succeed needs an
    upstream agent.
    """
    resp = await client.post(
        "/agents",
        json={"name": "demo", "entry_point": "demo:m", "version": "v1"},
    )
    return resp.json()["id"]


async def test_post_thread_returns_201_with_id_and_timestamp(client: AsyncClient) -> None:
    agent_id = await _register_agent(client)
    resp = await client.post(
        "/threads",
        json={"agent_id": agent_id, "user_id": "u1", "metadata": {"k": "v"}},
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["agent_id"] == agent_id
    assert body["user_id"] == "u1"
    assert body["metadata"] == {"k": "v"}
    assert body["principal"] is None
    assert body["id"]  # server-assigned UUID
    assert body["created_at"]  # ISO-8601


async def test_get_thread_roundtrip(client: AsyncClient) -> None:
    agent_id = await _register_agent(client)
    post = await client.post("/threads", json={"agent_id": agent_id})
    thread_id = post.json()["id"]
    get = await client.get(f"/threads/{thread_id}")
    assert get.status_code == 200
    assert get.json()["id"] == thread_id
    assert get.json()["agent_id"] == agent_id


async def test_get_thread_missing_returns_404(client: AsyncClient) -> None:
    resp = await client.get("/threads/nonexistent-uuid")
    assert resp.status_code == 404
    assert resp.json()["detail"] == "thread not found"


async def test_post_thread_for_unknown_agent_returns_404(client: AsyncClient) -> None:
    """FK violation on agent_id should return 404, not 500."""
    resp = await client.post("/threads", json={"agent_id": "no-such-agent"})
    assert resp.status_code == 404
    assert "no-such-agent" in resp.json()["detail"]


async def test_post_thread_rejects_extra_field(client: AsyncClient) -> None:
    agent_id = await _register_agent(client)
    resp = await client.post("/threads", json={"agent_id": agent_id, "bogus": "x"})
    assert resp.status_code == 422


async def test_post_thread_metadata_defaults_to_empty_dict(client: AsyncClient) -> None:
    """Omitting metadata yields an empty dict, not null."""
    agent_id = await _register_agent(client)
    resp = await client.post("/threads", json={"agent_id": agent_id})
    assert resp.status_code == 201
    assert resp.json()["metadata"] == {}
