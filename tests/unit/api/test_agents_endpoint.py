"""POST/GET/list /agents (impost E2)."""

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
    db_path = Path(tmpdir) / "agents.db"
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


async def test_post_agent_returns_201_with_id_and_timestamp(client: AsyncClient) -> None:
    resp = await client.post(
        "/agents",
        json={"name": "demo", "entry_point": "demo:make_agent", "version": "v1"},
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["name"] == "demo"
    assert body["entry_point"] == "demo:make_agent"
    assert body["version"] == "v1"
    assert body["config_path"] is None
    assert body["id"]  # server-assigned UUID
    assert body["registered_at"]  # ISO-8601


async def test_get_agent_returns_registration(client: AsyncClient) -> None:
    post = await client.post(
        "/agents",
        json={"name": "demo", "entry_point": "demo:make", "version": "v1"},
    )
    agent_id = post.json()["id"]
    get = await client.get(f"/agents/{agent_id}")
    assert get.status_code == 200
    assert get.json()["id"] == agent_id
    assert get.json()["name"] == "demo"


async def test_get_agent_missing_returns_404(client: AsyncClient) -> None:
    resp = await client.get("/agents/nonexistent-uuid")
    assert resp.status_code == 404
    assert resp.json()["detail"] == "agent not found"


async def test_list_agents_returns_posted_agents(client: AsyncClient) -> None:
    for name in ("a", "b", "c"):
        await client.post(
            "/agents",
            json={"name": name, "entry_point": f"{name}:m", "version": "v1"},
        )
    resp = await client.get("/agents")
    assert resp.status_code == 200
    names = sorted(a["name"] for a in resp.json())
    assert names == ["a", "b", "c"]


async def test_post_agent_rejects_extra_field(client: AsyncClient) -> None:
    """ConfigDict(extra='forbid') on CreateAgentBody must reject unknowns."""
    resp = await client.post(
        "/agents",
        json={
            "name": "demo",
            "entry_point": "demo:m",
            "version": "v1",
            "bogus": "not allowed",
        },
    )
    assert resp.status_code == 422


async def test_post_agent_rejects_missing_required(client: AsyncClient) -> None:
    """Missing `name` (or any other required field) yields 422."""
    resp = await client.post("/agents", json={"entry_point": "demo:m", "version": "v1"})
    assert resp.status_code == 422
