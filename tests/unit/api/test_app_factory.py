"""FastAPI app factory + lifespan-managed storage (impost E1)."""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import AsyncIterator
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from impost.api.app import create_app
from impost.api.deps import get_storage, reset_storage_for_tests


@pytest.fixture
async def sqlite_dsn() -> AsyncIterator[str]:
    """Yield a tmpfile-backed SQLite DSN; tear down storage after each test.

    Resets the module singleton at setup AND teardown so leakage between
    tests is impossible regardless of test ordering. Teardown runs even
    when the test raises (try/finally), and rmtree handles SQLite's
    sidecar files (-wal, -shm, -journal).
    """
    await reset_storage_for_tests()
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "test.db"
    try:
        yield f"sqlite+aiosqlite:///{db_path}"
    finally:
        await reset_storage_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


def _expected_app_version() -> str:
    try:
        return version("impost")
    except PackageNotFoundError:
        return "0.0.0+local"


async def test_create_app_returns_fastapi_with_version(sqlite_dsn: str) -> None:
    app = create_app(dsn=sqlite_dsn)
    assert app.title == "impost"
    assert app.version == _expected_app_version()


async def test_healthz_returns_ok(sqlite_dsn: str) -> None:
    app = create_app(dsn=sqlite_dsn)
    # Drive the lifespan manually so init_storage runs, alongside the ASGI client.
    async with (
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        app.router.lifespan_context(app),
    ):
        response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_get_storage_before_lifespan_raises(sqlite_dsn: str) -> None:
    """get_storage must raise RuntimeError if init_storage was never called."""
    # No app, no lifespan — module-level _storage stays None.
    with pytest.raises(RuntimeError, match="storage not initialized"):
        await get_storage()


async def test_lifespan_initializes_storage(sqlite_dsn: str) -> None:
    """After the lifespan starts, get_storage returns the initialized handle."""
    app = create_app(dsn=sqlite_dsn)
    async with app.router.lifespan_context(app):
        storage = await get_storage()
        # Sanity: storage is usable
        agents = await storage.list_agents()
        assert agents == []


async def test_extra_routers_mounted_after_builtins(sqlite_dsn: str) -> None:
    """Plugin routers mount via create_app(extra_routers=...) (P0-ext)."""
    from fastapi import APIRouter

    router = APIRouter()

    @router.get("/x-plugin-ping")
    async def _ping() -> dict[str, str]:
        return {"status": "plugin-ok"}

    app = create_app(dsn=sqlite_dsn, extra_routers=[router])
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://t") as client:
        resp = await client.get("/x-plugin-ping")
        assert resp.status_code == 200
        assert resp.json() == {"status": "plugin-ok"}
        # builtins keep precedence and still serve
        assert (await client.get("/healthz")).status_code == 200
