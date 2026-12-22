"""FastAPI dependencies — storage handle + auth (impost E1)."""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request

from impost.storage.factory import build_storage
from impost.storage.protocol import IStorage

_storage: IStorage | None = None


async def init_storage(dsn: str) -> IStorage:
    """Initialize the process-global storage handle from ``dsn``.

    Delegates DSN → backend selection to ``impost.storage.factory.build_storage``
    so worker/CLI/API agree on the mapping. Stores the handle on a
    module-level singleton so ``get_storage`` can return it without
    re-opening pools.
    """
    global _storage
    storage = build_storage(dsn)
    await storage.initialize()
    _storage = storage
    return storage


def set_global_storage(storage: IStorage | None) -> None:
    """Sync the fallback module-level storage pointer (for direct helpers/tests)."""
    global _storage
    _storage = storage


async def get_storage(request: Request | None = None) -> IStorage:
    """Return the active storage handle.

    Prefers the per-app ``app.state.impost_storage`` when a ``Request`` is
    provided, falling back to the module-level singleton initialized via
    ``init_storage`` (used by tests that pre-seed storage before creating an
    app with ``dsn=None``).
    """
    if request is not None:
        app_storage = getattr(request.app.state, "impost_storage", None)
        if app_storage is not None:
            return app_storage  # type: ignore[no-any-return]
    if _storage is None:
        raise RuntimeError("storage not initialized; call init_storage() in lifespan")
    return _storage


async def _storage_dep(request: Request) -> IStorage:
    return await get_storage(request)


async def reset_storage_for_tests() -> None:
    """Test-only: close + clear the module singleton between cases."""
    global _storage
    if _storage is not None:
        await _storage.close()
        _storage = None


StorageDep = Annotated[IStorage, Depends(_storage_dep)]
