"""FastAPI dependencies — storage handle + auth (impost E1)."""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends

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


async def get_storage() -> IStorage:
    """FastAPI dependency: return the initialized storage handle.

    Raises RuntimeError if called before ``init_storage`` (i.e. outside the
    app lifespan).
    """
    if _storage is None:
        raise RuntimeError("storage not initialized; call init_storage() in lifespan")
    return _storage


async def reset_storage_for_tests() -> None:
    """Test-only: close + clear the module singleton between cases."""
    global _storage
    if _storage is not None:
        await _storage.close()
        _storage = None


StorageDep = Annotated[IStorage, Depends(get_storage)]
