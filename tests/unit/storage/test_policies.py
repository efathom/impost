"""Policy ORM models + schema constraints."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest
from sqlalchemy.exc import IntegrityError

from impost.storage.models import Policy, PolicyRevision
from impost.storage.sqlite import SQLiteStorage


@pytest.fixture
async def storage() -> AsyncIterator[SQLiteStorage]:
    s = SQLiteStorage(":memory:")
    await s.initialize()
    try:
        yield s
    finally:
        await s.close()


async def test_policy_name_is_unique(storage: SQLiteStorage) -> None:
    async with storage._session() as session:  # noqa: SLF001 — schema-level test
        session.add(
            Policy(
                id="p1",
                name="dup",
                engine="impost-rules",
                source="x",
                enabled=True,
                description=None,
                created_at=datetime.now(tz=UTC),
                updated_at=datetime.now(tz=UTC),
            )
        )
        await session.commit()
    async with storage._session() as session:  # noqa: SLF001
        session.add(
            Policy(
                id="p2",
                name="dup",
                engine="impost-rules",
                source="y",
                enabled=True,
                description=None,
                created_at=datetime.now(tz=UTC),
                updated_at=datetime.now(tz=UTC),
            )
        )
        with pytest.raises(IntegrityError):
            await session.commit()


async def test_policy_revision_sequence_is_unique_per_policy(
    storage: SQLiteStorage,
) -> None:
    async with storage._session() as session:  # noqa: SLF001
        session.add_all(
            [
                PolicyRevision(
                    id="r1",
                    policy_id="p1",
                    revision=1,
                    actor="op",
                    source="x",
                    enabled=True,
                    change="created",
                    created_at=datetime.now(tz=UTC),
                ),
                PolicyRevision(
                    id="r2",
                    policy_id="p1",
                    revision=1,
                    actor="op",
                    source="y",
                    enabled=True,
                    change="updated",
                    created_at=datetime.now(tz=UTC),
                ),
            ]
        )
        with pytest.raises(IntegrityError):
            await session.commit()


POLICY_TICK_TIMEOUT_S = 5.0


async def test_sqlite_policy_listener_ticks_and_stops(storage: SQLiteStorage) -> None:
    """SQLite has no NOTIFY, so the listener emits a poll sentinel.

    The tick is not optional: the admin CLI is a separate process, so even a
    single-process SQLite deployment would otherwise never see an edit.
    """
    stop = asyncio.Event()
    seen: list[str] = []

    async def consume() -> None:
        async for signal in storage.listen_for_policy_changes(stop=stop):
            seen.append(signal)
            stop.set()

    await asyncio.wait_for(consume(), timeout=POLICY_TICK_TIMEOUT_S)
    assert len(seen) == 1


async def test_sqlite_policy_listener_exits_when_already_stopped(
    storage: SQLiteStorage,
) -> None:
    stop = asyncio.Event()
    stop.set()
    seen = [s async for s in storage.listen_for_policy_changes(stop=stop)]
    assert seen == []
