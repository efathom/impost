"""PolicyCache: engine filtering, atomic reload, last-known-good (spec §5.6)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime

import pytest

from impost.auth import Principal
from impost.policy import Decision, Effect, PolicyRequest, PolicySource
from impost.policy.cache import PolicyCache
from impost.policy.config import PolicyConfig
from impost.storage.protocol import PolicyRow


def _row(name: str, engine: str = "impost-rules", *, source: str = "x") -> PolicyRow:
    now = datetime.now(tz=UTC)
    return PolicyRow(
        id=name,
        name=name,
        engine=engine,
        source=source,
        enabled=True,
        description=None,
        created_at=now,
        updated_at=now,
    )


class _FakeStorage:
    def __init__(self, rows: list[PolicyRow]) -> None:
        self.rows = rows
        self.signals: asyncio.Queue[str] = asyncio.Queue()

    async def list_policies(self, *, enabled_only: bool = True) -> list[PolicyRow]:
        return list(self.rows)

    async def listen_for_policy_changes(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        while not stop.is_set():
            get = asyncio.create_task(self.signals.get())
            waiter = asyncio.create_task(stop.wait())
            done, pending = await asyncio.wait({get, waiter}, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            if get in done:
                yield get.result()


class _RecordingEngine:
    name = "impost-rules"

    def __init__(self) -> None:
        self.loaded: list[list[str]] = []
        self.fail_next = False

    async def load(self, policies: Sequence[PolicySource]) -> None:
        if self.fail_next:
            raise ValueError("boom")
        self.loaded.append([p.id for p in policies])

    async def evaluate(self, request: PolicyRequest) -> Decision:
        return Decision(effect=Effect.allow, reason="ok")


def _config() -> PolicyConfig:
    return PolicyConfig(
        enabled=True,
        engine="impost-rules",
        default_effect=Effect.allow,
        refresh_interval_s=60.0,
    )


def _req() -> PolicyRequest:
    return PolicyRequest(principal=Principal(sub="u1"), action="tool:invoke", resource_type="tool")


async def test_reload_passes_only_matching_engine_rows() -> None:
    """The cache filters by engine, not the engine itself."""
    storage = _FakeStorage([_row("a"), _row("b", engine="cedar"), _row("c")])
    engine = _RecordingEngine()
    cache = PolicyCache(storage=storage, engine=engine, config=_config())  # type: ignore[arg-type]

    await cache.reload()

    assert engine.loaded == [["a", "c"]]


async def test_foreign_engine_rows_are_skipped_not_treated_as_malformed() -> None:
    """Staging a migration between engines must not break the live set (§5.1)."""
    storage = _FakeStorage([_row("only-cedar", engine="cedar")])
    engine = _RecordingEngine()
    cache = PolicyCache(storage=storage, engine=engine, config=_config())  # type: ignore[arg-type]

    await cache.reload()

    assert engine.loaded == [[]]
    assert cache.skipped_foreign == 1


async def test_reload_increments_generation() -> None:
    storage = _FakeStorage([_row("a")])
    cache = PolicyCache(storage=storage, engine=_RecordingEngine(), config=_config())  # type: ignore[arg-type]
    assert cache.generation == 0
    await cache.reload()
    assert cache.generation == 1


async def test_failed_reload_keeps_last_known_good_and_raises() -> None:
    """D9 + §7: a bad set does not replace a good one."""
    storage = _FakeStorage([_row("a")])
    engine = _RecordingEngine()
    cache = PolicyCache(storage=storage, engine=engine, config=_config())  # type: ignore[arg-type]
    await cache.reload()

    engine.fail_next = True
    with pytest.raises(ValueError, match="boom"):
        await cache.reload()

    assert cache.generation == 1  # unchanged
    assert cache.last_reload_failed is True
    # Still serving decisions from the good set.
    assert (await cache.evaluate(_req())).effect is Effect.allow


async def test_evaluate_delegates_to_the_engine() -> None:
    storage = _FakeStorage([])
    cache = PolicyCache(storage=storage, engine=_RecordingEngine(), config=_config())  # type: ignore[arg-type]
    await cache.reload()
    assert (await cache.evaluate(_req())).effect is Effect.allow


async def test_evaluate_rejects_a_mask_decision() -> None:
    """D2: mask is reserved; an adapter returning it is a bug, not an allow."""

    class _MaskEngine(_RecordingEngine):
        async def evaluate(self, request: PolicyRequest) -> Decision:
            return Decision(effect=Effect.mask, reason="nope")

    cache = PolicyCache(storage=_FakeStorage([]), engine=_MaskEngine(), config=_config())  # type: ignore[arg-type]
    await cache.reload()
    with pytest.raises(NotImplementedError, match="mask"):
        await cache.evaluate(_req())


async def test_start_reloads_on_notification() -> None:
    storage = _FakeStorage([_row("a")])
    engine = _RecordingEngine()
    cache = PolicyCache(storage=storage, engine=engine, config=_config())  # type: ignore[arg-type]
    await cache.start()
    try:
        assert cache.generation == 1  # start() does an initial load
        await storage.signals.put("a")
        for _ in range(50):
            if cache.generation >= 2:
                break
            await asyncio.sleep(0.01)
        assert cache.generation >= 2
    finally:
        await cache.stop()


async def test_start_fails_fast_when_the_initial_load_is_bad() -> None:
    """Boot with an uncompilable set must refuse to start (spec §7)."""
    engine = _RecordingEngine()
    engine.fail_next = True
    cache = PolicyCache(storage=_FakeStorage([_row("a")]), engine=engine, config=_config())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="boom"):
        await cache.start()
