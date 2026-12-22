"""In-process compiled policy set + invalidation (spec §5.6, D7).

``evaluate`` touches no database. That is the property that makes policy
viable at tool dispatch: a DB round-trip per decision would add a query to
every tool call of every run.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Sequence
from typing import cast

import structlog

from impost.policy.config import PolicyConfig
from impost.policy.protocol import Decision, Effect, IPolicyEngine, PolicyRequest, PolicySource
from impost.storage.protocol import IStorage

_LOG = structlog.get_logger(__name__)


class PolicyCache:
    """Owns the compiled policy set for one process.

    Also satisfies :class:`IPolicyEngine` (``name``, ``load``, ``evaluate``)
    so it can be passed directly into enforcement hooks like ``ToolGateway``.
    """

    def __init__(self, *, storage: IStorage, engine: IPolicyEngine, config: PolicyConfig) -> None:
        self._storage = storage
        self._engine = engine
        self._config = config
        self.name: str = engine.name
        self._stop = asyncio.Event()
        self._listener: asyncio.Task[None] | None = None
        self._refresher: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()
        self.generation = 0
        self.skipped_foreign = 0
        self.last_reload_failed = False

    async def load(self, policies: Sequence[PolicySource]) -> None:
        async with self._lock:
            await self._engine.load(policies)
            self.generation += 1

    async def start(self) -> None:
        """Load the set, then watch for changes.

        The initial load is NOT best-effort: a process that cannot compile its
        policy must refuse to start rather than serve with no rules (spec §7).
        """
        await self.reload()
        self._listener = asyncio.create_task(self._listen(), name="impost-policy-listener")
        self._refresher = asyncio.create_task(self._refresh(), name="impost-policy-refresh")

    async def stop(self) -> None:
        self._stop.set()
        for task in (self._listener, self._refresher):
            if task is None:
                continue
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._listener = None
        self._refresher = None

    async def reload(self) -> None:
        """Recompile from storage. Raises if the set does not compile.

        On failure the previously compiled set stays in place — the engine's
        ``load`` is atomic (D9), so a bad set never partially replaces a good
        one.
        """
        async with self._lock:
            rows = await self._storage.list_policies(enabled_only=True)
            # The CACHE filters by engine, not the engine itself. Rows naming a
            # different engine are skipped rather than treated as malformed, so
            # an operator can stage a migration between engines by writing the
            # new rows before flipping the config.
            sources = [
                PolicySource(id=r.id, name=r.name, engine=r.engine, source=r.source)
                for r in rows
                if r.engine == self._engine.name
            ]
            skipped = len(rows) - len(sources)
            try:
                await self._engine.load(sources)
            except Exception:
                self.last_reload_failed = True
                _LOG.error(
                    "policy_reload_failed",
                    engine=self._engine.name,
                    generation=self.generation,
                    policies=len(sources),
                )
                raise
            self.skipped_foreign = skipped
            self.generation += 1
            self.last_reload_failed = False
            if skipped:
                _LOG.warning(
                    "policy_rows_for_other_engine_skipped",
                    engine=self._engine.name,
                    skipped=skipped,
                )
            _LOG.info(
                "policy_loaded",
                engine=self._engine.name,
                policies=len(sources),
                generation=self.generation,
            )

    async def evaluate(self, request: PolicyRequest) -> Decision:
        if self.generation == 0:
            # Never silently fail open before initial policy load has completed.
            return Decision(
                effect=Effect.deny,
                policy_id=None,
                reason="policy cache not initialized; failing closed",
            )
        try:
            decision = await self._engine.evaluate(request)
        except NotImplementedError:
            raise
        except Exception as exc:  # noqa: BLE001
            _LOG.error(
                "policy_evaluate_error",
                engine=self._engine.name,
                action=request.action,
                error=str(exc),
            )
            return Decision(
                effect=Effect.deny,
                policy_id=None,
                reason="policy evaluation error; failing closed",
            )
        if decision.effect is Effect.mask:
            raise NotImplementedError(
                f"engine {self._engine.name!r} returned the reserved 'mask' effect; "
                "masking is not implemented (see design 4.4 D2)"
            )
        return decision

    async def _listen(self) -> None:
        """Reload on every notification. Never dies on a transient error."""
        reconnected = False
        while not self._stop.is_set():
            listener = cast(
                AsyncGenerator[str, None],
                self._storage.listen_for_policy_changes(stop=self._stop),
            )
            try:
                if reconnected:
                    # Close the reconnect blind window by refreshing immediately.
                    with contextlib.suppress(Exception):
                        await self.reload()
                async for _signal in listener:
                    if self._stop.is_set():
                        break
                    with contextlib.suppress(Exception):
                        await self.reload()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                reconnected = True
                _LOG.warning("policy_listener_failed", error=str(exc))
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), timeout=1.0)
            finally:
                with contextlib.suppress(BaseException):
                    await listener.aclose()

    async def _refresh(self) -> None:
        """Unconditional periodic reload.

        Not redundancy for its own sake: a missed notification would otherwise
        leave this host on stale policy indefinitely, and after a revoke that
        window is exactly the security-relevant one.
        """
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._config.refresh_interval_s)
            except TimeoutError:
                with contextlib.suppress(Exception):
                    await self.reload()


__all__ = ["PolicyCache"]
