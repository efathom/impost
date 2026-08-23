"""ReplayEngine — turns the step ledger into (cached | fresh) decisions (impost C1).

The engine doesn't drive the agent; it answers questions like "is this step's
output cached?" The voussoir bridge already consults `RuntimeSink.find_completed_step`
directly; ReplayEngine is the standalone surface for non-bridge callers
(future worker recovery code, admin tools, etc.).
"""

from __future__ import annotations

from impost.storage.protocol import IStorage, StepRow


class ReplayEngine:
    """Stateless helper that wraps IStorage step lookups for replay."""

    def __init__(self, storage: IStorage, *, run_id: str) -> None:
        self._storage = storage
        self._run_id = run_id

    async def lookup(self, *, kind: str, args_hash: str) -> StepRow | None:
        """Return a completed step with matching kind + args_hash, or None."""
        return await self._storage.find_completed_step(
            run_id=self._run_id,
            kind=kind,
            args_hash=args_hash,
        )
