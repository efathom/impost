"""Shared test helpers.

Worker fencing (design doc 4.2, D2) makes ``claim_next_queued_run`` refuse
claims from workers that are not registered / running / not fenced. Tests
that claim runs therefore register a worker first and pass its generation
back to the claim.
"""

from __future__ import annotations

from impost.storage.protocol import IStorage


async def register_worker(storage: IStorage, worker_id: str = "w1") -> int:
    """Register a running worker and return its fencing generation."""
    return await storage.register_worker(id=worker_id, hostname="test-host", pid=1)
