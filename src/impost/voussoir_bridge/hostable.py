"""IRuntimeHostable Protocol — what impost requires of any hosted agent (impost B1)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class IRuntimeHostable(Protocol):
    """Minimum surface impost requires from any hosted agent.

    Voussoir's `Agent` structurally satisfies this. Use when adapting a
    non-voussoir framework (CrewAI, LangGraph, custom) to impost — your
    adapter just needs to expose `name`, `run`, and `stream`.
    """

    name: str

    async def run(self, input: Any, **kwargs: Any) -> Any:
        """Run the agent to completion and return the final result."""
        ...

    async def stream(self, input: Any, **kwargs: Any) -> AsyncIterator[Any]:
        """Stream incremental events from the agent."""
        ...
