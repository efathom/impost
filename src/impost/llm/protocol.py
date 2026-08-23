"""Framework-agnostic LLM provider marker for impost (impost C6 redesign).

impost itself never calls methods on a provider — framework bridges
(voussoir_bridge.*, future crewai_bridge / langchain_bridge) do. The
provider implementation MUST satisfy whichever framework-specific
protocol the chosen bridge requires (e.g. ctxforge.protocols.llm.ILLMProvider
for voussoir_bridge). impost's marker is intentionally minimal so impost
code outside the bridges has no framework dependency.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class ILLMProvider(Protocol):
    """Marker protocol — any LLM provider impost can route to.

    Bridges may require richer surfaces; impost itself only treats
    instances as opaque handles passed through to the bridge.
    """

    name: str
