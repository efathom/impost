"""ToolRegistry — framework-agnostic tool-name -> dispatch-path mapping (impost B5 refactor).

impost subprocess dispatch needs to know which Python module + attribute to
import per tool. Different agent frameworks (voussoir, CrewAI, LangChain)
store this information in incompatible places, often as private attributes.
Rather than introspect each framework, impost requires users to register
tools explicitly. The executor reads only `tool.name` from the framework's
tool object — universally available — and looks up the rest here.
"""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict

from impost.errors import ToolDispatchError


class ToolDispatchSpec(BaseModel):
    """Where the subprocess should import a tool from."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    module: str
    attr: str
    cacheable: bool = True


class ToolRegistry:
    """Process-local registry mapping tool name to ToolDispatchSpec.

    Populated at worker startup (B7) or by user code. Lookups raise
    ToolDispatchError if the tool was never registered — fail loudly so
    misconfigurations surface immediately instead of silently dispatching
    to the wrong module.
    """

    def __init__(self) -> None:
        self._entries: dict[str, ToolDispatchSpec] = {}

    @classmethod
    def from_yaml(cls, path: Path) -> ToolRegistry:
        """Load tools from impost.yaml's ``tools:`` section.

        Mirrors ``AgentRegistry.from_yaml`` / ``LLMProviderRegistry.from_yaml``:
        each entry is a ``name`` / ``module`` / ``attr`` (+ optional
        ``cacheable``) tuple describing where the subprocess should import the
        tool from. A missing or empty section yields an empty registry —
        tools can still be registered programmatically.
        """
        registry = cls()
        doc = yaml.safe_load(path.read_text()) or {}
        if not isinstance(doc, dict):
            raise ValueError(f"impost config {path} must be a YAML mapping")
        for entry in doc.get("tools") or []:
            spec = ToolDispatchSpec.model_validate(entry)
            registry.register(
                name=spec.name,
                module=spec.module,
                attr=spec.attr,
                cacheable=spec.cacheable,
            )
        return registry

    def register(
        self, *, name: str, module: str, attr: str, cacheable: bool = True
    ) -> ToolDispatchSpec:
        """Register a tool's dispatch path. Idempotent on identical re-registration.

        ``cacheable=False`` opts a tool out of the ``tool_invocations``
        idempotency cache (and its replay short-circuit) — it re-executes on
        every run/replay. Use for inherently non-deterministic tools (clock
        reads, random draws, one-shot side effects). The step-ledger row is
        still written so replay positions stay aligned.
        """
        spec = ToolDispatchSpec(name=name, module=module, attr=attr, cacheable=cacheable)
        existing = self._entries.get(name)
        if existing is not None and existing != spec:
            raise ToolDispatchError(
                f"tool {name!r} already registered with different dispatch path",
                details={"existing": existing.model_dump(), "incoming": spec.model_dump()},
            )
        self._entries[name] = spec
        return spec

    def lookup(self, name: str) -> ToolDispatchSpec:
        """Return the dispatch spec for `name`. Raises ToolDispatchError if unregistered."""
        spec = self._entries.get(name)
        if spec is None:
            raise ToolDispatchError(
                f"tool {name!r} not registered",
                details={"registered_names": sorted(self._entries)},
            )
        return spec

    def names(self) -> list[str]:
        """Return sorted registered tool names."""
        return sorted(self._entries)

    def __contains__(self, name: str) -> bool:
        return name in self._entries
