"""Agent registry — loads + caches operator-registered agents (impost C2)."""

from __future__ import annotations

import importlib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, field_validator


class AgentSpec(BaseModel):
    """One row from impost.yaml's `agents:` list.

    Renamed from `RegisteredAgent` (FIX-11) for consistency with
    `ToolDispatchSpec` and `LLMProviderSpec` — all three registries now
    have a `*Spec` Pydantic model representing their YAML entries.
    """

    model_config = ConfigDict(extra="forbid")

    id: str
    name: str
    entry_point: str = ""  # "my_pkg.agents:build_research"
    version: str
    llm_provider: str  # references llm_providers[].name in the same yaml
    config_path: str | None = None

    @field_validator("entry_point")
    @classmethod
    def entry_point_has_colon(cls, value: str) -> str:
        if ":" not in value:
            raise ValueError(f"entry_point must be 'module.path:factory_name', got {value!r}")
        return value


class LoadedAgent(BaseModel):
    """A registered agent paired with its resolved factory callable.

    Promoted from private ``_Loaded`` (FIX-11) to a public, frozen,
    type-named return type for ``AgentRegistry.lookup``.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    spec: AgentSpec
    factory: Callable[..., Any]


class AgentRegistry:
    """Loads registered agents from impost.yaml + caches resolved factories.

    Imports happen at registry-load time so the worker claim loop has zero
    cold-start cost when a run arrives.

    Factory contract: each registered factory accepts a single
    framework-specific container argument (e.g. ``voussoir.Container``
    when the voussoir bridge is in use) and returns a fresh agent
    instance built against that container. impost owns container
    construction; the factory configures tools/instructions/policy
    against the supplied container. Factories MUST return a fresh agent
    per call — impost appends the checkpoint middleware to
    ``agent.middleware``, which would leak across runs if the agent
    is reused.
    """

    def __init__(self) -> None:
        self._cache: dict[tuple[str, str], LoadedAgent] = {}

    @classmethod
    def from_yaml(cls, path: Path) -> AgentRegistry:
        registry = cls()
        doc = yaml.safe_load(path.read_text()) or {}
        if not isinstance(doc, dict):
            raise ValueError(f"impost config {path} must be a YAML mapping")
        for entry in doc.get("agents") or []:
            spec = AgentSpec.model_validate(entry)
            module_path, factory_name = spec.entry_point.split(":", 1)
            if not module_path or not factory_name:
                raise ValueError(
                    f"entry_point must be 'module.path:factory_name', got {spec.entry_point!r}"
                )
            module = importlib.import_module(module_path)
            factory = getattr(module, factory_name)
            if not callable(factory):
                raise TypeError(
                    f"agent entry_point {spec.entry_point!r} resolved to non-callable {factory!r}"
                )
            registry.register(spec, factory)
        return registry

    def register(self, spec: AgentSpec, factory: Callable[..., Any]) -> None:
        """Register an agent programmatically (alongside or instead of yaml).

        Idempotent on identical re-registration; raises ValueError if the
        (name, version) pair is already bound to a different factory.
        Mirrors `ToolRegistry.register` / `LLMProviderRegistry.register`
        for cross-registry API consistency (FIX-11).
        """
        key = (spec.name, spec.version)
        existing = self._cache.get(key)
        if existing is not None and existing.factory is not factory:
            raise ValueError(
                f"agent {spec.name!r} version {spec.version!r} already "
                "registered with a different factory"
            )
        self._cache[key] = LoadedAgent(spec=spec, factory=factory)

    def names(self) -> list[str]:
        """Return sorted unique agent names (de-duplicated across versions)."""
        return sorted({spec_name for (spec_name, _) in self._cache})

    def lookup(self, name: str, version: str) -> LoadedAgent:
        """Look up a registered agent by (name, version).

        Renamed from ``resolve`` (FIX-11) for verb + calling-convention
        consistency with ``ToolRegistry.lookup`` / ``LLMProviderRegistry.lookup``.
        Raises ``LookupError`` if absent.
        """
        try:
            return self._cache[(name, version)]
        except KeyError as exc:
            raise LookupError(f"agent {name!r} version {version!r} not registered") from exc

    def __contains__(self, key: tuple[str, str]) -> bool:
        return key in self._cache
