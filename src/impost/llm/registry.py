"""LLMProviderRegistry — framework-agnostic LLM-provider name -> factory mapping."""

from __future__ import annotations

import importlib
from collections.abc import Callable
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, field_validator

from impost.llm.protocol import ILLMProvider


class LLMProviderSpec(BaseModel):
    """Where to import an LLM provider factory from.

    `factory` is a "module.path:callable" string. The callable is called
    with no args at registry-load time and must return an ILLMProvider.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    factory: str

    @field_validator("factory")
    @classmethod
    def factory_has_colon(cls, value: str) -> str:
        if ":" not in value:
            raise ValueError(f"factory must be 'module.path:callable', got {value!r}")
        return value


class LLMProviderRegistry:
    """Process-local registry mapping LLM-provider name to factory.

    Lives outside ``voussoir_bridge/`` so impost's worker subsystem never
    imports voussoir or ctxforge — the provider instance is treated as
    an opaque handle (impost.llm.ILLMProvider marker) and passed through
    to whichever bridge consumes it.

    Populated at worker startup from ``impost.yaml``'s ``llm_providers:``
    section. ``lookup(name)`` invokes the resolved factory and returns a
    fresh ILLMProvider instance.

    Lookups raise ``LookupError`` if the name was never registered — fail
    loudly so misconfigurations surface immediately.
    """

    def __init__(self) -> None:
        self._factories: dict[str, Callable[[], ILLMProvider]] = {}
        # Provider instances are cached per name. ``lookup`` is called once per
        # run, and most providers open an HTTP client in their constructor —
        # rebuilding per run meant a fresh connection pool per run and no
        # keep-alive reuse across a worker's lifetime.
        self._instances: dict[str, ILLMProvider] = {}

    @classmethod
    def from_yaml(cls, path: Path) -> LLMProviderRegistry:
        registry = cls()
        doc = yaml.safe_load(path.read_text()) or {}
        if not isinstance(doc, dict):
            raise ValueError(f"impost config {path} must be a YAML mapping")
        for entry in doc.get("llm_providers") or []:
            spec = LLMProviderSpec.model_validate(entry)
            module_path, callable_name = spec.factory.split(":", 1)
            if not module_path or not callable_name:
                raise ValueError(f"factory must be 'module.path:callable', got {spec.factory!r}")
            module = importlib.import_module(module_path)
            factory = getattr(module, callable_name)
            if not callable(factory):
                raise TypeError(
                    f"LLM provider factory {spec.factory!r} resolved to non-callable {factory!r}"
                )
            registry.register(name=spec.name, factory=factory)
        return registry

    def register(self, *, name: str, factory: Callable[[], ILLMProvider]) -> None:
        """Register a factory programmatically (alongside or instead of yaml).

        Idempotent on identical re-registration; raises ValueError if the
        name is already bound to a different factory.
        """
        existing = self._factories.get(name)
        if existing is not None and existing is not factory:
            raise ValueError(f"LLM provider {name!r} already registered with a different factory")
        self._factories[name] = factory
        # Drop any instance built from a previous identical registration so a
        # re-register always yields an instance from the current factory.
        self._instances.pop(name, None)

    def lookup(self, name: str) -> ILLMProvider:
        """Return the provider for `name`, building it on first use.

        Renamed from ``build`` (FIX-11) for verb consistency with
        ``ToolRegistry.lookup`` / ``AgentRegistry.lookup``. Callers see a
        fully-resolved provider, matching the other two registries.

        The instance is cached per name for the registry's lifetime (one
        registry per worker process). Providers are stateless request routers
        that typically open an HTTP client in their constructor, and
        ``lookup`` is called once per run — rebuilding each time meant a fresh
        connection pool per run with no keep-alive reuse. The per-run state
        that must not be shared (model/temperature overrides, the step ledger)
        lives in ``RuntimeMediatedLLMProvider``, which IS built per run.
        """
        cached = self._instances.get(name)
        if cached is not None:
            return cached
        factory = self._factories.get(name)
        if factory is None:
            raise LookupError(
                f"LLM provider {name!r} not registered (available: {sorted(self._factories)})"
            )
        instance = factory()
        self._instances[name] = instance
        return instance

    async def aclose(self) -> None:
        """Close any cached provider clients that expose ``aclose`` or ``close``."""
        for instance in list(self._instances.values()):
            aclose_fn = getattr(instance, "aclose", None)
            if callable(aclose_fn):
                await aclose_fn()
            else:
                close_fn = getattr(instance, "close", None)
                if callable(close_fn):
                    close_fn()
        self._instances.clear()

    def names(self) -> list[str]:
        return sorted(self._factories)

    def __contains__(self, name: str) -> bool:
        return name in self._factories
