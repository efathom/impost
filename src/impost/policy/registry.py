"""Engine name -> instance. Mirrors the ToolRegistry / LLMProviderRegistry shape."""

from __future__ import annotations

from collections.abc import Callable

from impost.errors import PolicyConfigError
from impost.policy.null import NullPolicyEngine
from impost.policy.protocol import Effect, IPolicyEngine
from impost.policy.rules import RulesEngine

# Cedar and OPA arrive in rollout step 6 as entries here, backed by the
# `policy` extra. Keeping the registry closed means a typo'd engine name in
# impost.yaml fails at boot rather than silently disabling authorization.
ENGINE_NAMES: frozenset[str] = frozenset({"none", "impost-rules"})

# Out-of-tree engines: name -> factory(default_effect) -> IPolicyEngine.
# Checked before builtins so plugins can also shadow a builtin name in tests.
_CUSTOM_ENGINES: dict[str, Callable[[Effect], IPolicyEngine]] = {}


def register_policy_engine(name: str, factory: Callable[[Effect], IPolicyEngine]) -> None:
    """Register a policy engine factory (P0-ext extensibility).

    Refuses to shadow built-in engine names (``ENGINE_NAMES``) so an imported
    agent/tool module cannot silently replace ``impost-rules`` with a no-op.
    """
    if name in ENGINE_NAMES:
        raise ValueError(f"cannot shadow built-in policy engine {name!r}")
    _CUSTOM_ENGINES[name] = factory


def is_known_engine(name: str) -> bool:
    """Builtin or plugin-registered engine name (for config validation)."""
    return name in ENGINE_NAMES or name in _CUSTOM_ENGINES


def known_engine_names() -> list[str]:
    """All engine names valid in config (builtins + plugins)."""
    return sorted(ENGINE_NAMES | frozenset(_CUSTOM_ENGINES))


def build_engine(name: str, *, default_effect: Effect) -> IPolicyEngine:
    """Construct the named engine.

    ``default_effect`` is ignored by engines that do not have a closed-world
    mode (``none``); it is passed uniformly so the caller need not branch.
    Built-in names always take precedence over plugin registrations.
    """
    if name == "none":
        return NullPolicyEngine()
    if name == "impost-rules":
        return RulesEngine(default_effect=default_effect)
    if name in _CUSTOM_ENGINES:
        return _CUSTOM_ENGINES[name](default_effect)
    raise PolicyConfigError(
        f"unknown policy engine {name!r}; expected one of {known_engine_names()}"
    )


__all__ = [
    "ENGINE_NAMES",
    "build_engine",
    "is_known_engine",
    "known_engine_names",
    "register_policy_engine",
]
