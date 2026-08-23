"""Engine name -> instance. Mirrors the ToolRegistry / LLMProviderRegistry shape."""

from __future__ import annotations

from impost.errors import PolicyConfigError
from impost.policy.null import NullPolicyEngine
from impost.policy.protocol import Effect, IPolicyEngine
from impost.policy.rules import RulesEngine

# Cedar and OPA arrive in rollout step 6 as entries here, backed by the
# `policy` extra. Keeping the registry closed means a typo'd engine name in
# impost.yaml fails at boot rather than silently disabling authorization.
ENGINE_NAMES: frozenset[str] = frozenset({"none", "impost-rules"})


def build_engine(name: str, *, default_effect: Effect) -> IPolicyEngine:
    """Construct the named engine.

    ``default_effect`` is ignored by engines that do not have a closed-world
    mode (``none``); it is passed uniformly so the caller need not branch.
    """
    if name == "none":
        return NullPolicyEngine()
    if name == "impost-rules":
        return RulesEngine(default_effect=default_effect)
    raise PolicyConfigError(
        f"unknown policy engine {name!r}; expected one of {sorted(ENGINE_NAMES)}"
    )


__all__ = ["ENGINE_NAMES", "build_engine"]
