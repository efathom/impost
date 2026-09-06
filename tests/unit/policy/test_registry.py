"""NullPolicyEngine + engine registry."""

from __future__ import annotations

import pytest

from impost.auth import Principal
from impost.errors import PolicyConfigError, PolicyDenied
from impost.policy import Effect, IPolicyEngine, PolicyRequest, PolicySource
from impost.policy.null import NullPolicyEngine
from impost.policy.registry import ENGINE_NAMES, build_engine


def _req() -> PolicyRequest:
    return PolicyRequest(principal=Principal(sub="u1"), action="tool:invoke", resource_type="tool")


async def test_null_engine_always_allows() -> None:
    engine = NullPolicyEngine()
    await engine.load([PolicySource(id="p", name="p", engine="x", source="ignored")])
    decision = await engine.evaluate(_req())
    assert decision.effect is Effect.allow
    assert decision.policy_id is None


async def test_null_engine_satisfies_the_protocol() -> None:
    assert isinstance(NullPolicyEngine(), IPolicyEngine)


async def test_rules_engine_satisfies_the_protocol() -> None:
    assert isinstance(build_engine("impost-rules", default_effect=Effect.allow), IPolicyEngine)


def test_registry_lists_built_in_engines() -> None:
    """Cedar/OPA are rollout step 6 and are deliberately absent here."""
    assert frozenset({"none", "impost-rules"}) == ENGINE_NAMES


def test_build_engine_returns_the_named_engine() -> None:
    assert build_engine("none", default_effect=Effect.allow).name == "none"
    assert build_engine("impost-rules", default_effect=Effect.deny).name == "impost-rules"


def test_build_engine_rejects_an_unknown_name() -> None:
    with pytest.raises(PolicyConfigError, match="unknown policy engine 'cedar'"):
        build_engine("cedar", default_effect=Effect.allow)


def test_policy_denied_is_an_impost_error() -> None:
    from impost.errors import ImpostError

    exc = PolicyDenied("nope", details={"policy_id": "f1"})
    assert isinstance(exc, ImpostError)
    assert exc.details["policy_id"] == "f1"


async def test_register_policy_engine_plugin() -> None:
    from impost.policy import register_policy_engine
    from impost.policy.protocol import Decision

    class _Deny:
        name = "deny-all"

        async def load(self, policies) -> None:
            return None

        async def evaluate(self, request) -> Decision:
            return Decision(
                effect=Effect.deny, policy_id="test", reason="plugin deny"
            )

    register_policy_engine("test-deny-all", lambda _effect: _Deny())
    try:
        engine = build_engine("test-deny-all", default_effect=Effect.allow)
        assert isinstance(engine, IPolicyEngine)
        decision = await engine.evaluate(_req())
        assert decision.effect is Effect.deny
        # builtins still work alongside plugins
        assert build_engine("none", default_effect=Effect.allow).name == "none"
    finally:
        from impost.policy import registry as _reg

        del _reg._CUSTOM_ENGINES["test-deny-all"]
