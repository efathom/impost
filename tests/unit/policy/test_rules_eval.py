"""D5 evaluation order: floor -> forbid -> permit -> default_effect."""

from __future__ import annotations

from typing import Any

import pytest

from impost.auth import Principal
from impost.policy import Decision, Effect, PolicyRequest, PolicySource
from impost.policy.rules import RulesEngine


def _src(policy_id: str, body: str) -> PolicySource:
    return PolicySource(id=policy_id, name=policy_id, engine="impost-rules", source=body)


def _req(
    action: str = "tool:invoke",
    *,
    claims: dict[str, Any] | None = None,
    **attributes: Any,
) -> PolicyRequest:
    """Build a request. Extra kwargs become attribute namespaces (tool=, run=)."""
    return PolicyRequest(
        principal=Principal(sub="u1", claims=claims or {}),
        action=action,
        resource_type=action.split(":", 1)[0],
        resource_id="transfer_funds",
        attributes=attributes,
    )


async def test_empty_set_returns_default_effect_allow() -> None:
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load([])
    decision = await engine.evaluate(_req())
    assert decision.effect is Effect.allow
    assert decision.policy_id is None
    assert "default_effect" in decision.reason


async def test_empty_set_returns_default_effect_deny() -> None:
    engine = RulesEngine(default_effect=Effect.deny)
    await engine.load([])
    assert (await engine.evaluate(_req())).effect is Effect.deny


async def test_permit_grants_under_default_deny() -> None:
    engine = RulesEngine(default_effect=Effect.deny)
    await engine.load([_src("p1", 'effect: permit\nactions: ["tool:invoke"]\n')])
    decision = await engine.evaluate(_req())
    assert decision.effect is Effect.allow
    assert decision.policy_id == "p1"


async def test_forbid_overrides_a_matching_permit_regardless_of_order() -> None:
    """Deny-overrides: a later forbid must beat an earlier permit."""
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load(
        [
            _src("p1", 'effect: permit\nactions: ["tool:invoke"]\n'),
            _src("f1", 'effect: forbid\nactions: ["tool:invoke"]\n'),
        ]
    )
    decision = await engine.evaluate(_req())
    assert decision.effect is Effect.deny
    assert decision.policy_id == "f1"


async def test_forbid_first_also_denies() -> None:
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load(
        [
            _src("f1", 'effect: forbid\nactions: ["tool:invoke"]\n'),
            _src("p1", 'effect: permit\nactions: ["tool:invoke"]\n'),
        ]
    )
    assert (await engine.evaluate(_req())).policy_id == "f1"


async def test_non_matching_action_is_ignored() -> None:
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load([_src("f1", 'effect: forbid\nactions: ["run:cancel"]\n')])
    decision = await engine.evaluate(_req("tool:invoke"))
    assert decision.effect is Effect.allow


async def test_wildcard_action_matches_everything() -> None:
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load([_src("f1", 'effect: forbid\nactions: ["*"]\n')])
    assert (await engine.evaluate(_req("run:cancel"))).effect is Effect.deny


async def test_resource_id_narrows_the_match() -> None:
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load(
        [
            _src(
                "f1",
                'effect: forbid\nactions: ["tool:invoke"]\n'
                'resources: { type: tool, ids: ["other_tool"] }\n',
            )
        ]
    )
    assert (await engine.evaluate(_req())).effect is Effect.allow


async def test_conditions_are_anded() -> None:
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load(
        [
            _src(
                "f1",
                'effect: forbid\nactions: ["tool:invoke"]\n'
                "when:\n"
                "  - { attr: tool.capability, op: eq, value: WRITE_PRIVATE }\n"
                "  - { attr: tool.args.amount, op: gt, value: 1000 }\n",
            )
        ]
    )
    high = _req(tool={"capability": "WRITE_PRIVATE", "args": {"amount": 5000}})
    low = _req(tool={"capability": "WRITE_PRIVATE", "args": {"amount": 10}})
    assert (await engine.evaluate(high)).effect is Effect.deny
    assert (await engine.evaluate(low)).effect is Effect.allow


async def test_forbid_fires_when_a_negative_condition_attribute_is_absent() -> None:
    """End-to-end D6: no role claim at all must still trip `role ne admin`."""
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load(
        [
            _src(
                "f1",
                'effect: forbid\nactions: ["tool:invoke"]\n'
                "when:\n  - { attr: principal.claims.role, op: ne, value: admin }\n",
            )
        ]
    )
    assert (await engine.evaluate(_req())).effect is Effect.deny
    assert (await engine.evaluate(_req(claims={"role": "admin"}))).effect is Effect.allow


async def test_load_rejects_the_whole_set_when_one_policy_is_malformed() -> None:
    """D9: skipping a bad policy is fail-open when that policy is a forbid."""
    engine = RulesEngine(default_effect=Effect.allow)
    await engine.load([_src("f1", 'effect: forbid\nactions: ["tool:invoke"]\n')])
    with pytest.raises(ValueError, match="bad"):
        await engine.load(
            [
                _src("f1", 'effect: forbid\nactions: ["tool:invoke"]\n'),
                _src("bad", "effect: nonsense\n"),
            ]
        )
    # The previously loaded set is untouched — the caller decides whether to
    # keep serving it (spec §7).
    assert (await engine.evaluate(_req())).effect is Effect.deny


async def test_evaluate_returns_a_decision_instance() -> None:
    engine = RulesEngine()
    await engine.load([])
    assert isinstance(await engine.evaluate(_req()), Decision)
