"""Core policy types + the canonical action registry (spec §5.1)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from impost.auth import Principal
from impost.policy import (
    ACTIONS,
    RESOURCE_TYPES,
    Decision,
    Effect,
    PolicyRequest,
    PolicySource,
    validate_action,
)


def test_effect_has_allow_deny_and_reserved_mask() -> None:
    """`mask` exists but is reserved (D2) — adapters may not return it yet."""
    assert Effect.allow == "allow"
    assert Effect.deny == "deny"
    assert Effect.mask == "mask"


def test_policy_request_is_frozen_and_rejects_unknown_fields() -> None:
    req = PolicyRequest(
        principal=Principal(sub="u1"),
        action="run:cancel",
        resource_type="run",
        resource_id="r1",
    )
    assert req.attributes == {}
    with pytest.raises(ValidationError):
        PolicyRequest(
            principal=Principal(sub="u1"),
            action="run:cancel",
            resource_type="run",
            bogus=1,
        )


def test_decision_defaults_policy_id_to_none() -> None:
    """policy_id=None means the default_effect decided, not a rule."""
    d = Decision(effect=Effect.allow, reason="default")
    assert d.policy_id is None


def test_action_registry_covers_every_resource_type() -> None:
    """Every action's prefix must be a declared resource type."""
    prefixes = {a.split(":", 1)[0] for a in ACTIONS}
    assert prefixes == RESOURCE_TYPES


def test_validate_action_accepts_known_and_wildcard() -> None:
    assert validate_action("tool:invoke") == "tool:invoke"
    assert validate_action("*") == "*"


def test_validate_action_rejects_typos_with_a_helpful_message() -> None:
    """Typos must fail at policy-write time, not silently never match."""
    with pytest.raises(ValueError, match="unknown action 'run:cancle'"):
        validate_action("run:cancle")


def test_policy_source_carries_only_what_an_engine_needs() -> None:
    src = PolicySource(id="p1", name="deny-transfers", engine="impost-rules", source="x")
    assert src.engine == "impost-rules"
