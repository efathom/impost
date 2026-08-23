"""impost-rules policy schema + write-time validation (spec §5.2)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from impost.policy.rules import Condition, ResourceMatch, parse_rule

VALID = """
effect: forbid
actions: ["tool:invoke"]
resources: { type: tool, ids: ["transfer_funds"] }
when:
  - { attr: tool.capability, op: in, value: [WRITE_PRIVATE] }
  - { attr: principal.claims.role, op: ne, value: admin }
"""


def test_parses_a_valid_policy() -> None:
    rule = parse_rule(VALID)
    assert rule.effect == "forbid"
    assert rule.actions == ["tool:invoke"]
    assert rule.resources == ResourceMatch(type="tool", ids=["transfer_funds"])
    assert rule.when == [
        Condition(attr="tool.capability", op="in", value=["WRITE_PRIVATE"]),
        Condition(attr="principal.claims.role", op="ne", value="admin"),
    ]


def test_minimal_policy_needs_only_effect_and_actions() -> None:
    rule = parse_rule('{"effect": "permit", "actions": ["*"]}')
    assert rule.resources is None
    assert rule.when == []


def test_rejects_mask_effect() -> None:
    """D2: mask is reserved; it cannot be authored in impost-rules."""
    with pytest.raises(ValidationError):
        parse_rule('{"effect": "mask", "actions": ["*"]}')


def test_rejects_unknown_action() -> None:
    with pytest.raises(ValueError, match="unknown action 'run:cancle'"):
        parse_rule('{"effect": "permit", "actions": ["run:cancle"]}')


def test_rejects_unknown_resource_type() -> None:
    with pytest.raises(ValueError, match="unknown resource type 'widget'"):
        parse_rule('{"effect": "permit", "actions": ["*"], "resources": {"type": "widget"}}')


def test_rejects_unknown_operator() -> None:
    with pytest.raises(ValidationError):
        parse_rule(
            '{"effect": "permit", "actions": ["*"], '
            '"when": [{"attr": "a", "op": "regex", "value": "x"}]}'
        )


def test_rejects_empty_actions() -> None:
    with pytest.raises(ValidationError):
        parse_rule('{"effect": "permit", "actions": []}')


def test_rejects_unknown_top_level_keys() -> None:
    """extra=forbid so a typo'd key is not silently ignored."""
    with pytest.raises(ValidationError):
        parse_rule('{"effect": "permit", "actions": ["*"], "prority": 5}')


def test_rejects_non_mapping_source() -> None:
    with pytest.raises(ValueError, match="must be a YAML/JSON mapping"):
        parse_rule("- just\n- a\n- list\n")


def test_rejects_malformed_yaml() -> None:
    with pytest.raises(ValueError, match="invalid YAML/JSON"):
        parse_rule("{{{not yaml")
