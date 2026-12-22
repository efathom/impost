"""The built-in ``impost-rules`` engine (spec §5.2).

Deliberately not Turing-complete. The point of shipping a small built-in is
that core stays dependency-free (D1); operators needing real expressive power
use the Cedar or OPA adapter rather than growing a second policy language
here.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from impost.policy.attributes import build_namespace, resolve_attr
from impost.policy.operators import OPERATORS, apply_operator
from impost.policy.protocol import (
    WILDCARD,
    Decision,
    Effect,
    PolicyRequest,
    PolicySource,
    validate_action,
    validate_resource_type,
)


class Condition(BaseModel):
    """One ``when`` clause. All clauses on a policy are ANDed."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    attr: str = Field(min_length=1)
    op: str
    value: Any = None

    @field_validator("op")
    @classmethod
    def _known_operator(cls, value: str) -> str:
        if value not in OPERATORS:
            raise ValueError(f"unknown operator {value!r}; expected one of {sorted(OPERATORS)}")
        return value

    @model_validator(mode="after")
    def _validate_value_for_op(self) -> Condition:
        if self.op == "exists" and not isinstance(self.value, bool):
            raise ValueError("operator 'exists' requires a boolean value (true/false)")
        if self.op in {"in", "not_in"} and not isinstance(
            self.value, (list, tuple, set, frozenset)
        ):
            raise ValueError(f"operator {self.op!r} requires a list/set value")
        if self.op == "startswith" and not isinstance(self.value, str):
            raise ValueError("operator 'startswith' requires a string value")
        return self


class ResourceMatch(BaseModel):
    """Which resources a policy applies to. Omit ``ids`` to match all."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: str
    ids: list[str] | None = None

    @field_validator("type")
    @classmethod
    def _known_type(cls, value: str) -> str:
        return validate_resource_type(value)


class RulePolicy(BaseModel):
    """One stored policy's parsed ``source``.

    ``effect`` is Literal["permit", "forbid"] rather than ``Effect`` so
    ``mask`` is unauthorable in this engine (D2) — the reserved variant exists
    for adapters, not for operators.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    effect: Literal["permit", "forbid"]
    actions: list[str] = Field(min_length=1)
    resources: ResourceMatch | None = None
    when: list[Condition] = []

    @field_validator("actions")
    @classmethod
    def _known_actions(cls, value: list[str]) -> list[str]:
        return [validate_action(action) for action in value]


def parse_rule(source: str) -> RulePolicy:
    """Parse + validate one policy's source text.

    Called at policy-write time by ``impost admin policy create/update`` and
    again at load time, so a typo fails when an operator writes it rather than
    silently never matching.
    """
    try:
        document = yaml.safe_load(source)
    except yaml.YAMLError as exc:
        raise ValueError(f"invalid YAML/JSON policy source: {exc}") from exc
    if not isinstance(document, dict):
        raise ValueError(
            f"policy source must be a YAML/JSON mapping, got {type(document).__name__}"
        )
    return RulePolicy.model_validate(document)


class RulesEngine:
    """``impost-rules`` — the built-in declarative engine.

    Evaluation order (D5), after the caller's non-configurable ownership floor:

    1. any matching ``forbid`` -> deny
    2. any matching ``permit`` -> allow
    3. otherwise -> ``default_effect``

    Deny-overrides means a matching ``forbid`` wins no matter where it sits in
    the set, so evaluation cannot short-circuit on the first ``permit``.
    """

    name = "impost-rules"

    def __init__(self, *, default_effect: Effect = Effect.allow) -> None:
        if default_effect is Effect.mask:
            raise ValueError("default_effect cannot be 'mask' (reserved, see D2)")
        self._default_effect = default_effect
        self._compiled: list[tuple[str, RulePolicy]] = []

    async def load(self, policies: Sequence[PolicySource]) -> None:
        """Compile the set atomically (D9).

        On failure the previously loaded set is left in place; the caller
        decides whether to keep serving it (reload) or refuse to start (boot).
        """
        compiled: list[tuple[str, RulePolicy]] = []
        for policy in policies:
            try:
                compiled.append((policy.id, parse_rule(policy.source)))
            except (ValueError, ValidationError) as exc:
                raise ValueError(
                    f"policy {policy.name!r} (id={policy.id}) failed to compile: {exc}"
                ) from exc
        self._compiled = compiled

    async def evaluate(self, request: PolicyRequest) -> Decision:
        namespace = build_namespace(request)
        permit: tuple[str, RulePolicy] | None = None

        for policy_id, rule in self._compiled:
            if not self._matches(rule, request, namespace):
                continue
            if rule.effect == "forbid":
                return Decision(
                    effect=Effect.deny,
                    policy_id=policy_id,
                    reason=f"forbidden by policy {policy_id}",
                )
            if permit is None:
                permit = (policy_id, rule)

        if permit is not None:
            return Decision(
                effect=Effect.allow,
                policy_id=permit[0],
                reason=f"permitted by policy {permit[0]}",
            )
        return Decision(
            effect=self._default_effect,
            policy_id=None,
            reason=f"no policy matched; default_effect={self._default_effect.value}",
        )

    def _matches(self, rule: RulePolicy, request: PolicyRequest, namespace: dict[str, Any]) -> bool:
        if WILDCARD not in rule.actions and request.action not in rule.actions:
            return False
        if rule.resources is not None:
            if rule.resources.type != WILDCARD and rule.resources.type != request.resource_type:
                return False
            ids = rule.resources.ids
            if ids is not None and WILDCARD not in ids and request.resource_id not in ids:
                return False
        for condition in rule.when:
            present, actual = resolve_attr(condition.attr, namespace)
            if not apply_operator(
                condition.op, present=present, actual=actual, expected=condition.value
            ):
                return False
        return True


__all__ = ["Condition", "ResourceMatch", "RulePolicy", "RulesEngine", "parse_rule"]
