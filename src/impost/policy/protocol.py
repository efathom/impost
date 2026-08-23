"""Core policy types + the IPolicyEngine seam (impost 4.4, spec §5.1).

Framework-agnostic and storage-agnostic: this module imports neither
voussoir/ctxforge (the standing decoupling rule) nor ``impost.storage``, so a
policy engine can be unit-tested with no database in the picture.
"""

from __future__ import annotations

from collections.abc import Sequence
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict

from impost.auth.protocol import Principal

# Canonical action vocabulary. Strings rather than an enum: an enum in wire/
# would make every new endpoint a breaking wire change, and adapters must pass
# the action through to a foreign vocabulary (Cedar actions, Rego input) in any
# case. Validated at policy-write time so a typo fails when written instead of
# silently never matching.
ACTIONS: frozenset[str] = frozenset(
    {
        "agent:register",
        "agent:read",
        "thread:create",
        "thread:read",
        "message:append",
        "message:list",
        "run:create",
        "run:read",
        "run:cancel",
        "run:replay",
        "run:submit_output",
        "run:checkpoints",
        "events:stream",
        "tool:invoke",
    }
)

RESOURCE_TYPES: frozenset[str] = frozenset(a.split(":", 1)[0] for a in ACTIONS)

# Matches any action / any resource id in a policy.
WILDCARD = "*"


def validate_action(action: str) -> str:
    """Return ``action`` if it is known or the wildcard; raise otherwise."""
    if action == WILDCARD or action in ACTIONS:
        return action
    raise ValueError(f"unknown action {action!r}; expected one of {sorted(ACTIONS)} or '*'")


def validate_resource_type(resource_type: str) -> str:
    """Return ``resource_type`` if it is known or the wildcard; raise otherwise."""
    if resource_type == WILDCARD or resource_type in RESOURCE_TYPES:
        return resource_type
    raise ValueError(
        f"unknown resource type {resource_type!r}; expected one of {sorted(RESOURCE_TYPES)} or '*'"
    )


class Effect(StrEnum):
    """Outcome of a policy evaluation.

    ``mask`` is RESERVED and not implemented (D2). It exists because voussoir's
    ``AuthzDecision`` is three-valued, so the bridge adapter must map onto it,
    and because redacting a tool result is a plausible v2 need. Engines must
    not return it; callers raise NotImplementedError if one does. Silently
    coercing it to ``allow`` would be the dangerous reading.
    """

    allow = "allow"
    deny = "deny"
    mask = "mask"


class PolicyRequest(BaseModel):
    """One authorization question."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    principal: Principal
    action: str
    resource_type: str
    resource_id: str | None = None
    # Namespaced attribute bag supplied by the enforcement point, e.g.
    # {"resource": {...}, "tool": {...}, "run": {...}}. See spec §5.3.
    attributes: dict[str, Any] = {}


class Decision(BaseModel):
    """One authorization answer."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    effect: Effect
    # Which policy decided; None means default_effect decided.
    policy_id: str | None = None
    # Operator-facing explanation, safe to log and surfaced by
    # ``impost admin policy test``.
    reason: str


class PolicySource(BaseModel):
    """A stored policy as an engine sees it.

    Deliberately not ``PolicyRow``: engines have no business knowing about
    storage, and this keeps ``impost.policy`` importable without a database.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    name: str
    engine: str
    source: str


@runtime_checkable
class IPolicyEngine(Protocol):
    """Use this when adding a policy backend (Cedar, OPA, custom).

    ``load`` compiles a policy set; ``evaluate`` answers one request against
    the loaded set. ``evaluate`` MUST be total — it may not raise for any
    well-formed request against a successfully loaded set. An engine that
    raises is a bug, and the caller denies (spec §7).
    """

    name: str

    async def load(self, policies: Sequence[PolicySource]) -> None:
        """Compile ``policies``. Raise ValueError if any fails to compile.

        Rejection is atomic (D9): one malformed policy invalidates the whole
        set rather than being skipped, because skipping is fail-open when the
        skipped policy is a ``forbid``.
        """
        ...

    async def evaluate(self, request: PolicyRequest) -> Decision:
        """Answer one authorization question."""
        ...
