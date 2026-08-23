"""NullPolicyEngine — the default when policy is disabled.

Always allows. The ownership floor (D3) is enforced by the call sites, not by
the engine, so running with this engine is exactly impost's pre-4.4
behaviour — which is what makes enabling the subsystem a no-op upgrade.
"""

from __future__ import annotations

from collections.abc import Sequence

from impost.policy.protocol import Decision, Effect, PolicyRequest, PolicySource


class NullPolicyEngine:
    """No-op engine. Ignores any loaded policies."""

    name = "none"

    async def load(self, policies: Sequence[PolicySource]) -> None:
        return None

    async def evaluate(self, request: PolicyRequest) -> Decision:
        return Decision(effect=Effect.allow, policy_id=None, reason="policy engine disabled")


__all__ = ["NullPolicyEngine"]
