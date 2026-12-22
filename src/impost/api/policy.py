"""FastAPI policy enforcement helper — wires PolicyCache onto API routes."""

from __future__ import annotations

from typing import Any

from fastapi import HTTPException, Request, status

from impost.auth.protocol import Principal
from impost.policy.cache import PolicyCache
from impost.policy.protocol import Effect, PolicyRequest


async def enforce_policy(
    request: Request,
    *,
    principal: Principal,
    action: str,
    resource_type: str,
    resource_id: str | None = None,
    attributes: dict[str, Any] | None = None,
) -> None:
    """Evaluate the app's configured ``PolicyCache`` for an API action.

    No-op when policy is disabled (``app.state.impost_policy_cache`` is None).
    Raises HTTP 403 on ``Effect.deny`` (or unexpected evaluation error — fail
    closed).
    """
    cache: PolicyCache | None = getattr(request.app.state, "impost_policy_cache", None)
    if cache is None:
        return
    decision = await cache.evaluate(
        PolicyRequest(
            principal=principal,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            attributes=attributes or {},
        )
    )
    if decision.effect is not Effect.allow:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "code": "policy_denied",
                "action": action,
                "policy_id": decision.policy_id,
                "reason": decision.reason,
            },
        )


__all__ = ["enforce_policy"]
