"""/threads endpoints — thread CRUD (impost E3)."""

from __future__ import annotations

from uuid import uuid4

from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict

from impost.api.auth import CurrentPrincipal, is_auth_configured, is_authenticated_request
from impost.api.deps import StorageDep
from impost.api.policy import enforce_policy
from impost.errors import StorageError
from impost.storage.protocol import ThreadRow
from impost.wire.api import Thread

router = APIRouter(prefix="/threads", tags=["threads"])


class CreateThreadBody(BaseModel):
    """Inbound body for POST /threads.

    Mirrors :class:`CreateThreadRequest` from the wire package but kept
    route-local for symmetry with E2's ``CreateAgentBody`` — the wire
    schema is the on-the-wire contract; the route body is the FastAPI
    binding. ``extra="forbid"`` rejects unknown keys so typos surface as
    422 rather than silent drops.
    """

    model_config = ConfigDict(extra="forbid")

    agent_id: str
    user_id: str | None = None
    principal: dict[str, object] | None = None
    metadata: dict[str, object] = {}


def _to_thread(row: ThreadRow) -> Thread:
    """Project a ThreadRow onto the public Thread wire model.

    The storage row uses ``principal_json`` / ``metadata_json`` field
    names (SQLAlchemy reserved-name workaround); this rename is the
    boundary between the persistence schema and the wire schema.
    """
    return Thread(
        id=row.id,
        agent_id=row.agent_id,
        user_id=row.user_id,
        principal=row.principal_json,
        metadata=row.metadata_json or {},
        created_at=row.created_at,
    )


@router.post("", response_model=Thread, status_code=status.HTTP_201_CREATED)
async def create_thread(
    request: Request,
    body: CreateThreadBody,
    storage: StorageDep,
    principal: CurrentPrincipal,
) -> Thread:
    auth_configured = is_auth_configured(request)
    authenticated = is_authenticated_request(request)
    effective_principal: dict[str, object] | None = None

    if body.principal is not None:
        if not auth_configured:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="cannot attach principal: no key_provider configured",
            )
        sub = body.principal.get("sub")
        if not isinstance(sub, str) or not sub:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="principal must include a non-empty string 'sub' key for auth enforcement",
            )
        if not authenticated or sub != principal.sub:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="cannot attach a principal owned by a different subject",
            )
        # Anchor persisted claims to the verified JWT subject/claims rather than
        # allowing arbitrary attacker-forged claim dicts to be persisted.
        effective_principal = {"sub": principal.sub}
        if principal.iss is not None:
            effective_principal["iss"] = principal.iss
        if principal.aud is not None:
            effective_principal["aud"] = principal.aud
        if principal.claims:
            effective_principal["claims"] = dict(principal.claims)
    elif auth_configured and authenticated:
        # Authenticated callers always get tenant-owned threads by default so
        # omitting `principal` in strict/auth mode cannot create world-readable threads.
        effective_principal = {"sub": principal.sub}
        if principal.iss is not None:
            effective_principal["iss"] = principal.iss
        if principal.aud is not None:
            effective_principal["aud"] = principal.aud
        if principal.claims:
            effective_principal["claims"] = dict(principal.claims)

    await enforce_policy(
        request,
        principal=principal,
        action="thread:create",
        resource_type="thread",
        attributes={"resource": {"agent_id": body.agent_id}},
    )
    try:
        row = await storage.create_thread(
            id=str(uuid4()),
            agent_id=body.agent_id,
            user_id=body.user_id,
            principal=effective_principal,
            metadata=body.metadata,
        )
    except StorageError as exc:
        # FK violation (agent_id does not exist) — return 404 instead of
        # 500 so clients can distinguish bad input from server faults.
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"agent {body.agent_id} not found",
        ) from exc
    return _to_thread(row)


@router.get("/{thread_id}", response_model=Thread)
async def get_thread(
    request: Request, thread_id: str, storage: StorageDep, principal: CurrentPrincipal
) -> Thread:
    """Fetch a thread, subject to the same ownership guard as its sub-resources.

    ``principal`` is not optional decoration: auth is enforced per-route via
    the dependency rather than by middleware, so omitting it would leave this
    endpoint answerable without a bearer token even under ``strict_auth=True``.
    The response body carries ``principal``, so an unguarded read also leaks
    another tenant's claims.
    """
    row = await storage.get_thread(thread_id)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="thread not found")
    if row.principal_json is not None and row.principal_json.get("sub") != principal.sub:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="thread owned by a different principal",
        )
    await enforce_policy(
        request,
        principal=principal,
        action="thread:read",
        resource_type="thread",
        resource_id=thread_id,
    )
    return _to_thread(row)
