"""/agents endpoints — agent registration + retrieval (impost E2)."""

from __future__ import annotations

from uuid import uuid4

from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict

from impost.api.auth import CurrentPrincipal, is_auth_configured, is_authenticated_request
from impost.api.deps import StorageDep
from impost.api.policy import enforce_policy
from impost.errors import StorageError
from impost.storage.protocol import AgentRow
from impost.wire.api import AgentRegistration

router = APIRouter(prefix="/agents", tags=["agents"])


class CreateAgentBody(BaseModel):
    """Inbound body for POST /agents.

    Mirrors :class:`AgentRegistration` minus server-allocated fields
    (``id`` and ``registered_at``). ``extra="forbid"`` rejects unknown
    keys so typos surface as 422 rather than silent drops.
    """

    model_config = ConfigDict(extra="forbid")

    name: str
    entry_point: str
    version: str
    config_path: str | None = None


def _to_registration(row: AgentRow) -> AgentRegistration:
    """Project an AgentRow onto the public AgentRegistration wire model."""
    return AgentRegistration(
        id=row.id,
        name=row.name,
        entry_point=row.entry_point,
        version=row.version,
        config_path=row.config_path,
        registered_at=row.registered_at,
    )


@router.post("", response_model=AgentRegistration, status_code=status.HTTP_201_CREATED)
async def create_agent(
    request: Request,
    body: CreateAgentBody,
    storage: StorageDep,
    principal: CurrentPrincipal,  # noqa: ARG001 -- triggers 401 in strict mode
) -> AgentRegistration:
    """Register an agent. Requires a named principal when auth is configured.

    The agent registry is a global namespace guarded by a
    ``uq_agents_name_version`` constraint, so an unauthenticated write lets
    any caller squat a (name, version) pair and grow the table without bound.
    Registration is not remote code execution — workers resolve factories from
    ``impost.yaml`` via ``AgentRegistry``, so a caller-supplied
    ``entry_point`` is stored but never imported — but it is still a
    control-plane mutation and should carry an identity.

    When no ``key_provider`` is configured impost has no identities to check
    against, so this stays open and ``/agents`` is a trusted-network-only
    surface (same posture as attaching a principal to a thread).
    """
    if is_auth_configured(request) and not is_authenticated_request(request):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="agent registration requires an authenticated principal",
        )
    await enforce_policy(
        request,
        principal=principal,
        action="agent:register",
        resource_type="agent",
        resource_id=body.name,
    )
    try:
        row = await storage.create_agent(
            id=str(uuid4()),
            name=body.name,
            entry_point=body.entry_point,
            version=body.version,
            config_path=body.config_path,
        )
    except StorageError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"agent ({body.name!r}, {body.version!r}) already exists",
        ) from exc
    return _to_registration(row)


@router.get("", response_model=list[AgentRegistration])
async def list_agents(
    request: Request, storage: StorageDep, principal: CurrentPrincipal
) -> list[AgentRegistration]:
    await enforce_policy(
        request,
        principal=principal,
        action="agent:read",
        resource_type="agent",
    )
    return [_to_registration(r) for r in await storage.list_agents()]


@router.get("/{agent_id}", response_model=AgentRegistration)
async def get_agent(
    request: Request, agent_id: str, storage: StorageDep, principal: CurrentPrincipal
) -> AgentRegistration:
    await enforce_policy(
        request,
        principal=principal,
        action="agent:read",
        resource_type="agent",
        resource_id=agent_id,
    )
    row = await storage.get_agent(agent_id)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="agent not found")
    return _to_registration(row)
