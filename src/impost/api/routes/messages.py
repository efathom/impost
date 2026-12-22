"""/threads/{thread_id}/messages endpoints — message log CRUD (impost E4)."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, Request, status
from pydantic import BaseModel, ConfigDict

from impost.api.auth import CurrentPrincipal
from impost.api.deps import StorageDep
from impost.api.policy import enforce_policy
from impost.errors import StorageError
from impost.storage.protocol import MessageRow
from impost.wire.api import Message

router = APIRouter(prefix="/threads/{thread_id}/messages", tags=["messages"])


class CreateMessageBody(BaseModel):
    """Inbound body for POST /threads/{tid}/messages.

    Mirrors :class:`CreateMessageRequest` from the wire package but kept
    route-local for symmetry with E2/E3 — the wire schema is the
    on-the-wire contract; the route body is the FastAPI binding.
    ``extra="forbid"`` rejects unknown keys so typos surface as 422
    rather than silent drops.
    """

    model_config = ConfigDict(extra="forbid")

    role: str = "user"
    content: dict[str, Any]


def _to_message(row: MessageRow) -> Message:
    """Project a MessageRow onto the public Message wire model.

    The storage row uses ``content_json`` (SQLAlchemy reserved-name
    workaround); this rename is the boundary between the persistence
    schema and the wire schema.
    """
    return Message(
        id=row.id,
        thread_id=row.thread_id,
        seq=row.seq,
        role=row.role,
        content=row.content_json,
        created_at=row.created_at,
    )


@router.post("", response_model=Message, status_code=status.HTTP_201_CREATED)
async def append_message(
    request: Request,
    thread_id: str,
    body: CreateMessageBody,
    storage: StorageDep,
    principal: CurrentPrincipal,
) -> Message:
    thread = await storage.get_thread(thread_id)
    if thread is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"thread {thread_id} not found",
        )
    if thread.principal_json is not None and thread.principal_json.get("sub") != principal.sub:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="thread owned by a different principal",
        )
    await enforce_policy(
        request,
        principal=principal,
        action="message:append",
        resource_type="message",
        resource_id=thread_id,
    )
    try:
        row = await storage.append_message(
            thread_id=thread_id, role=body.role, content=body.content
        )
    except StorageError as exc:
        # FK violation: thread_id does not name a registered thread.
        # Return 404 instead of 500 so clients can distinguish bad input
        # from server faults.
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"thread {thread_id} not found",
        ) from exc
    return _to_message(row)


@router.get("", response_model=list[Message])
async def list_messages(
    request: Request,
    thread_id: str,
    storage: StorageDep,
    principal: CurrentPrincipal,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    before: Annotated[int | None, Query(ge=1, le=2**63 - 1)] = None,
) -> list[Message]:
    # list_messages for an unknown thread returns an empty list, which is
    # the correct REST semantic for a missing collection (200 + []). A
    # thread that exists but is owned by another principal still 403s.
    thread = await storage.get_thread(thread_id)
    if thread is None:
        return []
    if thread.principal_json is not None and thread.principal_json.get("sub") != principal.sub:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="thread owned by a different principal",
        )
    await enforce_policy(
        request,
        principal=principal,
        action="message:list",
        resource_type="message",
        resource_id=thread_id,
    )
    rows = await storage.list_messages(thread_id, limit=limit, before=before)
    return [_to_message(r) for r in rows]
