"""/threads/{tid}/runs and /runs/{id} endpoints — run lifecycle (impost E5 + E7).

E5 wired the create/get/submit_tool_output trio; E7 adds the close-out
endpoints for run management:

    POST /threads/{tid}/runs          (201, 404, 409 on in-flight conflict)
    GET  /runs/{id}                   (200 with RequiresAction hydration, 404)
    POST /runs/{id}/submit_tool_output (200, 404, 409)
    POST /runs/{id}/cancel             (200, 404, 409 on already-terminal)  -- E7
    GET  /runs/{id}/checkpoints        (200 -- empty list on no/unknown run) -- E7
    POST /runs/{id}/replay             (201, 404, 422 on cross-run cp)      -- E7

The 409 on a duplicate-in-flight run is intentional — without an opt-in
``?on_conflict=cancel`` callers must wait for the in-flight run to
finish before enqueuing the next one (or now cancel it explicitly via
POST /runs/{id}/cancel).
"""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict, Field

from impost.api.auth import CurrentPrincipal
from impost.api.deps import StorageDep
from impost.api.policy import enforce_policy
from impost.coordinator.interrupts import prepare_resume
from impost.errors import StorageError
from impost.observability.metrics import inc_runs_queued
from impost.storage.protocol import IStorage, RunRow
from impost.wire.api import Checkpoint, ReplayFromCheckpointRequest, RequiresAction, Run
from impost.wire.status import RunStatus

thread_runs_router = APIRouter(prefix="/threads/{thread_id}/runs", tags=["runs"])
runs_router = APIRouter(prefix="/runs", tags=["runs"])


class CreateRunBody(BaseModel):
    """Inbound body for POST /threads/{tid}/runs.

    Mirrors :class:`CreateRunRequest` from the wire package but kept
    route-local for symmetry with E2-E4 — the wire schema is the
    on-the-wire contract; the route body is the FastAPI binding.
    ``extra="forbid"`` rejects unknown keys so typos surface as 422
    rather than silent drops.
    """

    model_config = ConfigDict(extra="forbid")

    input: dict[str, Any] | None = None
    model: str | None = None
    temperature: float | None = None
    idempotency_key: str | None = Field(default=None, min_length=1)


class SubmitToolOutputBody(BaseModel):
    """Inbound body for POST /runs/{id}/submit_tool_output.

    Mirrors :class:`SubmitToolOutputRequest` from the wire package; kept
    route-local for symmetry with the other E-tranche route bodies.
    """

    model_config = ConfigDict(extra="forbid")

    interrupt_id: str
    output: dict[str, Any]


async def _hydrate_requires_action(storage: IStorage, run: RunRow) -> RequiresAction | None:
    """If the run is parked at requires_action, attach the pending interrupt.

    The interrupt row carries the kind + payload the operator needs to
    respond to via POST /runs/{id}/submit_tool_output. Returns None for
    runs in any other status, and None if no pending interrupt is found
    (shouldn't happen — the run only enters requires_action after a
    create_interrupt — but defended so a transient mismatch doesn't 500).
    """
    if run.status != RunStatus.requires_action.value:
        return None
    interrupt = await storage.get_pending_interrupt(run_id=run.id)
    if interrupt is None:
        return None
    return RequiresAction(
        interrupt_id=interrupt.id,
        kind=interrupt.kind,
        payload=interrupt.payload_json,
    )


def _to_run(row: RunRow, requires_action: RequiresAction | None) -> Run:
    """Project a RunRow onto the public Run wire model.

    The storage row uses ``input_json`` / ``result_json`` / ``error_json``
    (SQLAlchemy reserved-name workaround) plus internal fencing /
    claim-tracking columns the public API does not surface; this rename
    + filter is the boundary between the persistence schema and the wire
    schema. ``requires_action`` is hydrated by the caller because it
    needs a separate storage lookup.
    """
    return Run(
        id=row.id,
        thread_id=row.thread_id,
        agent_id=row.agent_id,
        agent_version_pin=row.agent_version_pin,
        status=RunStatus(row.status),
        input=row.input_json,
        result=row.result_json,
        error=row.error_json,
        last_checkpoint_id=row.last_checkpoint_id,
        requires_action=requires_action,
        model=row.model,
        temperature=row.temperature,
        created_at=row.created_at,
        started_at=row.started_at,
        finished_at=row.finished_at,
    )


async def _assert_run_owned(storage: IStorage, run: RunRow, principal_sub: str) -> None:
    """Reject access to a run whose thread carries a different principal.

    Mirrors the ownership guard on POST /threads/{tid}/runs. A thread with
    ``principal_json=None`` is unowned (any authenticated principal may
    operate on its runs); a thread with a pinned ``sub`` is only accessible
    to that principal.
    """
    thread = await storage.get_thread(run.thread_id)
    if thread is None:
        # Thread vanished; treat as not-owned for safety rather than leaking.
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="run thread not found",
        )
    if thread.principal_json is not None and thread.principal_json.get("sub") != principal_sub:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="run belongs to a thread owned by a different principal",
        )


@thread_runs_router.post("", response_model=Run, status_code=status.HTTP_201_CREATED)
async def create_run(
    request: Request,
    thread_id: str,
    body: CreateRunBody,
    storage: StorageDep,
    principal: CurrentPrincipal,
) -> Run:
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
        action="run:create",
        resource_type="run",
        resource_id=thread_id,
    )

    in_flight = await storage.get_in_flight_run_for_thread(thread_id)
    if in_flight is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "run_in_progress",
                "current_run_id": in_flight.id,
                "status": in_flight.status,
            },
        )

    # ``agent_version_pin`` records WHICH version of the agent ran this
    # run so replay (E7) re-executes against the same code. We pin to the
    # agent's currently registered version at run-creation time.
    agent = await storage.get_agent(thread.agent_id)
    if agent is None:
        # Should not happen given the thread FK guards this, but defend
        # — a soft-deleted agent would surface as missing here.
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"agent {thread.agent_id} not found",
        )

    new_run_id = str(uuid4())
    try:
        row = await storage.create_run(
            id=new_run_id,
            thread_id=thread_id,
            agent_id=thread.agent_id,
            agent_version_pin=agent.version,
            input=body.input,
            idempotency_key=body.idempotency_key,
            model=body.model,
            temperature=body.temperature,
            enforce_single_in_flight=True,
        )
    except StorageError as exc:
        if exc.details.get("code") == "run_in_progress":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=exc.details,
            ) from exc
        # FK violation (race: thread or agent deleted between checks and
        # the INSERT) — surface as 404 instead of 500.
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    if row.thread_id != thread_id:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="idempotency_key belongs to a different thread",
        )
    if row.id == new_run_id:
        inc_runs_queued(1)
    return _to_run(row, requires_action=None)


@runs_router.get("/{run_id}", response_model=Run)
async def get_run(
    request: Request, run_id: str, storage: StorageDep, principal: CurrentPrincipal
) -> Run:
    row = await storage.get_run(run_id)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="run not found")
    await _assert_run_owned(storage, row, principal.sub)
    await enforce_policy(
        request,
        principal=principal,
        action="run:read",
        resource_type="run",
        resource_id=run_id,
    )
    ra = await _hydrate_requires_action(storage, row)
    return _to_run(row, requires_action=ra)


@runs_router.post(
    "/{run_id}/submit_tool_output", response_model=Run, status_code=status.HTTP_200_OK
)
async def submit_tool_output(
    request: Request,
    run_id: str,
    body: SubmitToolOutputBody,
    storage: StorageDep,
    principal: CurrentPrincipal,
) -> Run:
    """Resume a run that's parked at requires_action.

    Delegates to ``coordinator.interrupts.prepare_resume`` (D4), which
    marks the interrupt resumed AND transitions the run back to
    ``queued``. Returns the updated run row (now queued, awaiting a
    worker to re-claim it).
    """
    row = await storage.get_run(run_id)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="run not found")
    await _assert_run_owned(storage, row, principal.sub)
    await enforce_policy(
        request,
        principal=principal,
        action="run:submit_output",
        resource_type="run",
        resource_id=run_id,
    )

    if row.status != RunStatus.requires_action.value:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "run_not_awaiting_input",
                "status": row.status,
            },
        )

    try:
        ok = await prepare_resume(
            storage=storage,
            run_id=run_id,
            interrupt_id=body.interrupt_id,
            output=body.output,
        )
    except LookupError as exc:
        # Either the interrupt_id doesn't exist or the run vanished between
        # our pre-check and the resume call. Both are caller-visible
        # missing-resource errors, not server faults.
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    if not ok:
        # Either the interrupt was already resumed OR the fenced UPDATE
        # found the run in an unexpected state. Either way the caller's
        # view of the run is stale; surface as 409 so they can re-fetch.
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "resume_failed",
                "interrupt_id": body.interrupt_id,
            },
        )

    refreshed = await storage.get_run(run_id)
    if refreshed is None:
        # TOCTOU window: a worker could in theory claim + complete + delete
        # the row between set_run_queued and get_run, though the schema
        # doesn't currently support row deletion of runs. Defensive 5xx so
        # this never silently AttributeErrors under `python -O` where bare
        # asserts are stripped.
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="run vanished immediately after resume",
        )
    return _to_run(refreshed, requires_action=None)


# --------------------------------------------------------------------------
# E7 -- cancel + replay endpoints + checkpoints listing
# --------------------------------------------------------------------------


@runs_router.post(
    "/{run_id}/cancel",
    response_model=Run,
    responses={
        404: {"description": "run not found"},
        409: {"description": "run already terminal"},
    },
)
async def cancel_run(
    request: Request, run_id: str, storage: StorageDep, principal: CurrentPrincipal
) -> Run:
    """Force-terminate a queued / running / requires_action / cancelling run.

    Bumps fencing_generation so any worker still holding the run will see
    FencingViolation on its next heartbeat / write and release silently
    (same invalidation mechanism as reclaim_run). Returns the updated Run
    wire object on success; 404 if unknown; 409 if the run is already in
    a terminal state (completed/failed/cancelled).
    """
    row = await storage.get_run(run_id)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="run not found")
    await _assert_run_owned(storage, row, principal.sub)
    await enforce_policy(
        request,
        principal=principal,
        action="run:cancel",
        resource_type="run",
        resource_id=run_id,
    )

    try:
        cancelled = await storage.cancel_run(run_id=run_id)
    except LookupError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="run not found") from exc
    if not cancelled:
        # Already terminal — surface 409 so the caller knows their view was stale.
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="run already terminal",
        )

    refreshed = await storage.get_run(run_id)
    if refreshed is None:
        # See submit_tool_output: defensive guard against an unexpected
        # vanished row between cancel + refresh. Should not happen in v1.
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="run vanished immediately after cancel",
        )
    return _to_run(refreshed, requires_action=None)


@runs_router.get("/{run_id}/checkpoints", response_model=list[Checkpoint])
async def list_checkpoints(
    request: Request, run_id: str, storage: StorageDep, principal: CurrentPrincipal
) -> list[Checkpoint]:
    """List checkpoints for a run, oldest-first by ``after_step_seq``.

    Returns ``[]`` if the run has no checkpoints yet OR if the run does
    not exist. The endpoint deliberately does not 404 on unknown run —
    checkpoints are a read-only inspection surface and clients
    legitimately query both before any snapshot has fired and to confirm
    that no replay anchor exists. A run that exists but is owned by a
    different principal still 403s.
    """
    run = await storage.get_run(run_id)
    if run is None:
        return []
    await _assert_run_owned(storage, run, principal.sub)
    await enforce_policy(
        request,
        principal=principal,
        action="run:checkpoints",
        resource_type="run",
        resource_id=run_id,
    )
    rows = await storage.list_checkpoints(run_id=run_id)
    return [
        Checkpoint(
            id=r.id,
            run_id=r.run_id,
            after_step_seq=r.after_step_seq,
            snapshot=r.snapshot_json,
            created_at=r.created_at,
        )
        for r in rows
    ]


@runs_router.post(
    "/{run_id}/replay",
    response_model=Run,
    status_code=status.HTTP_201_CREATED,
    responses={
        404: {"description": "run or checkpoint not found"},
        422: {"description": "checkpoint does not belong to this run"},
    },
)
async def replay_run(
    request: Request,
    run_id: str,
    body: ReplayFromCheckpointRequest,
    storage: StorageDep,
    principal: CurrentPrincipal,
) -> Run:
    """Clone a run from a checkpoint with the step ledger pre-populated.

    Creates a NEW run (new id, status=queued, fencing_generation=0)
    bound to the same thread + agent + agent_version_pin as the source.
    The step ledger and event log are copied up to
    ``checkpoint.after_step_seq``, so when a worker picks up the new run
    the agent loop's ``find_completed_step`` short-circuits past the
    already-completed prefix until the uncached tail.

    Returns 404 if the source run or the checkpoint id is unknown;
    returns 422 if the checkpoint exists but belongs to a different
    run (caller crossed the streams).
    """
    # Pre-check source exists so missing-run + missing-checkpoint produce
    # distinguishable 404 bodies for clients (the storage call also raises
    # LookupError on either, but the pre-check ensures the message is
    # consistent with /runs/{id} GET).
    source = await storage.get_run(run_id)
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="run not found")
    await _assert_run_owned(storage, source, principal.sub)
    await enforce_policy(
        request,
        principal=principal,
        action="run:replay",
        resource_type="run",
        resource_id=run_id,
    )

    # Replay creates a new run on the SAME thread, so it must respect the
    # one-in-flight-run-per-thread invariant that create_run enforces.
    # Without this a replay issued while the thread already has a live run
    # produces exactly the concurrent-runs state the 409 exists to prevent —
    # and both would share ``session_id=thread_id`` inside the agent.
    in_flight = await storage.get_in_flight_run_for_thread(source.thread_id)
    if in_flight is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "run_in_progress",
                "current_run_id": in_flight.id,
                "status": in_flight.status,
            },
        )

    new_run_id = str(uuid4())
    try:
        new_run = await storage.replay_from_checkpoint(
            source_run_id=run_id,
            checkpoint_id=body.from_checkpoint_id,
            new_run_id=new_run_id,
            enforce_single_in_flight=True,
        )
    except LookupError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except StorageError as exc:
        if exc.details.get("code") == "run_in_progress":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=exc.details,
            ) from exc
        # Cross-run checkpoint -> 422 (the request is shaped correctly but
        # semantically invalid for this run). Distinct from a missing
        # checkpoint which surfaces as 404 above.
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc

    inc_runs_queued(1)
    return _to_run(new_run, requires_action=None)
