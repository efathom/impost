"""/runs/{id}/events SSE stream (impost E6).

Streams the run's event log to clients via Server-Sent Events. Each
emitted record carries:

- ``id``: the event's seq (used by the client to set ``Last-Event-Id``
  on reconnect for resume).
- ``event``: the impost EventKind (``token``, ``checkpoint``, ``done``,
  ``run_failed``, etc.).
- ``data``: JSON-encoded event payload.

Resume: clients reconnecting with a ``Last-Event-Id`` header receive
only events with ``seq > last_event_id``. The endpoint is woken by
``IStorage.listen_for_run_events`` — Postgres pushes via the
``runs_events_<run_id>`` NOTIFY channel (sub-ms), SQLite polls the same
interval as before; either way the generator re-reads
``IStorage.read_events(from_seq=cursor)`` on each wake.

Stream termination: the endpoint exits when the run reaches a terminal
status (``completed``, ``failed``, ``cancelled``) AND no new events
have been pending for at least one wake cycle — this drains the final
``done`` / ``run_failed`` event before closing.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator
from typing import cast

from fastapi import APIRouter, Header, HTTPException, Request, status
from sse_starlette.sse import EventSourceResponse

from impost.api.auth import CurrentPrincipal
from impost.api.deps import StorageDep
from impost.api.policy import enforce_policy
from impost.storage.protocol import IStorage
from impost.wire.status import is_terminal_status

router = APIRouter(prefix="/runs", tags=["events"])

# After the run reaches a terminal status, do one more wake cycle to
# drain the final event(s) before closing. Otherwise the consumer may
# miss the ``done`` event that fires concurrently with status
# transition. On Postgres this adds at most one idle wake (~0.5s); on
# SQLite one poll tick (50ms).
_TERMINAL_GRACE_POLLS = 1


@router.get("/{run_id}/events")
async def stream_events(
    request: Request,
    run_id: str,
    storage: StorageDep,
    principal: CurrentPrincipal,
    last_event_id: int | None = Header(default=None, alias="Last-Event-Id", ge=0, le=2**63 - 1),
) -> EventSourceResponse:
    """Stream the run's events as SSE.

    Sends 404 if the run doesn't exist. Resume via the ``Last-Event-Id``
    header — clients should set it from the last successfully-received
    event's id on reconnect. Closes after the run reaches a terminal
    status + one drain poll.
    """
    run = await storage.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="run not found")

    thread = await storage.get_thread(run.thread_id)
    if thread is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="run thread not found")
    if thread.principal_json is not None and thread.principal_json.get("sub") != principal.sub:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="run belongs to a thread owned by a different principal",
        )
    await enforce_policy(
        request,
        principal=principal,
        action="events:stream",
        resource_type="run",
        resource_id=run_id,
    )

    sse_limiter = getattr(request.app.state, "impost_sse_limiter", None)
    if sse_limiter is not None and not sse_limiter.try_acquire():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="maximum concurrent SSE streams reached",
        )

    return EventSourceResponse(
        _event_gen(storage, run_id, last_event_id or 0, sse_limiter=sse_limiter)
    )


async def _event_gen(
    storage: IStorage,
    run_id: str,
    start_seq: int,
    *,
    sse_limiter: object | None = None,
) -> AsyncIterator[dict[str, str]]:
    """Wake on new events and yield SSE records until the run terminates.

    Each wake (Postgres NOTIFY or a poll sentinel) re-reads the event log
    from ``cursor``, then checks the run's status. Cursor semantics match
    ``IStorage.read_events`` — strictly greater-than ``from_seq``. The first
    read therefore re-emits all events when ``start_seq == 0`` and only
    post-cursor events when the client passed a ``Last-Event-Id``.

    The listener runs until ``stop`` is set, which happens in the ``finally``
    when this generator is closed — client disconnect cancels the stream and
    tears the LISTEN connection down cleanly.
    """
    cursor = start_seq
    terminal_drain_polls = 0
    stop = asyncio.Event()
    # Protocol declares AsyncIterator; the concrete implementations are async
    # generators, so cast to access ``aclose()`` for deterministic teardown.
    listener = cast(
        AsyncGenerator[str, None],
        storage.listen_for_run_events(run_id=run_id, stop=stop),
    )
    try:
        async for signal in listener:
            batch = await storage.read_events(run_id=run_id, from_seq=cursor)
            if batch:
                terminal_drain_polls = 0
                for evt in batch:
                    cursor = evt.seq
                    yield {
                        "id": str(evt.seq),
                        "event": evt.kind,
                        "data": json.dumps(evt.payload_json),
                    }

            # Check terminal status; require an empty idle wake cycle before
            # closing so trailing events (telemetry drain / saga compensations)
            # are not dropped by back-to-back NOTIFY signals.
            run = await storage.get_run(run_id)
            if run is None:
                return
            if is_terminal_status(run.status) and not batch and signal == "":
                if terminal_drain_polls >= _TERMINAL_GRACE_POLLS:
                    return
                terminal_drain_polls += 1
    finally:
        stop.set()
        try:
            # The listener may be suspended mid-iteration (yield or wait) when we
            # leave this loop — explicitly close it so its finally releases the
            # LISTEN subscription deterministically instead of at GC.
            await listener.aclose()
        finally:
            if sse_limiter is not None:
                release = getattr(sse_limiter, "release", None)
                if callable(release):
                    release()
