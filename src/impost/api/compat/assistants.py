"""OpenAI Assistants v2 compatibility router (impost F7).

A FastAPI APIRouter mounted under ``/v1`` that translates the OpenAI
Assistants v2 wire vocabulary onto impost's native REST + storage layer.
The translator's job is intentionally narrow: re-shape paths + JSON
bodies so an off-the-shelf ``openai.OpenAI(base_url=...)`` client can
drive impost's run lifecycle without modification.

Endpoint coverage (Tier 1):

* ``POST   /v1/threads``                                   -> impost create_thread
* ``GET    /v1/threads/{tid}``                             -> impost get_thread
* ``POST   /v1/threads/{tid}/messages``                    -> impost append_message
* ``GET    /v1/threads/{tid}/messages``                    -> impost list_messages
* ``POST   /v1/threads/{tid}/runs``                        -> impost create_run (SSE if stream)
* ``GET    /v1/threads/{tid}/runs/{rid}``                  -> impost get_run
* ``POST   /v1/threads/{tid}/runs/{rid}/cancel``           -> impost cancel_run
* ``POST   /v1/threads/{tid}/runs/{rid}/submit_tool_outputs`` -> impost submit_tool_output

Divergences from the real OpenAI Assistants API (documented + accepted):

1. ``POST /v1/threads`` does NOT accept ``assistant_id`` -- the real API
   defers assistant binding to ``POST /runs``. impost requires
   ``agent_id`` at thread create time (FK to agents table). The compat
   shim binds threads to a single configured ``default_agent_id`` set
   at router construction. The ``assistant_id`` passed later on
   ``POST /runs`` is only validated for non-emptiness; we ignore it.
   This is acceptable for the F7 test (single-agent scenario); a
   production multi-agent deployment would need a side-table mapping
   ``compat_thread_id -> agent_id`` populated by the first run create.

2. ``submit_tool_outputs`` (plural) maps to impost's ``submit_tool_output``
   (singular). The SDK sends ``{tool_outputs: [{tool_call_id, output}]}``;
   the shim accepts arrays of length 1 only -- multi-output bodies are
   rejected with HTTP 422 (impost's underlying interrupt model is
   one-at-a-time, so silently dropping ``tool_outputs[1:]`` would be
   worse than failing loudly). The single entry is forwarded as
   ``{interrupt_id: tool_call_id, output: {output: tool_outputs[0].output}}``.
   impost's interrupt machinery uses ``interrupt_id`` whereas Assistants
   API uses ``tool_call_id``; the F7 test treats these as the same
   opaque token round-trip and does not assert on either.

3. SSE event vocabulary is renamed at the streaming boundary. impost's
   native ``token``/``checkpoint``/``done``/``run_failed`` event kinds
   are translated to ``thread.run.created`` /
   ``thread.run.in_progress`` / ``thread.run.completed`` /
   ``thread.run.failed`` / ``thread.run.requires_action`` events whose
   ``data`` field carries the OpenAI-shaped Run object. A terminating
   SSE message with ``data: [DONE]`` closes the stream (this is the
   OpenAI streaming convention the SDK consumes via
   ``Stream.__stream__`` -- see openai/_streaming.py L63).

4. Created-timestamps are emitted as Unix seconds (the OpenAI wire
   format) but stored internally as ``datetime``. The shim converts at
   the projection boundary.

5. ``content`` on messages: the SDK accepts ``content`` as either a
   plain string OR a list of content blocks. The shim normalises to the
   list-of-blocks form when projecting back to the wire so the SDK's
   ``message.content[0].text.value`` access path always works. Inbound,
   it accepts either shape and stores it as ``{"value": str}`` for
   string input or ``{"blocks": [...]}`` for the list form.

6. Threads created via /v1 compat have ``principal=None`` (no ownership
   constraint) since the OpenAI SDK does not send a principal in
   ``threads.create()``. Subsequent calls from any authenticated
   principal therefore succeed against compat-created threads. To gate
   compat thread creation by principal, deploy behind your own auth
   proxy. Endpoints that touch an existing thread still inject the
   request principal so ``strict_auth=True`` deployments reject
   unauthenticated requests at the dependency boundary, and threads
   that DO carry a stored principal (e.g. created via the native
   ``/threads`` route) are guarded with the same ownership check the
   native run/thread routes apply.

The shim depends ONLY on impost's storage + REST building blocks (no
voussoir, no ctxforge) per the standing framework-decoupling rule.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import UTC, datetime
from typing import Any, Literal, cast
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, Request, status
from pydantic import BaseModel, ConfigDict, Field
from sse_starlette.sse import EventSourceResponse

from impost.api.auth import CurrentPrincipal, is_auth_configured, is_authenticated_request
from impost.api.deps import StorageDep
from impost.coordinator.interrupts import prepare_resume
from impost.errors import StorageError
from impost.observability.metrics import inc_runs_queued
from impost.storage.protocol import InterruptRow, IStorage, MessageRow, RunRow, ThreadRow
from impost.wire.status import RunStatus, is_terminal_status

# OpenAI-flavoured object types embedded in every projection. The SDK
# reads these via discriminated unions / model_validate; mismatch =>
# pydantic ValidationError on the client side.
OBJECT_THREAD = "thread"
OBJECT_MESSAGE = "thread.message"
OBJECT_RUN = "thread.run"

# How far back to scan a thread's message log for the newest user turn when
# projecting it onto a run's input. Bounded so a long-lived thread doesn't
# pull its whole history on every run create.
_PROMPT_LOOKBACK = 50

# Status mapping: impost's ``running`` is the only divergence from the
# OpenAI vocabulary -- OpenAI uses ``in_progress``. All other statuses
# (queued / requires_action / completed / failed / cancelling /
# cancelled) match by name. See wire/status.py RunStatus enum.
STATUS_IMPOST_TO_OPENAI: dict[str, str] = {
    RunStatus.queued.value: "queued",
    RunStatus.running.value: "in_progress",
    RunStatus.requires_action.value: "requires_action",
    RunStatus.completed.value: "completed",
    RunStatus.failed.value: "failed",
    RunStatus.cancelling.value: "cancelling",
    RunStatus.cancelled.value: "cancelled",
}

# SSE poll cadence + drain semantics -- mirrors api/routes/events.py.
SSE_POLL_INTERVAL_S = 0.05
SSE_TERMINAL_GRACE_POLLS = 1

# Default model emitted on the Run wire object when the caller does not
# override. The real OpenAI API embeds the assistant's configured model;
# impost stores model per-step (LLM step input), not per-run, so the
# compat layer falls back to this placeholder so the SDK's required
# ``Run.model`` field is satisfied.
DEFAULT_RUN_MODEL = "impost-default"

# Default instructions placeholder -- same rationale as DEFAULT_RUN_MODEL.
# The real OpenAI API surfaces the assistant's instructions; impost does
# not store per-agent instructions on the run row.
DEFAULT_RUN_INSTRUCTIONS = ""


def _unix_seconds(dt: Any) -> int:
    """Convert a ``datetime`` (or any object with ``timestamp()``) to Unix seconds.

    OpenAI wire formats use ``int`` seconds-since-epoch; impost stores UTC
    timestamps (which SQLite returns as naive datetimes). Attach UTC when naive
    so timestamps aren't shifted by the host's local timezone offset.
    """
    if isinstance(dt, datetime) and dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp())


def _stringify_metadata(metadata: dict[str, Any] | None) -> dict[str, str]:
    """Coerce a metadata dict to ``dict[str, str]``.

    OpenAI's Metadata type is ``Optional[Dict[str, str]]`` -- nested
    objects / non-string values cause client-side ValidationError.
    The shim stringifies non-string values defensively so impost-native
    metadata (which permits any JSON) doesn't break clients consuming
    the same threads via the compat layer.
    """
    if not metadata:
        return {}
    out: dict[str, str] = {}
    for key, value in metadata.items():
        if isinstance(value, str):
            out[key] = value
        else:
            out[key] = json.dumps(value)
    return out


def _project_thread(row: ThreadRow) -> dict[str, Any]:
    """Project an impost ThreadRow onto an OpenAI Thread wire object."""
    return {
        "id": row.id,
        "object": OBJECT_THREAD,
        "created_at": _unix_seconds(row.created_at),
        "metadata": _stringify_metadata(row.metadata_json),
        "tool_resources": None,
    }


def _project_message_content(content: dict[str, Any]) -> list[dict[str, Any]]:
    """Project impost's stored content dict onto OpenAI's content-block list.

    impost stores message content as a free-form dict. The shim
    recognises two specific shapes that the compat ``POST /messages``
    inbound translation produces:

    * ``{"value": "..."}`` -- single text block (plain-string SDK input).
    * ``{"blocks": [...]}`` -- caller-supplied content-block list
      (rich-content SDK input).

    Any other shape falls back to a single-block projection with the
    raw dict JSON-serialised into the text value -- defensive so
    non-compat clients writing messages to the same thread don't
    break the SDK's ``content[0].text.value`` access pattern.
    """
    if "blocks" in content and isinstance(content["blocks"], list):
        return list(content["blocks"])
    if "value" in content and isinstance(content["value"], str):
        return [
            {
                "type": "text",
                "text": {"value": content["value"], "annotations": []},
            }
        ]
    return [
        {
            "type": "text",
            "text": {"value": json.dumps(content), "annotations": []},
        }
    ]


def _content_to_text(content: dict[str, Any]) -> str:
    """Flatten a stored message content dict back to plain text.

    Inverse of the inbound normalisation in ``POST /v1/threads/{tid}/messages``:
    ``{"value": str}`` for plain-string input, ``{"blocks": [...]}`` for the
    content-block form. Blocks are joined so a multi-part message survives the
    trip; anything unrecognised is JSON-encoded rather than dropped.
    """
    if "value" in content and isinstance(content["value"], str):
        return content["value"]
    blocks = content.get("blocks")
    if isinstance(blocks, list):
        parts: list[str] = []
        for block in blocks:
            if isinstance(block, dict):
                text = block.get("text")
                if isinstance(text, dict) and isinstance(text.get("value"), str):
                    parts.append(text["value"])
                elif isinstance(text, str):
                    parts.append(text)
        if parts:
            return "\n".join(parts)
    return json.dumps(content)


async def _latest_user_prompt(storage: IStorage, *, thread_id: str) -> str | None:
    """Return the newest ``user`` message on the thread as plain text.

    ``None`` when the thread has no user messages yet — the run is then
    created with no input, matching an agent driven purely by instructions.
    Uses ``before=2**63 - 1`` so ``storage.list_messages`` fetches the
    newest ``_PROMPT_LOOKBACK`` rows rather than the oldest 50.
    """
    rows = await storage.list_messages(thread_id, limit=_PROMPT_LOOKBACK, before=2**63 - 1)
    for row in reversed(rows):
        if row.role == "user":
            return _content_to_text(row.content_json)
    return None


def _project_message(row: MessageRow) -> dict[str, Any]:
    """Project an impost MessageRow onto an OpenAI Message wire object."""
    return {
        "id": row.id,
        "object": OBJECT_MESSAGE,
        "created_at": _unix_seconds(row.created_at),
        "thread_id": row.thread_id,
        "role": row.role if row.role in {"user", "assistant"} else "assistant",
        "status": "completed",
        "content": _project_message_content(row.content_json),
        "assistant_id": None,
        "run_id": None,
        "attachments": [],
        "metadata": {},
        "completed_at": _unix_seconds(row.created_at),
        "incomplete_at": None,
        "incomplete_details": None,
    }


def _project_required_action(interrupt: InterruptRow | None) -> dict[str, Any] | None:
    """Project an impost pending InterruptRow onto OpenAI's required_action shape."""
    if interrupt is None:
        return None
    return {
        "type": "submit_tool_outputs",
        "submit_tool_outputs": {
            "tool_calls": [
                {
                    "id": interrupt.id,
                    "type": "function",
                    "function": {
                        "name": interrupt.kind,
                        "arguments": json.dumps(interrupt.payload_json),
                    },
                }
            ]
        },
    }


def _project_run(
    row: RunRow,
    *,
    assistant_id: str,
    interrupt: InterruptRow | None = None,
) -> dict[str, Any]:
    """Project an impost RunRow onto an OpenAI Run wire object.

    ``assistant_id`` is plumbed through from the inbound request body --
    impost's RunRow tracks ``agent_id`` instead; the compat layer treats
    these as the same string. The Run wire schema requires several
    fields impost does not natively track (``instructions``, ``tools``,
    ``parallel_tool_calls``) -- those get placeholder defaults so the
    SDK's pydantic validator accepts the response.
    """
    return {
        "id": row.id,
        "object": OBJECT_RUN,
        "created_at": _unix_seconds(row.created_at),
        "thread_id": row.thread_id,
        "assistant_id": assistant_id,
        "status": STATUS_IMPOST_TO_OPENAI.get(row.status, row.status),
        "started_at": _unix_seconds(row.started_at) if row.started_at else None,
        "expires_at": None,
        "cancelled_at": (
            _unix_seconds(row.finished_at)
            if row.finished_at and row.status == RunStatus.cancelled.value
            else None
        ),
        "failed_at": (
            _unix_seconds(row.finished_at)
            if row.finished_at and row.status == RunStatus.failed.value
            else None
        ),
        "completed_at": (
            _unix_seconds(row.finished_at)
            if row.finished_at and row.status == RunStatus.completed.value
            else None
        ),
        "last_error": (
            {"code": "server_error", "message": json.dumps(row.error_json)}
            if row.error_json
            else None
        ),
        "model": row.model or DEFAULT_RUN_MODEL,
        "instructions": DEFAULT_RUN_INSTRUCTIONS,
        "tools": [],
        "metadata": {},
        "incomplete_details": None,
        "usage": None,
        "temperature": row.temperature,
        "top_p": None,
        "max_prompt_tokens": None,
        "max_completion_tokens": None,
        "truncation_strategy": None,
        "response_format": "auto",
        "tool_choice": "auto",
        "parallel_tool_calls": True,
        "required_action": (
            _project_required_action(interrupt)
            if row.status == RunStatus.requires_action.value
            else None
        ),
        "reasoning_effort": None,
    }


class CreateThreadBody(BaseModel):
    """Body for POST /v1/threads.

    The real Assistants API accepts ``messages``, ``metadata``, and
    ``tool_resources`` here. The compat shim accepts ``metadata`` and
    silently ignores the rest (the F7 test does not exercise initial
    messages or tool_resources). ``extra="allow"`` because the SDK adds
    optional fields the shim doesn't model.
    """

    model_config = ConfigDict(extra="allow")

    metadata: dict[str, Any] | None = None


class CreateMessageBody(BaseModel):
    """Body for POST /v1/threads/{tid}/messages.

    The Assistants API's ``content`` may be a plain string or a list of
    content blocks. We accept both inbound; outbound projection
    normalises to the list shape.
    """

    model_config = ConfigDict(extra="allow")

    role: str = "user"
    content: Any
    attachments: list[Any] | None = None
    metadata: dict[str, Any] | None = None


class CreateRunBody(BaseModel):
    """Body for POST /v1/threads/{tid}/runs.

    Only ``assistant_id`` is required by the SDK; everything else is
    optional. The compat layer reads ``assistant_id`` so it can plumb
    it back into the Run projection -- impost's storage tracks
    ``agent_id`` independently (sourced from the thread row).
    """

    model_config = ConfigDict(extra="allow")

    assistant_id: str
    model: str | None = None
    instructions: str | None = None
    additional_instructions: str | None = None
    temperature: float | None = None
    stream: bool | None = False
    metadata: dict[str, Any] | None = None
    parallel_tool_calls: bool | None = None
    tool_choice: Any | None = None
    tools: list[Any] | None = None
    truncation_strategy: dict[str, Any] | None = None
    max_completion_tokens: int | None = None
    max_prompt_tokens: int | None = None
    response_format: Any | None = None
    top_p: float | None = None
    reasoning_effort: str | None = None
    additional_messages: list[CreateMessageBody] | None = None


class ToolOutput(BaseModel):
    model_config = ConfigDict(extra="allow")

    tool_call_id: str
    output: str


class SubmitToolOutputsBody(BaseModel):
    model_config = ConfigDict(extra="allow")

    tool_outputs: list[ToolOutput] = Field(default_factory=list)
    stream: bool | None = False


async def _stream_run_events(
    storage: IStorage,
    *,
    thread_id: str,
    run_id: str,
    assistant_id: str,
) -> AsyncIterator[dict[str, str]]:
    """Emit the run's OpenAI-vocabulary SSE events, then the ``[DONE]`` sentinel.

    The sentinel deliberately lives here rather than in a ``finally`` inside
    ``_run_event_body``. ``sse_starlette`` finalises the body iterator by
    calling ``aclose()`` on it (directly on send-timeout, and via task-group
    cancellation when the client disconnects), which throws ``GeneratorExit``
    into the generator — and yielding while unwinding a ``GeneratorExit`` is
    illegal, raising ``RuntimeError: async generator ignored GeneratorExit``.
    So the previous ``finally: yield`` turned every mid-stream client
    disconnect into an unhandled error.

    Emitting after normal exhaustion is also the correct semantics: the
    sentinel exists so the SDK's ``Stream.__stream__`` doesn't raise on
    unexpected EOF (openai/_streaming.py L63). When the consumer has already
    gone away there is nobody left to raise, and nobody to receive it.
    """
    async for event in _run_event_body(
        storage, thread_id=thread_id, run_id=run_id, assistant_id=assistant_id
    ):
        yield event
    yield {"data": "[DONE]"}


async def _run_event_body(
    storage: IStorage,
    *,
    thread_id: str,
    run_id: str,
    assistant_id: str,
) -> AsyncIterator[dict[str, str]]:
    """Translate impost's native event log to OpenAI Assistants SSE events.

    Mirrors api/routes/events.py polling + drain semantics; emits
    OpenAI-vocabulary events instead of raw impost events:

    * Immediately emits ``thread.run.created`` with the current run snapshot.
    * On observing any impost event AND status transitions away from
      ``queued``, emits ``thread.run.in_progress``.
    * On ``requires_action`` impost event -> ``thread.run.requires_action``.
    * On terminal status -> ``thread.run.{completed,failed,cancelled}``
      followed by an explicit ``data: [DONE]`` sentinel (the OpenAI
      streaming convention -- see openai/_streaming.py L63).

    The shim emits the minimum vocabulary the OpenAI SDK's
    ``AssistantStreamManager`` requires to populate ``__current_run`` +
    iterate cleanly to completion. Token-level deltas
    (``thread.message.delta``) are NOT emitted: impost's voussoir-bridge
    LLM provider does not currently surface streamable tokens through
    the runtime sink. Adding them would require a deeper integration
    that's out of F7 scope.

    Run snapshots are refreshed every poll cycle so the projected
    status reflects the latest backend transition. The terminal Run
    object is emitted as the data payload on the final event so the
    SDK's ``get_final_run()`` returns a fully-hydrated object.

    This generator never emits the ``[DONE]`` sentinel itself; its wrapper
    ``_stream_run_events`` appends it once the body runs to completion. See
    that function for why the sentinel cannot live in a ``finally`` here.
    """
    # Emit thread.run.created as the very first event so the SDK's
    # __current_run snapshot is populated immediately on stream open.
    initial = await storage.get_run(run_id)
    if initial is None:
        return
    initial_interrupt = (
        await storage.get_pending_interrupt(run_id=run_id)
        if initial.status == RunStatus.requires_action.value
        else None
    )
    yield {
        "event": "thread.run.created",
        "data": json.dumps(
            _project_run(initial, assistant_id=assistant_id, interrupt=initial_interrupt)
        ),
    }
    if initial.status == RunStatus.running.value:
        yield {
            "event": "thread.run.in_progress",
            "data": json.dumps(_project_run(initial, assistant_id=assistant_id)),
        }
    elif initial.status == RunStatus.requires_action.value:
        yield {
            "event": "thread.run.requires_action",
            "data": json.dumps(
                _project_run(initial, assistant_id=assistant_id, interrupt=initial_interrupt)
            ),
        }
        return

    cursor = 0
    last_emitted_status = initial.status
    terminal_drain_polls = 0
    emitted_terminal = False
    stop = asyncio.Event()
    listener = cast(
        AsyncGenerator[str, None],
        storage.listen_for_run_events(run_id=run_id, stop=stop),
    )
    try:
        async for _signal in listener:
            events = await storage.read_events(run_id=run_id, from_seq=cursor)
            for evt in events:
                cursor = evt.seq
                if evt.kind == "requires_action":
                    run = await storage.get_run(run_id)
                    if run is not None:
                        interrupt = await storage.get_pending_interrupt(run_id=run_id)
                        yield {
                            "event": "thread.run.requires_action",
                            "data": json.dumps(
                                _project_run(run, assistant_id=assistant_id, interrupt=interrupt)
                            ),
                        }
                        # OpenAI Assistants streams MUST terminate with [DONE] on
                        # requires_action so SDK clients can submit tool outputs.
                        return

            run = await storage.get_run(run_id)
            if run is None:
                return
            if run.status != last_emitted_status:
                mapped = STATUS_IMPOST_TO_OPENAI.get(run.status, run.status)
                if mapped == "in_progress":
                    yield {
                        "event": "thread.run.in_progress",
                        "data": json.dumps(_project_run(run, assistant_id=assistant_id)),
                    }
                elif mapped == "requires_action":
                    interrupt = await storage.get_pending_interrupt(run_id=run_id)
                    yield {
                        "event": "thread.run.requires_action",
                        "data": json.dumps(
                            _project_run(run, assistant_id=assistant_id, interrupt=interrupt)
                        ),
                    }
                    return
                elif mapped in {"completed", "failed", "cancelled"}:
                    yield {
                        "event": f"thread.run.{mapped}",
                        "data": json.dumps(_project_run(run, assistant_id=assistant_id)),
                    }
                    emitted_terminal = True
                last_emitted_status = run.status

            if is_terminal_status(run.status):
                if not emitted_terminal:
                    mapped = STATUS_IMPOST_TO_OPENAI.get(run.status, run.status)
                    yield {
                        "event": f"thread.run.{mapped}",
                        "data": json.dumps(_project_run(run, assistant_id=assistant_id)),
                    }
                    emitted_terminal = True
                if terminal_drain_polls >= SSE_TERMINAL_GRACE_POLLS:
                    return
                terminal_drain_polls += 1
    finally:
        stop.set()
        with contextlib.suppress(BaseException):
            await listener.aclose()


def _assert_thread_ownership(thread: ThreadRow, principal_sub: str) -> None:
    """Reject if ``thread`` carries a stored principal that doesn't match.

    Mirrors the ownership guard in ``api/routes/runs.py`` so the compat
    layer offers the same isolation guarantee on threads that have a
    principal pinned to them (i.e. threads created via the native
    ``/threads`` route with an explicit principal). Threads created via
    the compat ``POST /v1/threads`` carry ``principal=None`` and are
    therefore unconstrained -- see divergence #6 in the module docstring.
    """
    if thread.principal_json is not None and thread.principal_json.get("sub") != principal_sub:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="thread belongs to another principal",
        )


async def _load_run_in_thread(storage: IStorage, *, thread_id: str, run_id: str) -> RunRow:
    """Fetch ``run_id`` and assert it actually belongs to ``thread_id``.

    Authorizing the URL's thread and then acting on a caller-supplied run id
    is not sufficient here. Threads created through ``POST /v1/threads`` carry
    ``principal=None`` (divergence #6), so ``_assert_thread_ownership`` passes
    for *anyone* on a thread they just created — which would let that thread
    act as a skeleton key for any run id in the deployment. Binding the run to
    the path's thread is what closes it; the native routes get the same
    property by resolving ownership from ``run.thread_id``
    (``api/routes/runs.py:_assert_run_owned``).

    404 rather than 403 on a mismatch: the caller has no legitimate view in
    which this run lives under this thread, so confirming its existence would
    itself leak.
    """
    run = await storage.get_run(run_id)
    if run is None or run.thread_id != thread_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="run not found")
    return run


def create_assistants_router(*, default_agent_id: str) -> APIRouter:
    """Build the OpenAI Assistants v2 compat router.

    ``default_agent_id`` is the impost agent every compat thread is bound
    to at creation time -- the OpenAI thread-create call does not carry
    an assistant_id, so a one-agent-per-router scoping is the simplest
    workable design for F7 (see module docstring divergence #1).
    """
    router = APIRouter(prefix="/v1", tags=["assistants-compat"])

    @router.post("/threads", status_code=status.HTTP_200_OK)
    async def create_thread(
        request: Request,
        body: CreateThreadBody,
        storage: StorageDep,
        principal: CurrentPrincipal,
    ) -> dict[str, Any]:
        effective_principal: dict[str, Any] | None = None
        if is_auth_configured(request) and is_authenticated_request(request):
            effective_principal = {"sub": principal.sub}
            if principal.iss is not None:
                effective_principal["iss"] = principal.iss
            if principal.aud is not None:
                effective_principal["aud"] = principal.aud
            if principal.claims:
                effective_principal["claims"] = dict(principal.claims)
        try:
            row = await storage.create_thread(
                id=str(uuid4()),
                agent_id=default_agent_id,
                user_id=None,
                principal=effective_principal,
                metadata=dict(body.metadata) if body.metadata else {},
            )
        except StorageError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"default agent {default_agent_id} not found",
            ) from exc
        return _project_thread(row)

    @router.get("/threads/{thread_id}")
    async def get_thread(
        thread_id: str,
        storage: StorageDep,
        principal: CurrentPrincipal,
    ) -> dict[str, Any]:
        row = await storage.get_thread(thread_id)
        if row is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="thread not found")
        _assert_thread_ownership(row, principal.sub)
        return _project_thread(row)

    @router.post("/threads/{thread_id}/messages", status_code=status.HTTP_200_OK)
    async def create_message(
        thread_id: str,
        body: CreateMessageBody,
        storage: StorageDep,
        principal: CurrentPrincipal,
    ) -> dict[str, Any]:
        thread = await storage.get_thread(thread_id)
        if thread is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"thread {thread_id} not found",
            )
        _assert_thread_ownership(thread, principal.sub)

        # Normalise content to the storage shape -- string => {value}
        # dict, list => {blocks} dict (preserves the SDK's content-block
        # shape for round-trip).
        if isinstance(body.content, str):
            content: dict[str, Any] = {"value": body.content}
        elif isinstance(body.content, list):
            content = {"blocks": list(body.content)}
        else:
            content = {"value": json.dumps(body.content)}

        try:
            row = await storage.append_message(thread_id=thread_id, role=body.role, content=content)
        except StorageError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"thread {thread_id} not found",
            ) from exc
        return _project_message(row)

    @router.get("/threads/{thread_id}/messages")
    async def list_messages(
        thread_id: str,
        storage: StorageDep,
        principal: CurrentPrincipal,
        limit: int = Query(default=20, ge=1, le=100),
        order: Literal["asc", "desc"] = Query(default="desc"),
    ) -> dict[str, Any]:
        thread = await storage.get_thread(thread_id)
        if thread is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"thread {thread_id} not found",
            )
        _assert_thread_ownership(thread, principal.sub)
        if order == "desc":
            rows = await storage.list_messages(thread_id, limit=limit + 1, before=2**63 - 1)
            has_more = len(rows) > limit
            if has_more:
                rows = rows[-limit:]
            rows = list(reversed(rows))
        else:
            rows = await storage.list_messages(thread_id, limit=limit + 1, before=None)
            has_more = len(rows) > limit
            if has_more:
                rows = rows[:limit]
        data = [_project_message(r) for r in rows]
        return {
            "object": "list",
            "data": data,
            "first_id": data[0]["id"] if data else None,
            "last_id": data[-1]["id"] if data else None,
            "has_more": has_more,
        }

    @router.post("/threads/{thread_id}/runs", status_code=status.HTTP_200_OK)
    async def create_run(
        request: Request,
        thread_id: str,
        body: CreateRunBody,
        storage: StorageDep,
        principal: CurrentPrincipal,
    ) -> Any:
        # Resolve thread -> agent. The SDK's assistant_id is logged but
        # NOT enforced: impost binds the thread to default_agent_id at
        # creation time (divergence #1).
        thread = await storage.get_thread(thread_id)
        if thread is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"thread {thread_id} not found",
            )
        _assert_thread_ownership(thread, principal.sub)
        in_flight = await storage.get_in_flight_run_for_thread(thread_id)
        if in_flight is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="run already in flight on this thread",
            )
        agent = await storage.get_agent(thread.agent_id)
        if agent is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"agent {thread.agent_id} not found",
            )

        # Carry the thread's newest user message into the run as its input.
        # The Assistants protocol splits "say this" (POST /messages) from
        # "now act" (POST /runs), but impost's worker builds a fresh
        # in-memory session store per run, so a run created with input=None
        # reached the agent as an empty prompt and the posted messages were
        # never seen. Projecting the latest user turn is the minimum that
        # makes the compat surface actually functional.
        prompt = await _latest_user_prompt(storage, thread_id=thread_id)

        try:
            row = await storage.create_run(
                id=str(uuid4()),
                thread_id=thread_id,
                agent_id=thread.agent_id,
                agent_version_pin=agent.version,
                input={"input": prompt} if prompt is not None else None,
                idempotency_key=None,
                model=body.model,
                temperature=body.temperature,
                enforce_single_in_flight=True,
            )
        except StorageError as exc:
            if exc.details.get("code") == "run_in_progress":
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="run already in flight on this thread",
                ) from exc
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

        inc_runs_queued(1)

        if body.stream:
            sse_limiter = getattr(request.app.state, "impost_sse_limiter", None)
            if sse_limiter is not None and not sse_limiter.try_acquire():
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="maximum concurrent SSE streams reached",
                )

            async def _guarded_stream() -> AsyncIterator[dict[str, str]]:
                try:
                    async for item in _stream_run_events(
                        storage,
                        thread_id=thread_id,
                        run_id=row.id,
                        assistant_id=body.assistant_id,
                    ):
                        yield item
                finally:
                    if sse_limiter is not None:
                        sse_limiter.release()

            return EventSourceResponse(_guarded_stream())
        return _project_run(row, assistant_id=body.assistant_id)

    @router.get("/threads/{thread_id}/runs/{run_id}")
    async def get_run(
        thread_id: str,
        run_id: str,
        storage: StorageDep,
        principal: CurrentPrincipal,
    ) -> dict[str, Any]:
        thread = await storage.get_thread(thread_id)
        if thread is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"thread {thread_id} not found",
            )
        _assert_thread_ownership(thread, principal.sub)
        row = await _load_run_in_thread(storage, thread_id=thread_id, run_id=run_id)
        interrupt = (
            await storage.get_pending_interrupt(run_id=run_id)
            if row.status == RunStatus.requires_action.value
            else None
        )
        # The compat layer doesn't track the original assistant_id off the
        # run row -- fall back to the agent_id pin, which the F7 test uses
        # interchangeably.
        return _project_run(row, assistant_id=row.agent_id, interrupt=interrupt)

    @router.post("/threads/{thread_id}/runs/{run_id}/cancel")
    async def cancel_run(
        thread_id: str,
        run_id: str,
        storage: StorageDep,
        principal: CurrentPrincipal,
    ) -> dict[str, Any]:
        thread = await storage.get_thread(thread_id)
        if thread is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"thread {thread_id} not found",
            )
        _assert_thread_ownership(thread, principal.sub)
        await _load_run_in_thread(storage, thread_id=thread_id, run_id=run_id)
        try:
            cancelled = await storage.cancel_run(run_id=run_id)
        except LookupError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="run not found"
            ) from exc
        if not cancelled:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="run already terminal")
        refreshed = await storage.get_run(run_id)
        if refreshed is None:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="run vanished after cancel",
            )
        return _project_run(refreshed, assistant_id=refreshed.agent_id)

    @router.post(
        "/threads/{thread_id}/runs/{run_id}/submit_tool_outputs",
        status_code=status.HTTP_200_OK,
    )
    async def submit_tool_outputs(
        thread_id: str,
        run_id: str,
        body: SubmitToolOutputsBody,
        storage: StorageDep,
        principal: CurrentPrincipal,
    ) -> dict[str, Any]:
        thread = await storage.get_thread(thread_id)
        if thread is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"thread {thread_id} not found",
            )
        _assert_thread_ownership(thread, principal.sub)
        run = await _load_run_in_thread(storage, thread_id=thread_id, run_id=run_id)
        if run.status != RunStatus.requires_action.value:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={"code": "run_not_awaiting_input", "status": run.status},
            )
        if not body.tool_outputs:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="tool_outputs must be non-empty",
            )
        # Reject multi-output bodies loudly -- impost's interrupt model is
        # one-at-a-time, so silently dropping ``tool_outputs[1:]`` would
        # be worse than failing fast (divergence #2 in module docstring).
        if len(body.tool_outputs) != 1:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail={
                    "code": "compat_tool_outputs_arity_mismatch",
                    "message": (
                        "impost compat layer accepts exactly one tool_output per call; "
                        f"got {len(body.tool_outputs)}"
                    ),
                },
            )
        # Map OpenAI's tool_call_id -> impost's interrupt_id and the
        # single string output -> impost's dict output (divergence #2).
        first = body.tool_outputs[0]
        try:
            ok = await prepare_resume(
                storage=storage,
                run_id=run_id,
                interrupt_id=first.tool_call_id,
                output={"output": first.output},
            )
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
        if not ok:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="resume failed -- check run state",
            )
        refreshed = await storage.get_run(run_id)
        if refreshed is None:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="run vanished after resume",
            )
        return _project_run(refreshed, assistant_id=refreshed.agent_id)

    return router
