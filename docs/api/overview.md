# API Overview

impost's REST surface is FastAPI-served, JSON in / JSON out, and modelled
after OpenAI Assistants v2. The native endpoints live at the top level
(`/agents`, `/threads`, `/runs`); an opt-in compatibility router can mirror
them under `/v1` so the off-the-shelf OpenAI Python SDK can drive impost
without modification.

This page covers the cross-cutting concerns: base URL, authentication,
transport, error shape, status codes. Endpoint specifics live in:

- [Threads](threads.md) — `/agents`, `/threads`, `/threads/{id}/messages`.
- [Runs](runs.md) — `/threads/{id}/runs`, `/runs/{id}`, cancel / replay /
  checkpoints / submit_tool_output.
- [Events](events.md) — `/runs/{id}/events` SSE.

## Base URL

The server is wired in `src/impost/api/app.py::create_app`. `impost serve`
exposes it on `0.0.0.0:8000` by default. Behind a load balancer or service
mesh the base URL is whatever the operator configures; all paths below are
relative to that.

## Authentication

E8 JWT bearer auth ships in `src/impost/api/auth.py` +
`src/impost/auth/`. `create_app` accepts an `IKeyProvider` and a
`strict_auth` flag to select one of three operating modes:

| Mode | `key_provider` | `strict_auth` | Behavior |
|---|---|---|---|
| **Anonymous (default)** | `None` | n/a | Every request resolves to the anonymous Principal. `POST /threads` rejects bodies that include a `principal` field (422) because there's no enforcement to back ownership. |
| **Lenient** | set | `False` | Bearer token verified iff present. Missing token resolves to anonymous; invalid token returns 401. Principal-owned threads still 403 anonymous run-create attempts. |
| **Strict** | set | `True` | Every request must carry a valid bearer token. Missing or invalid token returns 401. |

Token format:

```
Authorization: Bearer <jwt>
```

The Principal extracted from the JWT (`sub` claim) is attached to threads
that include `"principal": {...}` on creation; subsequent run-creates on
that thread enforce the ownership match.

## Transport + content types

- Request bodies: `Content-Type: application/json`. Pydantic v2 validates
  every body with `extra="forbid"` — unknown keys return a 422
  `ValidationError` rather than being silently dropped.
- Response bodies: `application/json` for everything except
  `GET /runs/{id}/events`, which is `text/event-stream` (SSE).
- Character set: UTF-8.

## Status code conventions

| Code | When |
|---|---|
| `200 OK` | Successful read or non-creating write (cancel, submit_tool_output) |
| `201 Created` | A new resource was inserted (agent, thread, message, run, replay-fork run) |
| `400 Bad Request` | Malformed body (rare — most malformedness yields 422) |
| `401 Unauthorized` | Bearer token missing (strict mode) or invalid |
| `403 Forbidden` | Thread owned by a different principal |
| `404 Not Found` | Unknown agent / thread / message / run / interrupt / checkpoint |
| `409 Conflict` | In-flight run on the thread; run not in expected state; already-terminal cancel; stale resume |
| `422 Unprocessable Entity` | Pydantic validation failure, cross-run checkpoint id, principal attached without auth configured |
| `500 Internal Server Error` | Unexpected server fault; never used to signal expected failure modes |

## Error response shape

Every error returned by impost serializes through FastAPI's `HTTPException`
machinery. The body is the standard FastAPI shape:

```json
{
  "detail": "thread th_abc not found"
}
```

For conflict-style 409 errors and a few 422 errors the `detail` is a
structured object carrying machine-readable codes so clients can route on
them without parsing the message:

```json
{
  "detail": {
    "code": "run_in_progress",
    "current_run_id": "rn_abc",
    "status": "running"
  }
}
```

Documented `detail.code` values:

| code | Endpoint | Meaning |
|---|---|---|
| `run_in_progress` | `POST /threads/{tid}/runs` | A non-terminal run already exists on this thread; create rejected with 409 |
| `run_not_awaiting_input` | `POST /runs/{id}/submit_tool_output` | Run is not in `requires_action`; 409 |
| `resume_failed` | `POST /runs/{id}/submit_tool_output` | Interrupt already resumed or fenced state mismatch; 409 |

Validation failures from Pydantic surface as the standard FastAPI 422 body:

```json
{
  "detail": [
    {
      "type": "missing",
      "loc": ["body", "agent_id"],
      "msg": "Field required",
      "input": {}
    }
  ]
}
```

> The standalone `ErrorResponse` shape in `src/impost/wire/api.py`
> (`{"error": {"code": str, "message": str, "details": dict}}`) is reserved
> for v2 once we adopt a custom exception handler. Until then, treat
> `detail` (with optional structured code) as the contract.

## OpenAI Assistants v2 compatibility (opt-in)

`create_app(assistants_compat_default_agent_id="ag_...")` mounts a separate
router under `/v1` that translates the OpenAI Assistants v2 wire vocabulary
onto impost's native storage layer. Endpoint coverage (Tier 1):

| Path | Maps to |
|---|---|
| `POST /v1/threads` | `POST /threads` (binds to the configured default agent) |
| `GET /v1/threads/{tid}` | `GET /threads/{tid}` |
| `POST /v1/threads/{tid}/messages` | `POST /threads/{tid}/messages` |
| `GET /v1/threads/{tid}/messages` | `GET /threads/{tid}/messages` |
| `POST /v1/threads/{tid}/runs` | `POST /threads/{tid}/runs` (SSE if `stream=true`) |
| `GET /v1/threads/{tid}/runs/{rid}` | `GET /runs/{rid}` |
| `POST /v1/threads/{tid}/runs/{rid}/cancel` | `POST /runs/{rid}/cancel` |
| `POST /v1/threads/{tid}/runs/{rid}/submit_tool_outputs` | `POST /runs/{rid}/submit_tool_output` |

Five documented divergences (see
`src/impost/api/compat/assistants.py` module docstring for the full list):

1. `POST /v1/threads` does NOT accept `assistant_id` (assistant binding is
   per-router, not per-thread).
2. `submit_tool_outputs` accepts arrays of length 1 only.
3. SSE event vocabulary is renamed (`token` -> `thread.message.delta`,
   `done` -> `thread.run.completed`, etc.); stream terminator is `[DONE]`.
4. Timestamps are emitted as Unix seconds.
5. Threads created via `/v1` have `principal=None`.

The compat shim depends only on impost's storage + REST building blocks
(no voussoir, no ctxforge) — it's a pure REST translator.

## Health check

```
GET /healthz
```

Returns `200 OK` with body `{"status": "ok"}`. Defined inline in
`src/impost/api/app.py`. Use this as a load-balancer health probe; it does
not touch storage so it stays green even if Postgres is degraded. A
storage-aware health probe is out of scope for v0.5 — for now, operators
should layer their own DB connectivity check alongside `/healthz`.

## Policy management (not a REST endpoint)

Authorization policies are **not** managed over the REST API. They live in
the database and are managed with the operator CLI:

```bash
impost admin policy list
impost admin policy create --name deny-tools --file policy.yaml
impost admin policy test --action tool:invoke --resource-type tool --principal-sub u1
```

See the [policy runbook](../runbooks/policy.md) and
[Architecture §10](../architecture.md#10-policy-engine). As of v1 the policy
subsystem is a foundation only — disabled by default and not enforced at any
call site.

## Where to next

- [Threads](threads.md) — agents, threads, messages.
- [Runs](runs.md) — run lifecycle, cancel, replay, checkpoints.
- [Events](events.md) — SSE stream details and resume protocol.
- [Architecture](../architecture.md) — how the API plane fits into the
  whole runtime.
