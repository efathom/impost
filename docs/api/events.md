# Events (SSE)

`GET /runs/{run_id}/events` streams the run's append-only event log to the
client as Server-Sent Events. Each event has a monotonic per-run sequence id;
clients can resume from where they left off by sending the last seen id in
the `Last-Event-Id` header.

Source: `src/impost/api/routes/events.py`. Wire schema:
[`ImpostEvent`](https://github.com/example/impost/blob/main/src/impost/wire/events.py).

## GET /runs/{run_id}/events

| Header | Required | Notes |
|---|---|---|
| `Last-Event-Id` | no | Resume cursor. Server emits only events with `seq > Last-Event-Id`. Omit (or set to `0`) to receive the full event log from the beginning. |

Errors:

- `404 Not Found` — unknown `run_id`.

Response — `200 OK` with `Content-Type: text/event-stream`. The stream emits
SSE records and closes after the run reaches a terminal status
(`completed`, `failed`, `cancelled`) plus one drain poll (so the terminal
event lands before the connection closes).

Each record carries three SSE fields:

| Field | Value |
|---|---|
| `id` | Per-run sequence (`int`). Use this on reconnect via `Last-Event-Id`. |
| `event` | One of the [event kinds](#event-kinds) below. |
| `data` | JSON-encoded `payload`. Schema is event-kind specific. |

### Wire example

```http
GET /runs/rn_4f3c8/events
```

```
id: 1
event: worker_claimed
data: {"agent_name": "hello", "input": "Say hi."}

id: 2
event: token
data: {"text": "Hi"}

id: 3
event: token
data: {"text": "!"}

id: 4
event: checkpoint
data: {"step_kind": "llm", "step_name": "claude-3-7", "duration_ms": 412.0}

id: 5
event: done
data: {"finish_reason": "stop", "tokens_in": 12, "tokens_out": 4, "cost_usd": 0.0006}
```

The stream closes after `done` (or `run_failed` / a cancelled-run terminator).

### Resume after a dropped connection

Reconnect with the last successfully-received id:

```http
GET /runs/rn_4f3c8/events
Last-Event-Id: 3
```

Server resumes streaming from `seq=4`. Cursor semantics are strictly
**greater-than** `Last-Event-Id`. If the run has already terminated, the
server drains any remaining post-cursor events and closes.

### Delivery cadence

The handler wakes on `IStorage.listen_for_run_events` and re-reads
`IStorage.read_events(from_seq=cursor)` on each wake. Under Postgres the
`run_events_notify` trigger (migration `0007`) fires a NOTIFY on the
per-run `runs_events_<run_id>` channel for every event INSERT, so new
events arrive in sub-ms; a short idle-wake interval still lets the
handler detect a run that has already terminated. SQLite falls back to a
50 ms poll tick (`_EVENTS_POLL_INTERVAL_S` in `src/impost/storage/sqlite.py`)
— behaviour unchanged from v0.5. Clients are unaffected; only latency
differs.

## Event kinds

Defined as a `Literal` union in `src/impost/wire/events.py::EventKind`. All
`payload` shapes are `dict[str, Any]` — the structure depends on the kind.
The tables below also identify the bridge component that emits each kind,
since the impost wire vocabulary mixes voussoir-derived events with runtime
lifecycle events that the bridge synthesises directly.

### Kinds emitted

| Kind | Emitted by (source) | Payload |
|---|---|---|
| `worker_claimed` | `RuntimeCheckpointMiddleware.before_run` (`voussoir_bridge/middleware.py:91-96`) | `{"agent_name": str, "input": str}` (input truncated to 200 chars) |
| `checkpoint` | `RuntimeCheckpointMiddleware.after_step` (`voussoir_bridge/middleware.py:98-117`) | `{"step_kind": str, "step_name": str, "duration_ms": float}` |
| `done` | `RuntimeCheckpointMiddleware.after_run` (`voussoir_bridge/middleware.py:119-129`) | `{"finish_reason": str, "tokens_in": int, "tokens_out": int, "cost_usd": float}` |
| `requires_action` | `RuntimeCheckpointMiddleware.on_error` (`voussoir_bridge/middleware.py:151-160`) | `{"kind": str, "payload": object}` |
| `run_failed` | `RuntimeCheckpointMiddleware.on_error` (`voussoir_bridge/middleware.py:184-187`) | `{"error_type": str, "message": str}` |
| `token` | `RuntimeMediatedLLMProvider.chat` / `.stream` (`voussoir_bridge/llm.py:82-89, 125`) | Non-streaming: `{"final_content": str, "tokens_in": int, "tokens_out": int}`. Streaming: `{"text": str}` (one event per chunk). |
| `tool_started` | `RuntimeMediatedExecutor.invoke` (`voussoir_bridge/executor.py:44-47`) | `{"name": str, "args": object}` |
| `tool_finished` | `RuntimeMediatedExecutor.invoke` (`voussoir_bridge/executor.py:68-75, 114-117`) | Success: `{"name": str, "status": "completed", "result": object}`. Failure: `{"name": str, "status": "failed", "error": object}`. |
| `saga_started` | `RuntimeMediatedExecutor.invoke` after recording a pending compensation (`voussoir_bridge/executor.py:109-112`) | `{"forward": str, "saga_id": str}` |
| `compensation_started` | `compensate_saga` (`coordinator/saga_replay.py:71-78`) | `{"compensator": str, "step_seq": int}` |
| `compensation_completed` | `compensate_saga` (`coordinator/saga_replay.py:120-127`) | `{"compensator": str, "step_seq": int}` |
| `compensation_failed` | `compensate_saga` (`coordinator/saga_replay.py`) | `{"compensator": str, "step_seq": int, "reason": "not_registered" \| "dispatch_failed" \| "returned_error", "code": str \| None, "error": str \| None}` |
| `llm_call` | `RuntimeMediatedTelemetrySink.record_llm_call` (`voussoir_bridge/telemetry.py:57-77`) | `{"name": str, "tokens_in": int, "tokens_out": int, "cost_usd": float, "duration_ms": float, "extra": object}` |
| `interrupt_resumed` | `prepare_resume` (`coordinator/interrupts.py`) after a successful HITL resume | `{"interrupt_id": str, "kind": str, "resumed_with": object}` |
| `worker_released` | `execute_run` (`worker/execute.py`) on a clean release (HITL pause or fencing reclaim) | `{"reason": "interrupt" \| "reclaimed"}` |

`worker_claimed` carries the agent name and a truncated input preview; it
does **not** include `worker_id` or `fencing_generation`. The bridge omits
those because the run row itself carries `claimed_by_worker` +
`fencing_generation`, so re-encoding them on the event stream would be
duplicative.

### Reserved kinds (declared but not emitted)

The `EventKind` Literal in `src/impost/wire/events.py` includes the
following kinds that **no code path emits**; they are reserved for future
use and clients should not depend on seeing them:

- `delegation_started`
- `delegation_finished`
- `cascade_passed`
- `cascade_failed`

These four require voussoir to expose delegation / cascade-validator
lifecycle hooks. The bridge's `RuntimeMediatedTelemetrySink.scoped` is
currently a no-op and does not discriminate scope type, so impost cannot
yet tell a delegation scope from a cascade-validation scope.

> Note: voussoir's `ITelemetrySink.record_step` is a no-op in
> `RuntimeMediatedTelemetrySink` (`voussoir_bridge/telemetry.py:79-95`).
> `RuntimeCheckpointMiddleware.after_step` already emits the equivalent
> data as a `checkpoint` event; honouring `record_step` as well would
> double-emit every step.

## Reading the stream from a client

`curl` (the quickstart path):

```bash
curl -N http://localhost:8000/runs/rn_4f3c8/events
```

`-N` disables curl output buffering. The stream renders one event per
blank-line-separated record.

Python with `httpx`:

```python
import httpx

with httpx.stream("GET", "http://localhost:8000/runs/rn_4f3c8/events") as r:
    last_id = 0
    for line in r.iter_lines():
        if line.startswith("id:"):
            last_id = int(line[3:].strip())
        elif line.startswith("event:"):
            ...
        elif line.startswith("data:"):
            ...
```

Reconnect after a drop:

```python
headers = {"Last-Event-Id": str(last_id)}
with httpx.stream("GET", ".../events", headers=headers) as r:
    ...
```

## Next

- [Runs](runs.md) — the lifecycle endpoints that produce these events.
- [Architecture: HITL flow](../architecture.md#9-hitl-requires_action)
  — sequence diagram tying SSE events to the interrupt round-trip.
