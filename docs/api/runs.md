# Runs

A run is one execution of an agent against a thread. Runs are durable —
status, checkpoints, and the full event log persist to Postgres — and they
flow through the lifecycle documented in
[Architecture §6](../architecture.md#6-replay-model-the-durable-execution-core).

Source: `src/impost/api/routes/runs.py`. Wire schemas:
[`Run`](https://github.com/example/impost/blob/main/src/impost/wire/api.py),
[`Checkpoint`](https://github.com/example/impost/blob/main/src/impost/wire/api.py),
[`RequiresAction`](https://github.com/example/impost/blob/main/src/impost/wire/api.py).

See also [Overview](overview.md) for auth + error shape, [Events](events.md)
for SSE streaming during a run.

## Run status lifecycle

```
queued
  |  (worker claims; fencing_generation++)
  v
running
  |                |                                 |
  v                v                                 v
completed     requires_action                    failed | cancelled
                   |  (POST /runs/{id}/submit_tool_output)
                   v
                queued (replay from last checkpoint)
```

Terminal statuses: `completed`, `failed`, `cancelled`. `POST /runs/{id}/cancel`
transitions the run **directly** to `cancelled` in a single status-guarded
UPDATE (`src/impost/storage/sqlite.py:402-436`); there is no intermediate
state. The fencing-generation bump is what eventually evicts any worker
still holding the run — that worker observes `FencingViolation` on its next
heartbeat and releases silently, but the run row itself never sits in a
``cancelling`` status. (`RunStatus.cancelling` exists in the enum
(`src/impost/wire/status.py:16`) but is reserved; no code path sets it in v0.5.)

## POST /threads/{thread_id}/runs — create a run

Enqueues a job that a worker picks up via the claim loop. The thread's agent
is read at create time and stored on the run as `agent_version_pin` so a
later `/replay` always re-executes the same agent code.

| Field | Type | Required | Notes |
|---|---|---|---|
| `input` | object \| null | no | Free-form JSON input to the agent |
| `model` | string \| null | no | Forwarded to the LLM provider; provider-specific |
| `temperature` | float \| null | no | Forwarded to the LLM provider |
| `idempotency_key` | string \| null | no | UNIQUE per-DB; replays the existing run on dup |

Errors:

- `404 Not Found` — unknown `thread_id` or the thread's agent was soft-deleted.
- `403 Forbidden` — thread carries a principal and the request's bearer
  token resolves to a different `sub`.
- `409 Conflict` — a non-terminal run already exists on this thread.
  Detail body: `{"code": "run_in_progress", "current_run_id": "...", "status": "running"}`.

Request:

```http
POST /threads/th_18a92b1c/runs
Content-Type: application/json

{
  "input": {"prompt": "Say hi."}
}
```

Response — `201 Created`:

```json
{
  "id": "rn_4f3c8",
  "thread_id": "th_18a92b1c",
  "agent_id": "ag_d3b07384",
  "agent_version_pin": "v1",
  "status": "queued",
  "input": {"prompt": "Say hi."},
  "result": null,
  "error": null,
  "last_checkpoint_id": null,
  "requires_action": null,
  "created_at": "2026-05-26T10:34:11.512Z",
  "started_at": null,
  "finished_at": null
}
```

## GET /runs/{run_id} — fetch a run

Returns the current run state. If the run is parked at `requires_action`, the
pending interrupt is hydrated into the `requires_action` field — the
`interrupt_id` there is the value to pass to `POST /runs/{id}/submit_tool_output`.

Errors:

- `404 Not Found` — unknown `run_id`.

Response — `200 OK` (requires_action shape):

```json
{
  "id": "rn_4f3c8",
  "thread_id": "th_18a92b1c",
  "agent_id": "ag_d3b07384",
  "agent_version_pin": "v1",
  "status": "requires_action",
  "input": {"prompt": "Charge $25,000 to card ending 4242."},
  "result": null,
  "error": null,
  "last_checkpoint_id": "cp_812",
  "requires_action": {
    "interrupt_id": "int_77a1",
    "kind": "manager_approval_required",
    "payload": {"amount": 25000, "vendor": "ACME"}
  },
  "created_at": "2026-05-26T10:34:11.512Z",
  "started_at": "2026-05-26T10:34:11.901Z",
  "finished_at": null
}
```

## POST /runs/{run_id}/submit_tool_output — resume a parked run

Resumes a run currently at `requires_action`. Delegates to
`coordinator.interrupts.prepare_resume` (see
[Architecture §9.3](../architecture.md#93-resume)) which:

1. Writes `interrupts.resumed_with_json = output`.
2. Fenced UPDATE of `runs.status = "queued"`.
3. Notifies the queue. A worker re-claims the run and replays from the last
   checkpoint; this time `ctx.interrupt(...)` returns the loaded `output`
   synchronously.

| Field | Type | Required | Notes |
|---|---|---|---|
| `interrupt_id` | string | yes | The id from `Run.requires_action.interrupt_id` |
| `output` | object | yes | Arbitrary payload; surfaced to the agent as the `ctx.interrupt()` return |

Errors:

- `404 Not Found` — unknown `run_id` or unknown `interrupt_id`.
- `409 Conflict` — run is not in `requires_action`
  (`{"code": "run_not_awaiting_input", "status": "..."}`); OR the interrupt
  was already resumed / fenced state mismatch
  (`{"code": "resume_failed", "interrupt_id": "..."}`).

Request:

```http
POST /runs/rn_4f3c8/submit_tool_output
Content-Type: application/json

{
  "interrupt_id": "int_77a1",
  "output": {"approved": true}
}
```

Response — `200 OK`: refreshed `Run` object with `status="queued"` and
`requires_action=null`.

## POST /runs/{run_id}/cancel — cancel a run

Force-terminates a queued, running, or requires_action run via a single
status-guarded UPDATE that simultaneously sets `status="cancelled"` and
bumps `fencing_generation` (`src/impost/storage/sqlite.py:402-436`). Any
worker still holding the run sees `FencingViolation` on its next heartbeat
or write and releases silently — the same invalidation mechanism the
liveness reaper uses (see
[Architecture §7.3](../architecture.md#73-heartbeating-reclaim)).

Errors:

- `404 Not Found` — unknown `run_id`.
- `409 Conflict` — run is already terminal (`completed` / `failed` /
  `cancelled`).

Request: `POST /runs/rn_4f3c8/cancel` (no body).

Response — `200 OK`: refreshed `Run` object with `status="cancelled"`.

## GET /runs/{run_id}/checkpoints — list checkpoints

Returns checkpoints for a run, oldest-first by `after_step_seq`. Useful for:

- Inspecting the snapshot points available for `/replay`.
- Operator triage of stuck runs.

**Returns `200 OK` with `[]` on unknown `run_id`** — the endpoint is a
read-only inspection surface and clients legitimately query before any
snapshot has fired.

Response — `200 OK`:

```json
[
  {
    "id": "cp_812",
    "run_id": "rn_4f3c8",
    "after_step_seq": 7,
    "snapshot": {
      "run_id": "rn_4f3c8",
      "trace_id": "tr_abc",
      "session_id": "user-42",
      "user_id": "user-42",
      "agent_name": "hello",
      "parent_run_id": null,
      "delegation_depth": 0,
      "delegation_chain": [],
      "max_delegation_depth": 3,
      "allowed_capabilities": ["READ_PUBLIC"],
      "taint": [],
      "principal": null,
      "skills_active": []
    },
    "created_at": "2026-05-26T10:34:18.221Z"
  }
]
```

The `snapshot` JSON shape is produced by
`_serialize_context` (`src/impost/voussoir_bridge/middleware.py:26-56`); see
[Architecture §6.3](../architecture.md#63-snapshots) for the full field
inventory.

## POST /runs/{run_id}/replay — fork from a checkpoint

Clones a run from a checkpoint with the step ledger pre-populated. Creates a
**new** run (new id, `status="queued"`, `fencing_generation=0`) bound to the
same thread, agent, and `agent_version_pin` as the source. The step ledger
and event log are copied up to `checkpoint.after_step_seq`; when a worker
picks up the new run, the agent loop short-circuits past the already-completed
prefix until the uncached tail.

| Field | Type | Required | Notes |
|---|---|---|---|
| `from_checkpoint_id` | string | yes | A checkpoint id belonging to the source run |

Errors:

- `404 Not Found` — source run or checkpoint id is unknown.
- `422 Unprocessable Entity` — checkpoint exists but belongs to a different
  run (caller crossed the streams).

Request:

```http
POST /runs/rn_4f3c8/replay
Content-Type: application/json

{
  "from_checkpoint_id": "cp_812"
}
```

Response — `201 Created`:

```json
{
  "id": "rn_e9f00",
  "thread_id": "th_18a92b1c",
  "agent_id": "ag_d3b07384",
  "agent_version_pin": "v1",
  "status": "queued",
  "input": {"prompt": "Say hi."},
  "result": null,
  "error": null,
  "last_checkpoint_id": "cp_812",
  "requires_action": null,
  "created_at": "2026-05-26T10:35:02.119Z",
  "started_at": null,
  "finished_at": null
}
```

The source run is unaffected.

## Next

- [Events](events.md) — stream run lifecycle events live.
- [Architecture: Replay model](../architecture.md#6-replay-model-the-durable-execution-core)
  — what actually happens when a worker picks up a queued run.
