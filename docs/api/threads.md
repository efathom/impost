# Threads, Agents, and Messages

This page documents the static registry (`/agents`), the durable conversation
container (`/threads`), and the append-only conversation log
(`/threads/{tid}/messages`). All endpoints return JSON; all bodies use
`extra="forbid"` so unknown keys 422.

See also [Overview](overview.md) for auth, status codes, error shape;
[Runs](runs.md) for run lifecycle endpoints attached to a thread.

## /agents

Source: `src/impost/api/routes/agents.py`. Wire schema:
[`AgentRegistration`](https://github.com/example/impost/blob/main/src/impost/wire/api.py).

### POST /agents — register an agent

Binds a runtime-resolvable factory (`entry_point` of the form
`module:callable`) to an `agent_id` the rest of the API uses as a foreign key.
Idempotent over `(name, version)` — the underlying UNIQUE constraint surfaces
a duplicate as a 500 in v0.5 (a v1.0 cleanup will return 409).

| Field | Type | Required | Notes |
|---|---|---|---|
| `name` | string | yes | Human-readable agent name |
| `entry_point` | string | yes | `module:factory_fn` dotted path |
| `version` | string | yes | Opaque operator-supplied version string |
| `config_path` | string | no | Optional path to a voussoir YAML config |

Request:

```http
POST /agents
Content-Type: application/json

{
  "name": "hello",
  "entry_point": "my_pkg.agents:make_hello_agent",
  "version": "v1"
}
```

Response — `201 Created`:

```json
{
  "id": "ag_d3b07384",
  "name": "hello",
  "entry_point": "my_pkg.agents:make_hello_agent",
  "version": "v1",
  "config_path": null,
  "registered_at": "2026-05-26T10:32:11.482Z"
}
```

### GET /agents — list registered agents

Request: `GET /agents`

Response — `200 OK`: array of `AgentRegistration` objects (see above).

### GET /agents/{agent_id} — fetch an agent

Errors:

- `404 Not Found` — unknown `agent_id`.

Response — `200 OK`: `AgentRegistration`.

---

## /threads

Source: `src/impost/api/routes/threads.py`. Wire schema:
[`Thread`](https://github.com/example/impost/blob/main/src/impost/wire/api.py).

A thread is a durable conversation rooted at an agent. Threads outlive
individual runs; multiple sequential runs can re-use one thread.

### POST /threads — create a thread

| Field | Type | Required | Notes |
|---|---|---|---|
| `agent_id` | string | yes | FK to `/agents`; 404 on unknown id |
| `user_id` | string \| null | no | Optional opaque operator-managed id |
| `principal` | object \| null | no | If set: must include a `sub` key; auth must be configured |
| `metadata` | object | no | Arbitrary JSON sidecar; defaults to `{}` |

Errors:

- `404 Not Found` — `agent_id` does not name a registered agent.
- `422 Unprocessable Entity` — `principal` attached when no `key_provider`
  is configured, or `principal` lacks a `sub` key.

Request:

```http
POST /threads
Content-Type: application/json

{
  "agent_id": "ag_d3b07384",
  "user_id": "user-42",
  "metadata": {"channel": "support"}
}
```

Response — `201 Created`:

```json
{
  "id": "th_18a92b1c",
  "agent_id": "ag_d3b07384",
  "user_id": "user-42",
  "principal": null,
  "metadata": {"channel": "support"},
  "created_at": "2026-05-26T10:33:00.117Z"
}
```

### GET /threads/{thread_id} — fetch a thread

Errors:

- `404 Not Found` — unknown `thread_id`.

Response — `200 OK`: `Thread` object.

---

## /threads/{thread_id}/messages

Source: `src/impost/api/routes/messages.py`. Wire schema:
[`Message`](https://github.com/example/impost/blob/main/src/impost/wire/api.py).

Messages are append-only and per-thread sequenced (`seq` is monotonic within a
thread). The runtime auto-writes assistant + tool messages as agents execute;
external clients typically only POST `role="user"`.

### POST /threads/{thread_id}/messages — append a message

| Field | Type | Required | Notes |
|---|---|---|---|
| `role` | string | no | `"user"` default; also `"assistant"`, `"system"`, `"tool"` |
| `content` | object | yes | JSON content blob — schema is agent-defined |

Errors:

- `404 Not Found` — `thread_id` does not name a registered thread (FK
  violation surfaces as 404 instead of 500).

Request:

```http
POST /threads/th_18a92b1c/messages
Content-Type: application/json

{
  "role": "user",
  "content": {"text": "Translate this paragraph to French."}
}
```

Response — `201 Created`:

```json
{
  "id": "msg_9c1f2",
  "thread_id": "th_18a92b1c",
  "seq": 1,
  "role": "user",
  "content": {"text": "Translate this paragraph to French."},
  "created_at": "2026-05-26T10:33:42.005Z"
}
```

### GET /threads/{thread_id}/messages — list messages

Query parameters:

| Param | Type | Default | Notes |
|---|---|---|---|
| `limit` | int | 100 | 1-1000 inclusive |
| `before` | int | null | Return messages strictly before this `seq` |

Returns `200 OK` with an array of `Message` objects sorted by `seq`
ascending (`src/impost/storage/sqlite.py:208`; when `before` is supplied the
backwards-paginated DESC fetch is reversed back to ASC before return).
**An unknown `thread_id` returns `200 OK` with an empty array**,
not a 404 — listing a missing collection is a valid REST read. Clients that
want 404 should `GET /threads/{tid}` first.

Request:

```http
GET /threads/th_18a92b1c/messages?limit=50
```

Response — `200 OK`:

```json
[
  {
    "id": "msg_9c1f2",
    "thread_id": "th_18a92b1c",
    "seq": 1,
    "role": "user",
    "content": {"text": "Translate this paragraph to French."},
    "created_at": "2026-05-26T10:33:42.005Z"
  }
]
```

---

### Erasing a thread's message log (right-to-erasure)

There is no public REST endpoint for deleting messages — erasure is an
operator action via `impost admin messages purge --thread <id> [--dry-run]`,
backed by `IStorage.delete_messages(thread_id=..., dry_run=False)`. It
transactionally deletes every `messages` row for the thread; the thread row
itself and the run/step/event/checkpoint/saga history are preserved, so the
durable record of what happened survives while the conversational text is
erased. An unknown `thread_id` exits non-zero.

---

## Next

- [Runs](runs.md) — submit, monitor, cancel, replay a run on this thread.
- [Events](events.md) — stream run lifecycle events as SSE.
