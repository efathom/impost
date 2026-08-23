# Architecture

impost is a durable-execution runtime for agentic frameworks. It hosts a
framework-agnostic agent (today: [voussoir](https://github.com/your-org/voussoir))
inside a per-run replay engine backed by Postgres, exposes the run through an
OpenAI-Assistants-compatible REST control plane, and recovers from worker death
via fencing + saga compensation. This document walks through the architecture
piece by piece so an operator can reason about each plane independently and an
implementer can find the right module on first try.

## 1. What impost provides

- **Durable per-step execution** — every observable boundary in an agent run
  (LLM call, tool invocation, guardrail screen, delegation, cascade validation)
  is checkpointed before the worker acknowledges it. If a worker crashes
  mid-run, a surviving worker resumes from the last checkpoint without
  re-issuing the LLM call or re-spending side-effecting work.
- **Transactional state** — runs, steps, events, idempotency records, sagas,
  and interrupts all live in one Postgres substrate. There is no separate
  message bus or in-memory state that can diverge from the database.
- **REST control plane** — `Thread`, `Run`, `Message`, `requires_action` —
  vocabulary borrowed from OpenAI Assistants v2 so existing clients port with
  minor URL changes. An opt-in `/v1` compat router lets the off-the-shelf
  `openai.OpenAI(base_url=...)` SDK drive impost runs unchanged.
- **SSE event streaming** — `GET /runs/{id}/events` streams token-level and
  lifecycle events live with `Last-Event-Id` resume.
- **Saga + compensation** — tools that mutate external state declare
  `(forward, compensate)` pairs via the `@compensator` decorator; failures
  replay compensators in reverse step order.
- **Human-in-the-loop interrupts** — `ctx.interrupt(kind, payload)` from a
  voussoir tool durably parks the run on a `requires_action` row;
  `POST /runs/{id}/submit_tool_output` resumes it from the same checkpoint.

## 2. Non-goals (v1)

These are deferred and explicitly out of scope for the v1.0 line:

- **Multi-tenancy.** v1 is single-tenant. Operators needing isolation run
  separate impost instances.
- **Multi-host workers.** v1 is single-machine. No leader election, no
  cross-host coordination.
- **Container / microVM tool isolation.** v1 uses OS subprocesses; gVisor /
  Firecracker is v2.
- **Policy enforcement.** The policy subsystem's *foundation* ships in v1
  (storage, `impost-rules` engine, `impost admin policy` CLI — see §11), but
  it is disabled by default and **not yet enforced** at any call site. Wiring
  enforcement behind `policy.enabled` at the control plane and tool dispatch,
  plus Cedar/OPA adapters, is v2.
- **Time-travel UI**, **AG-UI / non-REST control plane**, and **hosting
  non-voussoir frameworks** — all v2.
- **Streaming cascade with `max_cascade_depth > 1`.** Voussoir punts this;
  impost inherits the punt.

## 3. Topology

The runtime is four cooperating planes plus one shared Postgres substrate.
Every component writes to Postgres; nothing communicates out-of-band.

```
+-------------------------------------------------------------------------+
|  CONTROL PLANE  (FastAPI; long-lived process)                           |
|  REST: /agents, /threads, /threads/{id}/runs, /runs/{id}, /runs/{id}/.. |
|  SSE:  /runs/{id}/events                                                |
|  src/impost/api/                                                        |
+----------------------------------+--------------------------------------+
                                   | writes runs.status; reads events
+----------------------------------v--------------------------------------+
|  COORDINATOR  (N replicas; single leader via Postgres advisory lock)    |
|  - Liveness reaper: reclaims runs from dead workers                     |
|  - Saga replay: dispatches compensators in reverse step order           |
|  - Interrupt prepare-resume: marks interrupts resumed + requeues runs   |
|  - Leader-elected (pg_try_advisory_lock); standbys idle until failover  |
|  src/impost/coordinator/                                                |
+----------------------------------+--------------------------------------+
                                   | Postgres LISTEN/NOTIFY (dispatch)
+----------------------------------v--------------------------------------+
|  WORKER POOL  (N long-lived Python processes, any host)                 |
|  - On startup: import voussoir + every registered agent entry-point     |
|  - Loop: claim a run (fenced on worker row + fencing_generation)        |
|  - Build a runtime-mediated voussoir Container per run                  |
|  - Execute voussoir.Agent; checkpoint at every step boundary            |
|  - Heartbeat every 10s (DB-side now()); liveness judged by reaper       |
|  src/impost/worker/                                                     |
+----------------------------------+--------------------------------------+
                                   | subprocess RPC (JSON + Pydantic)
+----------------------------------v--------------------------------------+
|  TOOL SUBPROCESS  (per-invocation, short-lived)                         |
|  - Imports the tool module only (no voussoir runtime)                   |
|  - Receives args over stdin (JSON validated by tool.input_schema)       |
|  - Returns result over stdout (JSON validated by Pydantic)              |
|  - OS-level isolation: separate process, separate FDs, env-filtered     |
|    (IMPOST_SECRET_* removed; see tools/gateway.py:59)                   |
|  src/impost/tools/                                                      |
+-------------------------------------------------------------------------+

                          +--------------------------+
                          |  POSTGRES                |
       ALL planes write ->|  (single substrate)      |
                          |  See section 5           |
                          +--------------------------+
```

The dependency arrow is one-way and enforced by import hygiene:
`api -> coordinator -> worker -> voussoir_bridge -> tools`, and every plane
writes to `storage`. Cycles or back-references break CI's import-cycle audit.

### Multi-host deployment (design 4.2)

Workers and coordinator replicas may run on separate hosts sharing one
Postgres; correctness comes from the substrate, not from co-location:

- **Run claiming is fenced.** `claim_next_queued_run` requires a
  registered `status='running'` worker and atomically claims a queued run
  (Postgres `FOR UPDATE SKIP LOCKED`), bumping the run's
  `fencing_generation`. Any further claim/reclaim from the old owner fails
  the generation guard.
- **Kills are fencing bumps.** `impost admin worker kill` sets the worker
  `dead`, bumps its `fencing_generation`, and reclaims its `current_run_id`.
  A partitioned-but-alive worker loses all future claims and releases its
  runs on the next fencing violation.
- **Liveness uses DB time.** `find_stale_runs` / `find_stale_workers`
  compare heartbeats against Postgres `now()`, so a slow worker clock can't
  masquerade as alive. SQLite (single-process) stays on app time.
- **Coordinator leases.** Every coordinator replica takes
  `pg_try_advisory_lock(hashtext('impost:coordinator'))` on a dedicated
  connection; exactly one holds it (`reaper_leader`). On crash/failover the
  next replica wins within one 1s poll tick (`coordinator/lease.py`).
  SQLite leases trivially to the single replica.
- **Worker reaping.** The leader marks stale `running` workers `dead` each
  scan (observability; run reclaim already covers correctness) and clears
  their `current_run_id`.

`impost serve` embeds one coordinator replica + N workers in-process
(local dev). `impost worker` and `impost coordinator` are the standalone
multi-host building blocks (see `docs/runbooks/`).

### Subsystem map

| Subsystem | Module | Responsibility |
|---|---|---|
| Control plane | `src/impost/api/` | REST + SSE; HTTP -> DB writes; status reads |
| Coordinator | `src/impost/coordinator/` | Leader-elected liveness reaper, saga replay, interrupt routing |
| Worker pool | `src/impost/worker/` | Claim, execute, checkpoint, release runs |
| Voussoir bridge | `src/impost/voussoir_bridge/` | Runtime-mediated LLM / executor / telemetry / middleware |
| Replay engine | `src/impost/replay/` | Step cache lookup + `ReplayInconsistency` detection |
| Sagas | `src/impost/sagas/` | `@compensator` decorator + global registry |
| Policy | `src/impost/policy/` | `IPolicyEngine` Protocol, `impost-rules` engine, `PolicyCache`, config |
| Tools | `src/impost/tools/` | Subprocess gateway, JSON+Pydantic RPC, registry |
| Storage | `src/impost/storage/` | SQLAlchemy models, Alembic migrations, `IStorage` Protocol |
| Wire schemas | `src/impost/wire/` | Pydantic models for REST API, SSE events, tool RPC |
| Observability | `src/impost/observability/` | OTel spans + metrics |
| CLI | `src/impost/cli/` | `impost serve`, `impost worker`, `impost coordinator`, `impost admin ...` |

## 4. Voussoir bridge — four Protocol implementations

impost's worker builds a runtime-mediated voussoir `Container` per run. Zero
voussoir modifications required — the bridge is an adapter package in
`src/impost/voussoir_bridge/`. Four objects implement the voussoir Protocols:

| Component | Module | Voussoir Protocol | What it does |
|---|---|---|---|
| `RuntimeMediatedLLMProvider` | `voussoir_bridge/llm.py` | `ILLMProvider` | Checkpoints `.chat()`; replay returns the cached `LLMResponse` |
| `RuntimeMediatedExecutor` | `voussoir_bridge/executor.py` | `IToolExecutor` | Routes `.invoke()` through `tools.gateway`; idempotency-keyed cache |
| `RuntimeMediatedTelemetrySink` | `voussoir_bridge/telemetry.py` | `ITelemetrySink` | Forwards `record_llm_call` records to the impost event log (`record_step` is a no-op — `after_step` already emits `checkpoint`) |
| `RuntimeCheckpointMiddleware` | `voussoir_bridge/middleware.py` | `Middleware` | Implements `before_run` / `after_step` / `after_run` / `on_error` (voussoir hook names; see `voussoir.middleware.protocol`) |

All four delegate through a single `RuntimeSink` (`voussoir_bridge/sink.py`)
that owns the transactional path back to storage. The sink is the single point
where step rows, event rows, idempotency rows, and saga rows are written —
keeping the boundary explicit means the four Protocol implementations stay
thin and the durability invariants live in one place.

Container assembly happens in `voussoir_bridge/container.py`:

```python
# src/impost/voussoir_bridge/container.py
def build_runtime_container(run, sink, gateway) -> Container:
    c = Container()  # fresh — bypasses voussoir's freeze list
    # ... bind voussoir's standard defaults ...
    c.bind(ILLMProvider, RuntimeMediatedLLMProvider(real_llm, sink))
    c.bind(IToolExecutor, RuntimeMediatedExecutor(gateway, sink))
    c.bind(ITelemetrySink, RuntimeMediatedTelemetrySink(sink))
    c.middleware.append(RuntimeCheckpointMiddleware(sink))
    return c
```

The "fresh `Container` + re-bind defaults" path mirrors
`voussoir.testing.make_container`; voussoir v1.2 ships
`voussoir.testing.make_runtime_container(sink, gateway)` as the public seam.

## 5. Storage model

All timestamps are `TIMESTAMPTZ`. All IDs are UUIDv4 strings generated via
`uuid.uuid4()` (UUIDv7 considered for future sortability; v0.5 ships v4).
Schema definitions live in `src/impost/storage/models.py`; migrations in
`alembic/versions/`. Headline tables:

| Table | Purpose |
|---|---|
| `agents` | Registered agent entry-points (`name`, `version`, `entry_point`, `config_path`) |
| `threads` | Durable conversations (`agent_id` FK, optional `principal_json`, `metadata_json`) |
| `messages` | Append-only conversation log (`thread_id` FK, `seq`, `role`, `content_json`) |
| `runs` | Executions (`status`, `agent_version_pin`, `fencing_generation`, `claimed_by_worker`, `last_heartbeat_at`, `last_checkpoint_id`, `idempotency_key`) |
| `steps` | Per-step checkpoint log — the replay source of truth (`kind`, `name`, `args_hash`, `output_json`, `status`) |
| `events` | Append-only event stream (the SSE source); `kind` + JSON `payload_json` |
| `checkpoints` | Periodic full snapshots; `after_step_seq` + `snapshot_json` |
| `tool_invocations` | Idempotency dedup table for outbound tool calls; PK is the `idempotency_key` string column, written as ``f"{run_id}:{args_hash}"`` by the bridge (`voussoir_bridge/executor.py:38`) |
| `sagas` | Saga state per run (`forward` / `compensating` / `compensated` / `compensation_failed`) |
| `compensations` | Pending + completed compensator dispatches per saga (`saga_id`, `step_seq`, `compensator`, `args_json`, `status`) |
| `interrupts` | HITL interrupt rows (`kind`, `payload_json`, `resumed_at`, `resumed_with_json`) |
| `workers` | Worker liveness + fencing (`hostname`, `pid`, `last_heartbeat_at`, `fencing_generation`) |
| `policies` | Live policy set (`name`, `engine`, `source`, `enabled`); see §11 |
| `policy_revisions` | Append-only policy audit trail, retained across deletes (`policy_id`, `revision`, `actor`, `change`) |

### Pluggable backends

A single `IStorage` Protocol (`src/impost/storage/protocol.py`) abstracts all
schema-level operations. v1 ships two implementations:

- **`PostgresStorage`** (production) — SQLAlchemy + Alembic, uses
  `SELECT ... FOR UPDATE SKIP LOCKED` and Postgres `LISTEN/NOTIFY` for
  zero-poll dispatch.
- **`SQLiteStorage`** (dev / tests) — same schema via SQLAlchemy. Postgres-only
  features (LISTEN/NOTIFY, advisory locks) degrade gracefully to polling +
  table-based locks, so the quickstart works against `sqlite:///impost.db`
  with no production code path differences.

## 6. Replay model — the durable-execution core

### 6.1 Step ledger

Every observable boundary the runtime mediates is a **step** in impost's
ledger. v0.5 wires two step kinds — the other categories listed are
reserved seams for future tranches and currently produce no rows.

| Step kind | When emitted | Source | Replay strategy |
|---|---|---|---|
| `llm` | Per `RuntimeMediatedLLMProvider.chat` call | `voussoir_bridge/llm.py:61-66` | Cache `LLMResponse` in `steps.output_json`; replay returns cached value |
| `llm_stream` | Per `RuntimeMediatedLLMProvider.stream` call | `voussoir_bridge/llm.py:115-120` | Cache list of streamed chunks; replay yields them in order |
| `tool` | Per `RuntimeMediatedExecutor.invoke` call | `voussoir_bridge/executor.py:49-54` | Cache result + record an entry in `tool_invocations` keyed by idempotency_key; replay returns cached value |

> Reserved (not yet wired): `guardrail`, `delegation`,
> `cascade_validate`, `interrupt`. Voussoir's `GuardrailDecision` and
> `AuthzDecision` audit trails are intentionally not snapshotted (the
> replay path re-emits them; see `_serialize_context` in §6.3). Interrupts
> are durable via the `interrupts` table rather than a step row.
>
> These kinds deliberately produce **no ledger rows**: voussoir's
> `Step.kind` (`guardrail` / `delegation` / `validator_call`) already flows
> through `RuntimeCheckpointMiddleware.after_step` as the `checkpoint`
> event's `step_kind`, so the boundaries stay observable on the SSE stream.
> A ledger row + cache would add no replay value — guardrails, validators
> and delegations re-run deterministically on replay (there is no side
> effect to avoid re-firing), unlike `llm`/`tool` which cache their output
> to short-circuit expensive or non-idempotent work.

### 6.2 Replay procedure

When a worker claims a run (either fresh or after another worker died):

```
1. Read the run row (input, agent_version_pin, last_checkpoint_id).
2. Build the runtime-mediated voussoir Container.
3. Reconstruct AgentContext from the latest checkpoint snapshot.
4. Load session/conversation history from the IMemoryStore (already persistent).
5. Re-invoke Agent.run(input, session_id, user_id, principal).
   For every step that fires:
     - Compute (kind, args_hash).
     - If a row exists in `steps` with (run_id, kind, args_hash, status="completed"):
         return cached output_json -- NO REAL EFFECT FIRES.
     - Else: execute the real step + write the step row + write the event.
6. When the run completes: update runs.status="completed"; write result_json.
```

The `args_hash` is the agreement contract for replay. If the agent's logic
produces different inputs on replay (non-determinism beyond LLM / tool
boundaries — e.g. `random()` in the agent body), the hash mismatches and the
replay engine raises `ReplayInconsistency`
(`src/impost/replay/inconsistency.py`). v1 surfaces this as a run failure; v2
will add tooling to repair.

### 6.3 Snapshots

The `checkpoints` table compacts the events log. Trigger conditions:

- Every N completed steps (`N=10` default).
- After every `requires_action` interrupt (mandatory).
- On graceful worker shutdown.

The snapshot stores the serializable `AgentContext` subset produced by
`_serialize_context` in `src/impost/voussoir_bridge/middleware.py:26-56`.
The fields actually written are:

- `run_id`, `trace_id`, `session_id`, `user_id`
- `agent_name`, `parent_run_id`
- `delegation_depth`, `delegation_chain`, `max_delegation_depth`
- `allowed_capabilities` (Capability IntFlag decomposed into a list of
  symbolic flag names)
- `taint` (sorted list of `Trust` values stringified)
- `principal` (JSON-mode Pydantic dump; `None` if no principal attached)
- `skills_active`

The serializer deliberately omits `guardrail_decisions` and
`authz_decisions` — those audit trails are reconstructed by replay (every
step re-emits them) so snapshotting would only stale-duplicate the data.
Token totals are tracked on the `runs` row + reconstructable from `steps`,
not stored in the snapshot. Replay starts from the latest snapshot; events
between snapshot and crash are re-fired and short-circuited by the step
cache.

## 7. Worker lifecycle + fencing

### 7.1 Startup

```
1. Worker process starts (impost worker).
2. Reads impost.yaml -> list of registered agent entry-points.
3. Imports voussoir + every agent module (fail-fast on ImportError).
4. Constructs the AgentBuilder for each agent.
5. Inserts a `workers` row: id, hostname, pid, fencing_generation=0.
6. Enters the claim loop.
```

### 7.2 Claim loop

The worker uses `SELECT ... FOR UPDATE SKIP LOCKED` so N workers contend on
the queue without blocking each other. The claim UPDATE atomically bumps
`fencing_generation`:

```sql
UPDATE runs
   SET status = 'running',
       claimed_by_worker = $worker_id,
       claimed_at = now(),
       last_heartbeat_at = now(),
       fencing_generation = fencing_generation + 1
 WHERE id = (
       SELECT id FROM runs
        WHERE status = 'queued'
        ORDER BY created_at
        FOR UPDATE SKIP LOCKED
        LIMIT 1)
RETURNING *;
```

When the queue is empty the worker blocks on Postgres `LISTEN runs_queued`
(or polls every 5s under SQLite) until the coordinator emits a NOTIFY.

### 7.3 Heartbeating + reclaim

Every 5 seconds (`HEARTBEAT_INTERVAL_S` in
`src/impost/worker/heartbeat.py`) the worker bumps `runs.last_heartbeat_at`
and `workers.last_heartbeat_at`. If the heartbeat goes stale for 30 seconds
(`HEARTBEAT_TIMEOUT_S` in `src/impost/coordinator/liveness.py`), the
liveness reaper:

1. Marks the worker dead.
2. Resets the run's `status` back to `queued` and increments
   `fencing_generation`.
3. Notifies the queue.

The fencing generation prevents the zombie worker (post-GC-pause) from
writing back stale state: every UPDATE the worker issues includes
`WHERE fencing_generation = :expected`, which fails after reclaim. Failed
writes surface as `FencingViolation`; the worker logs and releases the run
silently.

### 7.4 Graceful shutdown

On SIGTERM (`src/impost/worker/shutdown.py:install_shutdown`):

1. The signal handler sets a shared `asyncio.Event` — the worker's claim
   loop checks it and stops pulling new runs.
2. Whatever run is currently in flight continues to its next checkpoint /
   normal completion. Snapshots are written on the same N-step cadence as
   during normal operation (see §6.3); additionally, the checkpoint
   middleware is wired to the shutdown event and writes ONE exit-time
   snapshot on the first step boundary after SIGTERM
   (`RuntimeCheckpointMiddleware(..., stop=...)`, threaded via
   `execute_run`). If the orchestrator force-kills the worker after its
   grace period, a reclaiming worker resumes from that SIGTERM-moment
   boundary instead of the last N-step snapshot.
3. When the claim loop exits, the worker writes `workers.status = 'dead'`
   (`IStorage.mark_worker_dead`) and tears down storage. The status write
   is best-effort — an external kill before it lands falls back to the
   liveness reaper marking the row dead on the next pass.

## 8. Saga + compensation

### 8.1 Declaring compensators

A tool marks itself saga-aware by registering a paired compensator via the
`@compensator` decorator from `impost.sagas`:

```python
from impost.sagas import compensator
from voussoir import tool, Capability

@tool(capability=Capability.WRITE_PRIVATE, name="charge_card")
async def charge_card(amount_usd: float, card_token: str, ctx):
    return await payments.charge(amount_usd, card_token)

@compensator(forward=charge_card)
async def refund_card(charge_id: str, ctx):
    return await payments.refund(charge_id)
```

The decorator lives in `src/impost/sagas/registry.py`. Saga awareness is a
runtime-layer concern; voussoir tools stay framework-pure.

### 8.2 Forward path

When `charge_card` runs successfully the runtime writes
(`src/impost/voussoir_bridge/executor.py:33-117`):

1. A `tool_invocations` row (idempotency log) keyed by
   ``f"{run_id}:{args_hash}"`` (`executor.py:38`).
2. A `compensations` row that stores the **forward** tool's name in the
   `compensator` column — `compensator="charge_card"` — together with the
   full forward result and original args:
   ``args={"forward_result": value, "forward_args": args_dict}``
   (`executor.py:103-108`). The compensator function is **not** named
   directly on the row; instead, replay time calls
   ``lookup_compensator("charge_card")`` against
   `src/impost/sagas/registry.py` to resolve the registered
   `refund_card` function and dispatches it via the same subprocess
   gateway as forward tools (`coordinator/saga_replay.py:54, 81-88`). This
   indirection means operators can hot-swap compensator implementations
   without rewriting in-flight saga rows.
3. A `sagas` row tracks the saga's status as `forward`.

### 8.3 Compensation path

If a later step in the same run fails irrecoverably (retry budget
exhausted):

1. The coordinator transitions the saga to `compensating`
   (`src/impost/coordinator/saga_replay.py`).
2. Compensators are dispatched in **reverse step-seq order**.
3. Each compensator runs in its own subprocess RPC; the `compensations.status`
   column drives idempotency.
4. On all compensators completing: saga status `compensated`; run status
   `failed`.
5. If a compensator itself fails: saga status `compensation_failed`; manual
   operator intervention required.

### 8.4 What is NOT a saga in v1

- Pure-read tools (`@tool(capability=READ_*)`) are not saga participants.
- Tools without a registered compensator are treated as best-effort writes;
  if they fail, the run fails but no compensation is attempted. Operators
  opt into sagas explicitly.

## 9. HITL / `requires_action`

### 9.1 Agent-side primitive (voussoir v1.2)

```python
async def approve_purchase(amount: float, vendor: str, ctx):
    if amount > 10_000:
        outcome = await ctx.interrupt(
            kind="manager_approval_required",
            payload={"amount": amount, "vendor": vendor},
        )
        if not outcome["approved"]:
            return ApprovalResult(approved=False, reason=outcome["reason"])
    return ApprovalResult(approved=True)
```

(`AgentContext` exposes `run_id`, `trace_id`, `session_id`, `user_id`,
`agent_name`, `principal`, `taint`, `allowed_capabilities`, etc. but has no
free-form `metadata` dict — pass per-run data in via tool arguments instead.)

`ctx.interrupt(kind, payload)` raises `InterruptRequest`. Without the
impost runtime middleware, the exception simply bubbles out of `Agent.run`
unhandled — voussoir does not catch or rewrap it. impost installs
`RuntimeCheckpointMiddleware`, whose `on_error` hook intercepts the
exception and converts it into a durable `requires_action` parking row.

### 9.2 Runtime-side handling

In `RuntimeCheckpointMiddleware.on_error`
(`src/impost/voussoir_bridge/middleware.py:131-182`):

```python
async def on_error(self, ctx: AgentContext, exc: BaseException) -> Any:
    if isinstance(exc, InterruptRequest):
        await self._ensure_seeded()
        # Best-effort: snapshot, audit event, durable interrupt row, status flip.
        # Any one of these can fail without swallowing the release signal.
        await self._sink.snapshot(
            after_step_seq=self._last_step_seq,
            context_subset=_serialize_context(ctx),
        )
        await self._sink.append_event(
            kind="requires_action",
            payload={"kind": exc.kind, "payload": dict(exc.payload)},
        )
        await self._sink.create_interrupt(kind=exc.kind, payload=dict(exc.payload))
        await self._sink.set_run_requires_action()
        raise WorkerShouldReleaseRun(
            f"interrupt {exc.kind} from run {self._sink.run_id}",
            details={"interrupt_kind": exc.kind, "payload": dict(exc.payload)},
        ) from exc
    # Non-interrupt errors land as a run_failed event; the outer execute_run
    # handler will fail_run the row.
    await self._sink.append_event(
        kind="run_failed",
        payload={"error_type": type(exc).__name__, "message": str(exc)},
    )
```

Each `sink` method here is bound to the run via `RuntimeSink`'s captured
`(run_id, expected_generation)` pair, so callers do not pass `run_id` or
fencing data explicitly. `create_interrupt` returns the new `InterruptRow`;
`set_run_requires_action` performs a fenced status-flip and returns `False`
on a stale generation (the next heartbeat will raise `FencingViolation` and
unwind). The four `await`s are individually wrapped in try/except in the
real source so a transient storage hiccup on (say) `snapshot` doesn't
swallow the `WorkerShouldReleaseRun` signal — operator-grade defensiveness
that the simplified snippet above elides for readability.

### 9.3 Resume

```
POST /runs/{run_id}/submit_tool_output
  Body: { interrupt_id, output: { ... } }
```

The control plane calls `prepare_resume`
(`src/impost/coordinator/interrupts.py`) which:

1. Writes `interrupts.resumed_with_json = output`.
2. Sets `runs.status = "queued"` with a fenced UPDATE.
3. Notifies the queue.

A worker then claims the run, replays from the last checkpoint, hits
`ctx.interrupt(...)` again — but now `output` is loaded from
`interrupts.resumed_with_json` and returned synchronously. The agent code
continues as if nothing happened. The full flow:

```mermaid
sequenceDiagram
    participant Client
    participant API as Control Plane
    participant Worker
    participant Storage as Postgres
    participant Coord as Coordinator

    Client->>API: POST /threads/{tid}/runs
    API->>Storage: INSERT runs (status=queued)
    Worker->>Storage: UPDATE runs SET status=running (claim)
    Worker->>Worker: voussoir.Agent.stream()
    Worker->>Worker: ctx.interrupt(kind="approval", ...)
    Worker->>Storage: INSERT interrupts; snapshot; status=requires_action
    Client->>API: GET /runs/{id}  (poll until requires_action)
    Client->>API: POST /runs/{id}/submit_tool_output
    API->>Coord: prepare_resume()
    Coord->>Storage: UPDATE interrupts.resumed_with_json; runs.status=queued
    Worker->>Storage: re-claim run
    Worker->>Worker: replay -> ctx.interrupt() returns loaded output
    Worker->>Storage: INSERT events (done); status=completed
    Client->>API: GET /runs/{id}/events (SSE drains, closes)
```

## 10. Policy engine

The policy subsystem (design `docs/superpowers/design/4.4-policy-engine.md`)
is a pluggable authorization seam. **As shipped in v1 it is a foundation only:
disabled by default and not enforced at any call site** — running with it
changes nothing. The sections below describe the pieces that exist today and
the enforcement that rollout steps 4–5 will wire in.

### 10.1 Core types (`src/impost/policy/protocol.py`)

Framework- and storage-agnostic (no voussoir/ctxforge imports, no
`impost.storage` import), so an engine can be unit-tested with no database:

- `PolicyRequest` — one authorization question: `principal`, `action`
  (`"run:cancel"`, `"tool:invoke"`), `resource_type`, `resource_id`, and a
  namespaced `attributes` bag.
- `Effect` — `allow` / `deny` / `mask`. `mask` is **reserved, not
  implemented** (D2): it exists so the voussoir bridge can map onto its
  three-valued `AuthzDecision`, but engines must not return it and callers
  raise `NotImplementedError` if one does.
- `Decision` — `effect`, `policy_id` (None = the default effect decided), and
  an operator-facing `reason`.
- `IPolicyEngine` — `load(policies)` compiles a set atomically (D9: one
  malformed policy rejects the whole set, never skipped — skipping is
  fail-open when the skipped policy is a `forbid`); `evaluate(request)` must
  be total and never raise for a well-formed request against a loaded set.

Actions are `resource:verb` strings validated against a canonical
`ACTIONS` frozenset at policy-write time, so a typo fails when written rather
than silently never matching.

### 10.2 Built-in engine (`src/impost/policy/rules.py`)

`impost-rules` is a deliberately non-Turing-complete declarative engine. One
policy row's `source` is YAML/JSON validated by Pydantic:

```yaml
effect: forbid                    # permit | forbid
actions: ["tool:invoke"]          # "*" allowed
resources: { type: tool, ids: ["transfer_funds"] }   # ids optional
when:                             # AND across conditions
  - { attr: tool.capability, op: in, value: [WRITE_PRIVATE, EXFILTRATION] }
  - { attr: principal.claims.role, op: ne, value: admin }
```

Operators: `eq ne in not_in lt lte gt gte contains startswith exists`.
Attribute paths are dotted and resolved against a flat namespace built from
the principal and the request attributes (`src/impost/policy/attributes.py`).
No regex operator — ReDoS on an attacker-influenced attribute in an
authorization hot path is a real risk; genuinely complex predicates belong in
a Cedar/OPA adapter.

Evaluation order (D5, deny-overrides): any matching `forbid` → deny; any
matching `permit` → allow; otherwise → `default_effect` (`allow` by default,
`deny` for closed-world). Missing attributes resolve by operator polarity
(D6): positive operators (`eq`, `in`, …) are false when the attribute is
absent, negative operators (`ne`, `not_in`) are true — so
`forbid ... when principal.claims.role ne admin` fires for a principal with no
`role` claim at all.

### 10.3 Cache and invalidation (`src/impost/policy/cache.py`)

`PolicyCache` owns the compiled set for one process. `evaluate()` touches no
database — that is what makes policy viable at tool dispatch. It reloads on
the `policies_changed` NOTIFY channel (migration `0009`) and unconditionally
every `refresh_interval_s` (default 60) as a backstop. A reload that fails to
compile keeps the last-known-good set and raises (D9); at boot an
uncompilable set refuses to start. The cache filters rows by engine, so rows
naming a *different* engine are skipped (not treated as malformed) — letting
an operator stage a migration between engines.

### 10.4 Configuration

```yaml
policy:
  enabled: false            # opt-in; default preserves current behaviour
  engine: impost-rules      # | cedar | opa (adapters are v2)
  default_effect: allow     # | deny
  refresh_interval_s: 60
```

Disabled resolves to `NullPolicyEngine` (always allow). The ownership floor
(D3) is enforced by call sites, not the engine, so upgrading without touching
config changes nothing.

### 10.5 Admin CLI

`impost admin policy` manages policies in the database. It is deliberately
**not** policy-gated (D8) — it is the break-glass path an operator uses to
repair a bad rule with the DSN they already hold. Subcommands:
`list` / `show` / `create` / `update` / `enable` / `disable` / `delete` /
`validate` (offline) / `test` (reports *which* policy decided) / `history` /
`rollback`. See the [policy runbook](runbooks/policy.md).

### 10.6 Enforcement (rollout steps 4–5, not yet wired)

- **Control plane**: one `authorize_*` helper per resource type, replacing
  the duplicated inline ownership checks. Ownership floor first (D3), then
  policy; a denial raises `HTTPException(403)`.
- **Tool dispatch**: in `RuntimeMediatedExecutor.invoke`, positioned after the
  replay-cache check and before dispatch (D4) — policy governs *performing* an
  action, not *recalling* that it was performed. A denial raises
  `PolicyDenied`, which fails the run. `build_runtime_container` binds an
  `ImpostPolicyAuthorizer` onto voussoir's `Authorizer` as belt-and-braces.

## 11. Where to next

- [API Reference: Overview](api/overview.md) — auth, transport, error shape.
- [API Reference: Threads](api/threads.md) — agents + threads + messages.
- [API Reference: Runs](api/runs.md) — run lifecycle endpoints.
- [API Reference: Events](api/events.md) — SSE stream + resume protocol.
- [Policy runbook](runbooks/policy.md) — authoring, testing, and rolling back
  policies.
- [Quickstart](quickstart.md) — boot the runtime end-to-end in under five
  minutes.
