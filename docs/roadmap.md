# impost Roadmap — v1.1 → v2

Ordered backlog for the remaining unimplemented work, grouped into the four
phases requested: **v1.1 follow-ups**, **deferred admin commands**, **reserved
seams**, and **explicit v2**. Each item lists its current state, the concrete
change, and acceptance criteria. Effort is a rough S/M/L/XL.

> Context: the v1.0 line already shipped durable execution, fencing, replay,
> sagas, HITL, the OpenAI-Assistants compat router, and (recently) sandbox
> env-policy, rate limiting, and retention (`impost admin purge`). This plan
> covers what remains.

---

## Phase 1 — v1.1 follow-ups

Small, self-contained correctness/operability gaps. Do these first; they are
low-risk and mostly independent.

### 1.1 Thread persisted `model` / `temperature` into the LLM provider call
- **Status**: DONE — `execute_run` forwards `run.model`/`run.temperature` into
  `build_runtime_container`, which binds them on `RuntimeMediatedLLMProvider` as
  per-run overrides (run wins when set) in both `chat()` and `stream()`.
- **State**: `POST /threads/{id}/runs` persists `model` + `temperature` on the
  run row (migration `0005`), but `worker/execute.py` never passes them to
  `agent.run` / the resolved provider — the fields are persisted-but-inert.
- **Change**: in `execute_run`, read `run.model` / `run.temperature` and pass
  them through to the agent invocation (or the resolved `ILLMProvider`), so a
  per-run `temperature=0` actually affects sampling. Decide the plumbing seam
  (agent `run(..., model=, temperature=)` kwargs vs. provider config) and
  document it in `docs/architecture.md` §4.
- **Acceptance**: a run created with `temperature=0` produces deterministic
  output; `model` overrides the agent's default provider model.
- **Effort**: M.

### 1.2 Active `ReplayInconsistency` detection
- **Status**: DONE — the sink's `find_completed_step` / `get_cached_tool_invocation`
  now raise `ReplayInconsistency` on a cache miss whose recomputed hash diverges
  from a *completed* recorded step at the replay position (`session_hits + 1`,
  bounded by the run's initially-completed count so forward progress and pending
  re-executions never raise). Surfaced as a run failure via the existing
  `except Exception` handler in `execute_run`.
- **State**: `impost.errors.ReplayInconsistency` ships but no code path raises it
  (`src/impost/replay/inconsistency.py`); a hash drift silently re-executes.
- **Change**: when the replay engine recomputes `args_hash` for a step it
  expects to find and the recorded hash diverges, raise `ReplayInconsistency`
  (surfaced as a run failure) instead of silently missing the cache. Wire the
  check into `RuntimeSink.find_completed_step` / the bridge's LLM + executor
  cache lookups.
- **Acceptance**: a non-deterministic step input fails loudly with a
  `ReplayInconsistency` error on the run row + `run_failed` event, rather than
  double-firing a side effect.
- **Effort**: M.

### 1.3 Per-tool cache opt-out
- **Status**: DONE — `ToolRegistry.register(..., cacheable=False)` (via a
  `cacheable` field on `ToolDispatchSpec`) bypasses the `tool_invocations`
  idempotency cache (lookup + record) so the tool re-executes every call. The
  step-ledger row is still written to keep replay positions aligned, and the
  sink skips the drift check for non-cacheable tools.
- **State**: no way to mark a tool non-deterministic; every tool is cached in
  `tool_invocations` + `steps`.
- **Change**: add a `@tool(cacheable=False)` (or equivalent) marker that
  bypasses both the `tool_invocations` idempotency cache and the `steps` replay
  cache for that tool. Thread the flag through `RuntimeMediatedExecutor.invoke`.
- **Acceptance**: a non-cacheable tool re-executes on replay without tripping
  the idempotency dedup; cacheable tools are unchanged.
- **Effort**: M.

### 1.4 List-aware `compute_args_hash`
- **Status**: DONE — added an opt-in `canonicalize_scalar_lists=True` flag to
  `compute_args_hash` that sorts lists of JSON scalars (order-insensitive) while
  preserving dict/message order. Default behavior is unchanged (backward
  compatible with recorded hashes). Opt-in by design: impost can't know which
  list values are semantically unordered, so hot paths keep list order.
- **State**: `compute_args_hash` (`voussoir_bridge/sink.py`) sorts dict keys but
  not list elements, so message re-ordering drifts the hash.
- **Change**: add a documented canonical-normalisation pass (e.g. sort
  `messages` by a stable key) before hashing, or expose an opt-in normaliser.
  Keep it backward-compatible (don't silently change existing hashes).
- **Acceptance**: re-ordered-but-semantically-identical message lists hash
  identically; a regression test covers the normalisation.
- **Effort**: S.

### 1.5 Deterministic exit-time worker snapshot
- **Status**: DONE — the checkpoint middleware now takes the worker's shutdown
  event (`RuntimeCheckpointMiddleware(..., stop=...)`, threaded from
  `run_forever` → `execute_run` → `build_runtime_container`) and writes one
  exit-time snapshot on the first `after_step` after SIGTERM, before/alongside
  the N-step cadence. The worker also writes `workers.status = 'dead'` at exit
  (`IStorage.mark_worker_dead`; migration `0006`). So a run killed mid-flight
  (SIGTERM then SIGKILL after the orchestrator's grace period) resumes from the
  SIGTERM-moment boundary rather than the last N-step snapshot, and reclaim is
  no longer bounded by the heartbeat timeout.
- **State**: graceful shutdown lets the in-flight run continue to its next
  N-step snapshot; no exit-time snapshot, so reclaim is bounded by the 30s
  heartbeat timeout (`docs/architecture.md` §7.4).
- **Change**: on SIGTERM, write a final checkpoint for the in-flight run (and
  mark the worker row dead) so a reclaiming worker resumes from the freshest
  snapshot. Coordinate with `worker/shutdown.py` + `worker/pool.py`.
- **Acceptance**: a worker killed mid-run resumes from the exit-time snapshot
  rather than re-running steps since the last N-step snapshot.
- **Effort**: M.

### 1.6 SSE NOTIFY push (replace polling)
- **Status**: DONE — the SSE handler now wakes on
  `IStorage.listen_for_run_events` instead of a fixed `asyncio.sleep`.
  Postgres listens on the per-run `runs_events_<run_id>` channel (migration
  `0007` trigger fires NOTIFY on every `events` INSERT) for sub-ms delivery,
  with a 0.5s idle-wake sentinel so a run that is already terminal (no more
  notifications) still closes the stream. SQLite polls at the historical 50ms
  cadence (`_EVENTS_POLL_INTERVAL_S`). The listener is explicitly `aclose()`d
  on stream teardown so the LISTEN connection is released deterministically.
- **State**: `api/routes/events.py` polls `read_events` every 50ms; the Postgres
  `LISTEN/NOTIFY` path exists for the claim loop but not for SSE.
- **Change**: drive the SSE generator from `listen_for_run_enqueued`-style
  NOTIFY (or a dedicated `events` channel) on Postgres, keeping the SQLite
  polling fallback. Latency-only improvement; no wire change.
- **Acceptance**: event delivery latency drops from ~50ms to sub-ms on Postgres;
  SQLite behaviour unchanged; `Last-Event-Id` resume still works.
- **Effort**: M.

### 1.7 Saga failure observability on SSE
- **Status**: DONE — `compensate_saga` now emits a `compensation_failed`
  event for each failed compensator, carrying `reason` (`not_registered` /
  `dispatch_failed` / `returned_error`) + `step_seq` (+ `code`/`error` when
  present). Kind added to `wire/events.py` `EventKind`; documented in
  `api/events.md` + the `compensation-failed` runbook.
- **State**: `compensator_not_registered` / `compensator_dispatch_failed` /
  `compensator_returned_error` are logged only; the SSE stream sees only
  `compensation_started` / `compensation_completed`.
- **Change**: emit a `compensation_failed` event (with the failure mode +
  `step_seq`) from `coordinator/saga_replay.py`; add the kind to
  `wire/events.py` `EventKind`.
- **Acceptance**: a failed compensation is visible on the SSE stream without
  log-grepping.
- **Effort**: S.

### 1.8 Per-row compensation retry
- **Status**: DONE (storage layer) — `IStorage.reset_compensation(saga_id,
  step_seq)` requeues a single `failed` compensation row back to `pending`
  and flips the saga to `compensating`. Guarded: completed rows raise
  `StorageError` (re-running a success would double-compensate). `compensate_saga`
  then re-fires only the reset row. CLI exposure (`admin saga compensate
  --step-seq`) is deferred to 2.2.
- **State**: re-triggering compensation flips the whole saga; no way to retry a
  single failed row.
- **Change**: add `IStorage` support to reset a single `compensations` row to
  `pending` (and the saga to `compensating`), exposed via the `admin saga
  compensate` command (Phase 2) with an optional `--step-seq` filter.
- **Acceptance**: an operator can retry one failed compensation row without
  re-firing already-completed rows.
- **Effort**: M (depends on 2.2).

### 1.9 Declarative `tools:` section in `impost.yaml`
- **Status**: DONE — `ToolRegistry.from_yaml(path)` mirrors the `agents:` /
  `llm_providers:` pattern (each entry is `name` / `module` / `attr` + optional
  `cacheable`); `run_one_worker` loads it at startup and passes it to
  `WorkerProcess.new`. `examples/impost.yaml` tools section uncommented.
- **State**: `voussoir_bridge/container.py:66` notes tools are registered
  programmatically; the `tools:` yaml section is commented out in
  `examples/impost.yaml`.
- **Change**: parse a `tools:` list (name/module/attr) at worker startup and
  populate `ToolRegistry`, mirroring the `agents:` / `llm_providers:` pattern.
- **Acceptance**: tools can be registered via `impost.yaml` without code.
- **Effort**: S.

### 1.10 GDPR message hard-delete
- **State**: DONE — `IStorage.delete_messages(*, thread_id, dry_run=False)`
  implemented in both backends (raises `LookupError` on a missing thread,
  transactional, `dry_run` counts without committing); `impost admin messages
  purge --thread <id> [--dry-run]` added for operators.
- **Change**: add an explicit, transactional message-erasure path (e.g.
  `IStorage.delete_messages(thread_id=...)` or a `purge --messages` flag) with
  clear semantics around the agent's memory store.
- **Acceptance**: an operator can erase a thread's message history for
  right-to-erasure, with the run/step/event history preserved or purged per
  policy. `delete_messages` preserves the run/step/event/checkpoint/saga
  history and the thread row — only the persisted chat log is erased.
- **Effort**: M.

---

## Phase 2 — Deferred admin commands

All four stubs in `src/impost/cli/admin.py` are now implemented (2.1–2.4
DONE), backed by new `IStorage` surface (`list_runs`, `request_compensation`,
`get_saga`, `list_workers`, `kill_worker`). The `_defer` helper and
`_DEFERRED_MSG` were removed.

### 2.1 `impost admin run list`
- **State**: DONE — `IStorage.list_runs(status=..., limit=..., offset=...)` on
  both backends (newest-first, `--status` / `--limit` / `--offset` filters,
  limit clamped 1..1000); `impost admin run list` implemented.
- **Change**: add `IStorage.list_runs(status=..., limit=..., offset=...)` to
  both backends; implement the command with `--status` / `--limit` filters.
- **Acceptance**: `impost admin run list` prints runs by status/age.
- **Effort**: S.

### 2.2 `impost admin saga compensate <saga_id>`
- **State**: DONE — `IStorage.request_compensation(saga_id)` (all failed rows →
  `pending`, saga → `compensating`) + `IStorage.get_saga(saga_id)`; the command
  re-runs `compensate_saga` through a `ToolGateway` and supports the per-row
  `--step-seq` filter from 1.8.
- **Change**: add `IStorage.request_compensation(saga_id)` (reset failed rows to
  `pending`, saga to `compensating`); the command then invokes
  `coordinator.saga_replay.compensate_saga`. Fold in the per-row `--step-seq`
  filter from 1.8.
- **Acceptance**: `impost admin saga compensate` re-triggers compensation
  end-to-end.
- **Effort**: M.

### 2.3 `impost admin worker list`
- **State**: DONE — `IStorage.list_workers()` (both backends, sorted by
  `started_at`) + `WorkerRow`; `impost admin worker list` shows id / hostname /
  pid / last heartbeat / status.
- **Change**: add `IStorage.list_workers()`; implement the command (id, hostname,
  pid, last_heartbeat_at, staleness).
- **Acceptance**: `impost admin worker list` shows live/dead workers.
- **Effort**: S.

### 2.4 `impost admin worker kill <worker_id>`
- **State**: DONE — `IStorage.kill_worker(worker_id)` marks the worker `dead` and
  reclaims every non-terminal run it claims (status → `queued`, fencing bump,
  claim cleared); `impost admin worker kill` implemented.
- **Change**: add `IStorage.kill_worker(worker_id)` (mark dead + reclaim its
  in-flight runs via the existing `reclaim_run` fencing bump); implement the
  command.
- **Acceptance**: killing a worker reclaims its runs for another worker to pick
  up.
- **Effort**: M.

---

## Phase 3 — Reserved seams

Declared-but-unwired vocabulary. These are additive; wire them only when the
corresponding runtime behaviour exists.

### 3.1 Reserved step kinds
- **State**: DECIDED — no dedicated ledger rows for `guardrail`, `delegation`,
  `cascade_validate`, `interrupt`. Voussoir's `Step.kind` already flows through
  `RuntimeCheckpointMiddleware.after_step` as the `checkpoint` event's
  `step_kind` field, so these boundaries stay observable on the SSE stream.
  A ledger row + cache adds no replay value: guardrails / validators /
  delegations re-run deterministically on replay (no side effect to avoid
  re-firing), and `interrupt` is durable via the `interrupts` table (single
  source of truth). See `architecture.md` §6.1.
- **Change**: emit step rows for each as the bridge gains the corresponding
  hook (guardrail screens, delegation, cascade validation). `interrupt` is
  already durable via the `interrupts` table — decide whether to also emit a
  step row or keep the table as the single source of truth.
- **Acceptance**: each wired kind checkpoints + replays like `llm`/`tool`.
- **Effort**: L (spread across the bridge).

### 3.2 Reserved event kinds
- **State**: PARTIAL — `interrupt_resumed` (emitted by `prepare_resume`) and
  `worker_released` (emitted by `execute_run` on clean release) are now wired.
  `delegation_started` / `delegation_finished` / `cascade_passed` /
  `cascade_failed` remain reserved: they need voussoir to expose delegation /
  cascade-validator lifecycle hooks (the bridge's `scoped` sink is a no-op and
  does not discriminate scope type).
- **Change**: emit them from the bridge/coordinator as the behaviours land
  (`worker_released` on clean release, `interrupt_resumed` on resume, etc.).
- **Acceptance**: each kind is emitted exactly when its lifecycle event occurs.
- **Effort**: S–M (per kind).

### 3.3 `ToolResult.handle` (opaque object references)
- **State**: DECIDED — remains reserved. The v1 isolation model is per-tool
  subprocess RPC (`ToolGateway`); an opaque object reference cannot cross a
  subprocess boundary (the producer process exits after returning, and the
  result is JSON-serialised). Handle pass-through requires a v2 in-process or
  storage-backed handle store with TTL/cleanup — out of scope for v1.
  `executor.py` keeps its explicit `NotImplementedError`.
- **Change**: implement handle pass-through so a tool can return an opaque
  reference a later tool consumes without re-serialising through JSON. Requires
  a handle store + lifecycle (TTL/cleanup).
- **Acceptance**: a tool returning a handle can be consumed by a later tool in
  the same run.
- **Effort**: L./

---

## Phase 4 — Explicit v2

Large, cross-cutting features explicitly out of scope for v1.0
(`docs/architecture.md` §2). Each needs a design doc before implementation.

### 4.1 Multi-tenancy
- **State**: HOLD — single-tenant; isolation = separate instances. Deferred
  until a concrete multi-tenant deployment need materialises.
- **Scope**: tenant-scoped rows, per-tenant auth/quotas, tenant-aware storage
  partitioning. Design first (tenant key on every table vs. schema-per-tenant).
- **Effort**: XL.

### 4.2 Multi-host workers
- **State**: DONE. Workers and coordinator replicas can run on separate
  hosts sharing one Postgres. Design: `docs/design/4.2-multi-host-workers.md`.
- **Scope**: distributed claim coordination (DB-side liveness time, fenced
  claims on the worker row, `current_run_id` bookkeeping, `admin worker
  kill` fencing bumps), leader election for the coordinator (Postgres
  advisory lock; `impost coordinator` command), worker reaping + `admin
  worker list --group-by-host`.
- **Effort**: XL.

### 4.3 Container / microVM tool isolation
- **State**: OS subprocess + env policy only (`tools/sandbox.py`).
- **Scope**: gVisor / Firecracker / seccomp syscall filtering. Linux-only;
  needs a native dependency and a sandbox runtime decision.
- **Effort**: L.

### 4.4 Policy engine (Cedar / OPA)
- **State**: FOUNDATION DONE, enforcement pending. The policy subsystem's
  foundation (rollout steps 1–3 of the design) is implemented: the
  `impost/policy/` package (`IPolicyEngine` Protocol, `PolicyRequest` /
  `Decision` / `Effect`, the built-in `impost-rules` declarative engine,
  `NullPolicyEngine`, `PolicyCache`), the `policies` + `policy_revisions`
  tables (migration `0009`, `policies_changed` NOTIFY invalidation), and the
  `impost admin policy` CLI (list/show/create/update/enable/disable/delete/
  validate/test/history/rollback). It is **disabled by default and not yet
  enforced anywhere** — no call site consults the engine, so behaviour is
  unchanged. Design: `docs/superpowers/design/4.4-policy-engine.md`.
- **Scope (remaining)**: wire enforcement behind `policy.enabled` at the
  control plane (`authorize_*` helpers) and at tool dispatch
  (`RuntimeMediatedExecutor` at the D4 position, `ImpostPolicyAuthorizer`,
  `policy_denied` event kind, `PolicyCache` lifecycle into `create_app` /
  `run_one_worker`); then Cedar/OPA adapters in a `policy` extra. Thread
  ownership stays a non-configurable floor beneath policy.
- **Effort**: L.

### 4.5 Time-travel UI
- **State**: none; replay is CLI/API-only.
- **Scope**: a UI to inspect/rewind/replay runs from checkpoints.
- **Effort**: L.

### 4.6 AG-UI / non-REST control plane
- **State**: REST + SSE only.
- **Scope**: an AG-UI (or equivalent) frontend protocol.
- **Effort**: L.

### 4.7 Hosting non-voussoir frameworks
- **State**: `IRuntimeHostable` + the bridge seam exist; only the voussoir
  bridge ships (`llm/protocol.py` references future `crewai_bridge` /
  `langchain_bridge`).
- **Scope**: a second framework bridge proving the seam, then generalize.
- **Effort**: L.

### 4.8 Streaming cascade with `max_cascade_depth > 1`
- **State**: inherited punt from voussoir.
- **Scope**: depends on voussoir upstream; impost inherits the fix.
- **Effort**: L (upstream-dependent).

---

## Suggested sequencing

1. **Phase 1** first — items are independent and low-risk. Suggested order:
   1.1 → 1.2 → 1.3 → 1.4 → 1.7 → 1.9 → 1.5 → 1.6 → 1.8 → 1.10.
2. **Phase 2** after 1.8/1.9 (they share `IStorage` surface): 2.1 → 2.3 → 2.2
   (with 1.8) → 2.4.
3. **Phase 3** opportunistically as the bridge gains hooks; 3.1/3.2 are
   prerequisites for 4.7.
4. **Phase 4** last, each gated on a design doc; 4.3 and 4.7 are the most
   likely near-term candidates.

## Definition of done (per item)

- Code + tests (unit, and e2e where the path is exercised).
- `ruff check` + `ruff format --check` + `mypy src/impost` clean.
- Docs updated (`docs/architecture.md`, `docs/api/*`, and the relevant
  runbook) where behaviour or surface changes.
- CHANGELOG entry under the appropriate version.
