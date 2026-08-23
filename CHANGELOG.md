# Changelog

All notable changes to impost. The format follows [Keep a Changelog](https://keepachangelog.com/).
impost follows semver from v1.0.0 onward.

## Unreleased

### Fixed

- **HITL resume was broken on Postgres.** `set_run_queued` applied
  `.returning(Run.claimed_by_worker)` to an UPDATE that nulls that column;
  PostgreSQL RETURNING yields post-update values, so it always read `None` —
  the method reported failure on success and never cleared the worker's
  `current_run_id`. `POST /runs/{id}/submit_tool_output` 409'd every resume
  while the run had in fact been re-queued. SQLite was correct, so the
  SQLite-only test could not see it; the storage roundtrip now runs the case
  against both backends.
- **Cross-tenant access through the OpenAI compat router.** `get_run`,
  `cancel_run`, and `submit_tool_outputs` authorized the thread in the URL and
  then acted on a caller-supplied `run_id` with no check the two were related.
  Compat threads carry `principal=None`, so any caller could create a thread
  and use it to read, force-cancel, or inject tool output into another
  principal's runs. All three now bind the run to the path's thread.
- **`GET /threads/{id}` had no principal dependency or ownership check** — the
  only thread-scoped route without one. It answered without a bearer token
  even under `strict_auth=True`, and leaked another tenant's `principal`.
- **Runs were executed with an empty prompt.** The worker projected run input
  as `input_json["input"]` with no fallback, so the shape the README and
  quickstart both documented (`{"input": {"prompt": …}}`) resolved to `None`.
  `resolve_text_input` now accepts `input`/`prompt` and JSON-encodes any other
  object rather than dropping it. The compat router additionally passed
  `input=None` outright, so messages posted via the SDK never reached the
  agent; it now carries the thread's newest user message into the run.
- **A resumed HITL run never received the operator's payload.**
  `resumed_with_json` was written and read by nothing, so a deterministic
  agent re-raised the same interrupt forever. The worker now reads the resumed
  interrupt on re-claim and exposes it as `RuntimeSink.resume_payload`, and
  caps a run at `MAX_INTERRUPTS_PER_RUN` pauses, failing it with
  `InterruptLimitExceeded` instead of looping.
- **A replayed tool call could vanish from saga rollback.** The cache-hit path
  returned before the compensation block, so a crash between the
  invocation-cache write and the compensation write left a step whose
  compensation was never recorded — the side effect stayed committed while
  compensation reported success. Cache hits now reconcile the compensation.
- **`impost admin saga compensate` re-failed the rows it was asked to retry.**
  Compensators register at module import time; the CLI never imported the
  operator's modules, so every row resolved as `not_registered`. It now takes
  `--config` and refuses to run with an empty registry.
- **A saga was reported `compensated` while sibling rows were still failed.**
  The terminal status is now derived from the saga's remaining rows rather
  than from the current invocation's outcome.
- **The coordinator leader never stepped down after losing its lease.** It
  yielded `True` once and blocked, so a leader whose connection dropped kept
  reaping while a standby took over. The lease now ticks while leading and
  re-validates the lock; the reaper does one scan per tick. A transient DB
  outage also no longer kills a standby (`engine.connect()` moved inside the
  retry guard).
- **A falsely-reaped worker was zombied permanently.** `heartbeat_worker` now
  restores `status='running'`, so a worker that stalled past the timeout can
  claim again instead of idling silently forever. Deliberately killed workers
  stay fenced out by `fencing_generation`.
- **Client disconnects on a streamed compat run raised `RuntimeError`.** The
  `[DONE]` sentinel was emitted from a `finally`, which is illegal while
  unwinding a `GeneratorExit`. It now comes from a wrapper around the body.
- **An unrecognised DSN silently became a local SQLite file.** A typo'd
  production DSN booted against a file in the working directory,
  indistinguishable from a healthy start. `build_storage` now raises.
- **Worker shutdown could skip `mark_worker_dead` and `storage.close()`** when
  a background task finished with an exception.
- **`POST /runs/{id}/replay` bypassed the one-run-per-thread invariant**,
  allowing two concurrent runs on a thread. Cancel the source first — the
  stuck-run runbook's ordering has been corrected to match.
- **`ALEMBIC_DB_URL` silently overrode an explicit `--dsn`**, migrating the
  wrong database.
- **`IMPOST_OTEL_DISABLED` did not disable metrics**, only spans.
- Test fixtures are no longer re-exported from `impost.voussoir_bridge`, so
  importing the bridge no longer registers a fixture `charge_card_tool`
  compensator in every production worker's global saga registry.
- `POST /agents` rejects anonymous callers when a key provider is configured.
- Indexed `checkpoints` on `(run_id, after_step_seq)` (migration `0008`);
  run-scoped checkpoint reads previously scanned.
- `LLMProviderRegistry.lookup` caches provider instances instead of rebuilding
  one (and its HTTP client) per run.
- Replaying an `LLMResponse` recorded under a different ctxforge schema no
  longer raises `TypeError`.
- `configure_logging` reports an invalid level instead of raising a bare
  `AttributeError`.
- Workers warn at startup when the tool sandbox is in its permissive default
  blocklist mode, naming the credential-looking variables tool subprocesses
  will inherit.
- `impost db upgrade`'s alembic.ini resolution is now pinned by tests in both
  install layouts. The missing-ini case silenced only two of its three
  implicit sources, so it passed under an editable install and failed against
  a built wheel (which bundles `impost/alembic.ini`); the bundled lookup is
  now a patchable `_bundled_alembic_ini` seam, and the resolution order has
  its own coverage.
- **`make ci` ran nothing** — the recipe was empty and its lint/type/test
  commands had landed under `distributed-e2e`. `make e2e` now also disables
  the testcontainers Ryuk reaper, so the Postgres-backed e2e cases run instead
  of skipping silently; the coordinator election case they cover no longer
  assumes which of two racing processes wins.

### Added

- Exit-time worker snapshot: on SIGTERM the in-flight run writes one final
  checkpoint at the next step boundary (in addition to the N-step cadence), so
  a run killed mid-flight resumes from the moment of shutdown instead of the
  last N-step snapshot (`RuntimeCheckpointMiddleware(..., stop=...)`).
- `workers.status` column: the worker now writes `status='dead'` on clean
  shutdown (`IStorage.mark_worker_dead`) and `status='running'` on register, so
  operators can distinguish a cleanly shut-down worker without waiting out the
  heartbeat timeout. Migration `0006`.
- SSE event push: the `/runs/{id}/events` stream is now woken by Postgres
  `LISTEN/NOTIFY` on the per-run `runs_events_<run_id>` channel (migration
  `0007`) instead of 50ms polling — sub-ms delivery under Postgres, unchanged
  SQLite fallback (`IStorage.listen_for_run_events`).
- `compensation_failed` SSE event: a failed saga compensator now emits an
  event with `reason` (`not_registered` / `dispatch_failed` / `returned_error`)
  + `step_seq`, so compensation failures are visible on the stream without
  log-grepping.
- Per-row compensation retry: `IStorage.reset_compensation(saga_id, step_seq)`
  requeues a single `failed` compensation row to `pending` and flips the saga
  back to `compensating`; completed rows are guarded against reset.
- Declarative `tools:` section in `impost.yaml`: `ToolRegistry.from_yaml`
  registers dispatch paths (`name` / `module` / `attr` / optional `cacheable`)
  at worker startup, mirroring the `agents:` / `llm_providers:` pattern.
- GDPR message hard-delete: `IStorage.delete_messages(thread_id, dry_run=False)`
  transactionally erases a thread's persisted chat log (right-to-erasure) while
  preserving run/step/event/checkpoint/saga history and the thread row itself,
  plus the operator command `impost admin messages purge --thread <id>
  [--dry-run]`.
- `impost admin run list`: `IStorage.list_runs(status=..., limit=...,
  offset=...)` on both backends, exposed via the operator CLI with `--status` /
  `--limit` / `--offset` filters (newest-first).
- `impost admin worker list`: `IStorage.list_workers()` (both backends) shows
  registered workers with id / hostname / pid / last heartbeat / live-dead
  `status`.
- `impost admin saga compensate <saga_id> [--step-seq N]`: `IStorage.
  request_compensation` resets a saga's failed compensation rows back to
  `pending` (or just one row with `--step-seq`) and the command re-runs
  `compensate_saga` through a `ToolGateway` — the 1.8 per-row retry is now
  reachable from the operator CLI end-to-end.
- `impost admin worker kill <worker_id>`: `IStorage.kill_worker` marks the
  worker `dead` and reclaims every non-terminal run it still claims (status →
  `queued`, fencing bump, claim cleared) so another worker can pick them up.
- `interrupt_resumed` SSE event: `prepare_resume` now emits it after a
  successful HITL resume (`{interrupt_id, kind, resumed_with}`), so the stream
  reflects the resume instead of only the `requires_action` pause.
- `worker_released` SSE event: `execute_run` emits it on a clean release —
  `reason="interrupt"` for a HITL pause, `reason="reclaimed"` for a fencing
  reclaim — so operators can see when a worker hands a run back for re-claim.
- Multi-host workers (design `docs/design/4.2-multi-host-workers.md`):
  - Fenced run claiming: `claim_next_queued_run` now requires a registered
    `running` worker and is fenced on its row + `fencing_generation`, so a
    killed/partitioned worker can never steal or re-claim a run; claims and
    releases maintain `workers.current_run_id` for observability.
  - `impost admin worker kill` now bumps the worker's `fencing_generation`
    (in addition to marking it `dead` and reclaiming its runs), so a
    still-alive orphaned worker loses all future claims.
  - DB-side liveness time on Postgres: `find_stale_runs`,
    `find_stale_workers`, and all heartbeat/claim timestamps compare against
    `now()` rather than app time, so a slow worker clock can't masquerade as
    alive. SQLite (single-process) stays on app time.
  - Leader-elected coordinator: new `impost coordinator` command takes
    `pg_try_advisory_lock(hashtext('impost:coordinator'))`; exactly one
    replica runs the liveness/saga/interrupt loops and the rest stand by,
    failing over within one 1s poll tick on crash. `impost serve` still
    embeds one replica in-process.
  - Worker reaping: the leader marks stale `running` workers `dead` each
    scan (`IStorage.find_stale_workers`), clearing their `current_run_id`.
  - `impost admin worker list --group-by-host` groups the listing by
    hostname.
- Opt-in real-LLM e2e smoke test: `impost.voussoir_bridge.openrouter`
  exposes `make_openrouter_provider` (OpenRouter via ctxforge, default model
  `deepseek/deepseek-v4-flash-0731`) + `make_openrouter_smoke_agent`
  (`tests/e2e/test_openrouter_smoke.py`), skipped unless `OPENROUTER_API_KEY`
  is set — live-model coverage without compromising the stub-based replay
  proofs.
- Policy engine foundation (design `docs/superpowers/design/4.4-policy-engine.md`,
  rollout steps 1–3). **Disabled by default and not yet enforced anywhere** —
  no call site consults the engine, so behaviour is unchanged:
  - `impost/policy/` package: `IPolicyEngine` Protocol + `PolicyRequest` /
    `Decision` / `Effect` / `PolicySource`, the canonical action registry
    (`ACTIONS` / `RESOURCE_TYPES`), the built-in `impost-rules` declarative
    engine (deny-overrides, D6 missing-attribute polarity), `NullPolicyEngine`,
    the engine registry, `PolicyConfig` from the `policy:` section of
    `impost.yaml`, and `PolicyCache` (in-process compiled set, NOTIFY
    invalidation, last-known-good on reload failure).
  - `policies` + `policy_revisions` tables (migration `0009`) with a
    `policies_changed` NOTIFY trigger; `IStorage` gains
    `list_policies` / `get_policy` / `create_policy` / `update_policy` /
    `delete_policy` / `list_policy_revisions` / `listen_for_policy_changes`
    on both backends at method parity.
  - `impost admin policy` CLI: `list` / `show` / `create` / `update` /
    `enable` / `disable` / `delete` / `validate` / `test` / `history` /
    `rollback`. Deliberately not policy-gated (D8) — the break-glass path.
  - `PolicyDenied` / `PolicyConfigError` error types.

### Fixed

- Per-run `model` / `temperature` are now threaded into the LLM provider call
  (run-level value wins when set) instead of being dropped after persistence.
- Replay now detects `ReplayInconsistency` when a resumed run's first
  re-execution diverges from the recorded completed step at the same position,
  via a session replay-position counter (`IStorage.get_step_at_seq`,
  `count_completed_steps`).
- Per-tool cache opt-out: `ToolRegistry.register(..., cacheable=False)`
  dispatches on replay every time instead of short-circuiting on a recorded
  `tool_invocation` row.
- `compute_args_hash` gained an opt-in `canonicalize_scalar_lists` flag for
  order-insensitive lists of scalars; default behavior is unchanged.
- Postgres `complete_run` / `fail_run` always returned `False`: they read the
  pre-update claimant via `RETURNING claimed_by_worker`, but PostgreSQL's
  `RETURNING` yields the post-update value (`None`), so every successful run
  on Postgres logged a spurious `complete_run_rejected_by_fencing` warning.
  They now decide success from `rowcount == 1` and clear the claimant's
  `workers.current_run_id` by matching the run id instead.
- Structured JSON logs went to stdout, not stderr: structlog's filtering
  bound logger defaults to `PrintLoggerFactory(file=sys.stdout)`, so
  `impost worker` / `impost coordinator` / `impost serve` emitted their JSON
  to stdout despite `configure_logging` wiring stdlib logging to stderr.
  `configure_logging` now passes `logger_factory=PrintLoggerFactory(file=
  sys.stderr)` so all JSON lands on stderr as documented.

## v1.0.0 — 2026-05-26

Initial production release. impost is an agentic transactional runtime that
hosts voussoir agents — or any framework wired through impost's container
bridge — with durable per-step execution, transactional Postgres state, an
OpenAI-Assistants-compatible REST surface, SSE event streaming, saga
compensation, and durable HITL interrupts.

Shipped across 7 tranches (A–G) covering 38 tasks plus a 14-fix audit pass
between Tranche C and Tranche D. All 6 functional success criteria pass under
the e2e harness against the live voussoir sibling repository.

### Tranches

**A — Foundation** (`v0.1.0a-foundation` at `e76b786`):

- A1 (`54adeef`) package scaffold + pyproject + LICENSE + Makefile.
- A2 (`52b39f1`) Pydantic wire schemas — API + events + tool RPC.
- A3 (`46edbef`) SQLAlchemy ORM models + Alembic initial migration.
- A4 (`06e46be`) `IStorage` Protocol + SQLite + Postgres backends.
- A5 (`e76b786`) structlog + OTel scaffold + error hierarchy.

**B — Voussoir bridge** (`v0.1.0b-bridge` at `687476c`):

- B1 (`449a9fc`) `IRuntimeHostable` Protocol.
- B2 (`20126e0`) RuntimeSink — central writer + replay cache.
- B3 (`286c643`) RuntimeMediatedLLMProvider.
- B4 (`150681c`) ToolGateway subprocess RPC.
- B5 (`4c9c0c5`) RuntimeMediatedExecutor + framework-agnostic ToolRegistry.
- B6 (`fbbf42d`) RuntimeMediatedTelemetrySink + RuntimeCheckpointMiddleware.
- B7 (`687476c`) `build_runtime_container` helper.

**C — Worker + replay** (`v0.1.0c-worker` at `98abfcb`):

- C1 (`a628c79`) ReplayEngine — thin wrapper over `IStorage` step lookups.
- C2 (`ab6ae13`) WorkerProcess scaffold + AgentRegistry.
- C3 (`19c8580`) `claim_forever` + heartbeat loop.
- C4 (`ccb9dd7`) `execute_run` + factory contract inversion.
- C5 (`46c31d9`) snapshot writer — every N steps + on `requires_action`.
- C6 (`441cbce`) graceful shutdown + worker pool + LLMProviderRegistry +
  framework decoupling.
- C7 (`98abfcb`) liveness loop + run reclaim.

**Post-C audit pass** (FIX-1..FIX-14, `f7a21f9..1d33308`): 14 fixes spanning
TOCTOU fencing races in heartbeat/complete/fail/checkpoint, SQLite FK
enforcement, worker resilience (FencingViolation handling, kill-grace timeout,
spawn context, HITL event guard), telemetry task lifecycle, lazy-seed
middleware step counter for monotonic checkpoints, durable cross-worker
idempotency via ToolInvocation, registry API standardisation
(lookup/AgentSpec/LoadedAgent/register parity across all three registries),
unified telemetry logger + standardised event names, the public API surface
shape used by E1+ work, the step-event dedupe + AgentSpec field rename, and
6 audit-flagged coverage gaps closed by FIX-10.

**D — Coordinator + sagas + HITL** (`v0.5.0a-coordinator` at `b247f4c`):

- D1 (`130e9e0`) `@compensator` decorator + process-global saga registry.
- D2 (`70b384c`) RuntimeMediatedExecutor records compensations + `IStorage`
  saga methods.
- D3 (`97efe0b`) saga coordinator + compensation replay + executor field fix.
- D4 (`6f7c6cd`) `requires_action` interrupt manager + `prepare_resume` +
  status-guarded transitions.
- D5 (`b247f4c`) NOTIFY-based scheduler wake-up + bounded queue.

**E — REST API + SSE** (`v0.5.0b-api` at `2ac290b`):

- E1 (`c8b5598`) FastAPI app factory + storage dependency.
- E2 (`c33df84`) `/agents` endpoints (POST, GET, list).
- E3 (`b5376e7`) `/threads` endpoints + IntegrityError → StorageError
  translation.
- E4 (`6e452e5`) `/threads/{id}/messages` + chat-style backwards pagination.
- E5 (`b88765a`) `/threads/{id}/runs` + `/runs/{id}` + `submit_tool_output`.
- E6 (`bae1348`) SSE event stream with `Last-Event-Id` resume.
- E7 (`0e34e25`) cancel + checkpoints + replay-from-checkpoint + `RunStatus`
  enum cleanup.
- E8 (`2ac290b`) framework-agnostic JWT bearer auth middleware.

**F — CLI + e2e** (`v0.5.0c-cli` at `e40a52d`):

- F1 (`1a4ca0a`) `impost serve` / `worker` / `admin` / `init` / `db`.
- F2 (`f57f24c`) **success criterion #1** — voussoir test suite wraps under
  impost's runtime-mediated container.
- F3 (`d3c8776`) **success criterion #2** — crash + resume preserves LLM cost.
- F4 (`760bd9f`) **success criterion #3** — saga compensation.
- F5 (`baf01a7`) **success criterion #4** — worker reclaim within the 30s
  heartbeat window.
- F6 (`0e40c14`) **success criterion #5** — HITL round-trip via
  `POST /v1/submit_tool_output`.
- F7 (`e40a52d`) **success criterion #6** — OpenAI Assistants v2 SDK
  compatibility.

**G — Docs + release** (this entry):

- G1 (`4593776`) README + quickstart + mkdocs scaffold.
- G2 (`6bfacd7`) architecture + API reference.
- G3 (`d221dbe`) operator runbooks for stuck-run, compensation-failed,
  replay-inconsistency.
- G4 (this commit) v1.0.0 release ceremony — pyproject + `__version__`
  bumped, CHANGELOG, alembic.ini wheel bundling fix, placeholder repo URL,
  10-invariant release exit gate.

### Success criteria met (spec §18)

- Voussoir test suite wraps under impost's runtime-mediated container (F2).
- Crash + resume preserves LLM cost across worker restarts (F3).
- Saga compensation runs in reverse order against the persisted step log (F4).
- Worker reclaim within the 30s heartbeat window (F5).
- HITL round-trip via `POST /v1/submit_tool_output` (F6).
- OpenAI Assistants v2 SDK compatibility — off-the-shelf
  `openai.OpenAI(base_url=…)` drives runs unchanged (F7).

### Public API

Top-level `impost` package re-exports:

- **Errors** — `ImpostError`, `FencingViolation`, `ReplayInconsistency`,
  `StorageError`, `ToolDispatchError`, `WorkerShouldReleaseRun`.
- **Storage** — `IStorage` Protocol + `SQLiteStorage` reference impl. Postgres
  via `impost.storage.postgres.PostgresStorage` (importable under the
  `postgres` extra).
- **Wire vocab** — `ImpostEvent`, `RunStatus`, `is_terminal_status`.
- **Logging** — `configure_logging`.
- **Version** — `__version__`.

Subpackages:

- `impost.api` — `create_app(...)` factory + `/threads`, `/runs`, `/events`,
  `/agents`, `/messages` routes + opt-in `/v1` OpenAI Assistants compat
  router (`assistants_compat_default_agent_id=...`).
- `impost.worker` — `WorkerProcess`, `run_one_worker`, worker pool.
- `impost.coordinator` — interrupt manager, saga coordinator, liveness loop,
  NOTIFY-based scheduler.
- `impost.sagas` — `@compensator`, saga registry, compensation replay.
- `impost.voussoir_bridge` — `build_runtime_container`, runtime-mediated
  Executor / LLMProvider / TelemetrySink / CheckpointMiddleware. **Only**
  place in the codebase that imports `voussoir.*` or `ctxforge.*` (structural
  decoupling rule, enforced via grep audit).
- `impost.llm` — `ILLMProvider` Protocol + `LLMProviderRegistry`.
- `impost.wire` — Pydantic schemas (`Thread`, `Run`, `Message`, `Checkpoint`,
  `RequiresAction`, `ImpostEvent`, `AgentSpec`, `AgentRegistration`, ...).
- `impost.auth` — `IKeyProvider` Protocol + JWT bearer verifier.
- `impost.errors` — full error hierarchy.

CLI (`impost` console script): `init`, `serve`, `worker`, `admin`, `db
upgrade`, `db revision`. The `IMPOST_DSN` env var supplies the storage DSN to
every subcommand that needs one.

### Known follow-ups (v1.1)

- `impost admin run list` / `saga compensate` / `worker list` / `worker kill`
  CLIs — only the `inspect` / `cancel` / `replay` admin subcommands shipped
  in v1.0.
- Active `ReplayInconsistency` detection — currently the cache silently misses
  on hash mismatch; v1.1 raises `ReplayInconsistency` so the worker can
  release the run for re-inspection.
- Per-tool cache opt-out (current cache is global per-step).
- List-aware `compute_args_hash` normalisation — list order currently affects
  the hash; v1.1 normalises element ordering where the tool declares
  set-semantics.
- Deterministic exit-time worker snapshot — currently the snapshot writer
  runs every N steps + on `requires_action`; v1.1 also writes on graceful
  shutdown.
- `temperature` wiring from `POST /runs` to the LLM provider — the field is
  accepted on the wire but currently inert.
- Real repository URL — v1.0.0 ships with `https://github.com/example/impost`
  as a placeholder; the live URL is set at publish time.

### Reference tags

| Tranche | Tag | Tip SHA |
|---|---|---|
| A | `v0.1.0a-foundation` | `e76b786` |
| B | `v0.1.0b-bridge` | `687476c` |
| C | `v0.1.0c-worker` | `98abfcb` |
| D | `v0.5.0a-coordinator` | `b247f4c` |
| E | `v0.5.0b-api` | `2ac290b` |
| F | `v0.5.0c-cli` | `e40a52d` |
| G | `v1.0.0` | (this commit) |
