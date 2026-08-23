# impost

> Agentic transactional runtime. Hosts voussoir agents with durable execution, transactional state, and an OpenAI-Assistants-compatible REST surface.

impost is a Python runtime that turns a stateless agent (a `voussoir.Agent`, or any
framework that wires its tool dispatch through impost's container bridge) into a
durable, resumable, multi-tenant service. Every step a run takes is persisted before
acknowledgement; on crash, the worker pool resumes the run from its last checkpoint
without re-issuing LLM calls or duplicating side-effects. State lives in Postgres
(advisory locks + `SELECT FOR UPDATE SKIP LOCKED`) or SQLite for single-process dev.
A FastAPI control-plane exposes the native `/threads` + `/runs` + `/runs/{id}/events`
surface and an opt-in `/v1` router that speaks the OpenAI Assistants v2 protocol —
existing `openai.OpenAI(base_url=...)` clients work without modification.

## Quick start

```bash
pip install 'impost[voussoir,postgres]'
impost init                                      # writes impost.yaml
# edit impost.yaml to point at your agent + LLM provider
impost db upgrade                                # apply migrations
impost serve --config impost.yaml --workers 2    # API + 2 workers
```

Then submit a run:

```bash
curl -X POST http://localhost:8000/agents -H 'Content-Type: application/json' \
  -d '{"name":"hello","entry_point":"my_pkg.agents:make_agent","version":"v1"}'
# -> {"id": "ag_…", …}
curl -X POST http://localhost:8000/threads -H 'Content-Type: application/json' \
  -d '{"agent_id":"ag_…"}'
# -> {"id": "th_…", …}
curl -X POST "http://localhost:8000/threads/th_…/runs" -H 'Content-Type: application/json' \
  -d '{"input":{"input":"Say hi."}}'
# -> {"id": "rn_…", "status": "queued", …}
curl -N http://localhost:8000/runs/rn_…/events       # SSE stream
```

See [`docs/quickstart.md`](docs/quickstart.md) for the full walkthrough.

## Install

```bash
pip install 'impost[voussoir,postgres]'
```

Extras:

- `voussoir` — the voussoir bridge (`impost.voussoir_bridge`) + `voussoir>=1.1.0`.
- `postgres` — `psycopg[binary]` for production Postgres deployments. SQLite
  (`aiosqlite`) is in the base install and is fine for single-process dev.
- `dev` — pytest, ruff, mypy, hypothesis, testcontainers, openai SDK (for the
  Assistants-compat e2e).
- `docs` — mkdocs-material + mkdocstrings to build this site locally.

Python ≥ 3.12.

## Highlights

- **Durable execution.** A per-step replay engine (`impost.replay.engine`) records
  every tool call, LLM response, and saga step in the event log before the worker
  acknowledges the step. On crash or worker reclaim, the new owner replays from the
  last checkpoint and skips already-completed steps. LLM responses are served
  from the step ledger rather than re-requested, and completed tool calls are
  served from the `tool_invocations` idempotency cache.
  **Tool dispatch is at-least-once, not exactly-once:** the side effect happens
  in a subprocess and the cache entry is a separate write, so a crash in
  between re-runs the tool on replay. impost cannot make those two atomic —
  write your tool callables to be idempotent. Mark genuinely
  non-deterministic tools `cacheable: false` so they always re-execute rather
  than replaying a stale result.
- **Transactional state.** Postgres-backed storage uses advisory locks for run
  ownership and `SELECT … FOR UPDATE SKIP LOCKED` for claim contention. Workers
  compete for runs without blocking; a fenced claim token guarantees that a stale
  worker's writes fail loudly (`FencingViolation`) instead of corrupting state.
  SQLite shares the same `IStorage` Protocol for single-process dev + tests.
- **OpenAI-Assistants-compatible REST.** An opt-in `/v1` router
  (`impost.api.compat.assistants`) translates the OpenAI Assistants v2 wire vocabulary
  onto impost's native surface. Mount it by passing
  `assistants_compat_default_agent_id="…"` to `create_app()` and an off-the-shelf
  `openai.OpenAI(base_url="http://…/v1", api_key="…")` drives runs unchanged.
- **SSE event streaming.** `GET /runs/{id}/events` streams every event in the run's
  log as Server-Sent Events. Clients resume after a disconnect by passing the last
  seq id in the `Last-Event-Id` header — impost replays from that cursor. Backed by
  Postgres `LISTEN/NOTIFY` in production, polling on SQLite.
- **Saga compensation.** Decorate a tool with `@compensator` to register a reverse
  step; on saga failure, the coordinator replays the compensation chain in reverse
  order against the persisted step log. Compensations are themselves durable and
  resumable — a crash mid-rollback resumes rollback, never the forward direction.
- **HITL interrupts.** Inside a tool, call `ctx.interrupt(kind="…", payload={…})` to
  pause the run. impost writes a durable interrupt row, transitions the run to
  `requires_action`, and emits a `requires_action` SSE event. Resume by posting to
  `POST /runs/{id}/submit_tool_output` with the interrupt's id and the operator's
  response — the worker picks the run back up and the tool call returns the supplied
  output. The OpenAI Assistants compat router translates this to
  `thread.run.requires_action` + `submit_tool_outputs`.

## Documentation

- **[Quickstart](docs/quickstart.md)** — 4-step end-to-end walkthrough.
- **[Architecture](docs/architecture.md)** — runtime design + control flow.
- **API Reference** — auto-generated from source ([overview](docs/api/overview.md),
  [threads](docs/api/threads.md), [runs](docs/api/runs.md), [events](docs/api/events.md)).
- **Runbooks** — operator triage:
  [stuck run](docs/runbooks/stuck-run.md),
  [compensation failed](docs/runbooks/compensation-failed.md),
  [replay inconsistency](docs/runbooks/replay-inconsistency.md).

Build the docs locally:

```bash
pip install '.[docs]'
make docs-build       # mkdocs build --strict
```

## CLI

```bash
impost init                                   # scaffold impost.yaml in CWD
impost serve --config impost.yaml --workers 2 # API + N workers in one process
impost worker --dsn postgresql+asyncpg://… --config impost.yaml
                                              # standalone worker (prod shape)
impost admin run inspect <run-id>             # dump the run row as JSON
impost admin run cancel <run-id>              # cancel a non-terminal run
impost admin run replay <src-id> --checkpoint-id <cp-id>
                                              # clone a run from a checkpoint
impost db upgrade                             # apply Alembic migrations to head
impost db revision -m "add x" --autogenerate  # author a new migration
```

The `IMPOST_DSN` environment variable supplies the storage DSN to every subcommand
that needs one. `serve` defaults to `sqlite+aiosqlite:///impost.db` so a fresh
checkout is one command away from running.

## Repository layout

```
src/impost/
  api/             — FastAPI control-plane (routes, deps, auth, OpenAI compat)
    routes/        — /agents, /threads, /messages, /runs, /events
    compat/        — OpenAI Assistants v2 translator (opt-in /v1 router)
  coordinator/     — orchestration: liveness scan, interrupt + saga replay
  worker/          — claim loop, executor, heartbeat, process pool
  storage/         — IStorage Protocol + Postgres + SQLite + Alembic migrations
  replay/          — per-step replay engine + inconsistency detection
  sagas/           — @compensator registry + compensation graph
  tools/           — tool registry + subprocess gateway + wire schemas
  voussoir_bridge/ — adapter for voussoir.Agent (only place voussoir is imported)
  llm/             — ILLMProvider Protocol + registry
  wire/            — public Pydantic schemas (Thread, Run, Message, events)
  auth/            — IKeyProvider Protocol + JWT bearer verifier
  observability/   — OpenTelemetry spans + Prometheus metrics
  cli/             — Click subcommands (init, serve, worker, admin, db)
examples/          — impost.yaml templates
tests/             — pytest suite (unit + e2e; e2e marker requires voussoir sibling)
docs/              — mkdocs-material site (built via `make docs-build`)
```

## Status

- **v1.0.0** — production-stable. All 7 tranches (A–G) shipped; the wire schema
  is governed by semver. `IStorage` is an **internal seam**, not a stable
  extension point: it gains required members in minor releases (six in the
  current unreleased set), so a third-party implementation can break on a
  minor bump. Pin exactly if you implement it yourself.
- The framework-decoupling rule is structural: no `voussoir.*` or `ctxforge.*`
  imports outside `src/impost/voussoir_bridge/`.
- License: [Apache-2.0](LICENSE).
