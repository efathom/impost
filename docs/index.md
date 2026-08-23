# impost

> Agentic transactional runtime. Hosts voussoir agents with durable execution, transactional state, and an OpenAI-Assistants-compatible REST surface.

impost turns a stateless agent into a durable, resumable, multi-tenant service. The
runtime persists every step a run takes before acknowledging it; on crash, a
surviving worker resumes the run from its last checkpoint without re-issuing LLM
calls or duplicating side-effects. The control-plane is FastAPI; the storage plane
is Postgres (with SQLite for single-process dev); the agent plane is a
framework-agnostic `Container` bridge that today ships an adapter for
[voussoir](https://github.com/example/voussoir).

## What impost gives you

- **Durable execution.** A per-step replay engine records every tool call, LLM
  response, and saga step in the event log before the worker acknowledges the step.
- **Transactional state.** Postgres advisory locks + `SELECT … FOR UPDATE SKIP
  LOCKED` for non-blocking worker contention; a fenced claim token catches
  split-brain writes loudly instead of silently corrupting state.
- **OpenAI-Assistants compatibility.** An opt-in `/v1` router lets an off-the-shelf
  `openai.OpenAI(base_url=…)` client drive impost runs unchanged.
- **SSE event streaming.** `GET /runs/{id}/events` streams the run's event log with
  `Last-Event-Id` resume.
- **Saga compensation.** `@compensator`-decorated tools register reverse steps;
  failures trigger reverse-order replay against the persisted step log.
- **HITL interrupts.** `ctx.interrupt(...)` pauses a run on a durable interrupt row;
  `POST /runs/{id}/submit_tool_output` resumes it.

## Where to go next

- **[Quickstart](quickstart.md)** — 4-step walkthrough from `pip install` to
  watching SSE events stream from a running agent.
- **[Architecture](architecture.md)** — runtime design, replay engine, claim
  protocol, saga state machine.
- **API Reference** — [Overview](api/overview.md), [Threads](api/threads.md),
  [Runs](api/runs.md), [Events](api/events.md).
- **Runbooks** — operator triage for stuck runs, failed compensation, replay
  inconsistencies (G3).

## Status

**v1.0.0 — production-stable.** All 7 tranches (A–G) shipped; the wire schema
and `IStorage` Protocol are now governed by semver. See the
[CHANGELOG](https://github.com/example/impost/blob/main/CHANGELOG.md) for the
per-tranche summary.

Source: [github.com/example/impost](https://github.com/example/impost) · License:
Apache-2.0.
