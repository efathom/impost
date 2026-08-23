# Quickstart

End-to-end: install impost, scaffold an agent registry, boot the server, submit a
run, watch its event stream. The walkthrough uses SQLite so no Postgres is needed
to follow along — swap the DSN at the end to move to Postgres.

Prerequisites:

- Python ≥ 3.12
- `ANTHROPIC_API_KEY` exported in the shell (or whichever provider your agent
  factory uses)

## 1. Install

```bash
git clone https://github.com/example/impost.git
cd impost
uv pip install -e ".[voussoir,postgres]"
```

> **v0.5 note:** an editable install from a clone is required so that
> `impost db upgrade` (step 3) can resolve `alembic.ini` and the migration
> tree. The v1.0 wheel will bundle migrations and support
> `pip install impost[voussoir,postgres]` directly.

Verify the CLI:

```bash
impost --version
```

## 2. Initialize a project

`impost init` writes a minimal `impost.yaml` in the current directory:

```bash
impost init
# -> Wrote ./impost.yaml
```

The scaffold has empty `llm_providers` and `agents` lists. Edit it to point at a
real factory. A minimal config registering a single voussoir agent against
Anthropic's Sonnet:

```yaml
# impost.yaml
llm_providers:
  - name: anthropic-sonnet
    factory: "voussoir.llm.anthropic:AnthropicLLMProvider"

agents:
  - id: "agent-hello-v1"
    name: "hello"
    entry_point: "my_pkg.agents:make_hello_agent"
    version: "v1"
    llm_provider: "anthropic-sonnet"
```

The `entry_point` is a `module:callable` reference. The callable receives an
`impost` container and returns a fresh `voussoir.Agent`:

```python
# my_pkg/agents.py
from voussoir import Agent

def make_hello_agent(container):
    return Agent("hello", container=container)
```

See `examples/impost.yaml` in the impost repo for a fuller template (multiple
providers, version-pinned agents, operator-specific config paths).

## 3. Apply migrations and boot the server

Bring the storage schema up to head, then boot the API + worker pool:

```bash
impost db upgrade
# -> Upgraded to head

impost serve --config impost.yaml --workers 2
# -> Spawned 2 worker process(es); booting API on 0.0.0.0:8000
# -> INFO:     Uvicorn running on http://0.0.0.0:8000
```

`serve` is the developer-friendly mode — it spawns workers as subprocesses and
runs the FastAPI control-plane in the foreground. For production, deploy
`impost worker` instances independently and front the API with another `impost
serve` replica (or several) pointed at the same DSN:

```bash
# Workers (one per host or pod):
impost worker --dsn "postgresql+asyncpg://impost:…@db:5432/impost" \
              --config impost.yaml

# API (any number of replicas behind a load balancer):
impost serve --config impost.yaml --workers 0
```

Production deployments use `impost serve` for the API tier (pass `--workers 0`
to skip spawning local workers when you're running standalone `impost worker`
processes separately). Direct `uvicorn` deployment against
`impost.api.app:create_app` is not supported in v0.5 — `create_app()` with no
arguments skips storage initialization, so every request would 500. A
`create_app_from_env` factory that reads `IMPOST_DSN` is on the v1.0 roadmap;
until then, route through the CLI.

Set `IMPOST_DSN` once in the environment and every subcommand picks it up.

## 4. Submit a run and watch the SSE stream

Register the agent (binds it to a `agent_id` the API uses for FK validation):

```bash
curl -X POST http://localhost:8000/agents \
  -H 'Content-Type: application/json' \
  -d '{"name":"hello","entry_point":"my_pkg.agents:make_hello_agent","version":"v1"}'
# -> {"id": "ag_…", "name": "hello", "entry_point": "…", "version": "v1", …}
```

> The `name` + `version` in the API request must match an `agents:` entry in
> `impost.yaml` — the API row is the FK target; the yaml entry is the factory
> binding the worker uses to instantiate the agent at run time.

Create a thread for the agent:

```bash
curl -X POST http://localhost:8000/threads \
  -H 'Content-Type: application/json' \
  -d '{"agent_id":"ag_…"}'
# -> {"id": "th_…", "agent_id": "ag_…", …}
```

Create a run on the thread — this enqueues a job that a worker picks up:

```bash
curl -X POST "http://localhost:8000/threads/th_…/runs" \
  -H 'Content-Type: application/json' \
  -d '{"input":{"input":"Say hi."}}'
# -> {"id": "rn_…", "status": "queued", …}
```

The outer `input` is the run's free-form input object; the inner `input` key is
the text prompt handed to the agent. `prompt` works as a synonym. If the object
has neither key it is JSON-encoded whole and passed as the prompt, so structured
input still reaches the agent:

```jsonc
{"input": {"input": "Say hi."}}      // prompt = "Say hi."
{"input": {"prompt": "Say hi."}}     // prompt = "Say hi."
{"input": {"topic": "arches"}}       // prompt = "{\"topic\": \"arches\"}"
{"input": null}                      // prompt = "" (instructions-only agent)
```

Stream the run's events as Server-Sent Events:

```bash
curl -N http://localhost:8000/runs/rn_…/events
# event: token
# data: {"text": "Hi"}
#
# event: token
# data: {"text": "!"}
#
# event: checkpoint
# data: {"checkpoint_id": "cp_…", "seq": 7}
#
# event: done
# data: {"status": "completed", "result": {…}}
```

`-N` disables curl's output buffering so events render as they arrive. The
stream closes after the run reaches a terminal status (`completed`, `failed`,
`cancelled`).

If the connection drops, resume from where you left off by passing the last seq
id in the `Last-Event-Id` header — impost replays from that cursor onwards:

```bash
curl -N -H 'Last-Event-Id: 7' http://localhost:8000/runs/rn_…/events
```

## Next steps

- Add tools to your agent via voussoir's `Container` API; register saga
  compensations with `@compensator`.
- Pause a run mid-flight with `ctx.interrupt(...)` and resume it via
  `POST /runs/{id}/submit_tool_output` — the **HITL** flow.
- Drive impost from an existing OpenAI Assistants v2 client by mounting the
  opt-in `/v1` compat router (`assistants_compat_default_agent_id=…` on
  `create_app()`).
- Inspect a stuck run: `impost admin run inspect <run-id>`. Cancel:
  `impost admin run cancel <run-id>`. Replay from a checkpoint:
  `impost admin run replay <src-id> --checkpoint-id <cp-id>`.

The architecture and API reference pages cover each subsystem in depth.
