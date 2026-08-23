# Runbook: stuck run

A run that should be progressing is sitting in a non-terminal status. This
covers the three observable symptoms — `queued` with no worker pulling it,
`running` with a stale heartbeat, and `requires_action` waiting on operator
input — and the resolution for each.

Cross-references:
[Run lifecycle](../api/runs.md#run-status-lifecycle) ·
[Worker lifecycle + fencing](../architecture.md#7-worker-lifecycle-fencing) ·
[HITL flow](../architecture.md#9-hitl-requires_action).

## Symptom

The run row is non-terminal but observably not moving. One of:

| Status | What it means | Most common cause |
|---|---|---|
| `queued` | No worker has claimed the run | No live workers, all workers busy, or workers can't import the agent module |
| `running` | A worker claimed it but no events / no heartbeat updates for >30s | Worker died; liveness reaper hasn't reclaimed yet |
| `requires_action` | Run is parked on a durable interrupt | Operator hasn't called `POST /runs/{id}/submit_tool_output` |

The full set of `RunStatus` values (`queued`, `running`, `requires_action`,
`completed`, `failed`, `cancelling`, `cancelled`) lives in
`src/impost/wire/status.py`. `cancelling` is declared but **never set** by
v0.5 code paths — see the note in
[runs.md](../api/runs.md#run-status-lifecycle).

### Triage decision tree

```
GET /runs/{id} -> status?
  |
  +-- queued -------> any live workers? (workers table heartbeats fresh?)
  |                     no  -> start workers
  |                     yes -> check worker logs for import / claim errors
  |
  +-- running ------> last_heartbeat_at older than 30s?
  |                     no  -> agent is genuinely working; nothing to do
  |                     yes -> liveness reaper will reclaim in <=10s
  |                            (LIVENESS_SCAN_INTERVAL_S)
  |                            still stuck after ~40s? reaper itself is down
  |
  +-- requires_action -> GET /runs/{id} shows interrupt_id + payload
                          operator must POST /runs/{id}/submit_tool_output
```

## Investigation

### 1. Read the run row

```bash
impost admin run inspect <run_id>
```

This calls `IStorage.get_run` and prints `RunRow.model_dump_json(indent=2)`
(`src/impost/cli/admin.py:73-90`). The fields that matter for triage:

| Field | What to check |
|---|---|
| `status` | Drives the triage tree above |
| `claimed_by_worker` | Worker id holding the run (NULL when `queued`) |
| `fencing_generation` | Increments on every claim + reclaim; large numbers signal repeated reclaims |
| `last_heartbeat_at` | Compare against now; >30s stale -> reaper should fire |
| `last_checkpoint_id` | The snapshot to replay from if you abandon the run |
| `started_at` / `finished_at` | Wall-clock bracket of any worker activity |

If the run is genuinely unknown (`run <id> not found`), the run id is wrong
or the DSN points at the wrong database.

### 2. Read the event tail

The CLI does not ship a `run events` subcommand in v0.5
(`impost admin run list` is deferred to v1.1; see `src/impost/cli/admin.py:67-70`),
so query the `events` table directly:

```sql
SELECT seq, kind, payload_json, created_at
  FROM events
 WHERE run_id = :run_id
 ORDER BY seq DESC
 LIMIT 20;
```

`events` is the SSE source (see [Events API](../api/events.md)); the most
recent rows tell you the last thing the worker actually did. The event
vocabulary you'll see in v0.5 is documented in
[Events § Kinds emitted](../api/events.md#kinds-emitted-in-v05).

You can also stream events live without the CLI:

```bash
curl -N http://localhost:8000/runs/<run_id>/events
```

### 3. Check workers

The `workers` table is the source of truth for what's alive:

```sql
SELECT id, hostname, pid, last_heartbeat_at, fencing_generation, current_run_id
  FROM workers
 ORDER BY last_heartbeat_at DESC;
```

Schema reference: `src/impost/storage/models.py:202-213`. Each worker
registers a row at startup (`IStorage.register_worker`) and bumps its
`last_heartbeat_at` every `WORKER_HEARTBEAT_INTERVAL_S = 10s`
(`src/impost/worker/pool.py`). (The per-run heartbeat is separate and
fires every 5s — `HEARTBEAT_INTERVAL_S` in
`src/impost/worker/heartbeat.py`.) `workers.status` flips `running` →
`dead` on clean shutdown, `impost admin worker kill`, or coordinator
reaping (see [Architecture §3](../architecture.md#3-topology)).

`impost admin worker list` (with optional `--group-by-host`) shows the
same data from the CLI:

```bash
impost admin worker list --dsn "$IMPOST_DSN"
```

### 4. If `requires_action`, find the interrupt

Either inspect via the API:

```bash
curl http://localhost:8000/runs/<run_id> | jq .requires_action
# { "interrupt_id": "int_...", "kind": "...", "payload": {...} }
```

…or query the `interrupts` table directly:

```sql
SELECT id, kind, payload_json, status, created_at
  FROM interrupts
 WHERE run_id = :run_id
   AND status = 'pending'
 ORDER BY created_at DESC;
```

(Schema: `src/impost/storage/models.py:187-199`.) The
`requires_action` field on the run row is populated only when a pending
interrupt exists; see
[Architecture §9.2](../architecture.md#92-runtime-side-handling) for the
write path.

### 5. Worker process logs

Workers emit structured logs via `structlog`. The events you care about:

- `reclaim_stale_run_attempt` / `reclaim_failed` (`coordinator/liveness.py:44-59`)
  — the liveness loop is firing or failing.
- `fencing_violation` (`worker/execute.py`) — a reclaimed worker tried to
  write and got rejected; benign, the new claim should be making progress.
- `compensator_not_registered` / `compensator_dispatch_failed` /
  `compensator_returned_error` — saga path; see
  [compensation-failed.md](compensation-failed.md).

## Resolution

### Queued with no live workers

Start workers:

```bash
impost worker --dsn "$IMPOST_DSN"
```

v0.5 ships one run per worker process — scale by launching multiple
`impost worker` processes (e.g., via a process manager such as systemd /
supervisord) or by running the all-in-one developer mode
`impost serve --workers N`, which spawns N worker processes alongside
the API (`src/impost/cli/serve.py`). The `impost worker` CLI itself
exposes only `--config` and `--dsn` (`src/impost/cli/worker.py`); there
is no per-process concurrency flag.

If workers are already running but `claimed_by_worker` stays NULL, the
workers can't import the agent module (the claim loop fails-fast on
`ImportError` per
[Architecture §7.1](../architecture.md#71-startup)). Check the worker
stdout / stderr for `ImportError` and fix the PYTHONPATH / package
install.

### Running with a stale heartbeat

The liveness loop scans every `LIVENESS_SCAN_INTERVAL_S = 10s` and
reclaims runs whose `last_heartbeat_at` is older than
`HEARTBEAT_TIMEOUT_S = 30s` (`src/impost/coordinator/liveness.py:21-22`).
You should see the run flip back to `queued` (with `fencing_generation`
bumped) within ~40s of the heartbeat going stale. Nothing to do — wait
and re-inspect.

If reclaim does **not** fire within ~60s:

1. Verify the coordinator process is alive. The coordinator runs
   `liveness_loop` (see [Architecture §3](../architecture.md#3-topology))
   — if its process is down, nothing reclaims.
2. Check storage reachability from the coordinator host
   (`liveness_scan_failed` log line marks transient storage errors that
   are retried next tick).
3. **Last resort manual reclaim** — bump fencing directly:

   ```sql
   UPDATE runs
      SET status = 'queued',
          claimed_by_worker = NULL,
          fencing_generation = fencing_generation + 1
    WHERE id = :run_id;
   ```

   The fencing bump invalidates the dead worker's in-flight writes via
   the same mechanism `IStorage.reclaim_run` uses
   (`src/impost/storage/protocol.py:319-325`). Document the manual
   reclaim in your incident notes.

### requires_action — operator needs to act

Read the `interrupt_id` from `GET /runs/{id}` then submit:

```bash
curl -X POST http://localhost:8000/runs/<run_id>/submit_tool_output \
     -H 'Content-Type: application/json' \
     -d '{"interrupt_id": "int_77a1", "output": {"approved": true}}'
```

The control plane calls `coordinator.interrupts.prepare_resume`, which
writes `interrupts.resumed_with_json`, flips the run back to `queued`
under a fenced UPDATE, and notifies the queue
([Architecture §9.3](../architecture.md#93-resume)). A worker re-claims
and replays from the last checkpoint; this time `ctx.interrupt(...)`
returns synchronously with the submitted `output`.

If you see `409 Conflict` with `"code": "resume_failed"`, the interrupt
was already resumed (replay race) — re-inspect the run; it may already
be back in `running` or `queued`.

### Unrecoverable — cancel

```bash
impost admin run cancel <run_id>
```

This calls `IStorage.cancel_run` (`src/impost/cli/admin.py:93-115`),
which performs a fenced UPDATE that simultaneously sets
`status = 'cancelled'` and bumps `fencing_generation`. Any worker still
holding the run sees `FencingViolation` on its next heartbeat and
releases silently
([Architecture §7.3](../architecture.md#73-heartbeating-reclaim)).
Already-terminal runs return `409`; the CLI surfaces `already in a
terminal state; nothing to cancel`.

### Restart from a known-good checkpoint

If you want to abandon the current run but salvage the work it did up to
some checkpoint, fork from that checkpoint into a fresh run:

```bash
# Find the checkpoint id from GET /runs/<run_id>/checkpoints
curl http://localhost:8000/runs/<run_id>/checkpoints | jq '.[].id'

# Cancel FIRST — a thread may only have one run in flight at a time.
impost admin run cancel <source_run_id>
impost admin run replay <source_run_id> --checkpoint-id <cp_id>
```

This calls `IStorage.replay_from_checkpoint`
(`src/impost/cli/admin.py:118-156`), which creates a **new** run
(new id, `status='queued'`, `fencing_generation=0`) with the step ledger
copied through `checkpoint.after_step_seq`. A worker picks up the new
run; the agent loop short-circuits past the copied prefix and resumes
real execution from there
([Replay endpoint reference](../api/runs.md#post-runsrun_idreplay-fork-from-a-checkpoint)).

**Cancel before you replay, not after.** The fork lands on the *same*
thread as the source, and a thread carries at most one non-terminal run —
the same invariant `POST /threads/{tid}/runs` enforces with a `409`.
Replaying while the source is still queued or running would put two runs
on one thread, both executing against `session_id = thread_id`. The
replay endpoint therefore returns `409 run_in_progress` (naming the
blocking run) until the thread is clear.

## v1.1 follow-ups

- `impost admin run list` — operator listing of runs by status / age
  (deferred per `src/impost/cli/admin.py:67-70`). Today: query the `runs`
  table directly.
- A deterministic exit-time worker snapshot to bound reclaim time below
  the 30s heartbeat timeout
  ([Architecture §7.4](../architecture.md#74-graceful-shutdown)).
