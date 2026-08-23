# Runbook: replay inconsistency

A resumed run produces an output that doesn't match what the original
worker was about to emit — usually because non-determinism somewhere in
the agent's input changed the step's `args_hash`, so the replay engine's
cache key misses. The user-visible symptom is "the run finished, but with
different output / a different tool call than the first attempt was
about to make".

Cross-references:
[Replay model](../architecture.md#6-replay-model-the-durable-execution-core) ·
[Step ledger](../architecture.md#61-step-ledger) ·
[`/runs/{id}/replay`](../api/runs.md#post-runsrun_idreplay-fork-from-a-checkpoint).

## Symptom

The runtime's replay contract — same step inputs hash to the same
`args_hash`, which short-circuits to the cached output — has been
violated. There are two flavours:

1. **Detection-mode mismatch.** The error class
   `impost.errors.ReplayInconsistency` exists (`src/impost/errors.py:28-29`)
   and is exported from `impost.replay` for callers, but **no code path
   raises it in v0.5**. The class is reserved for an upcoming detection
   tranche; today, a hash divergence simply misses the cache and the
   step re-executes from scratch — the inconsistency manifests as
   different output, not a raised exception.
2. **Silent divergence (the v0.5 reality).** A reclaimed worker re-runs
   a step that was already executed once. Because the recomputed
   `args_hash` doesn't match the recorded one, `find_completed_step`
   returns `None` and the real LLM call or tool dispatch fires again.
   Side effects double-fire for non-idempotent tools (the
   `tool_invocations` idempotency-key check
   (`voussoir_bridge/executor.py:38, 40-42`) is keyed on `run_id` +
   `args_hash`, so a hash drift bypasses it).

Both flavours have the same root cause and the same fix matrix.

The `args_hash` is computed by
`impost.voussoir_bridge.sink.compute_args_hash`
(`src/impost/voussoir_bridge/sink.py:13-16`):

```python
def compute_args_hash(args: Any) -> str:
    serialized = json.dumps(args, default=str, sort_keys=True).encode()
    return hashlib.sha256(serialized).hexdigest()
```

`sort_keys=True` makes `dict` ordering stable; **list ordering is NOT
normalised**. If the agent passes message history (or any list-valued
input) to the LLM in a different order on replay, the hash drifts.

## Investigation

### 1. Inspect the run + its step ledger

```bash
impost admin run inspect <run_id>
```

(`src/impost/cli/admin.py:73-90`.) Then read the steps table:

```sql
SELECT id, seq, kind, name, args_hash, status, started_at, finished_at
  FROM steps
 WHERE run_id = :run_id
 ORDER BY seq;
```

Schema: `src/impost/storage/models.py:114-130`. v0.5 emits three step
kinds: `llm`, `llm_stream` (for streamed completions), and `tool`
([Architecture §6.1](../architecture.md#61-step-ledger)). Step rows are
the replay source of truth: a fresh worker computes
`(kind, args_hash)` for each step and asks
`IStorage.find_completed_step(run_id, kind, args_hash)`
(`src/impost/storage/protocol.py:377-385`); a hit returns
`output_json`, a miss re-executes.

### 2. Identify the divergent step

If a tool re-executed when it shouldn't have, look for **two completed
step rows of the same `kind`/`name` with different `args_hash` values**
in the same run. The runtime never deletes step rows, so both attempts
are visible.

For LLM divergence, query the `events` table for the
`token` / `done` / `tool_started` payloads bracketing the suspicious
step and compare against the recorded `steps.output_json`:

```sql
SELECT output_json
  FROM steps
 WHERE run_id = :run_id
   AND seq = :step_seq;
```

### 3. Classify the source of non-determinism

The hash is over the full step input. Read the `input_json` column on
both step rows and diff:

```sql
SELECT seq, args_hash, input_json
  FROM steps
 WHERE run_id = :run_id
   AND kind = :kind
   AND name = :name
 ORDER BY seq;
```

Common diffs:

| Diff seen between attempts | Classification |
|---|---|
| LLM `messages` list re-ordered or trimmed differently | List-ordering drift; bypasses `sort_keys=True` |
| Tool args contain a timestamp, UUID, or `random()` value | Tool input not deterministic |
| LLM `temperature` > 0 or sampling parameters differ across providers | LLM is non-deterministic by design |
| Tool args structurally same but value types changed (e.g. `int` vs `str`) | Schema drift between deploys (agent code updated between attempts) |

### 4. Confirm tool determinism

The runtime caches **tool results** in two places:

- `tool_invocations` (keyed by `f"{run_id}:{args_hash}"`, written at
  `voussoir_bridge/executor.py:38, 89-95`) — the dedup layer that
  guarantees at-most-once side effects **when the hash is stable**.
- `steps` (keyed by `(run_id, kind, args_hash)`) — the replay cache the
  next worker consults.

A tool that returns the current wall-clock time, a fresh UUID, or any
value sampled from a non-deterministic external source will produce a
different `output_json` on replay; the first dispatch's row will exist
in `steps`, but if the **input** is also non-deterministic the cache
key drifts and the side effect re-fires.

## Resolution

### Non-deterministic LLM

- Configure `temperature=0` at the **agent / LLM-provider configuration
  layer** (the agent's provider client construction). The
  `POST /threads/{id}/runs` route accepts a `temperature` field and now
  **persists** it (alongside `model`) on the run row
  (`src/impost/api/routes/runs.py`, migration `0005`), so it is no longer
  silently discarded — but it is **not yet threaded into the LLM provider
  call** (`worker/execute.py` → `agent.run`). Until that wiring lands
  (see v1.1 follow-ups below), the request-body field is persisted but
  inert; bind `temperature` on the provider itself to actually affect
  sampling.
- Use a deterministic system prompt (no datetime, no randomised
  instructions).
- Some providers are non-deterministic even at `temperature=0`
  (server-side sampling, model versioning, A/B routing). For those,
  accept that replay output may drift across worker generations within
  a run, and limit the blast radius by checkpointing more frequently
  (today: `N=10` completed steps; see
  [Architecture §6.3](../architecture.md#63-snapshots)).

### Non-deterministic tool

Make the tool deterministic. Patterns that work:

- Pass any timestamp / UUID into the tool from the agent body where it's
  hashed into the LLM input rather than generated inside the tool.
- For tools that genuinely must call an external service that returns a
  fresh value (a charge id from a payment processor, say), make the tool
  saga-aware (`@compensator(forward=...)`) so the duplicate effect is
  reversible; see
  [compensation-failed.md](compensation-failed.md). The
  `tool_invocations` row will at least guarantee the second worker sees
  the first attempt's result if the hash is stable; if it isn't, the
  saga compensator is the only safety net.
- impost v0.5 does **not** support per-tool cache opt-out. A tool that
  must skip the step cache cannot be expressed in v0.5 — see v1.1
  follow-ups below.

### List-ordering drift in step inputs

`compute_args_hash` calls `json.dumps(..., sort_keys=True)` — dict keys
sort, list elements do not
(`src/impost/voussoir_bridge/sink.py:14`). If your agent re-orders
messages between runs (e.g. a "system messages first, then user, then
assistant" rewrite that depends on a `set` iteration), the hash will
drift even when the semantic content is identical. Pin the ordering at
the agent layer (sort by `seq`, sort by `role`, whatever your invariant
is) before the messages reach the runtime-mediated LLM provider.

### Schema drift between recording and replay

If the agent's input or tool args shape changed between deploys (a
field renamed, a default changed, a type widened), historical
`args_hash` values from before the deploy won't match new ones. Two
escape hatches:

- **Restart the run fresh** — cancel the in-flight run (`impost admin
  run cancel <run_id>`) and start a new one from the same input. New
  hashes, new cache entries; the old run's stale rows stay as audit
  history.
- **Fork from a checkpoint earlier than the drift** — if a snapshot
  exists before the problematic step:

  ```bash
  curl http://localhost:8000/runs/<run_id>/checkpoints | jq '.[].id'
  impost admin run replay <source_run_id> --checkpoint-id <cp_id>
  ```

  This calls `IStorage.replay_from_checkpoint`
  (`src/impost/cli/admin.py:118-156`); the new run has its own
  `(run_id, args_hash)` namespace, so the deploy's new hash shape
  applies cleanly to everything after the snapshot
  ([Replay endpoint reference](../api/runs.md#post-runsrun_idreplay-fork-from-a-checkpoint)).

### Last resort — fresh run from latest checkpoint

If you can't classify the cause but want forward progress, fork from
the most recent checkpoint and let the new run complete from there:

```bash
curl http://localhost:8000/runs/<run_id>/checkpoints | jq '.[-1].id'
impost admin run replay <source_run_id> --checkpoint-id <latest_cp_id>
```

The forked run starts with the step ledger copied through
`checkpoint.after_step_seq`; everything after that is a fresh execution
that won't trip the same hash drift. The source run is unaffected —
cancel it after the fork if you want to close the loop.

## v1.1 follow-ups

- **Active `ReplayInconsistency` detection.** A check that compares the
  recomputed `args_hash` for a step the runtime expects to find against
  the recorded hash and raises explicitly when they diverge. The class
  ships today but is reserved.
- **Per-tool cache opt-out.** A `@tool(cacheable=False)` (or similar)
  marker that bypasses both `tool_invocations` and `steps` caching for
  inherently non-deterministic tools.
- **List-aware `compute_args_hash`.** A documented normalisation pass
  (e.g. sorting `messages` by some canonical key) before hashing, so
  agents don't have to enforce ordering themselves.
- **Thread the persisted `model` / `temperature` from the run row into the
  LLM provider call.** The route now persists both fields on the run row
  (migration `0005`), but `worker/execute.py` does not yet pass them to
  `agent.run` / the resolved provider, so `temperature=0` must still be
  set at the agent / provider configuration layer to affect sampling.
