# Runbook: compensation failed

A saga ended at `compensation_failed`: one or more compensators failed to
run, so the run's externally-visible side effects are partially undone.
This is the saga path's escape hatch — the runtime persists the failure
loudly rather than swallowing it, and expects operator intervention.

Cross-references:
[Saga + compensation](../architecture.md#8-saga-compensation) ·
[Forward path](../architecture.md#82-forward-path) ·
[Event vocabulary](../api/events.md#event-kinds).

## Symptom

The run row is in `failed` status, AND the run's saga has
`status = 'compensation_failed'` (one of `forward`,
`compensating`, `compensated`, `compensation_failed`; see
`src/impost/storage/protocol.py:537-543`).

Observable signals:

- Structlog lines from `coordinator/saga_replay.py` mark each failure
  mode. `compensator_not_registered` is logged at ERROR
  (`coordinator/saga_replay.py:59-64`); `compensator_dispatch_failed`
  (`coordinator/saga_replay.py:90`) and `compensator_returned_error`
  (`coordinator/saga_replay.py:104`) are logged at WARNING. These also
  surface on the SSE event stream as `compensation_failed` events
  carrying `reason` (one of `not_registered` / `dispatch_failed` /
  `returned_error`) + `step_seq` — see [v1.1 follow-ups](#v11-follow-ups).
- `compensations` rows for the saga have `status = 'failed'`.
- The `compensator_not_registered` error indicates the compensator
  function is missing from the worker's `impost.sagas` registry.

The forward operation already persisted (the tool returned successfully
and a `tool_invocations` idempotency row was written — see
[forward path §8.2](../architecture.md#82-forward-path)); only the
inverse failed.

## Investigation

### 1. Find the saga and its run

```sql
SELECT id, run_id, status, created_at
  FROM sagas
 WHERE run_id = :run_id;
```

Schema: `src/impost/storage/models.py:168-174`. A run has at most one
saga (created lazily by
`IStorage.get_or_create_saga` from the bridge's executor — see
`voussoir_bridge/executor.py:100-108`).

### 2. List the compensation rows

```sql
SELECT saga_id,
       step_seq,
       compensator,  -- forward tool's name; lookup_compensator(<that_name>) resolves the inverse
       args_json,
       status
  FROM compensations
 WHERE saga_id = :saga_id
 ORDER BY step_seq DESC;
```

Schema: `src/impost/storage/models.py:177-184`. Compensations replay in
**reverse step_seq order** (`coordinator/saga_replay.py:50`), so the
ORDER BY above mirrors the dispatch order. The `compensator` column
holds the **forward tool's name** — at replay time the coordinator calls
`impost.sagas.lookup_compensator(<forward_name>)` to resolve the
registered inverse function
(`coordinator/saga_replay.py:54`). The `args_json` column is the
`{"forward_result": ..., "forward_args": ...}` payload the executor
recorded
(`voussoir_bridge/executor.py:103-108`).

`status` values are `pending` / `completed` / `failed`
(`src/impost/storage/protocol.py:530-535`). Any row with `failed` is one
the operator must reconcile.

### 3. Read the events around the failure

```sql
SELECT seq, kind, payload_json, created_at
  FROM events
 WHERE run_id = :run_id
   AND kind IN ('compensation_started', 'compensation_completed',
                'compensation_failed', 'run_failed')
 ORDER BY seq;
```

Each failed compensation now has a `compensation_failed` event with
`payload_json['reason']` naming the failure mode and `step_seq` identifying
the row; it is written immediately after the failure is detected by
`saga_replay.py`, alongside (or instead of) the `compensation_started` /
`compensation_completed` pair.

### 4. Worker log: which failure mode

The replay loop produces three distinct log lines depending on the
failure mode (`coordinator/saga_replay.py:55-115`); each also emits a
`compensation_failed` event whose `reason` mirrors the log key:

| Log key / SSE `reason` | Meaning | Action |
|---|---|---|
| `compensator_not_registered` | `lookup_compensator(<forward_name>)` returned `None` — the worker process never imported the `@compensator` decorator binding | Ensure the agent module is on the worker's PYTHONPATH; restart the worker |
| `compensator_dispatch_failed` | `ToolGateway.dispatch` raised — subprocess RPC error | External / infra problem (subprocess crash, missing module in the tool's import path); fix the tool, then re-trigger |
| `compensator_returned_error` | The subprocess returned a `ToolError` payload | The compensator's business logic failed (e.g. external API down); fix the dependency, then re-trigger |

### 5. Confirm the compensator IS in the registry

For `compensator_not_registered`, verify the binding in the same Python
environment the worker uses:

```bash
python -c "
from impost.sagas import lookup_compensator
import my_pkg.tools  # registers @compensator
print(lookup_compensator('charge_card'))
"
```

The `@compensator(forward=...)` decorator populates the registry at
**module import time** — see
`src/impost/sagas/registry.py`. If the worker's startup didn't import
`my_pkg.tools` (or the equivalent), the binding never landed.

## Resolution

### `compensator_not_registered` — registry gap

1. Ensure the module that contains the `@compensator` decorator runs at
   worker import time. Workers import every registered agent's
   `entry_point` plus its module graph
   ([Architecture §7.1](../architecture.md#71-startup)); the compensator
   should sit in (or be imported by) the same module path as its
   forward tool.
2. Verify with the `python -c` check from Investigation step 5.
3. Restart workers. Note: the worker that originally ran the forward
   step **also** ran the compensation attempt — if you've since
   re-deployed, you need to re-trigger compensation (see below) because
   the new worker pool has the binding but the saga is already at
   `compensation_failed`.

### `compensator_dispatch_failed` / `compensator_returned_error` — transient failure

Identify and fix the root cause from the worker log first (`error=`
field on `compensator_dispatch_failed`; `code=` + `message=` on
`compensator_returned_error`). Then re-trigger compensation. v0.5 ships
**no `impost admin saga compensate` CLI** — that subcommand is stubbed
and raises `click.UsageError` (`src/impost/cli/admin.py:169-173`). The
manual procedure is two steps; do **both**:

1. **Reset the saga and compensation rows.** The replay engine only
   dispatches rows in `pending` against a saga in `compensating`, so
   the failed rows + the saga must be flipped back first:

   ```sql
   BEGIN;
   UPDATE compensations
      SET status = 'pending'
    WHERE saga_id = :saga_id
      AND status = 'failed';
   UPDATE sagas
      SET status = 'compensating'
    WHERE id = :saga_id;
   COMMIT;
   ```

2. **Invoke `compensate_saga` from a Python REPL.**

   ```python
   import asyncio
   from impost.storage.factory import build_storage
   from impost.tools.gateway import ToolGateway
   from impost.coordinator.saga_replay import compensate_saga
   import my_pkg.tools  # noqa: F401 -- registers @compensator bindings at import

   async def go() -> None:
       storage = build_storage("postgresql+asyncpg://...")
       await storage.initialize()
       try:
           gateway = ToolGateway()
           ok = await compensate_saga(
               saga_id="<saga_id>",
               run_id="<run_id>",
               storage=storage,
               gateway=gateway,
           )
           print("compensated" if ok else "compensation_failed (still)")
       finally:
           await storage.close()

   asyncio.run(go())
   ```

   Import the module that contains the `@compensator(forward=...)`
   binding (the `import my_pkg.tools` line above) — that's what
   populates the registry consulted by `lookup_compensator(...)` from
   `impost.sagas` (`src/impost/coordinator/saga_replay.py:54`). No
   separate `ToolRegistry` is needed for compensators; `ToolGateway`
   takes `python_exe`, `default_timeout_s`, and an optional `sandbox`
   (`ToolSandboxPolicy`) that filters the subprocess environment
   (`src/impost/tools/gateway.py`).

   Compensators are dispatched through the same `ToolGateway` as forward
   tools (`coordinator/saga_replay.py:81-88`), so subprocess isolation +
   the WRITE_PRIVATE capability cap apply.

### Idempotency

Compensators are expected to be idempotent: the runtime re-fires every
`pending` row in the saga (it does not short-circuit on previously
failed-now-fixed attempts), so a refund that retries a refund that
already happened externally should be a no-op.

If your compensator is **not** idempotent (e.g. it issues a refund
without checking), narrow the SQL above to only the specific `step_seq`
you want to retry.

### Cannot compensate — accept the divergence

Sometimes the forward operation is genuinely irreversible (a wire
transfer cleared, an email shipped). impost's saga model is
best-effort, not exactly-once; if compensation is impossible:

1. Document the divergent state in your incident notes.
2. Alert the downstream owner.
3. Leave the saga at `compensation_failed` as the durable signal —
   future audits will surface it.

## v1.1 follow-ups

- `impost admin saga compensate <saga_id>` — first-class CLI to
  re-trigger compensation against a saga in
  `compensation_failed`. Currently raises `click.UsageError("Deferred to
  v1.1: ... Requires IStorage.request_compensation(saga_id).")` per
  `src/impost/cli/admin.py:169-173`.
- Per-row retry: `IStorage.reset_compensation(saga_id, step_seq)` (v1.1 item
  1.8) requeues a single `failed` row back to `pending` and flips the saga to
  `compensating`, so `compensate_saga` re-fires only that row. CLI exposure
  (`admin saga compensate --step-seq`) lands with the v1.1 admin command
  (item 2.2).
- ~~Surfacing `compensator_not_registered` / `compensator_dispatch_failed`
  on the SSE event stream~~ — DONE (v1.1 item 1.7): each failure mode now
  emits a `compensation_failed` event with `reason` + `step_seq`.
