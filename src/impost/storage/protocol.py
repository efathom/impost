"""IStorage Protocol — abstracts storage operations over Postgres/SQLite (impost A4)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel


class AgentRow(BaseModel):
    id: str
    name: str
    entry_point: str
    version: str
    config_path: str | None
    registered_at: datetime
    deleted_at: datetime | None = None


class ThreadRow(BaseModel):
    id: str
    agent_id: str
    user_id: str | None
    principal_json: dict[str, Any] | None
    metadata_json: dict[str, Any] | None
    created_at: datetime


class MessageRow(BaseModel):
    id: str
    thread_id: str
    seq: int
    role: str
    content_json: dict[str, Any]
    created_at: datetime


class RunRow(BaseModel):
    id: str
    thread_id: str
    agent_id: str
    agent_version_pin: str
    status: str
    input_json: dict[str, Any] | None
    result_json: dict[str, Any] | None
    error_json: dict[str, Any] | None
    fencing_generation: int
    reclaim_count: int = 0
    claimed_by_worker: str | None
    claimed_at: datetime | None
    last_heartbeat_at: datetime | None
    last_checkpoint_id: str | None
    started_at: datetime | None
    finished_at: datetime | None
    idempotency_key: str | None
    model: str | None
    temperature: float | None
    created_at: datetime


class StepRow(BaseModel):
    id: str
    run_id: str
    seq: int
    kind: str
    name: str
    args_hash: str | None
    input_json: dict[str, Any] | None
    output_json: dict[str, Any] | None
    error_json: dict[str, Any] | None
    status: str
    started_at: datetime
    finished_at: datetime | None


class EventRow(BaseModel):
    id: str
    run_id: str
    seq: int
    kind: str
    payload_json: dict[str, Any]
    created_at: datetime


class SagaRow(BaseModel):
    id: str
    run_id: str
    status: str  # forward / compensating / compensated / compensation_failed
    created_at: datetime
    updated_at: datetime | None = None


class CompensationRow(BaseModel):
    saga_id: str
    step_seq: int
    compensator: str  # FORWARD tool name — used by D3 to lookup the compensator binding
    args_json: dict[str, Any]
    status: str  # pending / completed / failed


class InterruptRow(BaseModel):
    id: str
    run_id: str
    kind: str
    payload_json: dict[str, Any]
    status: str = "pending"
    created_at: datetime
    resumed_at: datetime | None
    resumed_with_json: dict[str, Any] | None


class CheckpointRow(BaseModel):
    id: str
    run_id: str
    after_step_seq: int
    snapshot_json: dict[str, Any]
    created_at: datetime


class WorkerRow(BaseModel):
    id: str
    hostname: str
    pid: int
    started_at: datetime
    last_heartbeat_at: datetime
    status: str
    current_run_id: str | None
    fencing_generation: int


class PurgeResult(BaseModel):
    """Counts of rows removed by ``IStorage.purge_before``.

    ``runs`` is the number of terminal runs whose derived logs were purged
    (the run summary row itself is retained); the remaining fields are the
    number of rows deleted per derived-log table.
    """

    runs: int
    events: int
    steps: int
    checkpoints: int
    tool_invocations: int
    sagas: int
    compensations: int
    interrupts: int


class PolicyRow(BaseModel):
    id: str
    name: str
    engine: str
    source: str
    enabled: bool
    description: str | None
    created_at: datetime
    updated_at: datetime


class PolicyRevisionRow(BaseModel):
    id: str
    policy_id: str
    revision: int
    actor: str
    source: str
    enabled: bool
    change: str
    created_at: datetime


@runtime_checkable
class IStorage(Protocol):
    """Use this when implementing a custom storage backend.

    v1 ships PostgresStorage (prod) + SQLiteStorage (dev/tests). Future
    backends (CockroachDB / FaunaDB / etc.) implement the same Protocol.
    """

    async def initialize(self) -> None:
        """Open connections / pools and ensure schema is ready.

        Idempotent: safe to call multiple times. Implementations typically
        eager-create the connection pool and verify the schema is at the
        expected migration head.
        """
        ...

    async def close(self) -> None:
        """Release all resources held by this backend.

        Idempotent: safe to call when already closed. After close, the
        instance is unusable; create a new one to reconnect.
        """
        ...

    # Agents
    async def create_agent(
        self,
        *,
        id: str,
        name: str,
        entry_point: str,
        version: str,
        config_path: str | None,
    ) -> AgentRow:
        """Insert an agent registration row.

        Raises StorageError on primary-key conflict (same ``id`` already
        registered). Returns the persisted AgentRow.
        """
        ...

    async def get_agent(self, agent_id: str) -> AgentRow | None:
        """Return the AgentRow for ``agent_id`` or None if not registered."""
        ...

    async def list_agents(self) -> list[AgentRow]:
        """Return all registered (non-deleted) agents, ordered by registered_at."""
        ...

    # Threads
    async def create_thread(
        self,
        *,
        id: str,
        agent_id: str,
        user_id: str | None,
        principal: dict[str, Any] | None,
        metadata: dict[str, Any],
    ) -> ThreadRow:
        """Insert a new thread row scoped to ``agent_id``.

        Raises StorageError on primary-key conflict OR on a foreign-key
        violation (``agent_id`` does not name a registered agent). Both
        conditions are caller errors; the translation lets HTTP handlers
        return 404 instead of leaking a 500.
        """
        ...

    async def get_thread(self, thread_id: str) -> ThreadRow | None:
        """Return the ThreadRow for ``thread_id`` or None if unknown."""
        ...

    # Messages
    async def append_message(
        self, *, thread_id: str, role: str, content: dict[str, Any]
    ) -> MessageRow:
        """Append a message to a thread's message log.

        The backend assigns a monotonically increasing ``seq`` per
        thread. Raises StorageError if the thread does not exist (FK
        violation translated by both backends so HTTP handlers can
        return 404 instead of leaking a 500).
        """
        ...

    async def list_messages(
        self, thread_id: str, limit: int = 100, *, before: int | None = None
    ) -> list[MessageRow]:
        """Return up to ``limit`` messages for a thread, always ordered by seq ASC.

        Chat-style backwards pagination via ``before``:

        - ``before=None`` (default): returns the OLDEST ``limit`` rows
          (forward pagination from the start of the log).
        - ``before=N``: returns up to ``limit`` rows immediately PRECEDING
          ``seq=N`` — i.e. the ``limit`` newest rows with ``seq < N``,
          returned in ASC order. A client paging backwards through history
          passes ``before`` equal to the FIRST seq of the previous page.

        Example (10 messages, limit=3):
          - first page: ``list_messages(t, limit=3)`` → seqs [1, 2, 3]
          - next page: ``list_messages(t, limit=3, before=4)`` is NOT how
            to scroll back — that's the same first page logic, just bounded.
          - scrolling-back UX (chat): start with the latest page via a
            ``before`` greater than any existing seq, then for each next
            page pass ``before`` = first seq of the previous response.
        """
        ...

    # Runs
    async def create_run(
        self,
        *,
        id: str,
        thread_id: str,
        agent_id: str,
        agent_version_pin: str,
        input: dict[str, Any] | None,
        idempotency_key: str | None,
        model: str | None = None,
        temperature: float | None = None,
        enforce_single_in_flight: bool = False,
    ) -> RunRow:
        """Insert a queued run row.

        Raises StorageError on a foreign-key violation (``thread_id`` does
        not name a registered thread or ``agent_id`` does not name a
        registered agent) so callers (e.g. the /threads/{tid}/runs route)
        can return 404 instead of leaking a 500.

        If ``idempotency_key`` collides with an existing run's
        ``idempotency_key``, returns the existing row instead of raising
        (caller-observable idempotency). The unique constraint on
        ``idempotency_key`` is global, so the returned row is the one that
        already owns the key regardless of agent/thread.
        """
        ...

    async def get_run(self, run_id: str) -> RunRow | None:
        """Return the RunRow for ``run_id`` or None if unknown."""
        ...

    async def list_runs(
        self, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> list[RunRow]:
        """Return runs, newest ``created_at`` first, newest-first.

        When ``status`` is given only runs with that status are returned
        (any of ``RunStatus``). ``limit`` caps the page size (1..1000),
        ``offset`` skips that many rows for pagination. Used by the
        ``impost admin run list`` operator command.
        """
        ...

    async def get_in_flight_run_for_thread(self, thread_id: str) -> RunRow | None:
        """Return the first non-terminal run on ``thread_id``, or None.

        Non-terminal statuses are defined by
        ``impost.wire.status.RUN_NON_TERMINAL_STATUSES`` (``queued``,
        ``running``, ``requires_action``, ``cancelling``). Used by
        POST /threads/{tid}/runs to enforce 409 rejection of concurrent
        runs on the same thread.

        Implementations sort by ``created_at ASC`` + ``LIMIT 1`` so the
        response is deterministic when multiple historical rows match.
        """
        ...

    async def claim_next_queued_run(
        self, *, worker_id: str, expected_generation: int
    ) -> RunRow | None:
        """Atomically claim the oldest queued run for execution.

        Fences on the worker row (worker-level fencing): returns None if the
        worker is missing, not ``status='running'``, or its
        ``fencing_generation`` no longer matches ``expected_generation``
        (the operator killed it). Also sets the worker's ``current_run_id``
        to the claimed run.

        Returns the claimed RunRow on success (status=running, fencing
        generation bumped, claimed_by_worker set, last_heartbeat_at=now),
        or None if no queued run was available or the worker is fenced.
        Implementations use SELECT FOR UPDATE SKIP LOCKED (Postgres) or
        asyncio.Lock + tx (SQLite) for atomicity.
        """
        ...

    async def heartbeat_run(self, *, run_id: str, expected_generation: int) -> bool:
        """Bump ``last_heartbeat_at`` for a running, fenced run.

        Returns True on success; False if ``expected_generation`` no
        longer matches the row's ``fencing_generation`` (caller has been
        reclaimed and should release the run).
        """
        ...

    async def complete_run(
        self, *, run_id: str, expected_generation: int, result: dict[str, Any]
    ) -> bool:
        """Transition a run to ``completed`` with ``result``.

        Fenced UPDATE: returns False (no-op) if ``expected_generation``
        is stale; the caller should treat this as FencingViolation and
        release. Returns True on success.
        """
        ...

    async def fail_run(
        self, *, run_id: str, expected_generation: int, error: dict[str, Any]
    ) -> bool:
        """Transition a run to ``failed`` with ``error``.

        Fenced UPDATE: returns False on stale generation, True on success.
        """
        ...

    async def find_stale_runs(self, *, heartbeat_timeout_s: float = 30.0) -> list[RunRow]:
        """Return runs whose last_heartbeat_at is older than the timeout.

        Only includes runs in the 'running' state with a non-null
        last_heartbeat_at; queued runs and runs that never started don't
        have heartbeats to consider stale.
        """
        ...

    async def reclaim_run(self, *, run_id: str, max_reclaims: int | None = None) -> None:
        """Reclaim a stale run: status -> 'queued', bumps fencing_generation,
        clears claimed_by_worker.

        The fencing bump is what fails the old worker's next heartbeat /
        write — they'll see FencingViolation and release.
        """
        ...

    async def cancel_run(self, *, run_id: str) -> bool:
        """Force-terminate a queued / running / requires_action / cancelling run.

        Transitions the run to status='cancelled', bumps fencing_generation,
        clears claimed_by_worker, sets finished_at=now. The fencing bump
        ensures any worker still holding the run will see FencingViolation
        on its next heartbeat / write and release silently — same
        invalidation mechanism as reclaim_run (C7).

        Returns True if the run was cancelled, False if the run is already
        in a terminal state (caller surfaces 409). Raises LookupError if
        ``run_id`` is unknown so the caller can return 404.
        """
        ...

    # Steps
    async def start_step(
        self,
        *,
        run_id: str,
        kind: str,
        name: str,
        args_hash: str | None,
        input: dict[str, Any] | None,
        expected_generation: int | None = None,
    ) -> StepRow:
        """Insert a step row in ``running`` state.

        The backend assigns a monotonically increasing ``seq`` per run,
        contiguous across worker restarts (see FIX-9). Raises
        StorageError if the run does not exist.
        """
        ...

    async def complete_step(self, *, step_id: str, output: dict[str, Any]) -> None:
        """Transition a step to ``succeeded`` with ``output``.

        Sets ``finished_at`` to now. Raises StorageError if the step
        does not exist.
        """
        ...

    async def fail_step(self, *, step_id: str, error: dict[str, Any]) -> None:
        """Transition a step to ``failed`` with ``error``.

        Sets ``finished_at`` to now. Raises StorageError if the step
        does not exist.
        """
        ...

    async def find_completed_step(
        self, *, run_id: str, kind: str, args_hash: str
    ) -> StepRow | None:
        """Return a previously-succeeded step matching ``(kind, args_hash)``.

        Used by the replay engine to short-circuit deterministic
        re-execution. Returns None if no matching succeeded step exists.
        """
        ...

    async def get_step_at_seq(self, *, run_id: str, seq: int) -> StepRow | None:
        """Return the step row at a given ``seq`` for a run, or None.

        Used by replay-drift detection to compare the recorded args_hash at
        the current replay position against a recomputed one.
        """
        ...

    async def count_steps(self, *, run_id: str) -> int:
        """Return the number of step rows for a given run."""
        ...

    async def count_completed_steps(self, *, run_id: str) -> int:
        """Return the number of ``completed`` step rows for a given run.

        Used by replay-drift detection to bound the position window that can
        legitimately short-circuit (positions beyond the initially-completed
        count are forward progress, not replay).
        """
        ...

    # Events
    async def append_event(
        self,
        *,
        run_id: str,
        kind: str,
        payload: dict[str, Any],
        expected_generation: int | None = None,
    ) -> EventRow:
        """Append an event to a run's event log.

        The backend assigns a monotonically increasing ``seq`` per run.
        Raises StorageError if the run does not exist.
        """
        ...

    async def read_events(self, *, run_id: str, from_seq: int = 0) -> list[EventRow]:
        """Return events for ``run_id`` with ``seq > from_seq``, ordered ASC.

        Used by SSE replay + offset-resumable subscribers. Pass
        ``from_seq=0`` (default) to read from the beginning; pass the
        last-received seq to resume strictly after it.
        """
        ...

    # Checkpoints
    async def write_checkpoint(
        self,
        *,
        run_id: str,
        expected_generation: int,
        after_step_seq: int,
        snapshot: dict[str, Any],
    ) -> str | None:
        """Write a checkpoint snapshot + update runs.last_checkpoint_id atomically.

        Returns the new checkpoint id on success, None if the run's current
        fencing_generation no longer matches ``expected_generation`` (caller
        has been reclaimed). Raises LookupError if run_id is unknown.
        """
        ...

    async def list_checkpoints(self, *, run_id: str) -> list[CheckpointRow]:
        """Return all checkpoints for a run, oldest-first by ``after_step_seq``.

        Returns an empty list if the run has no checkpoints yet or the run
        does not exist. This is a read-only inspection surface (used by
        GET /runs/{id}/checkpoints in E7); callers don't need an explicit
        404 distinction for "unknown run" vs "no checkpoints".
        """
        ...

    async def replay_from_checkpoint(
        self,
        *,
        source_run_id: str,
        checkpoint_id: str,
        new_run_id: str,
        enforce_single_in_flight: bool = False,
    ) -> RunRow:
        """Clone a run from a checkpoint with the step ledger pre-populated.

        Creates a NEW RunRow (``new_run_id``, status=queued, fencing_generation=0)
        copying ``thread_id``/``agent_id``/``agent_version_pin``/``input_json``
        from the source. Copies step rows where ``source.seq <= checkpoint.after_step_seq``
        (new step ids, ``run_id=new_run_id``, ``status='completed'``) so the
        agent loop's ``find_completed_step`` short-circuits past them on replay.
        Creates a fresh Checkpoint row mirroring the source's snapshot and links
        it as the new run's ``last_checkpoint_id``.

        Events are NOT cloned — they're informational (SSE replay viewers) and
        their seq is independent of step seq, so any bound on event-copying is
        inevitably wrong. The cloned run emits its own events as the worker
        replays the agent loop. Resumers querying the new run's event log get
        a fresh stream starting from worker_claimed.

        Raises LookupError if the source run or checkpoint id is unknown.
        Raises StorageError if the checkpoint's run_id doesn't match
        ``source_run_id`` (cross-run checkpoint references are rejected).
        """
        ...

    # Tool invocations
    async def get_tool_invocation(self, *, idempotency_key: str) -> dict[str, Any] | None:
        """Return the cached result for a tool invocation, or None if no record.

        Used by impost replay to skip re-running a tool whose effect has
        already landed. The idempotency_key is the caller's stable identity
        for the call (typically run_id + args_hash).
        """
        ...

    async def record_tool_invocation(
        self,
        *,
        idempotency_key: str,
        run_id: str,
        step_seq: int,
        tool_name: str,
        args_hash: str,
        result: dict[str, Any],
    ) -> None:
        """Persist a tool invocation result keyed by idempotency_key.

        Idempotent on identical re-insertion (same idempotency_key produces
        the same row; concurrent inserts are resolved by the table's primary
        key on idempotency_key). Raises StorageError on conflict where the
        same key already has a DIFFERENT result_json.
        """
        ...

    # Sagas + compensations
    async def get_or_create_saga(self, *, run_id: str) -> SagaRow:
        """Return the saga for ``run_id``, creating it with status='forward' if absent.

        Idempotent — multiple callers per run share one saga row. Sagas are
        process-wide saga state for a single run; compensation rows attach to
        it.
        """
        ...

    async def get_saga(self, saga_id: str) -> SagaRow | None:
        """Return the saga row for ``saga_id`` or None if unknown."""
        ...

    async def record_compensation(
        self,
        *,
        saga_id: str,
        step_seq: int,
        compensator: str,
        args: dict[str, Any],
    ) -> None:
        """Record a compensation row attached to a saga at a given step_seq.

        ``compensator`` is the FORWARD tool's name (used by D3 to call
        ``impost.sagas.lookup_compensator(compensator)`` and dispatch the
        registered inverse). Storing the forward name in this column is
        intentional — the column is functionally a registry key, not a
        display value.

        Composite PK is ``(saga_id, step_seq)`` so re-recording the same step
        is idempotent — verify ``compensator`` + ``args`` match the existing
        row; raise StorageError on conflict.
        """
        ...

    async def list_pending_compensations(self, *, saga_id: str) -> list[CompensationRow]:
        """Return all pending compensations for a saga, oldest step_seq first."""
        ...

    async def list_compensations(self, *, saga_id: str) -> list[CompensationRow]:
        """Return ALL compensations for a saga (any status), oldest step_seq first.

        ``list_pending_compensations`` deliberately filters to ``pending``,
        which makes it useless for asking "is this saga fully rolled back?" —
        after a replay pass every row it would have returned has already moved
        to completed or failed. Use this to derive the saga's terminal status.
        """
        ...

    async def mark_compensation(self, *, saga_id: str, step_seq: int, status: str) -> None:
        """Update a compensation's status.

        Status values: ``pending`` / ``completed`` / ``failed``.
        """
        ...

    async def set_saga_status(self, *, saga_id: str, status: str) -> None:
        """Update ``saga.status``.

        Values: ``forward`` / ``compensating`` / ``compensated`` /
        ``compensation_failed``.
        """
        ...

    async def reset_compensation(self, *, saga_id: str, step_seq: int) -> None:
        """Reset a single failed compensation row back to ``pending`` and flip
        the saga back to ``compensating`` so an operator can retry one row
        without re-firing already-completed rows.

        Raises ``LookupError`` if the row doesn't exist and ``StorageError`` if
        the row isn't currently ``failed`` — completed rows must never be reset
        (re-running a successful compensation would double-compensate).
        """
        ...

    async def request_compensation(self, *, saga_id: str) -> int:
        """Reset every ``failed`` compensation row for a saga back to ``pending``
        and flip the saga back to ``compensating``.

        Whole-saga analogue of ``reset_compensation`` for the operator flow
        ``impost admin saga compensate``: re-trigger compensation end-to-end.
        Rows that are already ``pending`` or ``completed`` are left untouched
        (completed rows must never be reset). Raises ``LookupError`` if the
        saga doesn't exist. Returns the number of rows reset.
        """
        ...

    # Interrupts + HITL run-status transitions
    async def create_interrupt(
        self,
        *,
        run_id: str,
        kind: str,
        payload: dict[str, Any],
        expected_generation: int | None = None,
    ) -> InterruptRow:
        """Insert a pending Interrupt row attached to a run.

        Called from RuntimeCheckpointMiddleware.on_error when the agent raises
        InterruptRequest. The interrupt is durable so the operator's resume
        call (D4 prepare_resume) can find it across worker restarts.
        """
        ...

    async def get_pending_interrupt(self, *, run_id: str) -> InterruptRow | None:
        """Return the most recent unresumed interrupt for a run, or None.

        A run can accumulate multiple interrupts over its lifetime; this returns
        the one that's currently blocking (i.e. resumed_at IS NULL).
        """
        ...

    async def resume_interrupt(self, *, interrupt_id: str, resumed_with: dict[str, Any]) -> None:
        """Mark an interrupt as resumed with operator-supplied output.

        Sets resumed_at + resumed_with_json. Raises LookupError if the
        interrupt_id is unknown.

        Prefer ``resume_interrupt_and_queue`` for the HITL resume path — it
        commits this write and the run's requeue in one transaction.
        """
        ...

    async def resume_interrupt_and_queue(
        self,
        *,
        run_id: str,
        interrupt_id: str,
        expected_generation: int,
        resumed_with: dict[str, Any],
    ) -> bool:
        """Atomically mark an interrupt resumed AND re-queue its run.

        Combines ``resume_interrupt`` + ``set_run_queued`` in a single
        transaction. Doing them separately opens a window where the requeue
        NOTIFY has fired and a worker can claim the run before the operator's
        payload is durable, so the resumed agent would observe a still-pending
        interrupt with ``resumed_with_json = NULL``.

        Returns True when the run transitioned; False when the fencing
        generation or the ``requires_action`` status guard rejected the
        requeue (in which case the interrupt row is left untouched). Raises
        LookupError if ``interrupt_id`` is unknown.
        """
        ...

    async def get_last_resumed_interrupt(self, *, run_id: str) -> InterruptRow | None:
        """Return the most recently resumed interrupt for a run, or None.

        The resumed row carries the operator's ``resumed_with_json`` payload.
        The worker reads it on re-claim so the bridge can hand the payload back
        to the agent that requested the pause.
        """
        ...

    async def count_interrupts(self, *, run_id: str) -> int:
        """Total interrupts ever recorded for a run (pending + resumed).

        Used by the worker to bound HITL resume attempts: an agent that raises
        the same InterruptRequest deterministically would otherwise cycle
        requires_action -> resume -> re-claim -> requires_action forever.
        """
        ...

    async def set_run_requires_action(self, *, run_id: str, expected_generation: int) -> bool:
        """Transition a running run to status='requires_action'.

        Fenced UPDATE gated by BOTH expected_generation AND status='running'.
        Returns False if the generation is stale (caller has been reclaimed)
        OR if the run is no longer in 'running' state (already completed,
        failed, or another worker beat us). Returns True on success. The
        status guard prevents silent resurrection of terminal runs — same
        no-resurrect pattern as reclaim_run (C7).
        """
        ...

    async def set_run_queued(self, *, run_id: str, expected_generation: int) -> bool:
        """Re-queue a requires_action run after operator resume.

        Sets status='queued', clears claimed_by_worker, bumps fencing_generation
        (so any leftover state from the previous claim is invalidated).
        Fenced UPDATE gated by BOTH expected_generation AND status=
        'requires_action'. Returns False if either guard fails. The status
        guard prevents this method from being used to revive a completed
        or failed run by accident.
        """
        ...

    # Retention
    async def purge_before(self, *, before: datetime, dry_run: bool = False) -> PurgeResult:
        """Delete the derived logs of terminal runs finished before ``before``.

        Purges, per terminal run (``completed`` / ``failed`` / ``cancelled``)
        whose ``finished_at`` is strictly before ``before``:

        * ``compensations`` + ``sagas``
        * ``interrupts``
        * ``events``
        * ``checkpoints``
        * ``tool_invocations``
        * ``steps``

        The run summary row itself, plus its thread and agent, are retained —
        operators keep the durable "this run happened" record while shedding the
        verbose event/step/checkpoint/saga/interrupt/tool logs that grow without
        bound. After a purge, ``replay_from_checkpoint`` for the affected runs
        no longer has a step ledger / checkpoint to clone from.

        ``before`` must be timezone-aware. The operation runs in a single
        transaction. When ``dry_run`` is True the same rows are counted but the
        transaction is rolled back — nothing is deleted. Returns per-table
        deletion counts.
        """
        ...

    async def delete_messages(self, *, thread_id: str, dry_run: bool = False) -> int:
        """Hard-delete every ``messages`` row for a thread (GDPR right-to-erasure).

        Removes the thread's persisted chat log only. Run / step / event /
        checkpoint / saga history is deliberately preserved — the durable
        record of what happened stays, the conversational text is erased.
        The thread row itself is untouched.

        Semantics vs the agent's memory store: this affects impost's persisted
        wire-level ``messages`` table (the REST chat log). Any in-memory
        framework memory store (e.g. voussoir's session store) is ephemeral and
        outside this operation's scope.

        Raises ``LookupError`` if the thread doesn't exist. When ``dry_run`` is
        True the matching rows are counted but the transaction is rolled back.
        Returns the number of messages deleted.
        """
        ...

    # Policies (impost 4.4)
    async def list_policies(self, *, enabled_only: bool = True) -> list[PolicyRow]:
        """Return policies ordered by name. ``enabled_only`` filters to live ones."""
        ...

    async def get_policy(self, *, name: str) -> PolicyRow | None:
        """Return the policy named ``name``, or None."""
        ...

    async def create_policy(
        self,
        *,
        id: str,
        name: str,
        engine: str,
        source: str,
        description: str | None,
        enabled: bool,
        actor: str,
    ) -> PolicyRow:
        """Insert a policy and its revision-1 snapshot in one transaction.

        Raises StorageError if ``name`` is already taken.
        """
        ...

    async def update_policy(
        self,
        *,
        name: str,
        source: str,
        enabled: bool,
        description: str | None,
        actor: str,
    ) -> PolicyRow:
        """Replace a policy's body and append a revision. Raises LookupError."""
        ...

    async def delete_policy(self, *, name: str, actor: str) -> None:
        """Delete a policy, retaining its revision history. Raises LookupError."""
        ...

    async def list_policy_revisions(self, *, policy_id: str) -> list[PolicyRevisionRow]:
        """Return every revision for ``policy_id``, oldest first."""
        ...

    # Workers
    async def register_worker(self, *, id: str, hostname: str, pid: int) -> int:
        """Insert a worker liveness row on startup; return its fencing generation.

        Idempotent on re-registration (same ``id`` re-inserts/refreshes the
        row) — re-registration preserves the existing ``fencing_generation``
        so an operator ``kill_worker`` can never be undone by a stale worker
        re-registering. The caller uses the returned generation to fence
        ``claim_next_queued_run``.
        """
        ...

    async def heartbeat_worker(
        self, *, worker_id: str, expected_generation: int | None = None
    ) -> bool:
        """Bump a worker's ``last_heartbeat_at`` and restore ``status='running'``.

        Returns True on success; False if the worker row does not exist
        (caller should re-register). A worker is considered dead when its
        heartbeat goes stale — ``status`` flips to ``dead`` on clean
        shutdown, ``kill_worker``, or coordinator reaping.

        Restoring ``status`` is what makes a *falsely* reaped worker
        recoverable: the coordinator reaps on heartbeat age alone, so a worker
        that stalls past the timeout and then recovers must be able to return
        to ``running`` or ``claim_next_queued_run``'s status guard refuses
        every subsequent claim for the life of the process. A worker killed
        deliberately (``kill_worker``) is fenced by ``fencing_generation``
        instead, so this does not resurrect it.
        """
        ...

    async def mark_worker_dead(self, *, worker_id: str) -> None:
        """Flip a worker's ``status`` to ``dead`` and clear ``current_run_id``.

        Explicit signal so operator tooling (``impost admin worker list``)
        and the coordinator's worker reaper can distinguish a cleanly
        shut-down worker from a crashed one without waiting out the heartbeat
        timeout. Idempotent: updating a missing row is a no-op.
        """
        ...

    async def list_workers(self) -> list[WorkerRow]:
        """Return all registered worker rows, sorted by ``started_at ASC``.

        Used by ``impost admin worker list`` to show live/dead workers with
        their id, hostname, pid, last heartbeat and staleness.
        """
        ...

    async def find_stale_workers(self, *, heartbeat_timeout_s: float = 30.0) -> list[WorkerRow]:
        """Return ``status='running'`` workers whose heartbeat went stale.

        Worker reaping is an observability nicety (design 4.2, D5): it marks
        crashed workers ``dead`` so ``admin worker list`` is accurate.
        Correctness is unaffected — a stale worker's RUNS are reclaimed by
        ``find_stale_runs`` regardless. Postgres compares against DB-side
        ``now()``; SQLite uses app time (single process, no skew).
        """
        ...

    async def kill_worker(self, *, worker_id: str) -> int:
        """Mark a worker ``dead`` and reclaim all of its in-flight runs.

        Bumps ``workers.fencing_generation`` and clears ``current_run_id``,
        then reclaims every non-terminal run still claimed by the worker:
        status -> ``queued``, ``fencing_generation`` bumped, and
        ``claimed_by_worker`` cleared, so another worker can claim it. The
        fencing bumps fail the killed worker's next claim/heartbeat/write
        with FencingViolation, forcing it to release if it is somehow still
        alive.

        Raises ``LookupError`` if the worker row doesn't exist. Returns the
        number of runs reclaimed.
        """
        ...

    # Coordinator lease / leader election (design 4.2, D1)
    def acquire_coordinator_lease(self, *, stop: asyncio.Event) -> AsyncIterator[bool]:
        """Elect a single leader among coordinator instances.

        Yields ``True`` for as long as the current process holds the
        coordinator lease (it is the leader and should run the liveness
        reaper), and ``False`` while it is a standby. Standbys poll on a
        short tick and take over automatically when the lease is released.

        Postgres: session-level advisory lock on a dedicated connection —
        released by the server when the session drops, so failover on
        crash/kill/partition is automatic with no TTL. SQLite: trivially
        yields ``True`` (single process, only one coordinator).

        The iterator exits when ``stop.set()``. Implementations MUST release
        the lock and close the dedicated session in a finally block.
        """
        ...

    # Scheduler wake-up signal
    def listen_for_run_enqueued(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        """Yield run IDs as new runs are enqueued.

        Postgres backend uses NOTIFY 'runs_queued' (fired by the
        ``runs_queued_notify`` trigger added in migration 0002) so workers
        wake within milliseconds of an INSERT. SQLite falls back to polling
        at ``impost.worker.claim.POLL_BACKOFF_S`` — the iterator yields a
        sentinel ('') after each poll interval so the claim loop re-attempts
        a SKIP LOCKED claim.

        The iterator exits when ``stop.set()``. Implementations MUST clean
        up any held connections / listeners in a finally block.

        Returns an async iterator (not awaitable). Call as
        ``async for sig in storage.listen_for_run_enqueued(stop=stop): ...``
        — Protocol implementations are ``async def ... yield`` (async
        generator) functions, which Python types correctly as
        ``AsyncIterator[str]`` returns; the Protocol declares the function
        shape without the ``async`` keyword so async-generator impls match.
        """
        ...

    def listen_for_run_events(self, *, run_id: str, stop: asyncio.Event) -> AsyncIterator[str]:
        """Yield on new events for a run (SSE push; D-followup).

        Postgres backend uses NOTIFY 'runs_events_<run_id>' (fired by the
        ``run_events_notify`` trigger added in migration 0007) so the SSE
        endpoint wakes within milliseconds of an INSERT to ``events`` for
        this run. It ALSO yields a sentinel ('') after a short idle-wake
        interval so callers can detect a run that is already terminal and
        emits no more notifications — a pure NOTIFY block would hang such
        streams forever. SQLite falls back to polling at
        ``impost.storage.sqlite._EVENTS_POLL_INTERVAL_S`` — the iterator
        yields a sentinel ('') after each poll interval so the SSE
        generator re-reads the event log.

        The iterator exits when ``stop.set()``. Implementations MUST clean
        up any held connections / listeners in a finally block.

        Returns an async iterator (not awaitable); same shape rules as
        ``listen_for_run_enqueued``.
        """
        ...

    def listen_for_policy_changes(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        """Yield a signal whenever the stored policy set may have changed.

        Postgres pushes via the global ``policies_changed`` channel (migration
        0009); SQLite emits a poll-tick sentinel. Consumers treat every yield
        as "reload the set" and must not rely on the payload — a dropped
        notification is recoverable because ``PolicyCache`` also refreshes on a
        timer (spec §5.6).
        """
        ...
