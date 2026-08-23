"""PostgresStorage — prod backend implementing IStorage (impost A4).

Uses ``SELECT ... FOR UPDATE SKIP LOCKED`` for queue dispatch in
``claim_next_queued_run``. Other methods mirror SQLiteStorage with the
``self._lock`` removed — concurrent safety relies on transactions plus
composite unique constraints on (thread_id, seq) / (run_id, seq).
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any, cast
from uuid import uuid4

import structlog
from sqlalchemy import bindparam, delete, func, select, text, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from impost.errors import StorageError
from impost.storage.models import (
    Agent,
    Checkpoint,
    Compensation,
    Event,
    Interrupt,
    Message,
    Policy,
    PolicyRevision,
    Run,
    Saga,
    Step,
    Thread,
    ToolInvocation,
    Worker,
)
from impost.storage.protocol import (
    AgentRow,
    CheckpointRow,
    CompensationRow,
    EventRow,
    InterruptRow,
    MessageRow,
    PolicyRevisionRow,
    PolicyRow,
    PurgeResult,
    RunRow,
    SagaRow,
    StepRow,
    ThreadRow,
    WorkerRow,
)
from impost.wire.status import RUN_NON_TERMINAL_STATUSES, RUN_TERMINAL_STATUSES, RunStatus

_LOG = structlog.get_logger(__name__)

# Cap the NOTIFY listener queue so a burst of inserts can't grow memory
# without bound. Dropped payloads on overflow are recoverable: each wake
# calls claim_next in a drain loop that pulls EVERY queued run, so the
# next notification re-discovers any rows whose run-id we dropped.
_NOTIFY_QUEUE_MAXSIZE = 1024

# Max silence between SSE event-stream wakes on Postgres. NOTIFY delivers new
# events within ms; this idle wake bounds the latency of detecting a run that
# is already terminal (emits no more notifications) so the stream closes
# promptly instead of blocking forever.
_NOTIFY_IDLE_WAKE_S = 0.5

# Coordinator lease poll tick (design 4.2, D1): how often a standby retries
# pg_try_advisory_lock, bounding leader-failover latency to sub-second.
COORDINATOR_POLL_S = 1.0


class PostgresStorage:
    """Postgres-backed storage. Production backend.

    Schema is owned by Alembic migrations — ``initialize`` does NOT call
    ``Base.metadata.create_all``.
    """

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._engine: AsyncEngine | None = None
        self._sessionmaker: async_sessionmaker[AsyncSession] | None = None

    async def initialize(self) -> None:
        self._engine = create_async_engine(self._dsn, future=True, pool_pre_ping=True)
        self._sessionmaker = async_sessionmaker(self._engine, expire_on_commit=False)

    async def close(self) -> None:
        if self._engine is not None:
            await self._engine.dispose()
            self._engine = None

    def _session(self) -> AsyncSession:
        if self._sessionmaker is None:
            raise RuntimeError("PostgresStorage not initialized")
        return self._sessionmaker()

    # ---------------- Agents ----------------

    async def create_agent(
        self,
        *,
        id: str,
        name: str,
        entry_point: str,
        version: str,
        config_path: str | None,
    ) -> AgentRow:
        async with self._session() as session:
            row = Agent(
                id=id,
                name=name,
                entry_point=entry_point,
                version=version,
                config_path=config_path,
                registered_at=datetime.now(tz=UTC),
            )
            session.add(row)
            await session.commit()
            return AgentRow.model_validate(row, from_attributes=True)

    async def get_agent(self, agent_id: str) -> AgentRow | None:
        async with self._session() as session:
            row = await session.get(Agent, agent_id)
            if row is None:
                return None
            return AgentRow.model_validate(row, from_attributes=True)

    async def list_agents(self) -> list[AgentRow]:
        async with self._session() as session:
            result = await session.execute(select(Agent))
            return [
                AgentRow.model_validate(r, from_attributes=True) for r in result.scalars().all()
            ]

    # ---------------- Threads ----------------

    async def create_thread(
        self,
        *,
        id: str,
        agent_id: str,
        user_id: str | None,
        principal: dict[str, Any] | None,
        metadata: dict[str, Any],
    ) -> ThreadRow:
        async with self._session() as session:
            row = Thread(
                id=id,
                agent_id=agent_id,
                user_id=user_id,
                principal_json=principal,
                metadata_json=metadata,
                created_at=datetime.now(tz=UTC),
            )
            session.add(row)
            try:
                await session.commit()
            except IntegrityError as exc:
                # FK violation when agent_id does not exist (or PK collision
                # on a re-used thread id). Translate to StorageError so
                # callers (e.g. the /threads route) can distinguish user
                # input errors from genuine storage faults.
                raise StorageError(
                    f"create_thread failed: agent_id={agent_id!r} or thread id={id!r} invalid",
                    details={"cause": str(exc.orig)},
                ) from exc
            return ThreadRow.model_validate(row, from_attributes=True)

    async def get_thread(self, thread_id: str) -> ThreadRow | None:
        async with self._session() as session:
            row = await session.get(Thread, thread_id)
            if row is None:
                return None
            return ThreadRow.model_validate(row, from_attributes=True)

    # ---------------- Messages ----------------

    async def append_message(
        self, *, thread_id: str, role: str, content: dict[str, Any]
    ) -> MessageRow:
        async with self._session() as session:
            try:
                async with session.begin():
                    # Per-parent advisory lock so concurrent appends serialize the
                    # SELECT MAX(seq) + INSERT pair. Released on commit/rollback.
                    await session.execute(
                        text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                        {"k": f"msg:{thread_id}"},
                    )
                    result = await session.execute(
                        select(func.coalesce(func.max(Message.seq), 0)).where(
                            Message.thread_id == thread_id
                        )
                    )
                    next_seq = int(result.scalar_one()) + 1
                    row = Message(
                        id=str(uuid4()),
                        thread_id=thread_id,
                        seq=next_seq,
                        role=role,
                        content_json=content,
                        created_at=datetime.now(tz=UTC),
                    )
                    session.add(row)
            except IntegrityError as exc:
                # FK violation when thread_id does not name a registered
                # thread. Translate to StorageError so callers (e.g. the
                # /threads/{tid}/messages route) can return 404 instead
                # of leaking a 500.
                raise StorageError(
                    f"append_message failed: thread_id={thread_id!r} invalid",
                    details={"cause": str(exc.orig)},
                ) from exc
            return MessageRow.model_validate(row, from_attributes=True)

    async def list_messages(
        self, thread_id: str, limit: int = 100, *, before: int | None = None
    ) -> list[MessageRow]:
        async with self._session() as session:
            if before is None:
                # Forward pagination from the start: oldest ``limit`` rows ASC.
                query = (
                    select(Message)
                    .where(Message.thread_id == thread_id)
                    .order_by(Message.seq.asc())
                    .limit(limit)
                )
                result = await session.execute(query)
                rows = list(result.scalars().all())
            else:
                # Chat-style backwards pagination: the NEWEST ``limit`` rows
                # strictly before the cursor. Query DESC + reverse so the
                # caller always sees ASC ordering.
                query = (
                    select(Message)
                    .where(Message.thread_id == thread_id, Message.seq < before)
                    .order_by(Message.seq.desc())
                    .limit(limit)
                )
                result = await session.execute(query)
                rows = list(result.scalars().all())
                rows.reverse()
            return [MessageRow.model_validate(r, from_attributes=True) for r in rows]

    # ---------------- Runs ----------------

    async def _get_run_by_idempotency_key(self, idempotency_key: str) -> RunRow | None:
        async with self._session() as session:
            result = await session.execute(
                select(Run).where(Run.idempotency_key == idempotency_key)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return RunRow.model_validate(row, from_attributes=True)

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
    ) -> RunRow:
        if idempotency_key is not None:
            existing = await self._get_run_by_idempotency_key(idempotency_key)
            if existing is not None:
                return existing
        async with self._session() as session:
            row = Run(
                id=id,
                thread_id=thread_id,
                agent_id=agent_id,
                agent_version_pin=agent_version_pin,
                status=RunStatus.queued,
                input_json=input,
                result_json=None,
                error_json=None,
                fencing_generation=0,
                claimed_by_worker=None,
                claimed_at=None,
                last_heartbeat_at=None,
                last_checkpoint_id=None,
                started_at=None,
                finished_at=None,
                idempotency_key=idempotency_key,
                model=model,
                temperature=temperature,
                created_at=datetime.now(tz=UTC),
            )
            session.add(row)
            try:
                await session.commit()
            except IntegrityError as exc:
                if idempotency_key is not None:
                    # Concurrent create won the race — return its row instead
                    # of surfacing the unique-constraint violation.
                    winner = await self._get_run_by_idempotency_key(idempotency_key)
                    if winner is not None:
                        return winner
                # FK violation when thread_id / agent_id does not name a
                # registered row (or PK collision on a re-used run id).
                # Translate to StorageError so callers (e.g. the
                # /threads/{tid}/runs route) can distinguish user input
                # errors from genuine storage faults.
                raise StorageError(
                    f"create_run failed: thread_id={thread_id!r} or agent_id={agent_id!r} invalid",
                    details={"cause": str(exc.orig)},
                ) from exc
            return RunRow.model_validate(row, from_attributes=True)

    async def get_run(self, run_id: str) -> RunRow | None:
        async with self._session() as session:
            row = await session.get(Run, run_id)
            if row is None:
                return None
            return RunRow.model_validate(row, from_attributes=True)

    async def list_runs(
        self, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> list[RunRow]:
        limit = max(1, min(limit, 1000))
        offset = max(0, offset)
        async with self._session() as session:
            query = select(Run).order_by(Run.created_at.desc()).limit(limit).offset(offset)
            if status is not None:
                query = query.where(Run.status == status)
            rows = (await session.execute(query)).scalars().all()
            return [RunRow.model_validate(r, from_attributes=True) for r in rows]

    async def get_in_flight_run_for_thread(self, thread_id: str) -> RunRow | None:
        async with self._session() as session:
            result = await session.execute(
                select(Run)
                .where(
                    Run.thread_id == thread_id,
                    Run.status.in_(RUN_NON_TERMINAL_STATUSES),
                )
                .order_by(Run.created_at.asc())
                .limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return RunRow.model_validate(row, from_attributes=True)

    async def claim_next_queued_run(
        self, *, worker_id: str, expected_generation: int
    ) -> RunRow | None:
        """Atomically claim the oldest queued run, fenced on the worker row.

        Uses ``SELECT ... FOR UPDATE SKIP LOCKED`` in a CTE so multiple
        workers can claim concurrently without serializing on a single
        queue row. The ``worker_ok`` CTE takes a ``FOR UPDATE`` lock on the
        caller's worker row and requires ``status='running'`` + a matching
        ``fencing_generation``; the claim is refused (None) when the worker
        is missing, dead, or fenced. Locking the worker row serializes the
        claim against ``kill_worker`` (D2). ``current_run_id`` is set to
        the claimed run in the same transaction. The ``RETURNING *`` clause
        hands back the updated row so we avoid a follow-up SELECT.
        """
        sql = text(
            """
            WITH worker_ok AS (
                SELECT 1
                FROM workers
                WHERE id = :worker_id
                  AND status = 'running'
                  AND fencing_generation = :expected_generation
                FOR UPDATE
            ),
            next_run AS (
                SELECT id
                FROM runs
                WHERE status = :queued_status
                ORDER BY created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE runs
            SET status = :running_status,
                fencing_generation = runs.fencing_generation + 1,
                claimed_by_worker = :worker_id,
                claimed_at = now(),
                last_heartbeat_at = now(),
                started_at = now()
            FROM next_run
            WHERE runs.id = next_run.id
              AND EXISTS (SELECT 1 FROM worker_ok)
            RETURNING runs.*
            """
        )
        async with self._session() as session, session.begin():
            result = await session.execute(
                sql,
                {
                    "worker_id": worker_id,
                    "expected_generation": expected_generation,
                    "queued_status": RunStatus.queued.value,
                    "running_status": RunStatus.running.value,
                },
            )
            row = result.mappings().first()
            if row is None:
                return None
            run = RunRow.model_validate(dict(row))
            await session.execute(
                update(Worker).where(Worker.id == worker_id).values(current_run_id=run.id)
            )
            return run

    async def heartbeat_run(self, *, run_id: str, expected_generation: int) -> bool:
        async with self._session() as session:
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(Run.id == run_id, Run.fencing_generation == expected_generation)
                    .values(last_heartbeat_at=func.now())
                ),
            )
            await session.commit()
            return result.rowcount == 1

    async def complete_run(
        self, *, run_id: str, expected_generation: int, result: dict[str, Any]
    ) -> bool:
        async with self._session() as session:
            r = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(Run.id == run_id, Run.fencing_generation == expected_generation)
                    .values(
                        status=RunStatus.completed,
                        result_json=result,
                        finished_at=datetime.now(tz=UTC),
                        claimed_by_worker=None,
                    )
                ),
            )
            cleared = r.rowcount == 1
            if cleared:
                # Clear the claiming worker's current_run_id by matching the
                # run (not a RETURNING of claimed_by_worker — PostgreSQL's
                # RETURNING returns the post-update value, i.e. None, so it
                # cannot be used to fetch the pre-update claimant).
                await session.execute(
                    update(Worker)
                    .where(Worker.current_run_id == run_id)
                    .values(current_run_id=None)
                )
            await session.commit()
            return cleared

    async def fail_run(
        self, *, run_id: str, expected_generation: int, error: dict[str, Any]
    ) -> bool:
        async with self._session() as session:
            r = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(Run.id == run_id, Run.fencing_generation == expected_generation)
                    .values(
                        status=RunStatus.failed,
                        error_json=error,
                        finished_at=datetime.now(tz=UTC),
                        claimed_by_worker=None,
                    )
                ),
            )
            cleared = r.rowcount == 1
            if cleared:
                # See complete_run: clear the claimant via current_run_id, not
                # a RETURNING of the pre-update claimed_by_worker.
                await session.execute(
                    update(Worker)
                    .where(Worker.current_run_id == run_id)
                    .values(current_run_id=None)
                )
            await session.commit()
            return cleared

    async def find_stale_runs(self, *, heartbeat_timeout_s: float = 30.0) -> list[RunRow]:
        # DB-side ``now()`` so liveness is judged against the Postgres clock,
        # not any individual host's wall clock (multi-host: clock skew between
        # a worker and the reaper must not cause false or missed reclaims).
        cutoff = text("now() - make_interval(secs => :timeout_s)").bindparams(
            bindparam("timeout_s", value=heartbeat_timeout_s)
        )
        async with self._session() as session:
            result = await session.execute(
                select(Run)
                .where(
                    Run.status == RunStatus.running,
                    Run.last_heartbeat_at.is_not(None),
                    Run.last_heartbeat_at < cutoff,
                )
                .order_by(Run.last_heartbeat_at.asc())
            )
            return [RunRow.model_validate(r, from_attributes=True) for r in result.scalars().all()]

    async def reclaim_run(self, *, run_id: str) -> None:
        async with self._session() as session, session.begin():
            run = await session.get(Run, run_id)
            if run is None:
                raise LookupError(f"run {run_id!r} not found; cannot reclaim")
            if run.status != RunStatus.running:
                return  # Run transitioned to terminal state during the scan window.
            worker_id = run.claimed_by_worker
            run.status = RunStatus.queued
            run.fencing_generation = run.fencing_generation + 1
            run.claimed_by_worker = None
            if worker_id is not None:
                await session.execute(
                    update(Worker)
                    .where(Worker.id == worker_id, Worker.current_run_id == run_id)
                    .values(current_run_id=None)
                )

    async def cancel_run(self, *, run_id: str) -> bool:
        """Force-cancel a non-terminal run via a single status-guarded UPDATE.

        Returns True if the row transitioned; False if the run was already in
        a terminal state. Raises LookupError if the run_id is unknown.

        The status guard (``status NOT IN terminal``) closes the TOCTOU window
        that read-then-write would otherwise expose against a concurrent
        complete_run / fail_run on Postgres READ COMMITTED.
        """
        async with self._session() as session, session.begin():
            # Pre-check existence so unknown runs raise LookupError instead
            # of returning False — distinguishes programming bug from race.
            run = await session.get(Run, run_id)
            if run is None:
                raise LookupError(f"run {run_id!r} not found; cannot cancel")

            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(
                        Run.id == run_id,
                        Run.status.not_in(RUN_TERMINAL_STATUSES),
                    )
                    .values(
                        status=RunStatus.cancelled,
                        fencing_generation=Run.fencing_generation + 1,
                        claimed_by_worker=None,
                        finished_at=datetime.now(tz=UTC),
                    )
                ),
            )
            if result.rowcount == 1 and run.claimed_by_worker is not None:
                await session.execute(
                    update(Worker)
                    .where(Worker.id == run.claimed_by_worker, Worker.current_run_id == run_id)
                    .values(current_run_id=None)
                )
            return result.rowcount == 1

    # ---------------- Steps ----------------

    async def start_step(
        self,
        *,
        run_id: str,
        kind: str,
        name: str,
        args_hash: str | None,
        input: dict[str, Any] | None,
    ) -> StepRow:
        async with self._session() as session:
            async with session.begin():
                # Per-parent advisory lock so concurrent appends serialize the
                # SELECT MAX(seq) + INSERT pair. Released on commit/rollback.
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                    {"k": f"step:{run_id}"},
                )
                result = await session.execute(
                    select(func.coalesce(func.max(Step.seq), 0)).where(Step.run_id == run_id)
                )
                next_seq = int(result.scalar_one()) + 1
                row = Step(
                    id=str(uuid4()),
                    run_id=run_id,
                    seq=next_seq,
                    kind=kind,
                    name=name,
                    args_hash=args_hash,
                    input_json=input,
                    output_json=None,
                    error_json=None,
                    status="pending",
                    started_at=datetime.now(tz=UTC),
                    finished_at=None,
                )
                session.add(row)
            return StepRow.model_validate(row, from_attributes=True)

    async def complete_step(self, *, step_id: str, output: dict[str, Any]) -> None:
        async with self._session() as session:
            row = await session.get(Step, step_id)
            if row is None:
                raise StorageError(f"step {step_id!r} not found; cannot complete")
            row.status = "completed"
            row.output_json = output
            row.finished_at = datetime.now(tz=UTC)
            await session.commit()

    async def fail_step(self, *, step_id: str, error: dict[str, Any]) -> None:
        async with self._session() as session:
            row = await session.get(Step, step_id)
            if row is None:
                raise StorageError(f"step {step_id!r} not found; cannot fail")
            row.status = "failed"
            row.error_json = error
            row.finished_at = datetime.now(tz=UTC)
            await session.commit()

    async def find_completed_step(
        self, *, run_id: str, kind: str, args_hash: str
    ) -> StepRow | None:
        async with self._session() as session:
            result = await session.execute(
                select(Step)
                .where(
                    Step.run_id == run_id,
                    Step.kind == kind,
                    Step.args_hash == args_hash,
                    Step.status == "completed",
                )
                .order_by(Step.seq.asc())
                .limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return StepRow.model_validate(row, from_attributes=True)

    async def count_steps(self, *, run_id: str) -> int:
        async with self._session() as session:
            result = await session.execute(
                select(func.count()).select_from(Step).where(Step.run_id == run_id)
            )
            return int(result.scalar_one())

    async def get_step_at_seq(self, *, run_id: str, seq: int) -> StepRow | None:
        async with self._session() as session:
            result = await session.execute(
                select(Step)
                .where(Step.run_id == run_id, Step.seq == seq)
                .order_by(Step.seq.asc())
                .limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return StepRow.model_validate(row, from_attributes=True)

    async def count_completed_steps(self, *, run_id: str) -> int:
        async with self._session() as session:
            result = await session.execute(
                select(func.count())
                .select_from(Step)
                .where(Step.run_id == run_id, Step.status == "completed")
            )
            return int(result.scalar_one())

    # ---------------- Events ----------------

    async def append_event(self, *, run_id: str, kind: str, payload: dict[str, Any]) -> EventRow:
        async with self._session() as session:
            async with session.begin():
                # Per-parent advisory lock so concurrent appends serialize the
                # SELECT MAX(seq) + INSERT pair. Released on commit/rollback.
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                    {"k": f"event:{run_id}"},
                )
                result = await session.execute(
                    select(func.coalesce(func.max(Event.seq), 0)).where(Event.run_id == run_id)
                )
                next_seq = int(result.scalar_one()) + 1
                row = Event(
                    id=str(uuid4()),
                    run_id=run_id,
                    seq=next_seq,
                    kind=kind,
                    payload_json=payload,
                    created_at=datetime.now(tz=UTC),
                )
                session.add(row)
            return EventRow.model_validate(row, from_attributes=True)

    async def read_events(self, *, run_id: str, from_seq: int = 0) -> list[EventRow]:
        async with self._session() as session:
            result = await session.execute(
                select(Event)
                .where(Event.run_id == run_id, Event.seq > from_seq)
                .order_by(Event.seq.asc())
            )
            return [
                EventRow.model_validate(r, from_attributes=True) for r in result.scalars().all()
            ]

    # ---------------- Checkpoints ----------------

    async def write_checkpoint(
        self,
        *,
        run_id: str,
        expected_generation: int,
        after_step_seq: int,
        snapshot: dict[str, Any],
    ) -> str | None:
        checkpoint_id = str(uuid4())
        async with self._session() as session, session.begin():
            run = await session.get(Run, run_id)
            if run is None:
                raise LookupError(f"run {run_id!r} not found; cannot write checkpoint")
            if run.fencing_generation != expected_generation:
                return None  # caller has been reclaimed
            session.add(
                Checkpoint(
                    id=checkpoint_id,
                    run_id=run_id,
                    after_step_seq=after_step_seq,
                    snapshot_json=snapshot,
                    created_at=datetime.now(tz=UTC),
                )
            )
            run.last_checkpoint_id = checkpoint_id
        return checkpoint_id

    async def list_checkpoints(self, *, run_id: str) -> list[CheckpointRow]:
        async with self._session() as session:
            result = await session.execute(
                select(Checkpoint)
                .where(Checkpoint.run_id == run_id)
                .order_by(Checkpoint.after_step_seq.asc())
            )
            return [
                CheckpointRow.model_validate(r, from_attributes=True)
                for r in result.scalars().all()
            ]

    async def replay_from_checkpoint(
        self,
        *,
        source_run_id: str,
        checkpoint_id: str,
        new_run_id: str,
    ) -> RunRow:
        """Clone a run from a checkpoint with the step ledger pre-populated.

        Events are NOT cloned — see ``IStorage.replay_from_checkpoint`` for the
        rationale. The cloned run emits its own events as the worker replays
        the agent loop; SSE viewers attached to the new run get a fresh stream.
        """
        async with self._session() as session, session.begin():
            # 1) Load checkpoint + verify ownership.
            checkpoint = await session.get(Checkpoint, checkpoint_id)
            if checkpoint is None:
                raise LookupError(f"checkpoint {checkpoint_id!r} not found")
            if checkpoint.run_id != source_run_id:
                raise StorageError(
                    f"checkpoint {checkpoint_id!r} does not belong to run "
                    f"{source_run_id!r} (belongs to {checkpoint.run_id!r})",
                    details={
                        "checkpoint_id": checkpoint_id,
                        "expected_run_id": source_run_id,
                        "actual_run_id": checkpoint.run_id,
                    },
                )

            # 2) Load source run for thread / agent / pin / input.
            source = await session.get(Run, source_run_id)
            if source is None:
                raise LookupError(f"run {source_run_id!r} not found; cannot replay")

            after_step_seq = checkpoint.after_step_seq
            now = datetime.now(tz=UTC)

            # 3) Insert the new run. ``last_checkpoint_id`` is set below once
            # the cloned checkpoint row has been created.
            new_run = Run(
                id=new_run_id,
                thread_id=source.thread_id,
                agent_id=source.agent_id,
                agent_version_pin=source.agent_version_pin,
                status=RunStatus.queued,
                input_json=source.input_json,
                result_json=None,
                error_json=None,
                fencing_generation=0,
                claimed_by_worker=None,
                claimed_at=None,
                last_heartbeat_at=None,
                last_checkpoint_id=None,
                started_at=None,
                finished_at=None,
                idempotency_key=None,
                model=source.model,
                temperature=source.temperature,
                created_at=now,
            )
            session.add(new_run)
            await session.flush()  # ensure FK targets exist before child inserts

            # 4) Copy step ledger up to the checkpoint boundary. ``find_completed_step``
            # short-circuits on these when the worker re-runs the agent loop.
            # Events are intentionally NOT copied — event.seq is independent
            # of step.seq (events fire N-per-step), so any seq-based bound on
            # event-copying is wrong. The cloned run emits fresh events as it
            # replays through the cached steps.
            steps_result = await session.execute(
                select(Step)
                .where(Step.run_id == source_run_id, Step.seq <= after_step_seq)
                .order_by(Step.seq.asc())
            )
            for src_step in steps_result.scalars().all():
                session.add(
                    Step(
                        id=str(uuid4()),
                        run_id=new_run_id,
                        seq=src_step.seq,
                        kind=src_step.kind,
                        name=src_step.name,
                        args_hash=src_step.args_hash,
                        input_json=src_step.input_json,
                        output_json=src_step.output_json,
                        error_json=src_step.error_json,
                        status=src_step.status,
                        started_at=src_step.started_at,
                        finished_at=src_step.finished_at,
                    )
                )

            # 5) Clone the checkpoint onto the new run + point new_run at it.
            new_checkpoint_id = str(uuid4())
            session.add(
                Checkpoint(
                    id=new_checkpoint_id,
                    run_id=new_run_id,
                    after_step_seq=after_step_seq,
                    snapshot_json=checkpoint.snapshot_json,
                    created_at=now,
                )
            )
            new_run.last_checkpoint_id = new_checkpoint_id

            return RunRow.model_validate(new_run, from_attributes=True)

    # ---------------- Tool invocations ----------------

    async def get_tool_invocation(self, *, idempotency_key: str) -> dict[str, Any] | None:
        async with self._session() as session:
            row = await session.get(ToolInvocation, idempotency_key)
            if row is None:
                return None
            return cast("dict[str, Any]", row.result_json)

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
        async with self._session() as session, session.begin():
            existing = await session.get(ToolInvocation, idempotency_key)
            if existing is not None:
                # Idempotent on identical re-insertion; conflict on divergent result.
                if existing.result_json != result:
                    raise StorageError(
                        f"tool_invocation conflict on idempotency_key={idempotency_key!r}",
                        details={
                            "existing": existing.result_json,
                            "incoming": result,
                        },
                    )
                return
            session.add(
                ToolInvocation(
                    idempotency_key=idempotency_key,
                    run_id=run_id,
                    step_seq=step_seq,
                    tool_name=tool_name,
                    args_hash=args_hash,
                    result_json=result,
                    created_at=datetime.now(tz=UTC),
                )
            )

    # ---------------- Sagas + compensations ----------------

    async def get_or_create_saga(self, *, run_id: str) -> SagaRow:
        async with self._session() as session, session.begin():
            # Serialize per-run so two concurrent callers can't both pass the
            # SELECT and INSERT duplicate saga rows (belt to the unique
            # constraint's suspenders — uq_sagas_run_id).
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                {"k": f"saga:{run_id}"},
            )
            result = await session.execute(select(Saga).where(Saga.run_id == run_id).limit(1))
            row = result.scalar_one_or_none()
            if row is not None:
                return SagaRow.model_validate(row, from_attributes=True)
            new_row = Saga(
                id=str(uuid4()),
                run_id=run_id,
                status="forward",
                created_at=datetime.now(tz=UTC),
            )
            session.add(new_row)
        # session.begin() commits on context exit; return the validated row.
        return SagaRow.model_validate(new_row, from_attributes=True)

    async def get_saga(self, saga_id: str) -> SagaRow | None:
        async with self._session() as session:
            row = await session.get(Saga, saga_id)
            if row is None:
                return None
            return SagaRow.model_validate(row, from_attributes=True)

    async def record_compensation(
        self,
        *,
        saga_id: str,
        step_seq: int,
        compensator: str,
        args: dict[str, Any],
    ) -> None:
        async with self._session() as session, session.begin():
            existing = await session.get(Compensation, (saga_id, step_seq))
            if existing is not None:
                if existing.compensator != compensator or existing.args_json != args:
                    raise StorageError(
                        f"compensation conflict on saga_id={saga_id!r} step_seq={step_seq}",
                        details={
                            "existing": {
                                "compensator": existing.compensator,
                                "args": existing.args_json,
                            },
                            "incoming": {"compensator": compensator, "args": args},
                        },
                    )
                return  # idempotent on identical
            session.add(
                Compensation(
                    saga_id=saga_id,
                    step_seq=step_seq,
                    compensator=compensator,
                    args_json=args,
                    status="pending",
                )
            )

    async def list_pending_compensations(self, *, saga_id: str) -> list[CompensationRow]:
        async with self._session() as session:
            result = await session.execute(
                select(Compensation)
                .where(Compensation.saga_id == saga_id, Compensation.status == "pending")
                .order_by(Compensation.step_seq.asc())
            )
            return [
                CompensationRow.model_validate(r, from_attributes=True)
                for r in result.scalars().all()
            ]

    async def list_compensations(self, *, saga_id: str) -> list[CompensationRow]:
        async with self._session() as session:
            rows = (
                (
                    await session.execute(
                        select(Compensation)
                        .where(Compensation.saga_id == saga_id)
                        .order_by(Compensation.step_seq.asc())
                    )
                )
                .scalars()
                .all()
            )
            return [CompensationRow.model_validate(r, from_attributes=True) for r in rows]

    async def mark_compensation(self, *, saga_id: str, step_seq: int, status: str) -> None:
        async with self._session() as session, session.begin():
            row = await session.get(Compensation, (saga_id, step_seq))
            if row is None:
                raise LookupError(
                    f"compensation not found: saga_id={saga_id!r} step_seq={step_seq}"
                )
            row.status = status

    async def set_saga_status(self, *, saga_id: str, status: str) -> None:
        async with self._session() as session, session.begin():
            row = await session.get(Saga, saga_id)
            if row is None:
                raise LookupError(f"saga {saga_id!r} not found")
            row.status = status

    async def reset_compensation(self, *, saga_id: str, step_seq: int) -> None:
        async with self._session() as session, session.begin():
            row = await session.get(Compensation, (saga_id, step_seq))
            if row is None:
                raise LookupError(
                    f"compensation not found: saga_id={saga_id!r} step_seq={step_seq}"
                )
            if row.status != "failed":
                raise StorageError(
                    f"cannot reset compensation that is not failed: "
                    f"saga_id={saga_id!r} step_seq={step_seq} status={row.status}",
                    details={"saga_id": saga_id, "step_seq": step_seq, "status": row.status},
                )
            row.status = "pending"
            saga = await session.get(Saga, saga_id)
            if saga is None:
                raise LookupError(f"saga {saga_id!r} not found")
            saga.status = "compensating"

    async def request_compensation(self, *, saga_id: str) -> int:
        async with self._session() as session, session.begin():
            saga = await session.get(Saga, saga_id)
            if saga is None:
                raise LookupError(f"saga {saga_id!r} not found")
            rows = (
                (
                    await session.execute(
                        select(Compensation).where(
                            Compensation.saga_id == saga_id,
                            Compensation.status == "failed",
                        )
                    )
                )
                .scalars()
                .all()
            )
            for row in rows:
                row.status = "pending"
            if rows:
                saga.status = "compensating"
            return len(rows)

    # ---------------- Interrupts + HITL run-status ----------------

    async def create_interrupt(
        self, *, run_id: str, kind: str, payload: dict[str, Any]
    ) -> InterruptRow:
        async with self._session() as session:
            row = Interrupt(
                id=str(uuid4()),
                run_id=run_id,
                kind=kind,
                payload_json=payload,
                status="pending",
                created_at=datetime.now(tz=UTC),
                resumed_at=None,
                resumed_with_json=None,
            )
            session.add(row)
            await session.commit()
            return InterruptRow.model_validate(row, from_attributes=True)

    async def get_pending_interrupt(self, *, run_id: str) -> InterruptRow | None:
        async with self._session() as session:
            result = await session.execute(
                select(Interrupt)
                .where(Interrupt.run_id == run_id, Interrupt.status == "pending")
                .order_by(Interrupt.created_at.desc())
                .limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return InterruptRow.model_validate(row, from_attributes=True)

    async def resume_interrupt(self, *, interrupt_id: str, resumed_with: dict[str, Any]) -> None:
        async with self._session() as session, session.begin():
            row = await session.get(Interrupt, interrupt_id)
            if row is None:
                raise LookupError(f"interrupt {interrupt_id!r} not found")
            row.resumed_at = datetime.now(tz=UTC)
            row.resumed_with_json = resumed_with
            row.status = "resumed"

    async def set_run_requires_action(self, *, run_id: str, expected_generation: int) -> bool:
        async with self._session() as session:
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(
                        Run.id == run_id,
                        Run.fencing_generation == expected_generation,
                        # Only transition from running — never resurrect a terminal run.
                        Run.status == RunStatus.running,
                    )
                    .values(status=RunStatus.requires_action)
                ),
            )
            await session.commit()
            return result.rowcount == 1

    async def set_run_queued(self, *, run_id: str, expected_generation: int) -> bool:
        async with self._session() as session, session.begin():
            return await self._set_run_queued_in_session(
                session, run_id=run_id, expected_generation=expected_generation
            )

    async def _set_run_queued_in_session(
        self, session: AsyncSession, *, run_id: str, expected_generation: int
    ) -> bool:
        """Fenced requires_action -> queued transition on an open transaction.

        Shared by ``set_run_queued`` and ``resume_interrupt_and_queue`` so the
        HITL resume can commit the requeue and the interrupt row together.

        The claimant is read BEFORE the UPDATE: PostgreSQL's ``RETURNING``
        yields post-update values, so ``RETURNING claimed_by_worker`` on an
        UPDATE that sets that column to NULL always returns None — it can
        neither identify the worker to clear nor report whether the row
        transitioned (same trap documented in ``complete_run``). Use
        ``rowcount`` for the transition signal instead.
        """
        run = await session.get(Run, run_id)
        worker_id = run.claimed_by_worker if run is not None else None
        result = cast(
            "CursorResult[Any]",
            await session.execute(
                update(Run)
                .where(
                    Run.id == run_id,
                    Run.fencing_generation == expected_generation,
                    # Only transition from requires_action — never resurrect
                    # a completed/failed run via this path.
                    Run.status == RunStatus.requires_action,
                )
                .values(
                    status=RunStatus.queued,
                    claimed_by_worker=None,
                    fencing_generation=Run.fencing_generation + 1,
                )
            ),
        )
        transitioned = result.rowcount == 1
        if transitioned and worker_id is not None:
            await session.execute(
                update(Worker)
                .where(Worker.id == worker_id, Worker.current_run_id == run_id)
                .values(current_run_id=None)
            )
        return transitioned

    async def resume_interrupt_and_queue(
        self,
        *,
        run_id: str,
        interrupt_id: str,
        expected_generation: int,
        resumed_with: dict[str, Any],
    ) -> bool:
        async with self._session() as session, session.begin():
            transitioned = await self._set_run_queued_in_session(
                session, run_id=run_id, expected_generation=expected_generation
            )
            if not transitioned:
                return False
            row = await session.get(Interrupt, interrupt_id)
            if row is None:
                raise LookupError(f"interrupt {interrupt_id!r} not found")
            row.resumed_at = datetime.now(tz=UTC)
            row.resumed_with_json = resumed_with
            row.status = "resumed"
            return True

    async def get_last_resumed_interrupt(self, *, run_id: str) -> InterruptRow | None:
        async with self._session() as session:
            result = await session.execute(
                select(Interrupt)
                .where(Interrupt.run_id == run_id, Interrupt.status == "resumed")
                .order_by(Interrupt.resumed_at.desc())
                .limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return InterruptRow.model_validate(row, from_attributes=True)

    async def count_interrupts(self, *, run_id: str) -> int:
        async with self._session() as session:
            result = await session.execute(
                select(func.count()).select_from(Interrupt).where(Interrupt.run_id == run_id)
            )
            return int(result.scalar_one())

    # ---------------- Retention ----------------

    async def purge_before(self, *, before: datetime, dry_run: bool = False) -> PurgeResult:
        async with self._session() as session:
            run_ids = list(
                (
                    await session.execute(
                        select(Run.id).where(
                            Run.status.in_(RUN_TERMINAL_STATUSES),
                            Run.finished_at < before,
                        )
                    )
                ).scalars()
            )
            if not run_ids:
                await session.rollback()
                return PurgeResult(
                    runs=0,
                    events=0,
                    steps=0,
                    checkpoints=0,
                    tool_invocations=0,
                    sagas=0,
                    compensations=0,
                    interrupts=0,
                )
            # Children-of-sagas first (FK: compensations.saga_id -> sagas.id),
            # then the run-scoped tables. All keyed off the run-id set.
            saga_ids = select(Saga.id).where(Saga.run_id.in_(run_ids))
            compensations = cast(
                "CursorResult[Any]",
                await session.execute(
                    delete(Compensation)
                    .where(Compensation.saga_id.in_(saga_ids))
                    .execution_options(synchronize_session=False)
                ),
            )
            sagas = cast(
                "CursorResult[Any]",
                await session.execute(
                    delete(Saga)
                    .where(Saga.run_id.in_(run_ids))
                    .execution_options(synchronize_session=False)
                ),
            )
            interrupts = cast(
                "CursorResult[Any]",
                await session.execute(
                    delete(Interrupt)
                    .where(Interrupt.run_id.in_(run_ids))
                    .execution_options(synchronize_session=False)
                ),
            )
            events = cast(
                "CursorResult[Any]",
                await session.execute(
                    delete(Event)
                    .where(Event.run_id.in_(run_ids))
                    .execution_options(synchronize_session=False)
                ),
            )
            checkpoints = cast(
                "CursorResult[Any]",
                await session.execute(
                    delete(Checkpoint)
                    .where(Checkpoint.run_id.in_(run_ids))
                    .execution_options(synchronize_session=False)
                ),
            )
            tool_invocations = cast(
                "CursorResult[Any]",
                await session.execute(
                    delete(ToolInvocation)
                    .where(ToolInvocation.run_id.in_(run_ids))
                    .execution_options(synchronize_session=False)
                ),
            )
            steps = cast(
                "CursorResult[Any]",
                await session.execute(
                    delete(Step)
                    .where(Step.run_id.in_(run_ids))
                    .execution_options(synchronize_session=False)
                ),
            )
            result = PurgeResult(
                runs=len(run_ids),
                events=events.rowcount or 0,
                steps=steps.rowcount or 0,
                checkpoints=checkpoints.rowcount or 0,
                tool_invocations=tool_invocations.rowcount or 0,
                sagas=sagas.rowcount or 0,
                compensations=compensations.rowcount or 0,
                interrupts=interrupts.rowcount or 0,
            )
            if dry_run:
                await session.rollback()
            else:
                await session.commit()
            return result

    async def delete_messages(self, *, thread_id: str, dry_run: bool = False) -> int:
        async with self._session() as session:
            thread = await session.get(Thread, thread_id)
            if thread is None:
                raise LookupError(f"thread {thread_id!r} not found")
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    delete(Message)
                    .where(Message.thread_id == thread_id)
                    .execution_options(synchronize_session=False)
                ),
            )
            count = result.rowcount or 0
            if dry_run:
                await session.rollback()
            else:
                await session.commit()
            return count

    # ---------------- Workers ----------------

    async def register_worker(self, *, id: str, hostname: str, pid: int) -> int:
        async with self._session() as session:
            existing = await session.get(Worker, id)
            # DB-side now() for the initial heartbeat (D3): a worker whose
            # host clock is behind the DB must not look stale to
            # find_stale_workers before its first real heartbeat lands.
            db_now = cast(datetime, await session.scalar(select(func.now())))
            if existing is not None:
                existing.hostname = hostname
                existing.pid = pid
                existing.last_heartbeat_at = db_now
                existing.status = "running"
                generation = existing.fencing_generation
            else:
                generation = 0
                session.add(
                    Worker(
                        id=id,
                        hostname=hostname,
                        pid=pid,
                        started_at=datetime.now(tz=UTC),
                        last_heartbeat_at=db_now,
                        status="running",
                        fencing_generation=generation,
                        current_run_id=None,
                    )
                )
            await session.commit()
            return generation

    async def heartbeat_worker(self, *, worker_id: str) -> bool:
        async with self._session() as session:
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Worker)
                    .where(Worker.id == worker_id)
                    # ``status`` is restored alongside the timestamp so a worker
                    # that was falsely reaped (a stall past HEARTBEAT_TIMEOUT_S —
                    # blocking call on the loop, GC pause, DB latency spike) can
                    # recover. Without this it stays 'dead' forever and
                    # claim_next_queued_run's status guard silently refuses every
                    # claim for the life of the process.
                    .values(last_heartbeat_at=func.now(), status="running")
                ),
            )
            await session.commit()
            return result.rowcount == 1

    async def mark_worker_dead(self, *, worker_id: str) -> None:
        async with self._session() as session:
            await session.execute(
                update(Worker)
                .where(Worker.id == worker_id)
                .values(status="dead", current_run_id=None)
            )
            await session.commit()

    async def list_workers(self) -> list[WorkerRow]:
        async with self._session() as session:
            rows = (
                (await session.execute(select(Worker).order_by(Worker.started_at))).scalars().all()
            )
            return [WorkerRow.model_validate(r, from_attributes=True) for r in rows]

    async def find_stale_workers(self, *, heartbeat_timeout_s: float = 30.0) -> list[WorkerRow]:
        cutoff = text("now() - make_interval(secs => :timeout_s)").bindparams(
            bindparam("timeout_s", value=heartbeat_timeout_s)
        )
        async with self._session() as session:
            result = await session.execute(
                select(Worker)
                .where(
                    Worker.status == "running",
                    Worker.last_heartbeat_at.is_not(None),
                    Worker.last_heartbeat_at < cutoff,
                )
                .order_by(Worker.last_heartbeat_at.asc())
            )
            return [
                WorkerRow.model_validate(r, from_attributes=True) for r in result.scalars().all()
            ]

    async def kill_worker(self, *, worker_id: str) -> int:
        async with self._session() as session, session.begin():
            worker = (
                await session.execute(
                    select(Worker).where(Worker.id == worker_id).with_for_update()
                )
            ).scalar_one_or_none()
            if worker is None:
                raise LookupError(f"worker {worker_id!r} not found")
            # The FOR UPDATE above serializes this kill against a concurrent
            # claim_next_queued_run (which FOR UPDATEs the same worker row via
            # its worker_ok CTE): the run set below is read only after any
            # in-flight claim has committed, so a run claimed concurrently is
            # reclaimed here rather than left executing on a "dead" worker (D2).
            worker.status = "dead"
            worker.fencing_generation = worker.fencing_generation + 1
            worker.current_run_id = None
            rows = (
                (
                    await session.execute(
                        select(Run).where(
                            Run.claimed_by_worker == worker_id,
                            Run.status.in_(RUN_NON_TERMINAL_STATUSES),
                        )
                    )
                )
                .scalars()
                .all()
            )
            for run in rows:
                run.status = RunStatus.queued
                run.fencing_generation = run.fencing_generation + 1
                run.claimed_by_worker = None
            return len(rows)

    # ---------------- Policies ----------------

    async def list_policies(self, *, enabled_only: bool = True) -> list[PolicyRow]:
        async with self._session() as session:
            query = select(Policy).order_by(Policy.name.asc())
            if enabled_only:
                query = query.where(Policy.enabled.is_(True))
            rows = (await session.execute(query)).scalars().all()
            return [PolicyRow.model_validate(r, from_attributes=True) for r in rows]

    async def get_policy(self, *, name: str) -> PolicyRow | None:
        async with self._session() as session:
            row = (
                await session.execute(select(Policy).where(Policy.name == name))
            ).scalar_one_or_none()
            if row is None:
                return None
            return PolicyRow.model_validate(row, from_attributes=True)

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
        async with self._session() as session:
            now = datetime.now(tz=UTC)
            row = Policy(
                id=id,
                name=name,
                engine=engine,
                source=source,
                enabled=enabled,
                description=description,
                created_at=now,
                updated_at=now,
            )
            session.add(row)
            session.add(
                PolicyRevision(
                    id=str(uuid4()),
                    policy_id=id,
                    revision=1,
                    actor=actor,
                    source=source,
                    enabled=enabled,
                    change="created",
                    created_at=now,
                )
            )
            try:
                await session.commit()
            except IntegrityError as exc:
                raise StorageError(
                    f"create_policy failed: a policy named {name!r} already exists",
                    details={"cause": str(exc.orig)},
                ) from exc
            return PolicyRow.model_validate(row, from_attributes=True)

    async def update_policy(
        self,
        *,
        name: str,
        source: str,
        enabled: bool,
        description: str | None,
        actor: str,
    ) -> PolicyRow:
        async with self._session() as session:
            row = (
                await session.execute(select(Policy).where(Policy.name == name))
            ).scalar_one_or_none()
            if row is None:
                raise LookupError(f"policy {name!r} not found")
            next_revision = (
                int(
                    (
                        await session.execute(
                            select(func.coalesce(func.max(PolicyRevision.revision), 0)).where(
                                PolicyRevision.policy_id == row.id
                            )
                        )
                    ).scalar_one()
                )
                + 1
            )
            now = datetime.now(tz=UTC)
            row.source = source
            row.enabled = enabled
            row.description = description
            row.updated_at = now
            session.add(
                PolicyRevision(
                    id=str(uuid4()),
                    policy_id=row.id,
                    revision=next_revision,
                    actor=actor,
                    source=source,
                    enabled=enabled,
                    change="updated",
                    created_at=now,
                )
            )
            await session.commit()
            return PolicyRow.model_validate(row, from_attributes=True)

    async def delete_policy(self, *, name: str, actor: str) -> None:
        async with self._session() as session:
            row = (
                await session.execute(select(Policy).where(Policy.name == name))
            ).scalar_one_or_none()
            if row is None:
                raise LookupError(f"policy {name!r} not found")
            next_revision = (
                int(
                    (
                        await session.execute(
                            select(func.coalesce(func.max(PolicyRevision.revision), 0)).where(
                                PolicyRevision.policy_id == row.id
                            )
                        )
                    ).scalar_one()
                )
                + 1
            )
            session.add(
                PolicyRevision(
                    id=str(uuid4()),
                    policy_id=row.id,
                    revision=next_revision,
                    actor=actor,
                    source=row.source,
                    enabled=row.enabled,
                    change="deleted",
                    created_at=datetime.now(tz=UTC),
                )
            )
            await session.delete(row)
            await session.commit()

    async def list_policy_revisions(self, *, policy_id: str) -> list[PolicyRevisionRow]:
        async with self._session() as session:
            rows = (
                (
                    await session.execute(
                        select(PolicyRevision)
                        .where(PolicyRevision.policy_id == policy_id)
                        .order_by(PolicyRevision.revision.asc())
                    )
                )
                .scalars()
                .all()
            )
            return [PolicyRevisionRow.model_validate(r, from_attributes=True) for r in rows]

    # ---------------- Coordinator lease / leader election (D1) ----------------

    async def acquire_coordinator_lease(self, *, stop: asyncio.Event) -> AsyncIterator[bool]:
        """Elect a single leader via a session-level Postgres advisory lock.

        Holds a dedicated connection (never returned to the pool) for the
        lease's lifetime. ``pg_try_advisory_lock`` succeeds for exactly one
        session at a time, so among N coordinator instances exactly one
        yields ``True``; the rest yield ``False`` on a poll tick and take
        over when the leader's session drops (crash, kill, or partition) —
        Postgres releases session locks with the connection, so failover is
        automatic with no TTL / lease-renewal races.

        Yields once per ``COORDINATOR_POLL_S`` tick for the lease's whole
        lifetime — including while leading, where each tick re-validates that
        the session still holds the lock. Consumers must therefore treat every
        yield as "am I leader right now?" and do one unit of work per tick,
        not block inside a single ``True`` (see ``run_reaper_when_leader``).
        A leader that stopped re-checking could not observe its own connection
        dropping, so it would keep acting as leader while a standby took over.

        The key ``hashtext('impost:coordinator')`` is a global constant;
        a future multi-tenant instance must namespace it (design doc 4.2,
        open question 4).
        """
        if self._engine is None:
            raise RuntimeError("PostgresStorage not initialized")
        conn: AsyncConnection | None = None
        held = False
        try:
            while not stop.is_set():
                try:
                    if conn is None:
                        # Inside the guard: a coordinator polling while
                        # Postgres restarts must retry, not die. With the
                        # connect() outside, a transient outage propagated out
                        # of this generator and killed the standby — the
                        # opposite of the hot-standby behaviour promised above.
                        conn = await self._engine.connect()
                        held = False
                    if held:
                        # Already leader: re-validate the session still holds
                        # the lock rather than assuming it. Postgres releases
                        # session advisory locks with the connection, so a
                        # dropped connection silently hands leadership to a
                        # standby; without this probe the old leader would
                        # keep reaping forever and the "single leader"
                        # guarantee would not hold.
                        await conn.execute(text("SELECT 1"))
                        acquired = True
                    else:
                        acquired = cast(
                            bool,
                            (
                                await conn.execute(
                                    text(
                                        "SELECT pg_try_advisory_lock("
                                        "hashtext('impost:coordinator'))"
                                    )
                                )
                            ).scalar(),
                        )
                except Exception:  # noqa: BLE001
                    # The dedicated connection died (server restart, LB idle
                    # timeout, partition) or could not be established. Drop it
                    # and retry on a fresh connection next loop. If we were the
                    # leader, the lock went with the connection — fall back to
                    # standby so we re-acquire explicitly rather than assuming.
                    _LOG.warning("coordinator_lease_connection_dropped", was_leader=held)
                    if conn is not None:
                        with contextlib.suppress(Exception):
                            await conn.close()
                    conn = None
                    held = False
                    yield False
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop.wait(), timeout=COORDINATOR_POLL_S)
                    continue
                held = acquired
                yield acquired
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=COORDINATOR_POLL_S)
        finally:
            if conn is not None:
                # Connection may already be dead — best-effort release.
                with contextlib.suppress(Exception):
                    await conn.execute(
                        text("SELECT pg_advisory_unlock(hashtext('impost:coordinator'))")
                    )
                with contextlib.suppress(Exception):
                    await conn.close()

    # ---------------- Scheduler wake-up signal ----------------

    async def listen_for_run_enqueued(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        """Yield run IDs as ``runs_queued`` NOTIFY arrivals are received.

        Holds a dedicated asyncpg connection for LISTEN — NOT a short pool
        checkout, since LISTEN state lives on the connection across queries.
        The trigger added by migration 0002 fires NOTIFY 'runs_queued' with
        ``NEW.id`` as payload on every INSERT to runs where status='queued',
        so the iterator wakes the claim loop within milliseconds of an
        enqueue.

        The iterator exits when ``stop.set()``. The raw connection is
        released + the listener detached in a finally block — even on
        cancellation. Behavioural verification waits on F-tranche e2e tests
        with a real Postgres testcontainer; the code path is unit-tested
        only via the Protocol signature (SQLite covers the polling
        fallback).
        """
        if self._engine is None:
            raise RuntimeError("PostgresStorage not initialized")

        # Get the raw asyncpg connection for LISTEN — SQLAlchemy wraps it.
        raw_conn = await self._engine.raw_connection()
        # Bounded queue: a NOTIFY storm that outpaces the claim loop can't
        # grow memory without bound. Dropped payloads are recoverable —
        # claim_next drains ALL queued runs on each wake, so the next
        # notification re-discovers any rows whose payload we dropped.
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=_NOTIFY_QUEUE_MAXSIZE)

        def _on_notify(_connection: Any, _pid: int, _channel: str, payload: str) -> None:
            # asyncpg invokes this from its listener loop; enqueue without
            # blocking. On overflow we drop the payload — see queue comment.
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(payload)

        # SQLAlchemy 2.x async raw_connection exposes the actual asyncpg
        # connection via ``.driver_connection``. If that path moves in a
        # future SQLAlchemy release the iterator will fail loudly — better
        # than silent fallback. Typed Any because the asyncpg API is not
        # statically declared on the SQLAlchemy proxy.
        asyncpg_conn: Any = raw_conn.driver_connection
        if asyncpg_conn is None:
            raw_conn.close()
            raise RuntimeError(
                "PostgresStorage.listen_for_run_enqueued requires asyncpg "
                "driver — raw connection has no driver_connection"
            )
        try:
            await asyncpg_conn.add_listener("runs_queued", _on_notify)
            try:
                while not stop.is_set():
                    # Race: queue.get() vs stop.wait() — wake on whichever fires.
                    get_task: asyncio.Task[str] = asyncio.create_task(queue.get())
                    stop_task: asyncio.Task[bool] = asyncio.create_task(stop.wait())
                    done, pending = await asyncio.wait(
                        {get_task, stop_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for t in pending:
                        t.cancel()
                    # Await cancelled tasks so their CancelledError is consumed
                    # here — otherwise asyncio logs "Task was destroyed but
                    # it is pending!" warnings under cancellation pressure.
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    if stop_task in done:
                        break
                    if get_task in done:
                        yield get_task.result()
            finally:
                try:
                    await asyncpg_conn.remove_listener("runs_queued", _on_notify)
                except Exception:  # noqa: BLE001
                    _LOG.warning("notify_remove_listener_failed")
        finally:
            # raw_connection().close() returns the proxied connection to the
            # pool — it's a synchronous call on the PoolProxiedConnection.
            raw_conn.close()

    async def listen_for_run_events(
        self, *, run_id: str, stop: asyncio.Event
    ) -> AsyncIterator[str]:
        """Yield on new events for a run via the ``runs_events_<run_id>`` NOTIFY channel.

        Same dedicated-connection LISTEN pattern as ``listen_for_run_enqueued``,
        but on the per-run ``runs_events_<uuid>`` channel fired by migration
        0007's trigger on every INSERT to ``events`` — so the SSE endpoint
        wakes within ms of a new event instead of polling ``read_events``.

        ALSO yields a sentinel ('') after ``_NOTIFY_IDLE_WAKE_S`` of silence.
        A pure NOTIFY block would hang a stream for a run that is already
        terminal and will never notify again; the sentinel lets the SSE
        generator re-check run status and close.

        The iterator exits when ``stop.set()``. The raw connection is released
        + the listener detached in a finally block — even on cancellation.
        """
        if self._engine is None:
            raise RuntimeError("PostgresStorage not initialized")

        raw_conn = await self._engine.raw_connection()
        channel = f"runs_events_{run_id}"
        # Bounded queue — same rationale as listen_for_run_enqueued: dropped
        # payloads are recoverable because the SSE generator re-reads the whole
        # event log from its cursor on every wake.
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=_NOTIFY_QUEUE_MAXSIZE)

        def _on_notify(_connection: Any, _pid: int, _channel: str, payload: str) -> None:
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(payload)

        asyncpg_conn: Any = raw_conn.driver_connection
        if asyncpg_conn is None:
            raw_conn.close()
            raise RuntimeError(
                "PostgresStorage.listen_for_run_events requires asyncpg "
                "driver — raw connection has no driver_connection"
            )
        try:
            await asyncpg_conn.add_listener(channel, _on_notify)
            try:
                while not stop.is_set():
                    get_task: asyncio.Task[str] = asyncio.create_task(queue.get())
                    stop_task: asyncio.Task[bool] = asyncio.create_task(stop.wait())
                    wake_task: asyncio.Task[None] = asyncio.create_task(
                        asyncio.sleep(_NOTIFY_IDLE_WAKE_S)
                    )
                    done, pending = await asyncio.wait(
                        {get_task, stop_task, wake_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for t in pending:
                        t.cancel()
                    # Await cancelled tasks so their CancelledError is consumed
                    # here — otherwise asyncio logs "Task was destroyed but it
                    # is pending!" warnings under cancellation pressure.
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    if stop_task in done:
                        break
                    if get_task in done:
                        yield get_task.result()
                    else:
                        yield ""  # idle wake — caller re-checks run status
            finally:
                try:
                    await asyncpg_conn.remove_listener(channel, _on_notify)
                except Exception:  # noqa: BLE001
                    _LOG.warning("notify_remove_listener_failed")
        finally:
            raw_conn.close()

    async def listen_for_policy_changes(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        """LISTEN on the global ``policies_changed`` channel (migration 0009).

        One global channel rather than the per-run channels used elsewhere:
        every API and worker process caches the whole compiled set, so every
        host cares about every change.
        """
        if self._engine is None:
            raise RuntimeError("PostgresStorage not initialized")
        raw_conn = await self._engine.raw_connection()
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=_NOTIFY_QUEUE_MAXSIZE)

        def _on_notify(_conn: Any, _pid: int, _channel: str, payload: str) -> None:
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(payload)

        asyncpg_conn: Any = raw_conn.driver_connection
        if asyncpg_conn is None:
            raw_conn.close()
            raise RuntimeError(
                "PostgresStorage.listen_for_policy_changes requires asyncpg "
                "driver — raw connection has no driver_connection"
            )
        try:
            await asyncpg_conn.add_listener("policies_changed", _on_notify)
            try:
                while not stop.is_set():
                    get_task: asyncio.Task[str] = asyncio.create_task(queue.get())
                    stop_task: asyncio.Task[bool] = asyncio.create_task(stop.wait())
                    done, pending = await asyncio.wait(
                        {get_task, stop_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for t in pending:
                        t.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    if stop_task in done:
                        break
                    if get_task in done:
                        yield get_task.result()
            finally:
                try:
                    await asyncpg_conn.remove_listener("policies_changed", _on_notify)
                except Exception:  # noqa: BLE001
                    _LOG.warning("notify_remove_listener_failed")
        finally:
            raw_conn.close()
