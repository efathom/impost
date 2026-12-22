"""SQLiteStorage — dev/test backend implementing IStorage (impost A4)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import uuid4

from sqlalchemy import delete, event, func, select, text, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from impost.errors import FencingViolation, StorageError
from impost.storage.models import (
    Agent,
    Base,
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

# Coordinator lease tick. SQLite is always the leader, but the lease contract
# is one yield per tick so consumers can do one unit of work per tick; mirrors
# PostgresStorage.COORDINATOR_POLL_S.
COORDINATOR_POLL_S = 1.0

# SSE event-stream poll cadence for the SQLite backend (dev/test). Keeps the
# historical ``api/routes/events._POLL_INTERVAL_S`` behaviour — 50ms — so
# SQLite stream latency is unchanged; Postgres uses NOTIFY instead.
_EVENTS_POLL_INTERVAL_S = 0.05

# Default poison-pill reclaim limit (mirrors PostgresStorage).
DEFAULT_MAX_RECLAIMS = 5

# Policy-change poll cadence for SQLite. The admin CLI is a separate process
# from the server, so even single-process deployments need this tick to notice
# an edit.
_POLICY_POLL_INTERVAL_S = 1.0


class SQLiteStorage:
    """SQLite-backed storage. Single-writer. For dev + tests only."""

    def __init__(self, dsn: str) -> None:
        if dsn.startswith("sqlite://"):
            self._dsn = "sqlite+aiosqlite://" + dsn[len("sqlite://") :]
        elif dsn.startswith("sqlite+"):
            self._dsn = dsn
        else:
            self._dsn = f"sqlite+aiosqlite:///{dsn}"
        self._engine: AsyncEngine | None = None
        self._sessionmaker: async_sessionmaker[AsyncSession] | None = None
        self._lock = asyncio.Lock()

    async def initialize(self) -> None:
        if self._engine is not None:
            return
        self._engine = create_async_engine(self._dsn, future=True)
        is_memory = ":memory:" in self._dsn

        # SQLite defaults FK enforcement OFF; turn it on per-connection so dev
        # behavior matches production Postgres, and enable WAL + busy_timeout on
        # file-backed DBs so multi-connection/admin CLI access doesn't fail with
        # "database is locked".
        @event.listens_for(self._engine.sync_engine, "connect")
        def _enable_sqlite_fks(dbapi_connection: Any, _connection_record: Any) -> None:
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA busy_timeout=5000")
            if not is_memory:
                cursor.execute("PRAGMA journal_mode=WAL")
            cursor.close()

        async with self._engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        self._sessionmaker = async_sessionmaker(self._engine, expire_on_commit=False)

    async def close(self) -> None:
        if self._engine is not None:
            await self._engine.dispose()
            self._engine = None
        self._sessionmaker = None

    def _session(self) -> AsyncSession:
        if self._sessionmaker is None:
            raise RuntimeError("SQLiteStorage not initialized")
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
        async with self._lock, self._session() as session:
            row = Agent(
                id=id,
                name=name,
                entry_point=entry_point,
                version=version,
                config_path=config_path,
                registered_at=datetime.now(tz=UTC),
            )
            session.add(row)
            try:
                await session.commit()
            except IntegrityError as exc:
                raise StorageError(
                    f"create_agent failed: conflict on id={id!r} or ({name!r}, {version!r})",
                    details={"cause": str(exc.orig)},
                ) from exc
            return AgentRow.model_validate(row, from_attributes=True)

    async def get_agent(self, agent_id: str) -> AgentRow | None:
        async with self._session() as session:
            row = await session.get(Agent, agent_id)
            if row is None:
                return None
            return AgentRow.model_validate(row, from_attributes=True)

    async def list_agents(self) -> list[AgentRow]:
        async with self._session() as session:
            result = await session.execute(
                select(Agent).where(Agent.deleted_at.is_(None)).order_by(Agent.registered_at.asc())
            )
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
        async with self._lock, self._session() as session:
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
            try:
                await session.commit()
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

    async def _get_run_by_idempotency_key(
        self, thread_id: str, idempotency_key: str
    ) -> RunRow | None:
        async with self._session() as session:
            result = await session.execute(
                select(Run).where(
                    Run.thread_id == thread_id,
                    Run.idempotency_key == idempotency_key,
                )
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
        enforce_single_in_flight: bool = False,
    ) -> RunRow:
        if idempotency_key == "":
            raise StorageError("idempotency_key must not be empty")
        if idempotency_key is not None:
            existing = await self._get_run_by_idempotency_key(thread_id, idempotency_key)
            if existing is not None:
                return existing
        async with self._lock, self._session() as session:
            if enforce_single_in_flight:
                in_flight = (
                    await session.execute(
                        select(Run)
                        .where(
                            Run.thread_id == thread_id,
                            Run.status.in_(RUN_NON_TERMINAL_STATUSES),
                        )
                        .order_by(Run.created_at.asc())
                        .limit(1)
                    )
                ).scalar_one_or_none()
                if in_flight is not None:
                    raise StorageError(
                        "run already in flight on this thread",
                        details={
                            "code": "run_in_progress",
                            "current_run_id": in_flight.id,
                            "status": in_flight.status,
                        },
                    )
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
                reclaim_count=0,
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
                    winner = await self._get_run_by_idempotency_key(thread_id, idempotency_key)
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
        # App-time is fine here: SQLite is single-process, so there is no
        # cross-host clock skew (see docs/design/4.2-multi-host-workers.md).
        async with self._lock, self._session() as session:
            worker = await session.get(Worker, worker_id)
            if (
                worker is None
                or worker.status != "running"
                or worker.fencing_generation != expected_generation
            ):
                return None  # missing / dead / fenced worker — refuse the claim
            result = await session.execute(
                select(Run)
                .where(Run.status == RunStatus.queued)
                .order_by(Run.created_at.asc())
                .limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            now = datetime.now(tz=UTC)
            row.status = RunStatus.running
            row.fencing_generation = row.fencing_generation + 1
            row.claimed_by_worker = worker_id
            row.claimed_at = now
            row.last_heartbeat_at = now
            row.started_at = now
            worker.current_run_id = row.id
            await session.commit()
            return RunRow.model_validate(row, from_attributes=True)

    async def ping(self) -> None:
        """Cheap connectivity check (`SELECT 1`) for readiness probes."""
        async with self._session() as session:
            await session.execute(text("SELECT 1"))

    async def heartbeat_run(self, *, run_id: str, expected_generation: int) -> bool:
        async with self._lock, self._session() as session:
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(
                        Run.id == run_id,
                        Run.fencing_generation == expected_generation,
                        Run.status == RunStatus.running,
                    )
                    .values(last_heartbeat_at=datetime.now(tz=UTC))
                ),
            )
            await session.commit()
            return result.rowcount == 1

    async def complete_run(
        self, *, run_id: str, expected_generation: int, result: dict[str, Any]
    ) -> bool:
        async with self._lock, self._session() as session:
            r = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(
                        Run.id == run_id,
                        Run.fencing_generation == expected_generation,
                        Run.status == RunStatus.running,
                    )
                    .values(
                        status=RunStatus.completed,
                        result_json=result,
                        finished_at=datetime.now(tz=UTC),
                        claimed_by_worker=None,
                    )
                ),
            )
            if r.rowcount == 1:
                await session.execute(
                    update(Worker)
                    .where(Worker.current_run_id == run_id)
                    .values(current_run_id=None)
                )
            await session.commit()
            return r.rowcount == 1

    async def fail_run(
        self, *, run_id: str, expected_generation: int, error: dict[str, Any]
    ) -> bool:
        async with self._lock, self._session() as session:
            r = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(
                        Run.id == run_id,
                        Run.fencing_generation == expected_generation,
                        Run.status == RunStatus.running,
                    )
                    .values(
                        status=RunStatus.failed,
                        error_json=error,
                        finished_at=datetime.now(tz=UTC),
                        claimed_by_worker=None,
                    )
                ),
            )
            if r.rowcount == 1:
                await session.execute(
                    update(Worker)
                    .where(Worker.current_run_id == run_id)
                    .values(current_run_id=None)
                )
            await session.commit()
            return r.rowcount == 1

    async def find_stale_runs(self, *, heartbeat_timeout_s: float = 30.0) -> list[RunRow]:
        # App-time: single-process SQLite, no cross-host skew (the Postgres
        # backend uses DB-side now() instead; see design doc 4.2).
        cutoff = datetime.now(tz=UTC) - timedelta(seconds=heartbeat_timeout_s)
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

    async def reclaim_run(self, *, run_id: str, max_reclaims: int | None = None) -> None:
        cap = DEFAULT_MAX_RECLAIMS if max_reclaims is None else max_reclaims
        async with self._lock, self._session() as session:
            run = await session.get(Run, run_id)
            if run is None:
                raise LookupError(f"run {run_id!r} not found; cannot reclaim")
            if run.status != RunStatus.running:
                # The run transitioned to a terminal state between the scan and
                # this call (worker completed/failed it concurrently). Idempotent
                # no-op rather than resurrecting a finished run.
                return
            run.reclaim_count = run.reclaim_count + 1
            run.fencing_generation = run.fencing_generation + 1
            run.claimed_by_worker = None
            if cap > 0 and run.reclaim_count >= cap:
                run.status = RunStatus.failed
                run.error_json = {
                    "type": "MaxReclaimsExceeded",
                    "message": (
                        f"run was reclaimed {run.reclaim_count} times "
                        f"(limit {cap}); failing poison-pill run"
                    ),
                }
                run.finished_at = datetime.now(tz=UTC)
            else:
                run.status = RunStatus.queued
            await session.execute(
                update(Worker).where(Worker.current_run_id == run_id).values(current_run_id=None)
            )
            await session.commit()

    async def cancel_run(self, *, run_id: str) -> bool:
        """Force-cancel a non-terminal run via a single status-guarded UPDATE.

        Returns True if the row transitioned; False if the run was already in
        a terminal state. Raises LookupError if the run_id is unknown.

        The status guard (``status NOT IN terminal``) closes the TOCTOU window
        that read-then-write would otherwise expose against a concurrent
        complete_run / fail_run on Postgres READ COMMITTED.
        """
        async with self._lock, self._session() as session:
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
            await session.commit()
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
        expected_generation: int | None = None,
    ) -> StepRow:
        async with self._lock, self._session() as session:
            if expected_generation is not None:
                gen = (
                    await session.execute(select(Run.fencing_generation).where(Run.id == run_id))
                ).scalar_one_or_none()
                if gen is None:
                    raise StorageError(f"run {run_id!r} not found")
                if gen != expected_generation:
                    raise FencingViolation(
                        f"start_step fenced out for run {run_id!r}: "
                        f"expected gen={expected_generation}, actual gen={gen}"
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
            try:
                await session.commit()
            except IntegrityError as exc:
                raise StorageError(
                    f"start_step failed for run_id={run_id!r}",
                    details={"cause": str(exc.orig)},
                ) from exc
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

    async def get_completed_step_at_position(self, *, run_id: str, position: int) -> StepRow | None:
        """Return the 1-indexed Nth completed step for ``run_id`` ordered by seq ASC."""
        if position < 1:
            return None
        async with self._session() as session:
            result = await session.execute(
                select(Step)
                .where(Step.run_id == run_id, Step.status == "completed")
                .order_by(Step.seq.asc())
                .offset(position - 1)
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

    async def append_event(
        self,
        *,
        run_id: str,
        kind: str,
        payload: dict[str, Any],
        expected_generation: int | None = None,
    ) -> EventRow:
        async with self._lock, self._session() as session:
            if expected_generation is not None:
                gen = (
                    await session.execute(select(Run.fencing_generation).where(Run.id == run_id))
                ).scalar_one_or_none()
                if gen is None:
                    raise StorageError(f"run {run_id!r} not found")
                if gen != expected_generation:
                    raise FencingViolation(
                        f"append_event fenced out for run {run_id!r}: "
                        f"expected gen={expected_generation}, actual gen={gen}"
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
            try:
                await session.commit()
            except IntegrityError as exc:
                raise StorageError(
                    f"append_event failed for run_id={run_id!r}",
                    details={"cause": str(exc.orig)},
                ) from exc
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
        async with self._lock, self._session() as session:
            run = await session.get(Run, run_id)
            if run is None:
                raise LookupError(f"run {run_id!r} not found; cannot write checkpoint")
            if run.fencing_generation != expected_generation or run.status in RUN_TERMINAL_STATUSES:
                return None  # caller has been reclaimed or run already terminated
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
            await session.commit()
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
        enforce_single_in_flight: bool = False,
    ) -> RunRow:
        """Clone a run from a checkpoint with the step ledger pre-populated.

        Events are NOT cloned — see ``IStorage.replay_from_checkpoint`` for the
        rationale. The cloned run emits its own events as the worker replays
        the agent loop; SSE viewers attached to the new run get a fresh stream.
        """
        async with self._lock, self._session() as session:
            # 1) Load checkpoint + verify ownership.
            checkpoint = await session.get(Checkpoint, checkpoint_id)
            if checkpoint is None:
                raise LookupError(f"checkpoint {checkpoint_id!r} not found")
            if checkpoint.run_id != source_run_id:
                raise StorageError(
                    f"checkpoint {checkpoint_id!r} does not belong to run {source_run_id!r}",
                    details={
                        "checkpoint_id": checkpoint_id,
                        "expected_run_id": source_run_id,
                    },
                )

            # 2) Load source run for thread / agent / pin / input.
            source = await session.get(Run, source_run_id)
            if source is None:
                raise LookupError(f"run {source_run_id!r} not found; cannot replay")

            if enforce_single_in_flight:
                in_flight = (
                    await session.execute(
                        select(Run)
                        .where(
                            Run.thread_id == source.thread_id,
                            Run.status.in_(RUN_NON_TERMINAL_STATUSES),
                        )
                        .order_by(Run.created_at.asc())
                        .limit(1)
                    )
                ).scalar_one_or_none()
                if in_flight is not None:
                    raise StorageError(
                        "run already in flight on this thread",
                        details={
                            "code": "run_in_progress",
                            "current_run_id": in_flight.id,
                            "status": in_flight.status,
                        },
                    )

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

            # 4b) Clone ToolInvocation rows up to after_step_seq, re-keying
            # idempotency_key from `{source_run_id}:...` to `{new_run_id}:...`
            # so replayed runs short-circuit cached side-effecting tools instead
            # of re-executing them live.
            inv_result = await session.execute(
                select(ToolInvocation).where(
                    ToolInvocation.run_id == source_run_id,
                    ToolInvocation.step_seq <= after_step_seq,
                )
            )
            prefix = f"{source_run_id}:"
            for src_inv in inv_result.scalars().all():
                if src_inv.idempotency_key.startswith(prefix):
                    cloned_key = f"{new_run_id}:{src_inv.idempotency_key[len(prefix) :]}"
                else:
                    cloned_key = f"{new_run_id}:{src_inv.args_hash}"
                session.add(
                    ToolInvocation(
                        idempotency_key=cloned_key,
                        run_id=new_run_id,
                        step_seq=src_inv.step_seq,
                        tool_name=src_inv.tool_name,
                        args_hash=src_inv.args_hash,
                        result_json=src_inv.result_json,
                        created_at=src_inv.created_at,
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

            await session.commit()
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
        async with self._lock, self._session() as session:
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
            await session.commit()

    # ---------------- Sagas + compensations ----------------

    async def get_or_create_saga(self, *, run_id: str) -> SagaRow:
        async with self._lock, self._session() as session:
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
            await session.commit()
            return SagaRow.model_validate(new_row, from_attributes=True)

    async def get_saga_for_run(self, *, run_id: str) -> SagaRow | None:
        async with self._session() as session:
            result = await session.execute(select(Saga).where(Saga.run_id == run_id).limit(1))
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return SagaRow.model_validate(row, from_attributes=True)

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
        async with self._lock, self._session() as session:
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
            await session.commit()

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
        async with self._lock, self._session() as session:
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
        async with self._lock, self._session() as session:
            row = await session.get(Compensation, (saga_id, step_seq))
            if row is None:
                raise LookupError(
                    f"compensation not found: saga_id={saga_id!r} step_seq={step_seq}"
                )
            row.status = status
            await session.commit()

    async def set_saga_status(self, *, saga_id: str, status: str) -> None:
        async with self._lock, self._session() as session:
            row = await session.get(Saga, saga_id)
            if row is None:
                raise LookupError(f"saga {saga_id!r} not found")
            row.status = status
            row.updated_at = datetime.now(tz=UTC)
            await session.commit()

    async def list_sagas(self, *, status: str | None = None, limit: int = 100) -> list[SagaRow]:
        limit = max(1, min(limit, 1000))
        async with self._session() as session:
            stmt = select(Saga)
            if status is not None:
                stmt = stmt.where(Saga.status == status)
            rows = (
                (await session.execute(stmt.order_by(Saga.created_at.desc()).limit(limit)))
                .scalars()
                .all()
            )
            return [SagaRow.model_validate(r, from_attributes=True) for r in rows]

    async def find_stuck_compensating_sagas(self, *, stale_after_s: float = 120.0) -> list[SagaRow]:
        cutoff = (datetime.now(tz=UTC) - timedelta(seconds=stale_after_s)).replace(tzinfo=None)
        async with self._session() as session:
            rows = (
                (
                    await session.execute(
                        select(Saga).where(
                            Saga.status == "compensating",
                            func.coalesce(Saga.updated_at, Saga.created_at) < cutoff,
                        )
                    )
                )
                .scalars()
                .all()
            )
            return [SagaRow.model_validate(r, from_attributes=True) for r in rows]

    async def reset_stale_in_progress_compensations(self, *, saga_id: str) -> int:
        async with self._lock, self._session() as session:
            res = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Compensation)
                    .where(
                        Compensation.saga_id == saga_id,
                        Compensation.status == "in_progress",
                    )
                    .values(status="pending")
                ),
            )
            await session.commit()
            return res.rowcount or 0

    async def find_expired_interrupt_runs(self, *, interrupt_timeout_s: float) -> list[RunRow]:
        cutoff = (datetime.now(tz=UTC) - timedelta(seconds=interrupt_timeout_s)).replace(
            tzinfo=None
        )
        async with self._session() as session:
            subq = (
                select(Interrupt.run_id)
                .where(Interrupt.status == "pending", Interrupt.created_at < cutoff)
                .distinct()
            )
            rows = (
                (
                    await session.execute(
                        select(Run).where(
                            Run.status == RunStatus.requires_action,
                            Run.id.in_(subq),
                        )
                    )
                )
                .scalars()
                .all()
            )
            return [RunRow.model_validate(r, from_attributes=True) for r in rows]

    async def reset_compensation(self, *, saga_id: str, step_seq: int) -> None:
        async with self._lock, self._session() as session:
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
            saga.updated_at = datetime.now(tz=UTC)
            await session.commit()

    async def request_compensation(self, *, saga_id: str) -> int:
        async with self._lock, self._session() as session:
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
                saga.updated_at = datetime.now(tz=UTC)
            await session.commit()
            return len(rows)

    # ---------------- Interrupts + HITL run-status ----------------

    async def create_interrupt(
        self,
        *,
        run_id: str,
        kind: str,
        payload: dict[str, Any],
        expected_generation: int | None = None,
    ) -> InterruptRow:
        async with self._lock, self._session() as session:
            if expected_generation is not None:
                gen = (
                    await session.execute(select(Run.fencing_generation).where(Run.id == run_id))
                ).scalar_one_or_none()
                if gen is None:
                    raise StorageError(f"run {run_id!r} not found")
                if gen != expected_generation:
                    raise FencingViolation(
                        f"create_interrupt fenced out for run {run_id!r}: "
                        f"expected gen={expected_generation}, actual gen={gen}"
                    )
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
        async with self._lock, self._session() as session:
            row = await session.get(Interrupt, interrupt_id)
            if row is None:
                raise LookupError(f"interrupt {interrupt_id!r} not found")
            row.resumed_at = datetime.now(tz=UTC)
            row.resumed_with_json = resumed_with
            row.status = "resumed"
            await session.commit()

    async def set_run_requires_action(self, *, run_id: str, expected_generation: int) -> bool:
        async with self._lock, self._session() as session:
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
            if result.rowcount == 1:
                await session.execute(
                    update(Worker)
                    .where(Worker.current_run_id == run_id)
                    .values(current_run_id=None)
                )
            await session.commit()
            return result.rowcount == 1

    async def set_run_queued(self, *, run_id: str, expected_generation: int) -> bool:
        async with self._lock, self._session() as session:
            transitioned = await self._set_run_queued_in_session(
                session, run_id=run_id, expected_generation=expected_generation
            )
            await session.commit()
            return transitioned

    async def _set_run_queued_in_session(
        self, session: AsyncSession, *, run_id: str, expected_generation: int
    ) -> bool:
        """Fenced requires_action -> queued transition; caller owns the commit.

        Shared by ``set_run_queued`` and ``resume_interrupt_and_queue`` so the
        HITL resume commits the requeue and the interrupt row together.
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
        if result.rowcount == 1 and worker_id is not None:
            await session.execute(
                update(Worker)
                .where(Worker.id == worker_id, Worker.current_run_id == run_id)
                .values(current_run_id=None)
            )
        return result.rowcount == 1

    async def resume_interrupt_and_queue(
        self,
        *,
        run_id: str,
        interrupt_id: str,
        expected_generation: int,
        resumed_with: dict[str, Any],
    ) -> bool:
        async with self._lock, self._session() as session:
            transitioned = await self._set_run_queued_in_session(
                session, run_id=run_id, expected_generation=expected_generation
            )
            if not transitioned:
                await session.rollback()
                return False
            row = await session.get(Interrupt, interrupt_id)
            if row is None:
                await session.rollback()
                raise LookupError(f"interrupt {interrupt_id!r} not found")
            row.resumed_at = datetime.now(tz=UTC)
            row.resumed_with_json = resumed_with
            row.status = "resumed"
            await session.commit()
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
        # Normalize non-UTC timezone-aware cutoffs to UTC before SQLite stores
        # / compares them as naive UTC timestamps (SQLite strips tzinfo without
        # converting offsets, which would otherwise silently purge fresh rows).
        utc_before = before.astimezone(UTC).replace(tzinfo=None) if before.tzinfo else before
        chunk_size = 500
        async with self._lock, self._session() as session:
            run_ids = list(
                (
                    await session.execute(
                        select(Run.id).where(
                            Run.status.in_(RUN_TERMINAL_STATUSES),
                            Run.finished_at < utc_before,
                        )
                    )
                ).scalars()
            )
            if not run_ids:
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
            counts = {
                "events": 0,
                "steps": 0,
                "checkpoints": 0,
                "tool_invocations": 0,
                "sagas": 0,
                "compensations": 0,
                "interrupts": 0,
            }
            for i in range(0, len(run_ids), chunk_size):
                chunk = run_ids[i : i + chunk_size]
                saga_ids = select(Saga.id).where(Saga.run_id.in_(chunk))
                if dry_run:
                    counts["compensations"] += int(
                        (
                            await session.execute(
                                select(func.count())
                                .select_from(Compensation)
                                .where(Compensation.saga_id.in_(saga_ids))
                            )
                        ).scalar_one()
                    )
                    counts["sagas"] += int(
                        (
                            await session.execute(
                                select(func.count()).select_from(Saga).where(Saga.run_id.in_(chunk))
                            )
                        ).scalar_one()
                    )
                    counts["interrupts"] += int(
                        (
                            await session.execute(
                                select(func.count())
                                .select_from(Interrupt)
                                .where(Interrupt.run_id.in_(chunk))
                            )
                        ).scalar_one()
                    )
                    counts["events"] += int(
                        (
                            await session.execute(
                                select(func.count())
                                .select_from(Event)
                                .where(Event.run_id.in_(chunk))
                            )
                        ).scalar_one()
                    )
                    counts["checkpoints"] += int(
                        (
                            await session.execute(
                                select(func.count())
                                .select_from(Checkpoint)
                                .where(Checkpoint.run_id.in_(chunk))
                            )
                        ).scalar_one()
                    )
                    counts["tool_invocations"] += int(
                        (
                            await session.execute(
                                select(func.count())
                                .select_from(ToolInvocation)
                                .where(ToolInvocation.run_id.in_(chunk))
                            )
                        ).scalar_one()
                    )
                    counts["steps"] += int(
                        (
                            await session.execute(
                                select(func.count()).select_from(Step).where(Step.run_id.in_(chunk))
                            )
                        ).scalar_one()
                    )
                else:
                    counts["compensations"] += (
                        cast(
                            "CursorResult[Any]",
                            await session.execute(
                                delete(Compensation)
                                .where(Compensation.saga_id.in_(saga_ids))
                                .execution_options(synchronize_session=False)
                            ),
                        ).rowcount
                        or 0
                    )
                    counts["sagas"] += (
                        cast(
                            "CursorResult[Any]",
                            await session.execute(
                                delete(Saga)
                                .where(Saga.run_id.in_(chunk))
                                .execution_options(synchronize_session=False)
                            ),
                        ).rowcount
                        or 0
                    )
                    counts["interrupts"] += (
                        cast(
                            "CursorResult[Any]",
                            await session.execute(
                                delete(Interrupt)
                                .where(Interrupt.run_id.in_(chunk))
                                .execution_options(synchronize_session=False)
                            ),
                        ).rowcount
                        or 0
                    )
                    counts["events"] += (
                        cast(
                            "CursorResult[Any]",
                            await session.execute(
                                delete(Event)
                                .where(Event.run_id.in_(chunk))
                                .execution_options(synchronize_session=False)
                            ),
                        ).rowcount
                        or 0
                    )
                    counts["checkpoints"] += (
                        cast(
                            "CursorResult[Any]",
                            await session.execute(
                                delete(Checkpoint)
                                .where(Checkpoint.run_id.in_(chunk))
                                .execution_options(synchronize_session=False)
                            ),
                        ).rowcount
                        or 0
                    )
                    counts["tool_invocations"] += (
                        cast(
                            "CursorResult[Any]",
                            await session.execute(
                                delete(ToolInvocation)
                                .where(ToolInvocation.run_id.in_(chunk))
                                .execution_options(synchronize_session=False)
                            ),
                        ).rowcount
                        or 0
                    )
                    counts["steps"] += (
                        cast(
                            "CursorResult[Any]",
                            await session.execute(
                                delete(Step)
                                .where(Step.run_id.in_(chunk))
                                .execution_options(synchronize_session=False)
                            ),
                        ).rowcount
                        or 0
                    )
            if not dry_run:
                await session.commit()
            return PurgeResult(runs=len(run_ids), **counts)

    async def delete_messages(self, *, thread_id: str, dry_run: bool = False) -> int:
        async with self._lock, self._session() as session:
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
        async with self._lock, self._session() as session:
            existing = await session.get(Worker, id)
            now = datetime.now(tz=UTC)
            if existing is not None:
                existing.hostname = hostname
                existing.pid = pid
                existing.last_heartbeat_at = now
                existing.status = "running"
                generation = existing.fencing_generation
            else:
                generation = 0
                session.add(
                    Worker(
                        id=id,
                        hostname=hostname,
                        pid=pid,
                        started_at=now,
                        last_heartbeat_at=now,
                        status="running",
                        fencing_generation=generation,
                        current_run_id=None,
                    )
                )
            await session.commit()
            return generation

    async def heartbeat_worker(
        self, *, worker_id: str, expected_generation: int | None = None
    ) -> bool:
        async with self._lock, self._session() as session:
            where_clauses = [Worker.id == worker_id]
            if expected_generation is not None:
                where_clauses.append(Worker.fencing_generation == expected_generation)
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Worker)
                    .where(*where_clauses)
                    # ``status`` is restored alongside the timestamp so a worker
                    # falsely reaped after a stall can recover, while an
                    # operator-killed worker (bumped fencing_generation) cannot
                    # resurrect itself.
                    .values(last_heartbeat_at=datetime.now(tz=UTC), status="running")
                ),
            )
            await session.commit()
            return result.rowcount == 1

    async def mark_worker_dead(self, *, worker_id: str) -> None:
        async with self._lock, self._session() as session:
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
        # App-time: single-process SQLite, no cross-host skew (see design 4.2).
        cutoff = datetime.now(tz=UTC) - timedelta(seconds=heartbeat_timeout_s)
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
        async with self._lock, self._session() as session:
            # self._lock serializes this against claim_next_queued_run within
            # the single process, so the run set below can't miss a concurrent
            # claim (the Postgres backend needs FOR UPDATE for the same reason).
            worker = await session.get(Worker, worker_id)
            if worker is None:
                raise LookupError(f"worker {worker_id!r} not found")
            worker.status = "dead"
            worker.fencing_generation = worker.fencing_generation + 1
            worker.current_run_id = None
            rows = (
                (
                    await session.execute(
                        select(Run).where(
                            Run.claimed_by_worker == worker_id,
                            Run.status.in_((RunStatus.running, RunStatus.cancelling)),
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
            await session.commit()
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
        async with self._lock, self._session() as session:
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
        async with self._lock, self._session() as session:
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
        async with self._lock, self._session() as session:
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
        """Single-process coordinator: no election, always the leader.

        SQLite is single-host/single-process, so there is only ever one
        coordinator and every tick yields ``True``.

        Ticks rather than yielding once and blocking: the lease contract is
        "one yield per poll tick, each answering *am I leader now?*", and
        consumers do one unit of work per yield (see
        ``coordinator.lease.run_reaper_when_leader``). A single yield here
        would let the reaper scan exactly once and then sleep forever.
        """
        while not stop.is_set():
            yield True
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=COORDINATOR_POLL_S)

    # ---------------- Scheduler wake-up signal ----------------

    async def listen_for_run_enqueued(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        """SQLite polling fallback — no NOTIFY/LISTEN support.

        Yields a sentinel ('') after each ``POLL_BACKOFF_S`` interval so the
        caller (claim loop) re-attempts ``claim_next``. Exits cleanly when
        ``stop.set()``. Imported lazily inside the body to avoid a circular
        import between storage and worker packages.
        """
        from impost.worker.claim import POLL_BACKOFF_S

        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=POLL_BACKOFF_S)
            except TimeoutError:
                yield ""  # poll tick — caller should re-attempt claim_next

    async def listen_for_run_events(
        self, *, run_id: str, stop: asyncio.Event
    ) -> AsyncIterator[str]:
        """SQLite polling fallback for the SSE event stream — no NOTIFY support.

        Yields a sentinel ('') after each ``_EVENTS_POLL_INTERVAL_S`` so the
        SSE generator re-reads the event log. Exits cleanly when
        ``stop.set()``. ``run_id`` is unused on SQLite (the caller re-reads
        its own run's events on every tick).
        """
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=_EVENTS_POLL_INTERVAL_S)
            except TimeoutError:
                yield ""  # poll tick — caller should re-read events

    async def listen_for_policy_changes(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        """Poll-tick fallback — SQLite has no LISTEN/NOTIFY."""
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=_POLICY_POLL_INTERVAL_S)
            except TimeoutError:
                yield ""
