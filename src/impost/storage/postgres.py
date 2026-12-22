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

from impost.errors import FencingViolation, StorageError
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


# Default poison-pill reclaim limit: a run that stalls/crashes workers this
# many times is marked failed (`MaxReclaimsExceeded`) rather than cycling forever.
DEFAULT_MAX_RECLAIMS = 5

# Postgres NOTIFY channel names are capped at NAMEDATALEN - 1 (63 bytes).
_PG_MAX_CHANNEL_BYTES = 63


class _EventNotifyMultiplexer:
    """Multiplexes per-run Postgres ``LISTEN`` channels over ONE connection.

    Without multiplexing, each concurrent SSE client checks out a dedicated
    connection from SQLAlchemy's default pool (5 + 10 overflow), so ~15 open
    streams exhaust the entire pool. With this multiplexer, any number of
    concurrent ``listen_for_run_events`` subscribers share a single dedicated
    asyncpg connection, reference-counted per channel, with automatic
    reconnection and subscriber wake-up on disconnect.
    """

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine
        self._lock = asyncio.Lock()
        self._raw_conn: Any = None
        self._asyncpg_conn: Any = None
        self._channels: dict[str, set[asyncio.Queue[str]]] = {}
        self._callbacks: dict[str, Any] = {}
        self._closed = False
        self._reconnect_task: asyncio.Task[None] | None = None

    def _make_callback(self, channel: str) -> Any:
        def _on_notify(_conn: Any, _pid: int, _ch: str, payload: str) -> None:
            for q in list(self._channels.get(channel, ())):
                with contextlib.suppress(asyncio.QueueFull):
                    q.put_nowait(payload)

        return _on_notify

    def _on_terminate(self, _conn: Any) -> None:
        if self._closed:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if self._reconnect_task is None or self._reconnect_task.done():
            self._reconnect_task = loop.create_task(self._reconnect_after_drop())

    async def _ensure_connected_locked(self) -> Any:
        if self._asyncpg_conn is not None:
            return self._asyncpg_conn
        raw_conn = await self._engine.raw_connection()
        asyncpg_conn: Any = raw_conn.driver_connection
        if asyncpg_conn is None:
            raw_conn.close()
            raise RuntimeError(
                "PostgresStorage event multiplexer requires asyncpg driver — "
                "raw connection has no driver_connection"
            )
        if hasattr(asyncpg_conn, "add_termination_listener"):
            asyncpg_conn.add_termination_listener(self._on_terminate)
        self._raw_conn = raw_conn
        self._asyncpg_conn = asyncpg_conn
        return asyncpg_conn

    def _drop_connection_locked(self, *, invalidate: bool) -> None:
        raw_conn = self._raw_conn
        asyncpg_conn = self._asyncpg_conn
        self._raw_conn = None
        self._asyncpg_conn = None
        if asyncpg_conn is not None and hasattr(asyncpg_conn, "remove_termination_listener"):
            with contextlib.suppress(BaseException):
                asyncpg_conn.remove_termination_listener(self._on_terminate)
        if raw_conn is not None:
            if invalidate:
                with contextlib.suppress(BaseException):
                    raw_conn.invalidate()
            with contextlib.suppress(BaseException):
                raw_conn.close()

    async def _reconnect_after_drop(self) -> None:
        async with self._lock:
            self._drop_connection_locked(invalidate=True)
        while not self._closed:
            async with self._lock:
                if not self._channels:
                    return
                try:
                    asyncpg_conn = await self._ensure_connected_locked()
                    for ch, cb in list(self._callbacks.items()):
                        await asyncpg_conn.add_listener(ch, cb)
                    # Wake all subscribers so any events missed during disconnect
                    # are immediately re-read from storage.
                    for queues in list(self._channels.values()):
                        for q in list(queues):
                            with contextlib.suppress(asyncio.QueueFull):
                                q.put_nowait("")
                    return
                except Exception as exc:  # noqa: BLE001
                    _LOG.warning("event_multiplexer_reconnect_failed", error=str(exc))
                    self._drop_connection_locked(invalidate=True)
            await asyncio.sleep(1.0)

    async def subscribe(self, channel: str) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=_NOTIFY_QUEUE_MAXSIZE)
        async with self._lock:
            if self._closed:
                raise RuntimeError("PostgresStorage event multiplexer is closed")
            asyncpg_conn = await self._ensure_connected_locked()
            subscribers = self._channels.get(channel)
            if subscribers is None:
                cb = self._make_callback(channel)
                await asyncpg_conn.add_listener(channel, cb)
                self._channels[channel] = {queue}
                self._callbacks[channel] = cb
            else:
                subscribers.add(queue)
        return queue

    async def unsubscribe(self, channel: str, queue: asyncio.Queue[str]) -> None:
        async with self._lock:
            subscribers = self._channels.get(channel)
            if subscribers is None:
                return
            subscribers.discard(queue)
            if subscribers:
                return
            del self._channels[channel]
            cb = self._callbacks.pop(channel, None)
            if cb is not None and self._asyncpg_conn is not None:
                try:
                    await asyncio.shield(self._asyncpg_conn.remove_listener(channel, cb))
                except BaseException:
                    _LOG.warning("event_multiplexer_remove_listener_failed", channel=channel)
                    self._drop_connection_locked(invalidate=True)

    async def close(self) -> None:
        self._closed = True
        if self._reconnect_task is not None and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reconnect_task
        async with self._lock:
            removed_all = True
            if self._asyncpg_conn is not None:
                for ch, cb in list(self._callbacks.items()):
                    try:
                        await asyncio.shield(self._asyncpg_conn.remove_listener(ch, cb))
                    except BaseException:
                        removed_all = False
            self._channels.clear()
            self._callbacks.clear()
            self._drop_connection_locked(invalidate=not removed_all)


class PostgresStorage:
    """Postgres-backed storage. Production backend.

    Schema is owned by Alembic migrations — ``initialize`` does NOT call
    ``Base.metadata.create_all``.
    """

    def __init__(self, dsn: str) -> None:
        if dsn.startswith("postgres://"):
            dsn = "postgresql+asyncpg://" + dsn[len("postgres://") :]
        elif dsn.startswith("postgresql://"):
            dsn = "postgresql+asyncpg://" + dsn[len("postgresql://") :]
        self._dsn = dsn
        self._engine: AsyncEngine | None = None
        self._sessionmaker: async_sessionmaker[AsyncSession] | None = None
        self._event_mux: _EventNotifyMultiplexer | None = None

    async def initialize(self) -> None:
        if self._engine is not None:
            return
        self._engine = create_async_engine(self._dsn, future=True, pool_pre_ping=True)
        self._sessionmaker = async_sessionmaker(self._engine, expire_on_commit=False)
        self._event_mux = _EventNotifyMultiplexer(self._engine)

    async def close(self) -> None:
        if self._event_mux is not None:
            await self._event_mux.close()
            self._event_mux = None
        if self._engine is not None:
            await self._engine.dispose()
            self._engine = None
        self._sessionmaker = None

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
        async with self._session() as session:
            if enforce_single_in_flight:
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                    {"k": f"thread_run:{thread_id}"},
                )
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
                    winner = await self._get_run_by_idempotency_key(thread_id, idempotency_key)
                    if winner is not None:
                        return winner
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

    async def ping(self) -> None:
        """Cheap connectivity check (`SELECT 1`) for readiness probes."""
        async with self._session() as session:
            await session.execute(text("SELECT 1"))

    async def heartbeat_run(self, *, run_id: str, expected_generation: int) -> bool:
        async with self._session() as session:
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Run)
                    .where(
                        Run.id == run_id,
                        Run.fencing_generation == expected_generation,
                        Run.status == RunStatus.running,
                    )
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
                    .where(
                        Run.id == run_id,
                        Run.fencing_generation == expected_generation,
                        Run.status == RunStatus.running,
                    )
                    .values(
                        status=RunStatus.completed,
                        result_json=result,
                        finished_at=func.now(),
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
                    .where(
                        Run.id == run_id,
                        Run.fencing_generation == expected_generation,
                        Run.status == RunStatus.running,
                    )
                    .values(
                        status=RunStatus.failed,
                        error_json=error,
                        finished_at=func.now(),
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

    async def reclaim_run(self, *, run_id: str, max_reclaims: int | None = None) -> None:
        cap = DEFAULT_MAX_RECLAIMS if max_reclaims is None else max_reclaims
        async with self._session() as session, session.begin():
            # Lock the run row FOR UPDATE so READ COMMITTED cannot resurrect
            # a run that transitioned to completed/failed/cancelled concurrently.
            run = (
                await session.execute(select(Run).where(Run.id == run_id).with_for_update())
            ).scalar_one_or_none()
            if run is None:
                raise LookupError(f"run {run_id!r} not found; cannot reclaim")
            if run.status != RunStatus.running:
                return  # Run transitioned to terminal/paused state during the scan window.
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
                        finished_at=func.now(),
                    )
                ),
            )
            if result.rowcount == 1:
                await session.execute(
                    update(Worker)
                    .where(Worker.current_run_id == run_id)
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
        expected_generation: int | None = None,
    ) -> StepRow:
        async with self._session() as session:
            async with session.begin():
                if expected_generation is not None:
                    gen = (
                        await session.execute(
                            select(Run.fencing_generation).where(Run.id == run_id)
                        )
                    ).scalar_one_or_none()
                    if gen is None:
                        raise StorageError(f"run {run_id!r} not found")
                    if gen != expected_generation:
                        raise FencingViolation(
                            f"start_step fenced out for run {run_id!r}: "
                            f"expected gen={expected_generation}, actual gen={gen}"
                        )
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
                try:
                    await session.flush()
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
        async with self._session() as session:
            async with session.begin():
                if expected_generation is not None:
                    gen = (
                        await session.execute(
                            select(Run.fencing_generation).where(Run.id == run_id)
                        )
                    ).scalar_one_or_none()
                    if gen is None:
                        raise StorageError(f"run {run_id!r} not found")
                    if gen != expected_generation:
                        raise FencingViolation(
                            f"append_event fenced out for run {run_id!r}: "
                            f"expected gen={expected_generation}, actual gen={gen}"
                        )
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
                try:
                    await session.flush()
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
        async with self._session() as session, session.begin():
            run = (
                await session.execute(select(Run).where(Run.id == run_id).with_for_update())
            ).scalar_one_or_none()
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
        async with self._session() as session, session.begin():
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
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                    {"k": f"thread_run:{source.thread_id}"},
                )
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
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                {"k": f"tool_inv:{idempotency_key}"},
            )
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
        async with self._session() as session, session.begin():
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                {"k": f"comp:{saga_id}:{step_seq}"},
            )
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
            row.updated_at = datetime.now(tz=UTC)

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
        cutoff = text("now() - make_interval(secs => :stale_s)").bindparams(
            bindparam("stale_s", value=stale_after_s)
        )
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
        async with self._session() as session, session.begin():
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
            return res.rowcount or 0

    async def find_expired_interrupt_runs(self, *, interrupt_timeout_s: float) -> list[RunRow]:
        cutoff = text("now() - make_interval(secs => :timeout_s)").bindparams(
            bindparam("timeout_s", value=interrupt_timeout_s)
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
        async with self._session() as session, session.begin():
            row = (
                await session.execute(
                    select(Compensation)
                    .where(
                        Compensation.saga_id == saga_id,
                        Compensation.step_seq == step_seq,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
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

    async def request_compensation(self, *, saga_id: str) -> int:
        async with self._session() as session, session.begin():
            saga = (
                await session.execute(select(Saga).where(Saga.id == saga_id).with_for_update())
            ).scalar_one_or_none()
            if saga is None:
                raise LookupError(f"saga {saga_id!r} not found")
            rows = (
                (
                    await session.execute(
                        select(Compensation)
                        .where(
                            Compensation.saga_id == saga_id,
                            Compensation.status == "failed",
                        )
                        .with_for_update()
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
        async with self._session() as session:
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
            if result.rowcount == 1:
                await session.execute(
                    update(Worker)
                    .where(Worker.current_run_id == run_id)
                    .values(current_run_id=None)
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
        chunk_size = 500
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
                    # Count without acquiring DELETE row locks or generating WAL.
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

    async def heartbeat_worker(
        self, *, worker_id: str, expected_generation: int | None = None
    ) -> bool:
        async with self._session() as session:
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
                        select(Run)
                        .where(
                            Run.claimed_by_worker == worker_id,
                            Run.status.in_((RunStatus.running, RunStatus.cancelling)),
                        )
                        .with_for_update()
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
                await session.execute(select(Policy).where(Policy.name == name).with_for_update())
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
                await session.execute(select(Policy).where(Policy.name == name).with_for_update())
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
                        # AUTOCOMMIT avoids leaving the long-lived lease
                        # session permanently `idle in transaction` (which
                        # blocks VACUUM and triggers idle_in_transaction kills).
                        conn = await self._engine.connect()
                        conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
                        held = False
                    if held:
                        # Verify this session still actually holds an advisory
                        # lock rather than relying on a bare `SELECT 1` (which
                        # passes even after pg_advisory_unlock_all() or proxy
                        # session reassignment).
                        acquired = bool(
                            (
                                await conn.execute(
                                    text(
                                        "SELECT EXISTS ("
                                        "SELECT 1 FROM pg_locks "
                                        "WHERE locktype = 'advisory' "
                                        "AND pid = pg_backend_pid() "
                                        "AND granted)"
                                    )
                                )
                            ).scalar()
                        )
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
                    _LOG.warning("coordinator_lease_connection_dropped", was_leader=held)
                    if conn is not None:
                        # Invalidate the connection rather than returning it to
                        # the pool: ROLLBACK does NOT release session-level
                        # advisory locks, so returning a still-live connection
                        # that held the lock would deadlock election cluster-wide.
                        with contextlib.suppress(Exception):
                            await conn.invalidate()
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
                unlocked = not held
                if held:
                    try:
                        await asyncio.shield(
                            conn.execute(
                                text("SELECT pg_advisory_unlock(hashtext('impost:coordinator'))")
                            )
                        )
                        unlocked = True
                    except BaseException:
                        unlocked = False
                if not unlocked:
                    with contextlib.suppress(BaseException):
                        await conn.invalidate()
                with contextlib.suppress(BaseException):
                    await conn.close()

    # ---------------- Scheduler wake-up signal ----------------

    async def _listen_channel(
        self,
        *,
        channel: str,
        stop: asyncio.Event,
        idle_wake_s: float | None = None,
        initial_wake: bool = False,
    ) -> AsyncIterator[str]:
        """Shared asyncpg LISTEN loop with leak-free cancellation and pool hygiene.

        - Cancels and awaits all inner waiter tasks even on ``CancelledError``.
        - Shields ``remove_listener`` on teardown and invalidates the pooled
          connection if unlistening fails, so stale ``LISTEN`` callbacks never
          leak back into SQLAlchemy's connection pool.
        - Detects connection termination via ``add_termination_listener`` so
          dropped TCP connections raise and trigger caller reconnection instead
          of hanging indefinitely.
        """
        if self._engine is None:
            raise RuntimeError("PostgresStorage not initialized")

        raw_conn = await self._engine.raw_connection()
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=_NOTIFY_QUEUE_MAXSIZE)
        terminated = asyncio.Event()

        def _on_notify(_connection: Any, _pid: int, _channel: str, payload: str) -> None:
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(payload)

        def _on_terminate(_connection: Any) -> None:
            terminated.set()

        asyncpg_conn: Any = raw_conn.driver_connection
        if asyncpg_conn is None:
            raw_conn.close()
            raise RuntimeError(
                f"PostgresStorage LISTEN on {channel!r} requires asyncpg "
                "driver — raw connection has no driver_connection"
            )
        removed = False
        try:
            if hasattr(asyncpg_conn, "add_termination_listener"):
                asyncpg_conn.add_termination_listener(_on_terminate)
            await asyncpg_conn.add_listener(channel, _on_notify)
            try:
                if initial_wake and not stop.is_set():
                    yield ""
                while not stop.is_set():
                    if terminated.is_set():
                        raise ConnectionError(f"Postgres LISTEN connection dropped for {channel!r}")
                    get_task: asyncio.Task[str] = asyncio.create_task(queue.get())
                    stop_task: asyncio.Task[bool] = asyncio.create_task(stop.wait())
                    term_task: asyncio.Task[bool] = asyncio.create_task(terminated.wait())
                    waiters: set[asyncio.Task[Any]] = {get_task, stop_task, term_task}
                    wake_task: asyncio.Task[None] | None = None
                    if idle_wake_s is not None:
                        wake_task = asyncio.create_task(asyncio.sleep(idle_wake_s))
                        waiters.add(wake_task)
                    try:
                        done, pending = await asyncio.wait(
                            waiters,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    except BaseException:
                        for t in waiters:
                            if not t.done():
                                t.cancel()
                        await asyncio.gather(*waiters, return_exceptions=True)
                        raise
                    for t in pending:
                        t.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    if stop_task in done:
                        break
                    if term_task in done:
                        raise ConnectionError(f"Postgres LISTEN connection dropped for {channel!r}")
                    if get_task in done:
                        yield get_task.result()
                    else:
                        yield ""
            finally:
                try:
                    await asyncio.shield(asyncpg_conn.remove_listener(channel, _on_notify))
                    removed = True
                except BaseException:
                    _LOG.warning("notify_remove_listener_failed", channel=channel)
                if hasattr(asyncpg_conn, "remove_termination_listener"):
                    with contextlib.suppress(BaseException):
                        asyncpg_conn.remove_termination_listener(_on_terminate)
        finally:
            if not removed or terminated.is_set():
                with contextlib.suppress(BaseException):
                    raw_conn.invalidate()
            with contextlib.suppress(BaseException):
                raw_conn.close()

    async def listen_for_run_enqueued(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        """Yield run IDs as ``runs_queued`` NOTIFY arrivals are received.

        Emits an immediate wake after registering LISTEN (closing the startup
        lost-wakeup race) plus a periodic 5s idle wake so no queued run can ever
        stall indefinitely.
        """
        async for signal in self._listen_channel(
            channel="runs_queued",
            stop=stop,
            idle_wake_s=5.0,
            initial_wake=True,
        ):
            yield signal

    async def listen_for_run_events(
        self, *, run_id: str, stop: asyncio.Event
    ) -> AsyncIterator[str]:
        """Yield on new events for a run via the shared event multiplexer.

        All concurrent SSE streams share ONE Postgres LISTEN connection via
        ``_EventNotifyMultiplexer`` instead of checking out a pool connection
        per client. Falls back to idle-interval polling if ``run_id`` exceeds
        Postgres's 63-byte channel identifier limit.
        """
        if self._engine is None or self._event_mux is None:
            raise RuntimeError("PostgresStorage not initialized")

        channel = f"runs_events_{run_id}"
        if len(channel.encode("utf-8")) > _PG_MAX_CHANNEL_BYTES:
            if not stop.is_set():
                yield ""
            while not stop.is_set():
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=_NOTIFY_IDLE_WAKE_S)
                if not stop.is_set():
                    yield ""
            return

        queue = await self._event_mux.subscribe(channel)
        try:
            if not stop.is_set():
                yield ""
            while not stop.is_set():
                get_task: asyncio.Task[str] = asyncio.create_task(queue.get())
                stop_task: asyncio.Task[bool] = asyncio.create_task(stop.wait())
                wake_task: asyncio.Task[None] = asyncio.create_task(
                    asyncio.sleep(_NOTIFY_IDLE_WAKE_S)
                )
                waiters: set[asyncio.Task[Any]] = {get_task, stop_task, wake_task}
                try:
                    done, pending = await asyncio.wait(
                        waiters,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                except BaseException:
                    for t in waiters:
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(*waiters, return_exceptions=True)
                    raise
                for t in pending:
                    t.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                if stop_task in done:
                    break
                if get_task in done:
                    yield get_task.result()
                else:
                    yield ""
        finally:
            with contextlib.suppress(BaseException):
                await asyncio.shield(self._event_mux.unsubscribe(channel, queue))

    async def listen_for_policy_changes(self, *, stop: asyncio.Event) -> AsyncIterator[str]:
        """LISTEN on the global ``policies_changed`` channel (migration 0009)."""
        async for signal in self._listen_channel(
            channel="policies_changed",
            stop=stop,
            idle_wake_s=None,
            initial_wake=False,
        ):
            yield signal
