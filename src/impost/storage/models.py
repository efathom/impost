"""SQLAlchemy ORM models — Postgres + SQLite compatible (impost A3).

No explicit ``ondelete`` policy is set on any FK. Runs / steps / events /
checkpoints / tool_invocations / sagas / compensations / interrupts are
immutable history; hard-deletion is not part of the normal data lifecycle.

Deletion of an Agent / Thread is via soft-delete (``Agent.deleted_at``) —
agent rows are never hard-removed, and a soft-deleted Agent stays
referenceable by historic Threads / Runs.

Messages may be hard-deletable for compliance (GDPR right-to-erasure);
``IStorage.delete_messages(thread_id=..., dry_run=False)`` is the dedicated
purge code path with explicit transactional handling rather than cascade.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# Portable JSON column: real JSONB on Postgres, plain JSON elsewhere (SQLite, MySQL).
JSON_PORTABLE = JSON().with_variant(JSONB(), "postgresql")


class Base(DeclarativeBase):
    """Common base for all impost ORM models."""


class Agent(Base):
    __tablename__ = "agents"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    name: Mapped[str] = mapped_column(String, nullable=False)
    entry_point: Mapped[str] = mapped_column(String, nullable=False)
    version: Mapped[str] = mapped_column(String, nullable=False)
    config_path: Mapped[str | None] = mapped_column(String, nullable=True)
    registered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (UniqueConstraint("name", "version", name="uq_agents_name_version"),)


class Thread(Base):
    __tablename__ = "threads"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    agent_id: Mapped[str] = mapped_column(String, ForeignKey("agents.id"), nullable=False)
    user_id: Mapped[str | None] = mapped_column(String, nullable=True)
    principal_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    metadata_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class Message(Base):
    __tablename__ = "messages"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    thread_id: Mapped[str] = mapped_column(String, ForeignKey("threads.id"), nullable=False)
    seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    role: Mapped[str] = mapped_column(String, nullable=False)
    content_json: Mapped[dict[str, Any]] = mapped_column(JSON_PORTABLE, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (UniqueConstraint("thread_id", "seq", name="uq_messages_thread_seq"),)


class Run(Base):
    __tablename__ = "runs"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    thread_id: Mapped[str] = mapped_column(String, ForeignKey("threads.id"), nullable=False)
    agent_id: Mapped[str] = mapped_column(String, ForeignKey("agents.id"), nullable=False)
    agent_version_pin: Mapped[str] = mapped_column(String, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)
    input_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    result_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    error_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    fencing_generation: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default=text("0")
    )
    reclaim_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    claimed_by_worker: Mapped[str | None] = mapped_column(String, nullable=True)
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_heartbeat_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_checkpoint_id: Mapped[str | None] = mapped_column(String, nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    idempotency_key: Mapped[str | None] = mapped_column(String, nullable=True)
    model: Mapped[str | None] = mapped_column(String, nullable=True)
    temperature: Mapped[float | None] = mapped_column(Float, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        UniqueConstraint("thread_id", "idempotency_key", name="uq_runs_thread_idempotency_key"),
        Index("ix_runs_status_created", "status", "created_at"),
        Index("ix_runs_claimed_by_worker", "claimed_by_worker"),
        Index("ix_runs_status_heartbeat", "status", "last_heartbeat_at"),
        Index("ix_runs_thread_status_created", "thread_id", "status", "created_at"),
        Index("ix_runs_status_finished", "status", "finished_at"),
    )


class Step(Base):
    __tablename__ = "steps"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, ForeignKey("runs.id"), nullable=False)
    seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    kind: Mapped[str] = mapped_column(String, nullable=False)
    name: Mapped[str] = mapped_column(String, nullable=False)
    args_hash: Mapped[str | None] = mapped_column(String, nullable=True)
    input_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    output_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    error_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    status: Mapped[str] = mapped_column(String, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (UniqueConstraint("run_id", "seq", name="uq_steps_run_seq"),)


class Event(Base):
    __tablename__ = "events"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, ForeignKey("runs.id"), nullable=False)
    seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    kind: Mapped[str] = mapped_column(String, nullable=False)
    payload_json: Mapped[dict[str, Any]] = mapped_column(JSON_PORTABLE, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (UniqueConstraint("run_id", "seq", name="uq_events_run_seq"),)


class Checkpoint(Base):
    __tablename__ = "checkpoints"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, ForeignKey("runs.id"), nullable=False)
    after_step_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    snapshot_json: Mapped[dict[str, Any]] = mapped_column(JSON_PORTABLE, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    # Explicit index: unlike steps/events, checkpoints has no (run_id, seq)
    # unique constraint to ride on, so run-scoped reads would scan. See
    # migration 0008.
    __table_args__ = (Index("ix_checkpoints_run_step", "run_id", "after_step_seq"),)


class ToolInvocation(Base):
    __tablename__ = "tool_invocations"

    idempotency_key: Mapped[str] = mapped_column(String, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, ForeignKey("runs.id"), nullable=False)
    step_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    tool_name: Mapped[str] = mapped_column(String, nullable=False)
    args_hash: Mapped[str] = mapped_column(String, nullable=False)
    result_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (Index("ix_tool_invocations_run_id", "run_id"),)


class Saga(Base):
    __tablename__ = "sagas"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, ForeignKey("runs.id"), nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        UniqueConstraint("run_id", name="uq_sagas_run_id"),
        Index("ix_sagas_status", "status"),
    )


class Compensation(Base):
    __tablename__ = "compensations"

    saga_id: Mapped[str] = mapped_column(String, ForeignKey("sagas.id"), primary_key=True)
    step_seq: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    compensator: Mapped[str] = mapped_column(String, nullable=False)
    args_json: Mapped[dict[str, Any]] = mapped_column(JSON_PORTABLE, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)


class Interrupt(Base):
    __tablename__ = "interrupts"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, ForeignKey("runs.id"), nullable=False)
    kind: Mapped[str] = mapped_column(String, nullable=False)
    payload_json: Mapped[dict[str, Any]] = mapped_column(JSON_PORTABLE, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    resumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resumed_with_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_PORTABLE, nullable=True)

    __table_args__ = (Index("ix_interrupts_run_status", "run_id", "status"),)


class Policy(Base):
    __tablename__ = "policies"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    name: Mapped[str] = mapped_column(String, nullable=False)
    # Which IPolicyEngine evaluates `source`. Validated against the registry
    # at write time so an unevaluatable policy cannot be stored.
    engine: Mapped[str] = mapped_column(String, nullable=False)
    # Opaque to impost core — only the named engine parses this.
    source: Mapped[str] = mapped_column(Text, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    description: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        UniqueConstraint("name", name="uq_policies_name"),
        Index("ix_policies_enabled", "enabled"),
    )


class PolicyRevision(Base):
    """Append-only history of every policy write.

    This table holds the authorization configuration's audit trail: "who
    changed the rules, when, and to what" is a security control, not
    bookkeeping. Snapshot-on-write also makes rollback a row copy rather than
    a diff engine.
    """

    __tablename__ = "policy_revisions"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    policy_id: Mapped[str] = mapped_column(String, nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    actor: Mapped[str] = mapped_column(String, nullable=False)
    source: Mapped[str] = mapped_column(Text, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False)
    # created | updated | deleted | disabled | enabled
    change: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (UniqueConstraint("policy_id", "revision", name="uq_policy_revisions_seq"),)


class Worker(Base):
    __tablename__ = "workers"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    hostname: Mapped[str] = mapped_column(String, nullable=False)
    pid: Mapped[int] = mapped_column(Integer, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_heartbeat_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(
        String, nullable=False, default="running", server_default=text("'running'")
    )
    fencing_generation: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default=text("0")
    )
    current_run_id: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        Index("ix_workers_current_run_id", "current_run_id"),
        Index("ix_workers_status_heartbeat", "status", "last_heartbeat_at"),
    )
