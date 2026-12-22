"""Scope runs.idempotency_key per-thread and add missing hot-path indexes.

- Replaces the global ``uq_runs_idempotency_key`` unique constraint with
  ``uq_runs_thread_idempotency_key`` on ``(thread_id, idempotency_key)`` so
  different tenants/threads cannot collide or exfiltrate runs across threads.
- Adds missing indexes for hot paths:
  * ``ix_runs_thread_status_created`` (``get_in_flight_run_for_thread``)
  * ``ix_runs_status_finished`` (``purge_before``)
  * ``ix_tool_invocations_run_id`` (``purge_before`` / checkpoint replay clone)
  * ``ix_workers_current_run_id`` (``complete_run`` / ``fail_run`` worker clear)
  * ``ix_workers_status_heartbeat`` (``find_stale_workers``)

Revision ID: 0010
Revises: 0009
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0010"
down_revision: str | None = "0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table("runs") as batch_op:
            batch_op.drop_constraint("uq_runs_idempotency_key", type_="unique")
            batch_op.create_unique_constraint(
                "uq_runs_thread_idempotency_key", ["thread_id", "idempotency_key"]
            )
    else:
        op.drop_constraint("uq_runs_idempotency_key", "runs", type_="unique")
        op.create_unique_constraint(
            "uq_runs_thread_idempotency_key", "runs", ["thread_id", "idempotency_key"]
        )

    op.create_index(
        "ix_runs_thread_status_created",
        "runs",
        ["thread_id", "status", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_runs_status_finished",
        "runs",
        ["status", "finished_at"],
        unique=False,
    )
    op.create_index(
        "ix_tool_invocations_run_id",
        "tool_invocations",
        ["run_id"],
        unique=False,
    )
    op.create_index(
        "ix_workers_current_run_id",
        "workers",
        ["current_run_id"],
        unique=False,
    )
    op.create_index(
        "ix_workers_status_heartbeat",
        "workers",
        ["status", "last_heartbeat_at"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_workers_status_heartbeat", table_name="workers")
    op.drop_index("ix_workers_current_run_id", table_name="workers")
    op.drop_index("ix_tool_invocations_run_id", table_name="tool_invocations")
    op.drop_index("ix_runs_status_finished", table_name="runs")
    op.drop_index("ix_runs_thread_status_created", table_name="runs")

    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table("runs") as batch_op:
            batch_op.drop_constraint("uq_runs_thread_idempotency_key", type_="unique")
            batch_op.create_unique_constraint("uq_runs_idempotency_key", ["idempotency_key"])
    else:
        op.drop_constraint("uq_runs_thread_idempotency_key", "runs", type_="unique")
        op.create_unique_constraint("uq_runs_idempotency_key", "runs", ["idempotency_key"])
