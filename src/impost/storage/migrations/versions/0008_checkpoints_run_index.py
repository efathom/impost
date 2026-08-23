"""Index checkpoints on (run_id, after_step_seq).

``steps`` and ``events`` each get a run-scoped index for free from their
``uq_*_run_seq`` unique constraints, whose leading column is ``run_id``.
``checkpoints`` has no such constraint, so every ``list_checkpoints`` and
every ``write_checkpoint`` (which reads the run's latest snapshot position)
fell back to a sequential scan of a table that grows with every snapshot of
every run — one per ``_SNAPSHOT_EVERY_N_STEPS`` steps, forever.

Composite rather than ``run_id`` alone: callers always want a run's
checkpoints ordered by ``after_step_seq`` (oldest-first listing, newest for
the replay anchor), so the second column keeps that ordered without a sort.

Revision ID: 0008
Revises: 0007
"""

from __future__ import annotations

from alembic import op

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_index(
        "ix_checkpoints_run_step",
        "checkpoints",
        ["run_id", "after_step_seq"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_checkpoints_run_step", table_name="checkpoints")
