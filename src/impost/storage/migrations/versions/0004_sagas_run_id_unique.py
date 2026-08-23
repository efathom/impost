"""Enforce one saga per run (fix duplicate-saga race).

Before the runtime adopted the advisory lock in ``get_or_create_saga``, two
concurrent calls for the same run could each SELECT-then-INSERT and create
duplicate ``sagas`` rows — the table had no unique constraint on ``run_id``.

This migration collapses any pre-existing duplicates (keeping the earliest
created row per run, re-pointing its compensations, and dropping orphan
compensation rows that would collide on the surviving saga) and then adds a
unique index so the invariant is enforced at the DB level going forward.

Portable across Postgres + SQLite (the dedup uses Python-side cursor loops
rather than dialect-specific DELETE ... USING).
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()

    # Survivor per run: earliest-created saga (deterministic tie-break on id).
    dupes = bind.execute(
        sa.text("SELECT run_id FROM sagas GROUP BY run_id HAVING count(*) > 1")
    ).fetchall()
    for (run_id,) in dupes:
        keep_id = bind.execute(
            sa.text(
                "SELECT id FROM sagas WHERE run_id = :run ORDER BY created_at ASC, id ASC LIMIT 1"
            ),
            {"run": run_id},
        ).scalar_one()
        # Move compensations off the doomed sagas onto the survivor; drop
        # any that would collide on the survivor's (saga_id, step_seq) PK.
        bind.execute(
            sa.text(
                "DELETE FROM compensations WHERE saga_id <> :keep AND saga_id IN "
                "(SELECT id FROM sagas WHERE run_id = :run) AND step_seq IN "
                "(SELECT step_seq FROM compensations WHERE saga_id = :keep)"
            ),
            {"run": run_id, "keep": keep_id},
        )
        bind.execute(
            sa.text(
                "UPDATE compensations SET saga_id = :keep WHERE saga_id <> :keep "
                "AND saga_id IN (SELECT id FROM sagas WHERE run_id = :run)"
            ),
            {"run": run_id, "keep": keep_id},
        )
        bind.execute(
            sa.text("DELETE FROM sagas WHERE run_id = :run AND id <> :keep"),
            {"run": run_id, "keep": keep_id},
        )

    op.create_index("uq_sagas_run_id", "sagas", ["run_id"], unique=True)


def downgrade() -> None:
    op.drop_index("uq_sagas_run_id", table_name="sagas")
