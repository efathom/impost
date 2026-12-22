"""Add runs.reclaim_count, sagas.updated_at, and ix_sagas_status.

- ``runs.reclaim_count`` caps poison-pill crash-reclaim loops so a run that
  repeatedly kills workers transitions to ``failed`` (MaxReclaimsExceeded)
  instead of cycling forever.
- ``sagas.updated_at`` and ``ix_sagas_status`` let the coordinator reaper
  detect sagas stuck in ``compensating`` after a mid-rollback worker crash.

Revision ID: 0011
Revises: 0010
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0011"
down_revision: str | None = "0010"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "runs",
        sa.Column(
            "reclaim_count",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
    )
    op.add_column(
        "sagas",
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_sagas_status", "sagas", ["status"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_sagas_status", table_name="sagas")
    op.drop_column("sagas", "updated_at")
    op.drop_column("runs", "reclaim_count")
