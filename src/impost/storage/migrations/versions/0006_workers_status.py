"""Explicit worker ``status`` column (dead vs running).

Previously a worker had no explicit liveness flag — ``impost admin worker
list`` and future worker-level reclaim could only infer dead-ness from a
stale ``last_heartbeat_at``. The worker now writes ``status='dead'`` at
exit (SIGTERM) so operators and reclaimers can distinguish a cleanly shut
down worker from a crashed one without waiting out the heartbeat timeout.
Run reclaim continues to be driven by per-run heartbeats; this column is
advisory inventory + a fast operator signal.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "workers",
        sa.Column(
            "status",
            sa.String(),
            nullable=False,
            server_default=sa.text("'running'"),
        ),
    )


def downgrade() -> None:
    op.drop_column("workers", "status")
