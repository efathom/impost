"""Add runs_queued NOTIFY trigger for Postgres (D5).

The trigger fires NOTIFY 'runs_queued' WITH NEW.id payload on every INSERT
to the runs table where status='queued'. Workers LISTEN runs_queued and
wake within ms instead of polling at POLL_BACKOFF_S=1s.

SQLite ignores this migration — NOTIFY/LISTEN is Postgres-only, so the
DDL is gated on dialect detection.

Revision ID: 0002
Revises: 0001_initial
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Postgres-only: NOTIFY/LISTEN is not implemented in SQLite.
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    op.execute(
        """
        CREATE OR REPLACE FUNCTION notify_runs_queued() RETURNS trigger AS $$
        BEGIN
            PERFORM pg_notify('runs_queued', NEW.id);
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        DROP TRIGGER IF EXISTS runs_queued_notify ON runs;
        """
    )
    op.execute(
        """
        CREATE TRIGGER runs_queued_notify
        AFTER INSERT ON runs
        FOR EACH ROW WHEN (NEW.status = 'queued')
        EXECUTE FUNCTION notify_runs_queued();
        """
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    op.execute("DROP TRIGGER IF EXISTS runs_queued_notify ON runs;")
    op.execute("DROP FUNCTION IF EXISTS notify_runs_queued();")
