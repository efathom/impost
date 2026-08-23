"""Add run-events NOTIFY trigger for Postgres (D-followup, SSE push).

The trigger fires NOTIFY 'runs_events_<run_id>' WITH NEW.id payload on every
INSERT to the events table, so the SSE endpoint can LISTEN on its own run's
channel and wake within ms of a new event instead of polling ``read_events``
every 50ms. Channel is per-run (``runs_events_<uuid>``) so each open stream
only wakes for its own run.

SQLite ignores this migration — NOTIFY/LISTEN is Postgres-only, so the
DDL is gated on dialect detection.
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Postgres-only: NOTIFY/LISTEN is not implemented in SQLite.
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    op.execute(
        """
        CREATE OR REPLACE FUNCTION notify_run_events() RETURNS trigger AS $$
        BEGIN
            PERFORM pg_notify('runs_events_' || NEW.run_id, NEW.id);
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        DROP TRIGGER IF EXISTS run_events_notify ON events;
        """
    )
    op.execute(
        """
        CREATE TRIGGER run_events_notify
        AFTER INSERT ON events
        FOR EACH ROW
        EXECUTE FUNCTION notify_run_events();
        """
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    op.execute("DROP TRIGGER IF EXISTS run_events_notify ON events;")
    op.execute("DROP FUNCTION IF EXISTS notify_run_events();")
