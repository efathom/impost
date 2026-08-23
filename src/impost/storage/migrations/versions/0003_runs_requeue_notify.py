"""Notify workers when a run is re-queued via UPDATE (fix liveness gap).

The 0002 trigger only fires on INSERT to ``runs`` where ``status='queued'``.
Re-queues happen via UPDATE in two paths the INSERT trigger misses:

* ``reclaim_run`` — liveness reaper returns a stale run to ``queued``.
* ``set_run_queued`` — HITL resume returns a ``requires_action`` run to
  ``queued``.

Without this trigger, a reclaimed/resumed run sits in ``queued`` on Postgres
until an *unrelated* fresh INSERT fires a NOTIFY — the core crash-recovery
feature stalls on the production backend. This adds a second trigger on
``UPDATE OF status`` so every transition into ``queued`` wakes a worker.

SQLite ignores this migration (NOTIFY/LISTEN is Postgres-only); its claim
loop polls so it never had the gap.
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    op.execute("DROP TRIGGER IF EXISTS runs_requeued_notify ON runs;")
    op.execute(
        """
        CREATE TRIGGER runs_requeued_notify
        AFTER UPDATE OF status ON runs
        FOR EACH ROW WHEN (NEW.status = 'queued' AND OLD.status IS DISTINCT FROM NEW.status)
        EXECUTE FUNCTION notify_runs_queued();
        """
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    op.execute("DROP TRIGGER IF EXISTS runs_requeued_notify ON runs;")
