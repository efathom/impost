"""Policy engine tables + cross-host invalidation channel (impost 4.4).

Two tables: `policies` (the live set) and `policy_revisions` (append-only
history, retained across deletes so the audit trail outlives the policy).

The Postgres NOTIFY trigger mirrors migration 0007's shape, but on a single
global channel rather than a per-row one: every API and worker process caches
the whole compiled set, so every host cares about every change.

Revision ID: 0009
Revises: 0008
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0009"
down_revision: str | None = "0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "policies",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("engine", sa.String(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("description", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name", name="uq_policies_name"),
    )
    op.create_index("ix_policies_enabled", "policies", ["enabled"], unique=False)

    op.create_table(
        "policy_revisions",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("policy_id", sa.String(), nullable=False),
        sa.Column("revision", sa.BigInteger(), nullable=False),
        sa.Column("actor", sa.String(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("change", sa.String(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("policy_id", "revision", name="uq_policy_revisions_seq"),
    )

    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    op.execute(
        """
        CREATE OR REPLACE FUNCTION notify_policies_changed() RETURNS trigger AS $$
        BEGIN
            PERFORM pg_notify('policies_changed', COALESCE(NEW.id, OLD.id));
            RETURN COALESCE(NEW, OLD);
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute("DROP TRIGGER IF EXISTS policies_changed_notify ON policies;")
    op.execute(
        """
        CREATE TRIGGER policies_changed_notify
        AFTER INSERT OR UPDATE OR DELETE ON policies
        FOR EACH ROW
        EXECUTE FUNCTION notify_policies_changed();
        """
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        op.execute("DROP TRIGGER IF EXISTS policies_changed_notify ON policies;")
        op.execute("DROP FUNCTION IF EXISTS notify_policies_changed();")
    op.drop_table("policy_revisions")
    op.drop_index("ix_policies_enabled", table_name="policies")
    op.drop_table("policies")
