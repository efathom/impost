"""Persist run ``model`` + ``temperature`` (no more silent drop).

``POST /threads/{tid}/runs`` and the OpenAI compat ``POST /v1/.../runs``
accepted ``model`` / ``temperature`` but dropped them on the floor. Adds
nullable columns to ``runs`` so the request is preserved and the compat
layer can project a real model/temperature onto the OpenAI Run wire object
instead of the ``impost-default`` placeholder.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("runs", sa.Column("model", sa.String(), nullable=True))
    op.add_column("runs", sa.Column("temperature", sa.Float(), nullable=True))


def downgrade() -> None:
    op.drop_column("runs", "temperature")
    op.drop_column("runs", "model")
