"""The files the product asked for (TI-3).

Revision ID: 0063_inbound_copies
Revises: 0062_inbound_events
Create Date: 2026-12-24

ONE NEW TABLE, inbound_copies (app/inbound/models.py InboundCopy); nothing of
another table changes. A row per request of the product to copy a person's
file into its storage, by the request's key.

ix_inbound_copies_due (app/core/schema_objects.py) is the worker's queue: the
copies not ended, by when they are due. ix_inbound_copies_telegram_id serves
the forgetting, ix_inbound_copies_created_at the purge.

THE DOWNGRADE drops the table: the code before it copies nothing.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0063_inbound_copies"
down_revision: str | None = "0062_inbound_events"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "inbound_copies",
        sa.Column("idempotency_key", sa.String(200), primary_key=True),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column("telegram_id", sa.BigInteger(), nullable=False),
        sa.Column("file_id", sa.Text(), nullable=False),
        sa.Column("mime_type", sa.Text(), nullable=True),
        sa.Column("declared_size", sa.BigInteger(), nullable=True),
        sa.Column("put_url", sa.Text(), nullable=True),
        sa.Column("outcome", sa.String(16), nullable=False),
        sa.Column("failure", sa.String(32), nullable=True),
        sa.Column("size", sa.BigInteger(), nullable=True),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("due_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        # A signed link never outlives the copy it is for.
        sa.CheckConstraint(
            "(outcome = 'pending') = (put_url IS NOT NULL)",
            name="ck_inbound_copies_link_while_pending",
        ),
    )
    op.create_index(
        "ix_inbound_copies_due", "inbound_copies", ["due_at"],
        postgresql_where=sa.text("outcome = 'pending'"),
    )
    op.create_index(
        "ix_inbound_copies_telegram_id", "inbound_copies", ["telegram_id"],
    )
    op.create_index("ix_inbound_copies_created_at", "inbound_copies", ["created_at"])


def downgrade() -> None:
    op.drop_table("inbound_copies")
