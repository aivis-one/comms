"""What people send the Telegram bot (TI-2).

Revision ID: 0062_inbound_events
Revises: 0061_inbound_cursors
Create Date: 2026-12-24

THREE NEW TABLES (app/inbound/models.py); nothing of another table changes.
inbound_events -- the product's feed, 7 days; inbound_files -- the files
people sent, 30 days; inbound_outbox -- the entries owed to the stream.

ix_inbound_events_person_at (app/core/schema_objects.py) serves the limit of
a person's events a minute and the forgetting; the indexes on received_at
serve the purge. The CHECK is the rule of every JSONB of comms (H13).

THE DOWNGRADE drops the tables with what is in them: the code before it
writes and reads none.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0062_inbound_events"
down_revision: str | None = "0061_inbound_cursors"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "inbound_events",
        sa.Column(
            "id", sa.BigInteger(), sa.Identity(always=True), primary_key=True,
        ),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("telegram_id", sa.BigInteger(), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("payload", postgresql.JSONB(none_as_null=True), nullable=False),
        sa.CheckConstraint(
            "payload <> 'null'::jsonb", name="ck_inbound_events_payload_not_json_null",
        ),
    )
    op.create_index(
        "ix_inbound_events_received_at", "inbound_events", ["received_at"],
    )
    op.create_index(
        "ix_inbound_events_person_at", "inbound_events", ["telegram_id", "at"],
    )
    op.create_table(
        "inbound_files",
        sa.Column("ref", sa.Uuid(), primary_key=True),
        sa.Column("telegram_id", sa.BigInteger(), nullable=False),
        sa.Column("file_id", sa.Text(), nullable=False),
        sa.Column("file_unique", sa.Text(), nullable=False),
        sa.Column("sent_as", sa.String(16), nullable=False),
        sa.Column("mime_type", sa.Text(), nullable=True),
        sa.Column("size", sa.BigInteger(), nullable=True),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_inbound_files_telegram_id", "inbound_files", ["telegram_id"])
    op.create_index("ix_inbound_files_received_at", "inbound_files", ["received_at"])
    op.create_table(
        "inbound_outbox",
        sa.Column(
            "event", sa.BigInteger(),
            sa.ForeignKey("inbound_events.id", ondelete="CASCADE"),
            primary_key=True, autoincrement=False,
        ),
    )


def downgrade() -> None:
    op.drop_table("inbound_outbox")
    op.drop_table("inbound_files")
    op.drop_table("inbound_events")
