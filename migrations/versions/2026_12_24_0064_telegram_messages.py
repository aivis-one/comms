"""The messages sent to Telegram and their buttons (TI-4).

Revision ID: 0064_telegram_messages
Revises: 0063_inbound_copies
Create Date: 2026-12-24

notifications.telegram -- the request's block for the channel telegram, part
of the letter; NULL on every job there is. TWO NEW TABLES
(app/telegram/models.py): telegram_messages -- a message Telegram took, with
its buttons; telegram_message_queue -- a change of one still owed to
Telegram. Both go with the job.

THE COLUMN FIRST, idempotent, then its CHECK validated outside the
transaction, then the tables: a failure in the middle leaves the stamp behind
and the upgrade runs again (migrations/env.py).

THE DOWNGRADE drops the column and the tables with what is in them: the code
before it writes and reads none.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0064_telegram_messages"
down_revision: str | None = "0063_inbound_copies"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CHECK = "ck_notifications_telegram_not_json_null"


def upgrade() -> None:
    op.execute("ALTER TABLE notifications ADD COLUMN IF NOT EXISTS telegram jsonb")
    op.execute(f"ALTER TABLE notifications DROP CONSTRAINT IF EXISTS {_CHECK}")
    op.execute(
        f"ALTER TABLE notifications ADD CONSTRAINT {_CHECK} "
        f"CHECK (jsonb_typeof(telegram) <> 'null') NOT VALID"
    )
    with op.get_context().autocommit_block():
        op.execute(f"ALTER TABLE notifications VALIDATE CONSTRAINT {_CHECK}")
    op.create_table(
        "telegram_messages",
        sa.Column("ref", sa.Uuid(), primary_key=True),
        sa.Column(
            "notification_id", sa.Uuid(),
            sa.ForeignKey("notifications.id", ondelete="CASCADE"), nullable=False,
        ),
        sa.Column("recipient_id", sa.Uuid(), nullable=False),
        sa.Column("bot_id", sa.BigInteger(), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("message_id", sa.BigInteger(), nullable=False),
        sa.Column("buttons", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column("one_shot", sa.Boolean(), nullable=False),
        sa.Column("pressed_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "one_shot OR pressed_at IS NULL", name="ck_telegram_messages_pressed",
        ),
    )
    op.create_index(
        "uq_telegram_messages_place", "telegram_messages",
        ["bot_id", "chat_id", "message_id"], unique=True,
    )
    op.create_index(
        "ix_telegram_messages_notification_id", "telegram_messages",
        ["notification_id"],
    )
    op.create_index(
        "ix_telegram_messages_recipient_id", "telegram_messages", ["recipient_id"],
    )
    op.create_table(
        "telegram_message_queue",
        sa.Column(
            "id", sa.BigInteger(), sa.Identity(always=True), primary_key=True,
        ),
        sa.Column(
            "message", sa.Uuid(),
            sa.ForeignKey("telegram_messages.ref", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column(
            "next_try_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_index(
        "ix_telegram_message_queue_message", "telegram_message_queue", ["message"],
    )
    op.create_index(
        "ix_telegram_message_queue_next_try_at", "telegram_message_queue",
        ["next_try_at"],
    )


def downgrade() -> None:
    op.drop_table("telegram_message_queue")
    op.drop_table("telegram_messages")
    op.execute("ALTER TABLE notifications DROP COLUMN telegram")
