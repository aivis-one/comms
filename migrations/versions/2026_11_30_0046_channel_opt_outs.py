"""A recipient's switch-off of an outside channel (G1).

Revision ID: 0046_channel_opt_outs
Revises: 0045_login_letters
Create Date: 2026-11-30

ONE NEW TABLE, channel_opt_outs; nothing of another table changes (the
form of v4.4, section 0: migrations are new tables only). A row is one
outside channel one recipient switched off in their preferences; no row
is the channel on, the default. Hangs off the recipient by ON DELETE
CASCADE; forgetting deletes the rows of a tombstone itself
(app/forgetting.py), as it does the category mutes.

  ck_channel_opt_outs_channel  one of the outside channels, `email` or
                               `telegram` -- app/core/channels.py
                               OUTSIDE_CHANNELS, written here as values:
                               a migration of v4 imports nothing of `app`
                               (tests/test_migration_chain.py). The inbox
                               cannot be switched off.

The primary key (recipient_id, channel) is the readers' probe -- the
channels THESE recipients switched off (app/engine/service.py).

THE DOWNGRADE drops the table: the code before it knows no switch-off,
so every channel is on again.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0046_channel_opt_outs"
down_revision: str | None = "0045_login_letters"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "channel_opt_outs",
        sa.Column(
            "recipient_id",
            sa.Uuid(),
            sa.ForeignKey("recipients.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("channel", sa.String(20), primary_key=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "channel IN ('email', 'telegram')",
            name="ck_channel_opt_outs_channel",
        ),
    )


def downgrade() -> None:
    op.drop_table("channel_opt_outs")
