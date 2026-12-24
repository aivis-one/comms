"""The cursor of the Telegram bot's updates (TI-1).

Revision ID: 0061_inbound_cursors
Revises: 0060_door_rows
Create Date: 2026-12-24

ONE NEW TABLE, inbound_cursors; nothing of another table changes. A row per
bot: the offset the next poll starts from, when it last moved, and when
Telegram last answered that another receiver takes the bot's updates
(app/inbound/models.py). No index but the primary key: a row is read by its
bot.

THE DOWNGRADE drops the table: the code before it polls nothing.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0061_inbound_cursors"
down_revision: str | None = "0060_door_rows"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "inbound_cursors",
        sa.Column("bot_id", sa.BigInteger(), primary_key=True, autoincrement=False),
        sa.Column("next_offset", sa.BigInteger(), nullable=True),
        sa.Column("taken_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("conflict_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_table("inbound_cursors")
