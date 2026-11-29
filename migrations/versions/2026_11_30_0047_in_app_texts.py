"""The inbox text of an in_app delivery, rendered for its recipient (E).

Revision ID: 0047_in_app_texts
Revises: 0046_channel_opt_outs
Create Date: 2026-11-30

ONE NEW TABLE, in_app_texts; nothing of another table changes (the
form of v4.4, section 0: migrations are new tables only). A row is the
title and the body the type's in_app sheet gave one delivery, rendered
in its recipient's language at the send; a field the sheet does not
have is NULL, and the inbox takes it from the job. A type without an
in_app sheet writes no row.

  ck_in_app_texts_some  title IS NOT NULL OR body IS NOT NULL -- a
                        row with neither would be no row at all.

Hangs off the delivery by ON DELETE CASCADE: retention, which deletes
the job and with it its deliveries, takes the text after the delivery
(the order of row locks, app/engine/service.py). The primary key is the
inbox page's probe -- the texts of THESE deliveries.

EXISTING ROWS: none is written. A delivery sent before this revision
had no sheet to render -- the loader refused an in_app sheet until E.

THE DOWNGRADE drops the table: the inbox shows every job's own text, as
the code before it does.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0047_in_app_texts"
down_revision: str | None = "0046_channel_opt_outs"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "in_app_texts",
        sa.Column(
            "delivery_id",
            sa.Uuid(),
            sa.ForeignKey("notification_deliveries.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("title", sa.Text(), nullable=True),
        sa.Column("body", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "title IS NOT NULL OR body IS NOT NULL",
            name="ck_in_app_texts_some",
        ),
    )


def downgrade() -> None:
    op.drop_table("in_app_texts")
