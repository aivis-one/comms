"""The HTML of a letter's content, sent in the brand's frame (M-3).

Revision ID: 0049_email_contents
Revises: 0048_address_letters
Create Date: 2026-12-03

ONE NEW TABLE, email_contents; nothing of another table changes
(migrations are new tables only). A row is the `content_html` a
product's request carried: part of the letter, kept as long as the
job's title and body are.

  ck_email_contents_html  the HTML is not empty

Its bound in bytes is the intake's, not the table's. Hangs off the job
by ON DELETE CASCADE: retention takes it with the job.

THE DOWNGRADE drops the table: the code before it refuses `content_html`
as an unknown field, and a job still waiting goes as the letter composed
without it.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0049_email_contents"
down_revision: str | None = "0048_address_letters"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "email_contents",
        sa.Column(
            "notification_id",
            sa.Uuid(),
            sa.ForeignKey("notifications.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("html", sa.Text(), nullable=False),
        sa.CheckConstraint("html <> ''", name="ck_email_contents_html"),
    )


def downgrade() -> None:
    op.drop_table("email_contents")
