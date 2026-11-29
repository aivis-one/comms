"""A product's letter to an address outside the address book (G2).

Revision ID: 0048_address_letters
Revises: 0047_in_app_texts
Create Date: 2026-11-30

ONE NEW TABLE, address_letters; nothing of another table changes (the
form of v4.4, section 0: migrations are new tables only). A row is the
address a product sent a job to (`target_type: address`), as it was
entered, and the letter's language. The job keeps no address: its
target_value is empty. The address is cleared at the job's outcome;
the language stays -- it tells of no one.

  ck_address_letters_address  the address, while kept, is not empty

Hangs off the job by ON DELETE CASCADE: retention takes it with the job.
The sign-in's letter (A-3) keeps its own row, login_letters, whose
address goes with its code -- a product's letter has none.

THE DOWNGRADE drops the table: the code before it refuses the target
"address" from a product, so no job of it is left to send.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0048_address_letters"
down_revision: str | None = "0047_in_app_texts"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "address_letters",
        sa.Column(
            "notification_id",
            sa.Uuid(),
            sa.ForeignKey("notifications.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("address", sa.String(320), nullable=True),
        sa.Column("language", sa.String(3), nullable=False),
        sa.CheckConstraint(
            "address IS NULL OR address <> ''",
            name="ck_address_letters_address",
        ),
    )


def downgrade() -> None:
    op.drop_table("address_letters")
