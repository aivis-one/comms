"""The jobs whose type delivers to the first channel with an address (B).

Revision ID: 0044_first_with_address_jobs
Revises: 0043_login_codes
Create Date: 2026-11-30

ONE NEW TABLE, first_with_address_jobs; nothing of another table
changes (the form of v4.4, section 0: migrations are new tables only).
A row is a job accepted for a type that declared
`delivery: first_with_address` -- the type's rule AT INTAKE, a snapshot
like notifications.channels. No row is the default rule, `every`. The
row has no other column: the one fact it holds is that it exists.

Its primary key is the job's id, which is also the cascade's lookup; it
hangs off the job by ON DELETE CASCADE, so retention takes it with the
job, after the job (the order of row locks, app/engine/service.py).

EXISTING ROWS: none is written. Every job accepted before this revision
was accepted under `every`, and no row is exactly that.

THE DOWNGRADE drops the table: the jobs it named are resolved by
`every`, the one rule the code before it knows.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0044_first_with_address_jobs"
down_revision: str | None = "0043_login_codes"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "first_with_address_jobs",
        sa.Column(
            "notification_id",
            sa.Uuid(),
            sa.ForeignKey("notifications.id", ondelete="CASCADE"),
            primary_key=True,
        ),
    )


def downgrade() -> None:
    op.drop_table("first_with_address_jobs")
