"""A model's call holds its job by a lease (RS1).

Revision ID: 0069_attempt_lease
Revises: 0068_letter_row
Create Date: 2026-12-26

notifications.attempt_until: until when an attempt has the job in its call to
a model, by the database's clock -- app/engine/processor.py THE CALL OF A
MODEL. NULL -- in no such call, which is what every row there is says. Only a
`processing` job has one: whatever gives a job its outcome clears it. The
role of comms-auth inserts `pending` jobs alone (0067), so it sets none.

THE DOWNGRADE drops the column with its CHECK.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0069_attempt_lease"
down_revision: str | None = "0068_letter_row"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CHECK = "ck_notifications_attempt_until"


def upgrade() -> None:
    op.execute(
        "ALTER TABLE notifications ADD COLUMN IF NOT EXISTS attempt_until timestamptz"
    )
    op.execute(f"ALTER TABLE notifications DROP CONSTRAINT IF EXISTS {_CHECK}")
    op.execute(
        f"ALTER TABLE notifications ADD CONSTRAINT {_CHECK} "
        f"CHECK (attempt_until IS NULL OR status = 'processing') NOT VALID"
    )
    with op.get_context().autocommit_block():
        op.execute(f"ALTER TABLE notifications VALIDATE CONSTRAINT {_CHECK}")


def downgrade() -> None:
    op.execute("ALTER TABLE notifications DROP COLUMN attempt_until")
