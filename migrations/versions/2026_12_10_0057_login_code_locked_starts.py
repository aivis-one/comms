"""The marks of the e-mail sign-in's attempts started under a lock (R-A).

Revision ID: 0057_login_code_locked_starts
Revises: 0056_oauth_tokens
Create Date: 2026-12-10

ONE NEW TABLE, login_code_locked_starts; nothing of another table changes
(migrations are new tables only). A row marks one attempt of login_codes
started while its address was locked: its death feeds no lock
(app/login/codes.py _LOCKED). The start writes it in its transaction; it
goes with its attempt (ON DELETE CASCADE), by the worker's purge.

No index but the primary key: _LOCKED reads a mark by its attempt.

THE DOWNGRADE drops the table: the code before it has no marks, and its
lock is fed by every death again.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0057_login_code_locked_starts"
down_revision: str | None = "0056_oauth_tokens"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "login_code_locked_starts",
        sa.Column(
            "attempt_hash", sa.String(64),
            sa.ForeignKey("login_codes.attempt_hash", ondelete="CASCADE"),
            primary_key=True,
        ),
    )


def downgrade() -> None:
    op.drop_table("login_code_locked_starts")
