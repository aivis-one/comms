"""The sessions of the door's page (O-6b).

Revision ID: 0054_oauth_sessions
Revises: 0053_oauth_auth_requests
Create Date: 2026-12-09

ONE NEW TABLE, oauth_sessions; nothing of another table changes
(migrations are new tables only). A row is a person signed in on the
door's page, by the SHA-256 of its cookie's value (app/oauth/signin.py),
for 30 minutes.

  ck_oauth_sessions_key       the key: 64 hex digits
  ck_oauth_sessions_request   the request's key: 64 hex digits
  ck_oauth_sessions_lifetime  it expires 30 minutes after it was made

The person is a recipient: its row is a tombstone when forgotten and is
never deleted by comms, so the CASCADE only follows a deletion nothing does
today. The request has no foreign key (app/oauth/models.py).

THE DOWNGRADE drops the table: the code before it keeps no session. The
people signed in sign in again.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0054_oauth_sessions"
down_revision: str | None = "0053_oauth_auth_requests"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "oauth_sessions",
        sa.Column("key_hash", sa.String(64), primary_key=True),
        sa.Column(
            "recipient_id", sa.Uuid(),
            sa.ForeignKey("recipients.id", ondelete="CASCADE"), nullable=False,
        ),
        sa.Column("request_key_hash", sa.String(64), nullable=False),
        sa.Column("language", sa.String(8), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "key_hash ~ '^[0-9a-f]{64}$'", name="ck_oauth_sessions_key",
        ),
        sa.CheckConstraint(
            "request_key_hash ~ '^[0-9a-f]{64}$'",
            name="ck_oauth_sessions_request",
        ),
        sa.CheckConstraint(
            "expires_at = created_at + interval '30 minutes'",
            name="ck_oauth_sessions_lifetime",
        ),
    )


def downgrade() -> None:
    op.drop_table("oauth_sessions")
