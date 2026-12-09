"""The codes of authorization (O-7).

Revision ID: 0055_oauth_codes
Revises: 0054_oauth_sessions
Create Date: 2026-12-09

ONE NEW TABLE, oauth_authorization_codes; nothing of another table
changes (migrations are new tables only). A row is a code given on the
consent, by the SHA-256 of the code (app/oauth/consent.py), for 60 seconds.

  ck_oauth_authorization_codes_key        the key: 64 hex digits
  ck_oauth_authorization_codes_challenge  the code challenge: 43
                                          characters of base64url
  ck_oauth_authorization_codes_lifetime   it expires 60 seconds after it
                                          was made

THE DOWNGRADE drops the table: the code before it keeps no code. The codes
in flight are lost; their clients start again.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0055_oauth_codes"
down_revision: str | None = "0054_oauth_sessions"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "oauth_authorization_codes",
        sa.Column("key_hash", sa.String(64), primary_key=True),
        sa.Column("client_id", sa.String(2048), nullable=False),
        sa.Column("redirect_uri", sa.Text(), nullable=False),
        sa.Column("code_challenge", sa.String(43), nullable=False),
        sa.Column("scopes", sa.ARRAY(sa.Text()), nullable=False),
        sa.Column("resource", sa.Text(), nullable=False),
        sa.Column(
            "recipient_id", sa.Uuid(),
            sa.ForeignKey("recipients.id", ondelete="CASCADE"), nullable=False,
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "key_hash ~ '^[0-9a-f]{64}$'",
            name="ck_oauth_authorization_codes_key",
        ),
        sa.CheckConstraint(
            "code_challenge ~ '^[A-Za-z0-9_-]{43}$'",
            name="ck_oauth_authorization_codes_challenge",
        ),
        sa.CheckConstraint(
            "expires_at = created_at + interval '60 seconds'",
            name="ck_oauth_authorization_codes_lifetime",
        ),
    )


def downgrade() -> None:
    op.drop_table("oauth_authorization_codes")
