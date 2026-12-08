"""The requests of /authorize kept (O-6).

Revision ID: 0053_oauth_auth_requests
Revises: 0052_recipient_roles
Create Date: 2026-12-08

ONE NEW TABLE, oauth_authorization_requests; nothing of another table
changes (migrations are new tables only). A row is one request of GET
/authorize that passed every check, kept while the person signs in and
consents, by the SHA-256 of the token of its sign-in's address
(app/oauth/authorize.py).

  ck_oauth_authorization_requests_key        the key: 64 hex digits
  ck_oauth_authorization_requests_challenge  the code challenge: 43
                                             characters of base64url
  ck_oauth_authorization_requests_state      the state, when given: 1..1024
                                             printable ASCII characters
  ck_oauth_authorization_requests_times      it expires after it was made

THE DOWNGRADE drops the table: the code before it keeps no request. The
requests in flight are lost; their clients start again.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0053_oauth_auth_requests"
down_revision: str | None = "0052_recipient_roles"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "oauth_authorization_requests",
        sa.Column("key_hash", sa.String(64), primary_key=True),
        sa.Column("client_id", sa.String(2048), nullable=False),
        sa.Column("redirect_uri", sa.Text(), nullable=False),
        sa.Column("code_challenge", sa.String(43), nullable=False),
        sa.Column("scopes", sa.ARRAY(sa.Text()), nullable=False),
        sa.Column("resource", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "key_hash ~ '^[0-9a-f]{64}$'",
            name="ck_oauth_authorization_requests_key",
        ),
        sa.CheckConstraint(
            "code_challenge ~ '^[A-Za-z0-9_-]{43}$'",
            name="ck_oauth_authorization_requests_challenge",
        ),
        sa.CheckConstraint(
            "state IS NULL OR (state ~ '^[\\x20-\\x7e]+$'"
            " AND length(state) <= 1024)",
            name="ck_oauth_authorization_requests_state",
        ),
        sa.CheckConstraint(
            "expires_at > created_at",
            name="ck_oauth_authorization_requests_times",
        ),
    )


def downgrade() -> None:
    op.drop_table("oauth_authorization_requests")
