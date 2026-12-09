"""The connections of the AI clients and their refresh tokens (O-8).

Revision ID: 0056_oauth_tokens
Revises: 0055_oauth_codes
Create Date: 2026-12-09

TWO NEW TABLES; nothing of another table changes (migrations are new
tables only).

oauth_connections -- a connection of an AI client to a person, made by the
exchange of a code (app/oauth/tokens.py): the person, the client, the
rights the person granted, when it was made and when it was revoked.

  ck_oauth_connections_scopes   at least one right: a code is given only
                                with one
  ck_oauth_connections_revoked  revoked, if ever, after it was made

oauth_refresh_tokens -- the refresh tokens of a connection, by the SHA-256
of the token: the live one and the ones used, each kept until its own
time, so that a used one presented again is known (app/oauth/tokens.py).

  ck_oauth_refresh_tokens_key       the key: 64 hex digits
  ck_oauth_refresh_tokens_lifetime  it expires 30 days after it was made
  ck_oauth_refresh_tokens_used      used, if ever, after it was made

The indexes: a connection by its person (the cascade of a recipient, the
connections of a person); a token by its connection (the revocation of a
connection); a token by its time (the worker's purge).

THE DOWNGRADE drops both tables: the code before it keeps no connection.
The connections are lost; their clients connect again.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0056_oauth_tokens"
down_revision: str | None = "0055_oauth_codes"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "oauth_connections",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column(
            "recipient_id", sa.Uuid(),
            sa.ForeignKey("recipients.id", ondelete="CASCADE"), nullable=False,
            index=True,
        ),
        sa.Column("client_id", sa.String(2048), nullable=False),
        sa.Column("scopes", sa.ARRAY(sa.Text()), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "cardinality(scopes) >= 1", name="ck_oauth_connections_scopes",
        ),
        sa.CheckConstraint(
            "revoked_at >= created_at", name="ck_oauth_connections_revoked",
        ),
    )
    op.create_table(
        "oauth_refresh_tokens",
        sa.Column("key_hash", sa.String(64), primary_key=True),
        sa.Column(
            "connection_id", sa.Uuid(),
            sa.ForeignKey("oauth_connections.id", ondelete="CASCADE"),
            nullable=False, index=True,
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "expires_at", sa.DateTime(timezone=True), nullable=False, index=True,
        ),
        sa.Column("used_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "key_hash ~ '^[0-9a-f]{64}$'", name="ck_oauth_refresh_tokens_key",
        ),
        sa.CheckConstraint(
            "expires_at = created_at + interval '30 days'",
            name="ck_oauth_refresh_tokens_lifetime",
        ),
        sa.CheckConstraint(
            "used_at >= created_at", name="ck_oauth_refresh_tokens_used",
        ),
    )


def downgrade() -> None:
    op.drop_table("oauth_refresh_tokens")
    op.drop_table("oauth_connections")
