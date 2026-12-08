"""The signing keys of comms-auth (O-4).

Revision ID: 0051_oauth_signing_keys
Revises: 0050_oauth_client_documents
Create Date: 2026-12-08

ONE NEW TABLE, oauth_signing_keys; nothing of another table changes
(migrations are new tables only). A row is one key pair of the instance
(ES256): its state, its private part, its public point and the times of
its states (app/oauth/keys.py).

  uq_oauth_signing_keys_live       at most one current and one next key
  ck_oauth_signing_keys_state      next, current or previous
  ck_oauth_signing_keys_times      the times are the state's: a next key
                                   is not activated, a current one is and
                                   is not retired, a previous one is both
  ck_oauth_signing_keys_public     the kid and the point: 43 characters
                                   each (32 bytes, base64url)

THE DOWNGRADE drops the table: the code before it has no keys. The keys
are lost with it; comms-auth makes new ones at its next start.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0051_oauth_signing_keys"
down_revision: str | None = "0050_oauth_client_documents"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "oauth_signing_keys",
        sa.Column("kid", sa.String(43), primary_key=True),
        sa.Column("state", sa.String(8), nullable=False),
        sa.Column("private_key", sa.LargeBinary(), nullable=False),
        sa.Column("public_x", sa.String(43), nullable=False),
        sa.Column("public_y", sa.String(43), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("activated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retired_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "state IN ('next', 'current', 'previous')",
            name="ck_oauth_signing_keys_state",
        ),
        sa.CheckConstraint(
            "(state = 'next' AND activated_at IS NULL AND retired_at IS NULL)"
            " OR (state = 'current' AND activated_at IS NOT NULL"
            " AND retired_at IS NULL)"
            " OR (state = 'previous' AND activated_at IS NOT NULL"
            " AND retired_at IS NOT NULL)",
            name="ck_oauth_signing_keys_times",
        ),
        sa.CheckConstraint(
            "length(kid) = 43 AND length(public_x) = 43"
            " AND length(public_y) = 43",
            name="ck_oauth_signing_keys_public",
        ),
    )
    op.create_index(
        "uq_oauth_signing_keys_live",
        "oauth_signing_keys",
        ["state"],
        unique=True,
        postgresql_where=sa.text("state IN ('current', 'next')"),
    )


def downgrade() -> None:
    op.drop_table("oauth_signing_keys")
