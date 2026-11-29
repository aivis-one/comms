"""The sign-in attempts of the option `login_email` (A-2).

Revision ID: 0043_login_codes
Revises: 0042_login_attempts
Create Date: 2026-11-29

ONE NEW TABLE, login_codes, and its indexes; nothing of another table
changes. A row is one start of a sign-in by a code sent by e-mail: the
FINGERPRINT of its attempt (SHA-256 hex -- the attempt itself is never
stored), the purpose, the address as it was entered and a link's label
(both erased when the attempt is taken or dies), HMACs keyed with the
instance's pepper -- of the address in lower case, of a link's key, of
the browser's IP, of the code (erased when the attempt is taken or
dies) --, the count of wrong codes and the times. The row is deleted by
the worker's purge 24 hours after it was created (app/login/codes.py).

  ck_login_codes_purpose          one of the four purposes
  ck_login_codes_attempt_hash     64 lowercase hex: a fingerprint, never
                                  an attempt
  ck_login_codes_address_key      64 lowercase hex, likewise each HMAC
  ck_login_codes_link_key_hash    (a NULL passes: the column says
  ck_login_codes_ip_key           whether there is one)
  ck_login_codes_code_hash
  ck_login_codes_link             a link's key exactly for a link
  ck_login_codes_label            a label exactly for an open link
  ck_login_codes_open             the code's HMAC exactly while the
                                  attempt is neither taken nor dead
  ck_login_codes_address          the address exactly while the code's
                                  HMAC is there
  ck_login_codes_failures         0 to 5 wrong codes; 5 exactly when dead
  ck_login_codes_one_end          never both taken and dead

The widths (320, 200) are ADDRESS_MAX and LINK_LABEL_MAX of
app/login/codes.py, and the 5 is its MAX_WRONG_CODES, written here as
numbers -- a migration of v4 imports nothing of `app`
(tests/test_migration_chain.py).

ix_login_codes_created_at serves the purge; it is declared in the model
too (app/login/models.py), so autogenerate compares it. The three of the
limits -- by the address, by a link's key, by the IP, each with its
window of created_at -- are this migration's and listed in
app/core/schema_objects.py MIGRATION_OWNED_INDEXES, as are the CHECKs in
MIGRATION_OWNED_CHECKS. The two of a key that may be NULL are partial:
a row without one is never looked up by it.

ONE STEP, no autocommit_block: the table is new, it holds no row a
lock could stop; a failure rolls the whole step back with its stamp.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0043_login_codes"
down_revision: str | None = "0042_login_attempts"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_HEX = "'^[0-9a-f]{64}$'"


def upgrade() -> None:
    op.create_table(
        "login_codes",
        sa.Column("attempt_hash", sa.String(64), primary_key=True),
        sa.Column("purpose", sa.String(8), nullable=False),
        sa.Column("address", sa.String(320), nullable=True),
        sa.Column("address_key", sa.String(64), nullable=False),
        sa.Column("link_label", sa.String(200), nullable=True),
        sa.Column("link_key_hash", sa.String(64), nullable=True),
        sa.Column("ip_key", sa.String(64), nullable=True),
        sa.Column("code_hash", sa.String(64), nullable=True),
        sa.Column("failures", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("taken_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("exhausted_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "purpose IN ('sign_in', 'verify', 'reset', 'link')",
            name="ck_login_codes_purpose",
        ),
        sa.CheckConstraint(
            f"attempt_hash ~ {_HEX}", name="ck_login_codes_attempt_hash",
        ),
        sa.CheckConstraint(
            f"address_key ~ {_HEX}", name="ck_login_codes_address_key",
        ),
        sa.CheckConstraint(
            f"link_key_hash ~ {_HEX}", name="ck_login_codes_link_key_hash",
        ),
        sa.CheckConstraint(f"ip_key ~ {_HEX}", name="ck_login_codes_ip_key"),
        sa.CheckConstraint(
            f"code_hash ~ {_HEX}", name="ck_login_codes_code_hash",
        ),
        sa.CheckConstraint(
            "(purpose = 'link') = (link_key_hash IS NOT NULL)",
            name="ck_login_codes_link",
        ),
        sa.CheckConstraint(
            "(purpose = 'link' AND address IS NOT NULL) = "
            "(link_label IS NOT NULL)",
            name="ck_login_codes_label",
        ),
        sa.CheckConstraint(
            "(taken_at IS NULL AND exhausted_at IS NULL) = "
            "(code_hash IS NOT NULL)",
            name="ck_login_codes_open",
        ),
        sa.CheckConstraint(
            "(code_hash IS NULL) = (address IS NULL)",
            name="ck_login_codes_address",
        ),
        sa.CheckConstraint(
            "failures BETWEEN 0 AND 5 "
            "AND (failures = 5) = (exhausted_at IS NOT NULL)",
            name="ck_login_codes_failures",
        ),
        sa.CheckConstraint(
            "taken_at IS NULL OR exhausted_at IS NULL",
            name="ck_login_codes_one_end",
        ),
    )
    op.create_index(
        "ix_login_codes_created_at", "login_codes", ["created_at"],
    )
    op.create_index(
        "ix_login_codes_address_window", "login_codes",
        ["address_key", "created_at"],
    )
    op.create_index(
        "ix_login_codes_link_window", "login_codes",
        ["link_key_hash", "created_at"],
        postgresql_where=sa.text("link_key_hash IS NOT NULL"),
    )
    op.create_index(
        "ix_login_codes_ip_window", "login_codes", ["ip_key", "created_at"],
        postgresql_where=sa.text("ip_key IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_login_codes_ip_window", table_name="login_codes")
    op.drop_index("ix_login_codes_link_window", table_name="login_codes")
    op.drop_index("ix_login_codes_address_window", table_name="login_codes")
    op.drop_index("ix_login_codes_created_at", table_name="login_codes")
    op.drop_table("login_codes")
