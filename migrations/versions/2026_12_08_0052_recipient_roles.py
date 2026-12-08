"""The roles of a recipient, from the product's snapshot (O-3).

Revision ID: 0052_recipient_roles
Revises: 0051_oauth_signing_keys
Create Date: 2026-12-08

ONE NEW TABLE, recipient_roles; nothing of another table changes
(migrations are new tables only). A row is one role of one recipient as
the product's snapshot names it -- `roles` of user_upserted and of PUT
/api/v1/recipients/{id} (app/audience/sync.py apply_snapshot); no row is
no role. Hangs off the recipient by ON DELETE CASCADE; forgetting deletes
the rows of a tombstone itself (app/forgetting.py), as it does the
group memberships.

  ck_recipient_roles_role  the form of a name of the AI clients' door:
                           [a-z0-9_.:-], 1 to 64 -- app/profile/oauth.py
                           NAME, written here as a value: a migration of
                           v4 imports nothing of `app`
                           (tests/test_migration_chain.py).

The primary key (recipient_id, role) is the reader's probe -- the roles
of THIS recipient.

THE DOWNGRADE drops the table: the code before it knows no role.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0052_recipient_roles"
down_revision: str | None = "0051_oauth_signing_keys"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "recipient_roles",
        sa.Column(
            "recipient_id",
            sa.Uuid(),
            sa.ForeignKey("recipients.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("role", sa.String(64), primary_key=True),
        sa.CheckConstraint(
            "role ~ '^[a-z0-9_.:-]{1,64}$'",
            name="ck_recipient_roles_role",
        ),
    )


def downgrade() -> None:
    op.drop_table("recipient_roles")
