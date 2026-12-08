"""The copies of the AI clients' documents (O-5).

Revision ID: 0050_oauth_client_documents
Revises: 0049_email_contents
Create Date: 2026-12-08

ONE NEW TABLE, oauth_client_documents; nothing of another table changes
(migrations are new tables only). A row is the copy of one AI client's
document, by its address: the fields comms uses and when it was fetched
(app/oauth/copies.py keeps it 48 hours at most).

  ck_oauth_client_documents_redirect_uris  at least one redirect_uri

No index but the primary key: the rows are the documents of the
instance's few hosts, and the worker's purge reads them all.

THE DOWNGRADE drops the table: the code before it has no copies, and a
client is fetched again by the code after it.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0050_oauth_client_documents"
down_revision: str | None = "0049_email_contents"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "oauth_client_documents",
        sa.Column("client_id", sa.String(2048), primary_key=True),
        sa.Column("client_name", sa.Text(), nullable=True),
        sa.Column("logo_uri", sa.Text(), nullable=True),
        sa.Column("redirect_uris", sa.ARRAY(sa.Text()), nullable=False),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "cardinality(redirect_uris) >= 1",
            name="ck_oauth_client_documents_redirect_uris",
        ),
    )


def downgrade() -> None:
    op.drop_table("oauth_client_documents")
