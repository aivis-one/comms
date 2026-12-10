"""comms-auth's own role of the database and its rights (R-F).

Revision ID: 0058_auth_role
Revises: 0057_login_code_locked_starts
Create Date: 2026-12-10

NO TABLE CHANGES. The role comms_auth (app/core/auth_role.py ROLE) is made
if the cluster has none -- a role is the cluster's, and another database of
it may have made it already --, NOLOGIN: its login and password are set by
migrations/env.py at every run of alembic, from the key of `migrate`.

Its rights -- what comms-auth does, read from its code, and nothing else:

  alembic_version                   read: the start refuses a schema
                                    that is not the code's head
  the door's tables (O-4 to O-9)    what each step of the door does
  recipients                        read; UPDATE of updated_at alone --
                                    the right FOR SHARE asks for (the
                                    exchange holds the person, O-9): a
                                    column nothing reads, no key, no
                                    contact, no flag
  recipient_roles                   read
  login_codes, login_code_locked_   the e-mail sign-in by a code on the
  starts, login_attempts            door's page (O-6b): its start, its
                                    check, the Telegram sign-in's attempt
  notifications                     INSERT -- the job of the code's letter
                                    -- and created_at, the one column the
                                    insert reads back; never its texts
  notification_transitions          INSERT -- the job's first step of the
                                    journal -- and id, xact_id, at, what
                                    the insert reads back; never a text
  login_letters                     INSERT alone

pg_notify (the wake of the letter's lane) is every role's. No right on
the schema but its use: no CREATE, no DDL; no right on any other table.

A MIGRATION THAT ADDS A TABLE comms-auth uses grants its rights in its
own body (app/core/auth_role.py, the header).

THE DOWNGRADE takes back every right of the role in this database and
drops the role -- unless another database of the cluster still gives it
rights: then it stays, NOLOGIN.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0058_auth_role"
down_revision: str | None = "0057_login_code_locked_starts"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

ROLE = "comms_auth"

_RIGHTS: tuple[tuple[str, str], ...] = (
    ("alembic_version", "SELECT"),
    ("oauth_signing_keys", "SELECT, INSERT, UPDATE, DELETE"),
    ("oauth_client_documents", "SELECT, INSERT, UPDATE"),
    ("oauth_authorization_requests", "SELECT, INSERT, DELETE"),
    ("oauth_sessions", "SELECT, INSERT, DELETE"),
    ("oauth_authorization_codes", "SELECT, INSERT, DELETE"),
    ("oauth_connections", "SELECT, INSERT, UPDATE"),
    ("oauth_refresh_tokens", "SELECT, INSERT, UPDATE, DELETE"),
    ("recipients", "SELECT, UPDATE (updated_at)"),
    ("recipient_roles", "SELECT"),
    ("login_codes", "SELECT, INSERT, UPDATE"),
    ("login_code_locked_starts", "SELECT, INSERT"),
    ("login_attempts", "SELECT, INSERT, UPDATE"),
    ("notifications", "INSERT, SELECT (created_at)"),
    ("notification_transitions", "INSERT, SELECT (id, xact_id, at)"),
    ("login_letters", "INSERT"),
)


def upgrade() -> None:
    op.execute(
        "DO $$ BEGIN"
        f" IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{ROLE}') THEN"
        f" CREATE ROLE {ROLE} NOLOGIN;"
        " END IF; END $$"
    )
    op.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {ROLE}")
    op.execute(f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM {ROLE}")
    op.execute(f"GRANT USAGE ON SCHEMA public TO {ROLE}")
    for table, rights in _RIGHTS:
        op.execute(f"GRANT {rights} ON {table} TO {ROLE}")


def downgrade() -> None:
    op.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {ROLE}")
    op.execute(f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM {ROLE}")
    op.execute(f"REVOKE ALL ON SCHEMA public FROM {ROLE}")
    op.execute(
        "DO $$ BEGIN"
        f" DROP ROLE {ROLE};"
        " EXCEPTION WHEN dependent_objects_still_exist THEN"
        f" ALTER ROLE {ROLE} NOLOGIN PASSWORD NULL;"
        " END $$"
    )
