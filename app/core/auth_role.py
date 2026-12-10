# =============================================================================
# COMMS Service -- comms-auth's own role of the database (R-F, R-G)
# =============================================================================
#
# comms-auth is the process the internet reaches. It does not log in as
# the database's owner (`comms`, POSTGRES_USER -- a superuser): it logs in
# as ROLE, which may do what the door does and nothing else -- no letter's
# text, no journal, no code of another's letter, no DDL.
#
# ITS RIGHTS ARE ONE TABLE, RIGHTS below, and every run of the machine's
# step `migrate` gives exactly them (converge): a table of the door is a
# row of RIGHTS -- a new table the door reads or writes, a new row; a row
# forgotten is a refusal of the database on the door's way, and the door's
# tests, which run as ROLE (tests/conftest.py, every tests/test_oauth_*.py
# and tests/test_auth_role.py), are red. No default privilege gives ROLE a
# table to come: a table of letters would be among them.
#
# EVERY `migrate` BRINGS THE ROLE TO ITS FORM (converge), in the
# migration's transaction, when the schema is the code's head
# (migrations/env.py) -- not in a migration that runs once: a database
# restored from a dump on a new server has no role (a role is the
# cluster's, a dump holds the database), an old one may have rights,
# settings or a password it should not. So, at every run:
#   - the role made when it is missing;
#   - its attributes: no superuser, no database or role to create, no
#     replication, no bypass of row security, no inheritance; its
#     CONNECTION_LIMIT;
#   - its settings reset (ALTER ROLE ... SET of its own, in this database
#     too) and every membership of it in another role taken back;
#   - every right of it on the schema, its tables, sequences, functions
#     and on the database taken back -- then RIGHTS given, on the tables
#     the schema has;
#   - its login: with the option `oauth` on, LOGIN with the SCRAM-SHA-256
#     verifier of PASSWORD_KEY, computed here (scram_verifier) -- the
#     database never sees the password, nor would its log, should the
#     statement fail; off -- the key is the machine's literal -- NOLOGIN,
#     no password: comms-auth opens no database then
#     (app/core/config.py Settings._validate_auth).
# A refusal of the database at any step rolls the whole run back and is
# told by its class, never with the statement.
#
# KNOWN CEILING: what PUBLIC holds, ROLE holds -- Postgres' defaults:
# CONNECT and TEMPORARY on the database, EXECUTE on functions. They give
# no table of comms; taking them from PUBLIC would take them from every
# role of the cluster, and converge touches ROLE alone.
#
# ITS PASSWORD is PASSWORD_KEY of primer.yaml `env` -- the machine's,
# minted, under `when: oauth` --, read by `migrate` alone (MIGRATE_READS):
# its container is comms-app's, whose environment alone holds the key
# (deploy/docker-compose.yml). No process of comms has it as a setting --
# no repr of the settings can print it; comms-auth meets it in its
# DATABASE_URL only, built by compose, where the sanitizer takes it as a
# URL's password.
# =============================================================================

import base64
import hashlib
import hmac
import re
import secrets

from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError

from app.core.database import POOLS, ProcessRole

ROLE = "comms_auth"
PASSWORD_KEY = "COMMS_AUTH_DB_PASSWORD"
# The keys of primer.yaml `env` the step `migrate` reads (migrations/env.py)
# and no process does (tests/test_primer_yaml.py).
MIGRATE_READS: tuple[str, ...] = (PASSWORD_KEY,)

# What comms-auth does, read from its code (tests/test_auth_role.py and
# every door's test, as ROLE, hold it): a table, its rights.
RIGHTS: tuple[tuple[str, str], ...] = (
    # Its start: the schema must be the code's head.
    ("alembic_version", "SELECT"),
    ("oauth_signing_keys", "SELECT, INSERT, UPDATE, DELETE"),
    # The copies of the clients' documents -- DELETE: a document come
    # crooked drops its copy (app/oauth/copies.py _drop).
    ("oauth_client_documents", "SELECT, INSERT, UPDATE, DELETE"),
    ("oauth_authorization_requests", "SELECT, INSERT, DELETE"),
    ("oauth_sessions", "SELECT, INSERT, DELETE"),
    ("oauth_authorization_codes", "SELECT, INSERT, DELETE"),
    ("oauth_connections", "SELECT, INSERT, UPDATE"),
    ("oauth_refresh_tokens", "SELECT, INSERT, UPDATE, DELETE"),
    # The address book, read; FOR SHARE (the exchange holds the person)
    # asks UPDATE of a column: updated_at, which nothing reads.
    ("recipients", "SELECT, UPDATE (updated_at)"),
    ("recipient_roles", "SELECT"),
    # The sign-ins on the door's page.
    ("login_codes", "SELECT, INSERT, UPDATE"),
    ("login_code_locked_starts", "SELECT, INSERT"),
    ("login_attempts", "SELECT, INSERT, UPDATE"),
    # The job of a code's letter: inserted, never read but the columns the
    # insert reads back; never a text.
    ("notifications", "INSERT, SELECT (created_at)"),
    ("notification_transitions", "INSERT, SELECT (id, xact_id, at)"),
    ("login_letters", "INSERT"),
)

# Twice comms-auth's pool at full overflow: one process, and a second one
# for the moments a restart has both.
_POOL = POOLS[ProcessRole.AUTH]
CONNECTION_LIMIT = 2 * (_POOL.size + _POOL.overflow)

# A value the machine mints: its alphabet, no shorter than 32 (the
# machine's rule of `minted`).
_MINTED = re.compile(r"[A-Za-z0-9_-]{32,}")
# SCRAM-SHA-256 as Postgres keeps it (RFC 5802, RFC 7677): Postgres' own
# default of iterations, a salt of 16 bytes.
_ITERATIONS = 4096
_SALT_BYTES = 16


class RolePasswordError(ValueError):
    """The key is not a value the machine mints: named, never its value."""


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def scram_verifier(password: str, salt: bytes | None = None) -> str:
    """The SCRAM-SHA-256 verifier of `password`, in the form Postgres keeps
    in pg_authid and takes in ALTER ROLE ... PASSWORD as it is:
    SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>."""
    salt = secrets.token_bytes(_SALT_BYTES) if salt is None else salt
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, _ITERATIONS)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    return (
        f"SCRAM-SHA-256${_ITERATIONS}:{_b64(salt)}"
        f"${_b64(stored_key)}:{_b64(server_key)}"
    )


def login_statement(*, oauth_on: bool, password: str | None) -> str:
    """The statement that sets the role's login (the header): LOGIN with
    the verifier of the key's value, the option on; NOLOGIN without a
    password, off. The statement never holds the password."""
    if not oauth_on:
        return f"ALTER ROLE {ROLE} NOLOGIN PASSWORD NULL"
    if password is None or not _MINTED.fullmatch(password):
        raise RolePasswordError(
            f"{PASSWORD_KEY} is required with the option `oauth` on: the "
            f"machine's minted value, at least 32 characters of [A-Za-z0-9_-]."
        )
    return f"ALTER ROLE {ROLE} LOGIN PASSWORD '{scram_verifier(password)}'"


def _form(connection: Connection) -> list[str]:
    """The statements that bring the role to its form but its login (the
    header), for the database as it is now."""
    database = connection.execute(text("SELECT current_database()")).scalar_one()
    memberships = connection.execute(text(
        "SELECT r.rolname FROM pg_auth_members m"
        " JOIN pg_roles r ON r.oid = m.roleid"
        " JOIN pg_roles me ON me.oid = m.member WHERE me.rolname = :role"
    ), {"role": ROLE}).scalars().all()
    present = [
        (table, rights) for table, rights in RIGHTS
        if connection.execute(
            text("SELECT to_regclass(:table)"), {"table": f"public.{table}"},
        ).scalar() is not None
    ]
    statements = [
        f"ALTER ROLE {ROLE} NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION"
        f" NOBYPASSRLS NOINHERIT CONNECTION LIMIT {CONNECTION_LIMIT}",
        f"ALTER ROLE {ROLE} RESET ALL",
        f'ALTER ROLE {ROLE} IN DATABASE "{database}" RESET ALL',
        *[f'REVOKE "{granted}" FROM {ROLE}' for granted in memberships],
        f"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {ROLE}",
        f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM {ROLE}",
        f"REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM {ROLE}",
        f"REVOKE ALL ON SCHEMA public FROM {ROLE}",
        f'REVOKE ALL ON DATABASE "{database}" FROM {ROLE}',
        f"GRANT USAGE ON SCHEMA public TO {ROLE}",
        *[f"GRANT {rights} ON {table} TO {ROLE}" for table, rights in present],
    ]
    return statements


def converge(
    connection: Connection, *, oauth_on: bool, password: str | None,
) -> None:
    """Bring the role to its form at a run of `migrate` (the header), in
    `connection`'s transaction: made when missing, its attributes, its
    settings, its memberships, its rights, its login. A refusal of the
    database is told by its class, never with the statement."""
    login = login_statement(oauth_on=oauth_on, password=password)
    try:
        exists = connection.execute(
            text("SELECT 1 FROM pg_roles WHERE rolname = :role"), {"role": ROLE},
        ).scalar()
        if exists is None:
            connection.exec_driver_sql(f"CREATE ROLE {ROLE} NOLOGIN")
        for statement in _form(connection):
            connection.exec_driver_sql(statement)
        connection.exec_driver_sql(login)
    except DBAPIError as refused:
        raise RuntimeError(
            f"bringing the role {ROLE} to its form was refused by the "
            f"database ({type(refused.orig).__name__})"
        ) from None
