# =============================================================================
# COMMS Service -- comms-auth's own role of the database (R-F, R-G, R-H)
# =============================================================================
#
# comms-auth is the process the internet reaches. It does not log in as
# the database's owner (`comms`, POSTGRES_USER -- a superuser): it logs in
# as ROLE, which may do what the door does and nothing else -- no letter's
# text, no journal, no code of another's letter, no DDL.
#
# WHAT THE DATABASE ITSELF BOUNDS (migrations 0059, 0060, 0066 -- 0068): of
# the engine's tables ROLE writes the job of the door's letter of a code, as
# the door's code writes it, with its row of login_letters -- to one address
# by the strict rule (app/core/email_address.py) -- and nothing else -- row
# security on notifications, notification_transitions and login_letters; of
# the attempts of a sign-in (login_codes, login_attempts) it meets the door's
# alone, never the product's, inserts a fresh one, and changes only a row's
# count and its end; the address book it never reads -- it finds a person and
# asks whether one is active through the functions of FUNCTION rows of
# RIGHTS, which give an id, a locale and the address that was asked.
#
# ITS RIGHTS ARE ONE TABLE, RIGHTS below, and every run of the machine's
# step `migrate` gives exactly them (converge): a table or a function of
# the door is a row of RIGHTS -- the object of the GRANT, its rights; a new
# table the door reads or writes, a new function it calls, a new row; a row
# forgotten is a refusal of the database on the door's way, and the door's
# tests, which run as ROLE (tests/conftest.py, every tests/test_oauth_*.py
# and tests/test_auth_role.py), are red. No default privilege gives ROLE a
# table to come: a table of letters would be among them.
#
# EVERY `migrate` BRINGS THE ROLE TO ITS FORM (converge), in the
# migration's transaction, when the schema is the code's head
# (migrations/env.py: a command that leads the schema to the head, never
# one that reads) -- not in a migration that runs once: a database
# restored from a dump on a new server has no role (a role is the
# cluster's, a dump holds the database), an old one may have rights,
# settings or a password it should not. So, at every run:
#   - the role made when it is missing;
#   - its attributes: no superuser, no database or role to create, no
#     replication, no bypass of row security, no inheritance; its
#     CONNECTION_LIMIT; a password valid for ever (VALID UNTIL
#     'infinity' -- a date passed would shut the door with the run green);
#   - its settings reset (ALTER ROLE ... SET of its own, in this database
#     too) and every membership of it in another role taken back;
#   - every right of it on the schema, its tables, sequences, routines
#     (functions and procedures) and on the database taken back -- then
#     RIGHTS given, on the tables and functions the schema has; EXECUTE
#     on a function of RIGHTS taken from PUBLIC (Postgres gives it to
#     every role);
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
# CONNECT and TEMPORARY on the database, EXECUTE on functions (but the
# door's own, above), pg_notify on any channel. They give no table of
# comms; taking them from PUBLIC would take them from every role of the
# cluster, and converge touches ROLE alone.
#
# KNOWN CEILING: the limits of the starts of a code (app/login/codes.py:
# the windows of an address and of the door, the lock of an address) are
# the code's, not the database's: a door broken into sends the letter of
# a code to any address, as many as it likes -- the letter of the door,
# never another text. Binding them in the database is a second writer of
# the starts.
#
# KNOWN CEILING: five columns of the letter's job are the product's profile's
# (category, push_on, recipient_schedule, retry_max_attempts,
# retry_backoff_seconds), which the database does not know: a door broken
# into gives them any value their CHECKs take. Ten minutes bound the job.
#
# KNOWN CEILING: the advisory locks of Postgres are any role's (PUBLIC): a
# door broken into may hold the one of the product's key of an address, and
# the product's starts of it wait (app/login/codes.py).
#
# KNOWN CEILING: the address of the letter's row is held to the strict rule
# but for the characters Unicode has not assigned or leaves to private use:
# app/core/email_address.py refuses them, the policy takes them. None makes
# a second addressee or a header.
#
# KNOWN CEILING: LOCK TABLE. A right to write a table is a right to lock it:
# a door broken into may hold any table it inserts into in ROW EXCLUSIVE --
# the next `migrate` that changes it ends at its lock_timeout -- and in
# ACCESS EXCLUSIVE those it may UPDATE or DELETE as a whole, which are the
# door's own (oauth_sessions, oauth_authorization_requests,
# oauth_authorization_codes, oauth_client_documents and the rest of RIGHTS).
# While it holds them all, the worker's six purges of them give up after half
# a second each: one maintenance pass an hour is three seconds longer, the
# others are not (app/worker.py _isolated); the purges catch up within an
# hour of the locks' end. The forgetting of a person (app/forgetting.py), by
# the consumer or by DELETE /recipients/{id}, gives up after half a second,
# too, for a lock of such a table or for the advisory lock of what the person
# sent the bot (app/inbound/feed.py erase_of). The consumer's event is held:
# tried again at every pass over the pending list, until the locks end
# (app/transport/consumer.py); the request is answered 503, the product's to
# repeat. So does the revocation of a person's connections: by a snapshot of
# `active: false` (app/forgetting.py take_snapshot) -- its event held, or PUT
# /recipients/{id} answered 503, the snapshot not written either --, and by
# POST /oauth/connections/revoke (app/api/oauth.py), 503. Each such event is
# half a second of the stream at every pass over the pending list. The
# listing of a person's connections only reads, and waits the process's own
# limit.
#
# KNOWN CEILING: the person's row. A door broken into may hold it FOR SHARE
# (door_person_held), or FOR KEY SHARE, by the foreign key of a row it inserts
# for the person (a session, a code, a connection) and does not commit. The
# tombstone waits there for an attempt in flight, which holds the row as such
# an insert does, so the forgetting waits for the door as long: the longest an
# attempt may hold its row, which the product's profile decides, and 30 s
# (app/core/database.py wait_seconds) -- 150 s where the hold is 120. Then it
# fails: the event is held and tried again, the stream waiting each time; the
# request is answered 500. To mend when it is seen: ask who holds the row
# (pg_blocking_pids, the role's name) while waiting. Rejected: the row taken
# FOR NO KEY UPDATE first, briefly -- it tells FOR SHARE from an attempt, not
# the insert, and a snapshot, the settings and the exchange of a code of that
# person would wait while the forgetting waits for an attempt.
#
# KNOWN CEILING: rows past their time. A door broken into may insert as many
# as it likes into its own tables and the sign-in's. The purges take them in
# batches, half a second a purge at every maintenance pass while any are left
# (app/core/database.py purge_in_batches): a pass is some four to six seconds
# longer with a million in each table, and a table filled faster than that
# grows until the door is closed to whoever broke in. The log says
# door_purge_behind once an hour, with the table and the rows deleted. A pass
# in which every purge ends by its limits is longer -- 19 s measured with the
# statements slowed to them -- and comes once an hour.
#
# KNOWN CEILING: the policies of 0059, 0066 and 0067 are TO PUBLIC -- a role
# of another process, when there is one, meets them as ROLE does, until it
# has its own.
#
# KNOWN CEILING: one database of comms on a cluster. The role is the
# cluster's: an alembic command that leads another database of the same
# cluster to its head brings the one role to that run's option and
# password (the suite on a cluster beside a *_test database gives the role
# the suite's password). On a box the stack has a Postgres of its own with
# one database.
#
# KNOWN CEILING: the role shuts itself out. Postgres lets any role change
# its own password and its own settings (default_transaction_read_only,
# say): the door is dead until the next `migrate` brings the role back.
# The timeout of a transaction left open is set on the door's connections
# (app/core/database.py, at connect), not on the role: a door broken into
# lifts it in its own session -- and may hold a person FOR SHARE
# (door_person_held) in a transaction it never ends, as it may any row it
# writes.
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
# every door's test, as ROLE, hold it): the object of the GRANT -- a
# table by its name, a function as FUNCTION <name>(<arguments>) --, its
# rights.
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
    # The address book: no right on it -- a person found, and whether one
    # is active, held FOR SHARE in the exchange (O-9), by the functions of
    # 0059.
    ("FUNCTION door_person_by_telegram(bigint)", "EXECUTE"),
    ("FUNCTION door_person_by_email(text)", "EXECUTE"),
    ("FUNCTION door_person_active(uuid)", "EXECUTE"),
    ("FUNCTION door_person_held(uuid)", "EXECUTE"),
    ("recipient_roles", "SELECT"),
    # The sign-ins on the door's page.
    # A code's attempts: the door's rows alone (0066's row security). Of a
    # row, the wrong codes counted, taken, dead -- the address, the label and
    # the code's HMAC are erased by the table's trigger, not by the role.
    (
        "login_codes",
        "SELECT, INSERT, UPDATE (failures, taken_at, exhausted_at)",
    ),
    ("login_code_locked_starts", "SELECT, INSERT"),
    # Telegram's attempts, the door's alone (0067's row security): taken, and
    # the verifier erased by the table's trigger. By the column -- UPDATE of
    # the whole table is also the right to LOCK it from the product.
    ("login_attempts", "SELECT, INSERT, UPDATE (taken_at)"),
    # The job of a code's letter, and nothing else (0059's row security):
    # inserted; read back the columns the insert returns and the ones the
    # policies of its journal and its letter ask; never a text.
    ("notifications", "INSERT, SELECT (id, type, created_at)"),
    # Of the journal, the columns of a row but its id, its transaction and
    # its time -- the database's (R-K: no future id taken); what the row
    # holds, 0060's policy: the first step of the role's own letter.
    (
        "notification_transitions",
        "INSERT (notification_id, recipient_id, channel, subject, step,"
        " outcome, attempt, wait_reason, wait_until, failure_class, category,"
        " error, provider_text, template_unresolved),"
        " SELECT (id, xact_id, at)",
    ),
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


_FUNCTION = "FUNCTION "


def _is_function(target: str) -> bool:
    return target.startswith(_FUNCTION)


def _name(target: str) -> str:
    """A table's name, a function's signature."""
    return target.removeprefix(_FUNCTION)


def _object(target: str) -> str:
    """The object of a GRANT, qualified."""
    if _is_function(target):
        return f"{_FUNCTION}public.{_name(target)}"
    return f"public.{target}"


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
        (target, rights) for target, rights in RIGHTS
        if connection.execute(
            text(
                "SELECT to_regprocedure(:name)" if _is_function(target)
                else "SELECT to_regclass(:name)"
            ),
            {"name": f"public.{_name(target)}"},
        ).scalar() is not None
    ]
    statements = [
        f"ALTER ROLE {ROLE} NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION"
        f" NOBYPASSRLS NOINHERIT CONNECTION LIMIT {CONNECTION_LIMIT}"
        " VALID UNTIL 'infinity'",
        f"ALTER ROLE {ROLE} RESET ALL",
        f'ALTER ROLE {ROLE} IN DATABASE "{database}" RESET ALL',
        *[f'REVOKE "{granted}" FROM {ROLE}' for granted in memberships],
        f"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {ROLE}",
        f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM {ROLE}",
        f"REVOKE ALL ON ALL ROUTINES IN SCHEMA public FROM {ROLE}",
        f"REVOKE ALL ON SCHEMA public FROM {ROLE}",
        f'REVOKE ALL ON DATABASE "{database}" FROM {ROLE}',
        f"GRANT USAGE ON SCHEMA public TO {ROLE}",
        *[
            f"REVOKE ALL ON FUNCTION public.{_name(target)} FROM PUBLIC"
            for target, _ in present if _is_function(target)
        ],
        *[
            f"GRANT {rights} ON {_object(target)} TO {ROLE}"
            for target, rights in present
        ],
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
