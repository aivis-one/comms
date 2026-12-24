# =============================================================================
# COMMS Service -- pytest conftest
# =============================================================================
#
# TEST DB CONTRACT (handoff item 6):
#   - Tests run against an EMPTY database (fresh CI service container /
#     clean local db). The schema is brought up ONLY via
#     `alembic upgrade head` -- never create_all. The session-scoped
#     fixture below shells out to the same alembic CLI the VPS uses.
#   - Cross-test isolation: an autouse fixture deletes all comms rows
#     (ORM delete(), FK order) before every test.
#
# STUB PRODUCT PROFILE (handoff item 3 / Phase 2 item 1):
#   Notification types and templates come from the profile registry.
#   Since Phase 2 the test profile lives ON DISK as a real fixture
#   directory (tests/fixtures/profile: types.yaml + templates/) and is
#   loaded through the REAL loader (app/profile/loader.py) -- every
#   test run exercises the same code path the service uses at startup,
#   and the fixture YAML doubles as the reference shape for the
#   product's comms-profile/.
#
# ENVIRONMENT:
#     channels switched off,
#     channel keys empty   -> nothing ever leaves the process (the
#                             CHANNEL FENCE below, set by this file)
#     TEMPLATES_DIR empty  -> startup profile load is a no-op in dev;
#                             the stub_profile fixture installs the
#                             fixture profile explicitly per test
#   DATABASE_URL must be set and must name a *_test database -- see the
#   guard below. The development default is NOT usable for tests, and
#   that is deliberate (T-78).
#
# WHY THERE IS A GUARD ON THE DATABASE NAME (T-78):
#   The autouse clean_db fixture below DELETES ALL COMMS ROWS before
#   every test -- threads, messages, recipients, section rosters. Point
#   the suite at the live database and it empties it, quietly and
#   completely, in the first second of the run.
#
#   Nothing structural prevents that from being pointed anywhere: the
#   deployed image ships tests/ AND the dev dependencies, so a bare
#   `docker compose exec comms-app pytest` inside the running stack is
#   one command away, and it would inherit the container's live
#   DATABASE_URL. An IDE run with no environment does the same thing
#   through the development default, which names the dev database.
#
#   So the contract is the database NAME and nothing else: it must end
#   in `_test`. There is no override flag and no escape variable on
#   purpose -- one would be set once "just to run it here" and stay set,
#   and a guard that can be turned off reads as a setting rather than as
#   "you are about to erase production".
#
# CHANNEL FENCE -- why this file writes os.environ before importing app:
#   A channel is live when its flag is true and its key set full
#   (app/core/channels.py), and the suite may run where a live channel
#   sits in the environment (the deployed container carries the real
#   bot token). So the fence lives HERE, not in whoever invokes pytest:
#   before the settings object is built, every channel's flag is set to
#   false and every declared key blanked, and every external channel
#   reads as not configured. The keys are blanked as well, so a test that switches a
#   channel on gets exactly the keys it passes and never the
#   environment's. The flags and keys come from the channel spec, so a
#   channel added later is fenced without anyone remembering. A test
#   that needs a LIVE channel builds one explicitly, its flag true
#   (formatters.build_formatters with full settings and a fake Bot), and
#   a test of a switched-off channel passes its flag false itself rather
#   than lean on this fence.
#   The modules (app/core/modules.py: `login`) are fenced the same way,
#   from their own registry: every module flag false, every module key
#   blanked -- a test that switches one on passes its flag and keys.
#   Second line: the network tripwire fixtures below make any real
#   outbound request fail the test -- ONE PER CLIENT LIBRARY. The
#   telegram tripwire patches aiogram's transport, which says nothing
#   about plain HTTP: an email double that forgot to inject a fake
#   client would have walked straight out to the provider.
#
#   COMMS_SERVICE_TOKEN is required to start (LEG-1: comms has one mode,
#   and the API is always closed) -- so the fence also supplies the
#   suite's token, replacing whatever the environment holds (the suite
#   never needs a real one). The autouse `suite_token` fixture keeps it
#   the token in force for every test, and `client` / `bare_client`
#   present it; a request without a token goes through
#   `anonymous_client`. Auth itself is exercised explicitly in
#   test_api_auth / test_api_recipients.
# =============================================================================

# ruff: noqa: E402 -- the fence below must run before any settings import.

from __future__ import annotations

import os

from app.core.channels import channel_env_keys, channel_flag_keys
from app.core.modules import module_env_keys, module_flag_keys

for _key in channel_flag_keys() + module_flag_keys():
    os.environ[_key] = "false"
for _key in channel_env_keys() + module_env_keys():
    os.environ[_key] = ""
# The suite's service token: in force for every test (`suite_token`),
# presented by `client` and `bare_client`. Not of a real key's shape.
SUITE_SERVICE_TOKEN = "suite-service-token"
os.environ["COMMS_SERVICE_TOKEN"] = SUITE_SERVICE_TOKEN

import asyncio
import subprocess
import sys
import uuid
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, event, text
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from app.audience.models import CategoryMute, GroupMembership, Recipient
from app.core.config import settings
from app.core.database import (
    ProcessRole,
    dispose_engine,
    get_engine,
    get_session_factory,
    set_attempt_hold,
    set_process_role,
)
from app.engine.formatters import reset_formatters
from app.engine.models import IntakeOutcome, Notification, NotificationDelivery
from app.engine.service import longest_attempt_hold
from app.inbound.models import (
    InboundCopy,
    InboundCursor,
    InboundEvent,
)
from app.login.models import LoginAttempt, LoginCode, LoginCodeLockedStart
from app.messaging.models import Message, Section, Thread, ThreadReadState
from app.oauth.models import AuthorizationRequest, ClientDocument, SigningKey
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from app.telegram.models import InboundFile
from tests.helpers import OWNER_URL, owner_session_factory, sql_shape

REPO_ROOT = Path(__file__).resolve().parents[1]

# The one rule. A database whose name does not end in this is not a test
# database, whoever says otherwise.
TEST_DB_SUFFIX = "_test"


def require_test_database(database_url: str) -> str:
    """Return the target database name, or refuse to let the run start.

    Takes the URL as an argument rather than reading settings itself, so
    the rule can be exercised directly against every shape of URL a
    caller can produce (tests/test_db_guard.py) instead of only against
    whatever this machine happens to be configured with.

    A malformed URL is a REFUSAL, not a pass: an exception on the way to
    reading the name would otherwise be the one path that skips the
    check entirely.
    """
    try:
        name = make_url(database_url).database or ""
    except ArgumentError as exc:
        raise pytest.UsageError(
            f"Refusing to run the test suite: DATABASE_URL is not a URL "
            f"this suite can read a database name out of ({exc}). The "
            f"name must end with {TEST_DB_SUFFIX!r}."
        ) from exc

    if not name.endswith(TEST_DB_SUFFIX):
        raise pytest.UsageError(
            f"Refusing to run the test suite against database {name!r}: "
            f"it is not a test database (the name must end with "
            f"{TEST_DB_SUFFIX!r}). This suite DELETES ALL ROWS before "
            f"every test, so running it here would empty that database. "
            f"Export DATABASE_URL pointing at a *_test database "
            f"('comms_test', as CI does)."
        )
    return name


def pytest_sessionstart(session: pytest.Session) -> None:
    """Fail-closed guard, before anything else in the run.

    A session hook rather than a fixture: it fires once, before
    collection, before apply_migrations, before clean_db, and it fires
    the same way whether the run is the whole suite, one file, or one
    test. A fixture could be skipped by selecting tests that do not use
    it; this cannot.

    Reads settings.database_url, NOT os.environ, and that is the whole
    point: with DATABASE_URL unset the settings layer substitutes the
    development default, which names the LIVE dev database. A guard
    reading raw environment would see nothing there and stay silent in
    exactly the case it exists for.
    """
    require_test_database(settings.database_url)

# ---------------------------------------------------------------------------
# Fixture product profile (loaded from disk through the real loader)
# ---------------------------------------------------------------------------

FIXTURE_PROFILE_DIR = REPO_ROOT / "tests" / "fixtures" / "profile"

# Loaded once at collection time: a broken fixture profile fails the
# whole run loudly instead of failing every test individually.
_FIXTURE_PROFILE = load_profile(FileProfileSource(FIXTURE_PROFILE_DIR))


# ---------------------------------------------------------------------------
# Schema: alembic upgrade head, once per session (never create_all)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# localhost as on the stand (TX-1 FIX): two addresses, ::1 then 127.0.0.1
# ---------------------------------------------------------------------------

LOCALHOST_TWO_ADDRESSES_ENV = "COMMS_TEST_LOCALHOST_TWO_ADDRESSES"


@pytest.fixture(scope="session", autouse=True)
def localhost_as_on_the_stand() -> Generator[None, None, None]:
    """With COMMS_TEST_LOCALHOST_TWO_ADDRESSES=1, `localhost` resolves to
    ::1 and then 127.0.0.1 in this process, as on the stand -- where a
    refused connection comes as asyncio's combined OSError, which a
    sandbox resolving it to 127.0.0.1 alone never sees (TX-1 FIX). The
    suite runs both ways: unset (the sandbox's resolver) and set."""
    if os.environ.get(LOCALHOST_TWO_ADDRESSES_ENV) != "1":
        yield
        return
    import socket

    original = socket.getaddrinfo

    def two_addresses(host: Any, *args: Any, **kwargs: Any) -> Any:
        if host == "localhost":
            return original("::1", *args, **kwargs) + original(
                "127.0.0.1", *args, **kwargs,
            )
        return original(host, *args, **kwargs)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(socket, "getaddrinfo", two_addresses)
        yield


@pytest.fixture(scope="session", autouse=True)
def apply_migrations() -> None:
    """Bring the schema up via the alembic CLI -- same path as the VPS."""
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        check=True,
        cwd=REPO_ROOT,
    )


@pytest.fixture(scope="session", autouse=True)
async def dispose_engine_at_end() -> AsyncGenerator[None, None]:
    """Dispose the lazy engine when the test session ends."""
    yield
    await dispose_engine()


# ---------------------------------------------------------------------------
# Per-test isolation
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def worker_process_role() -> None:
    """Every test runs as the worker process (H7): the engine refuses a
    process without a role (app/core/database.py ProcessRole), and the
    worker's pool is the one the lane budgets are held to. Before
    clean_db, which opens the first session; set again for each test,
    since app/main.py lifespan (run by a few tests) names the API. The
    attempt's hold with it, which the engine's limits are derived from
    (W5-3): off the settings and the profile installed at the time --
    the engine is the session's, made once, before the first test's
    profile."""
    set_process_role(ProcessRole.WORKER)
    set_attempt_hold(longest_attempt_hold())


@pytest.fixture(autouse=True)
async def clean_db(
    worker_process_role: None, apply_migrations: None,
) -> AsyncGenerator[None, None]:
    """Delete all comms rows before each test (ORM delete, FK order) --
    as the database's owner, whichever role the test's code runs as
    (door_role below)."""
    factory = owner_session_factory()
    async with factory() as session:
        # Messaging (Phase 4a) -- child-first, and ALL before Recipient:
        # the client / sender / participant FKs are RESTRICT, so a
        # recipient cannot be deleted while a thread / message /
        # read-state still references it.
        await session.execute(delete(ThreadReadState))
        await session.execute(delete(Message))
        await session.execute(delete(Thread))
        await session.execute(delete(Section))
        await session.execute(delete(NotificationDelivery))
        # Intake records (F1.2) reference notifications with SET NULL:
        # deleting the job alone would leave them behind.
        await session.execute(delete(IntakeOutcome))
        await session.execute(delete(Notification))
        await session.execute(delete(CategoryMute))
        await session.execute(delete(GroupMembership))
        await session.execute(delete(Recipient))
        # The sign-in attempts (L-2) and the codes' attempts (A-2):
        # tables of their own, no FK.
        await session.execute(delete(LoginAttempt))
        # The marks of attempts started under a lock (R-A) go with their
        # attempts (ON DELETE CASCADE); named for the list.
        await session.execute(delete(LoginCodeLockedStart))
        await session.execute(delete(LoginCode))
        # The copies of the AI clients' documents (O-5): no FK either.
        await session.execute(delete(ClientDocument))
        # The signing keys (O-4): no FK either.
        await session.execute(delete(SigningKey))
        # The requests of /authorize kept (O-6): no FK either.
        await session.execute(delete(AuthorizationRequest))
        # The cursor of the bot's updates (TI-1), what they brought (TI-2;
        # the outbox goes with its events): no FK either.
        await session.execute(delete(InboundCursor))
        await session.execute(delete(InboundEvent))
        await session.execute(delete(InboundFile))
        await session.execute(delete(InboundCopy))
        await session.commit()
    yield


# -----------------------------------------------------------------------------
# The door's tests run as comms-auth's role (R-G)
# -----------------------------------------------------------------------------
#
# Every test of a module of the door -- tests/test_oauth_*.py and
# tests/test_auth_role.py -- runs the code under test as comms_auth, the
# role comms-auth logs in as on a box (app/core/auth_role.py): the
# engine of the code (app/core/database.py) logs in as it, so a right the
# door needs and the role lacks is a refusal of the database, red here --
# a new test of the door needs no line for it. What the test does itself
# is the owner's (tests/helpers.py owner_session_factory).
#
# The role is in its form before each such test, whatever ran before it:
# as `migrate` leaves it (converge), the option on, with a password of
# the suite. A test that runs alembic -- tests/test_deploy_hardening.py,
# tests/test_auth_role.py -- runs converge with the suite's environment,
# the option off: NOLOGIN, no password; a test that changes the role
# (tests/test_auth_role.py) leaves it otherwise. So before each test one
# read as the owner -- the role's login, its verifier, the grants of the
# schema -- is compared with what the last bringing left; another, and
# the role is brought again. A test of another module that logs in as
# the role (tests/test_comms_auth.py) asks for the same fixture.
#
# A test of a module of the door that runs ANOTHER process's code -- the
# API of comms-app, the consumer, the worker, which log in as the owner
# on a box -- says so: @pytest.mark.other_process("<the process>"), on the
# test, or on the module when no test of it runs the door's code.

_DOOR_MODULES = ("test_oauth_", "test_auth_role")
# A value of the machine's alphabet, assembled at run time (§0 §10).
SUITE_ROLE_PASSWORD = "suiteAuthRole" + "q" * 24


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "other_process(name): a test of a module of the door that runs the "
        "code of another process, as the database's owner (R-G)",
    )


def runs_as_the_door(node: pytest.Item) -> bool:
    """A test of a module of the door, not marked as another process's."""
    module = node.module.__name__.rsplit(".", 1)[-1] if node.module else ""
    return module.startswith(_DOOR_MODULES) and (
        node.get_closest_marker("other_process") is None
    )


def role_url() -> str:
    """The suite's database as comms_auth logs in to it."""
    from sqlalchemy.engine import make_url

    from app.core.auth_role import ROLE

    return make_url(settings.database_url).set(
        username=ROLE, password=SUITE_ROLE_PASSWORD,
    ).render_as_string(hide_password=False)


# The role's form as the owner reads it: its login and stored verifier,
# and the grants of every relation of the schema, of a table and of its
# columns -- what converge sets and a test may change.
_THE_FORM = text(
    "SELECT a.rolcanlogin, a.rolpassword, a.rolconnlimit,"
    " (SELECT count(*) FROM pg_db_role_setting s WHERE s.setrole = a.oid),"
    " (SELECT count(*) FROM pg_auth_members m WHERE m.member = a.oid),"
    " (SELECT string_agg(c.relname || '=' || coalesce(c.relacl::text, '')"
    "   || coalesce((SELECT string_agg(t.attname || t.attacl::text, ','"
    "     ORDER BY t.attnum) FROM pg_attribute t"
    "     WHERE t.attrelid = c.oid AND t.attacl IS NOT NULL), ''),"
    "   ';' ORDER BY c.relname)"
    "  FROM pg_class c WHERE c.relnamespace = 'public'::regnamespace)"
    " FROM pg_authid a WHERE a.rolname = 'comms_auth'"
)
_brought: list[tuple[Any, ...]] = []  # the form the last bringing left


_reader: dict[asyncio.AbstractEventLoop, AsyncEngine] = {}


async def _the_form() -> tuple[Any, ...] | None:
    """One read as the owner, on an engine of its own kept for the loop:
    a new connection per test of the door was most of the cost."""
    loop = asyncio.get_running_loop()
    if loop not in _reader:
        _reader[loop] = create_async_engine(OWNER_URL, pool_size=1, max_overflow=0)
    async with _reader[loop].connect() as connection:
        row = (await connection.execute(_THE_FORM)).one_or_none()
    return None if row is None else tuple(row)


async def bring_the_role_to_its_form() -> None:
    """The role as `migrate` leaves it, the option on, with the suite's
    password (app/core/auth_role.py converge), committed; its form kept
    for the_role_in_its_form to compare."""
    from app.core.auth_role import converge

    async with owner_session_factory()() as session:
        connection = await session.connection()
        await connection.run_sync(
            lambda sync: converge(
                sync, oauth_on=True, password=SUITE_ROLE_PASSWORD,
            ),
        )
        await session.commit()
    form = await _the_form()
    assert form is not None
    _brought[:] = [form]


async def _role_in_its_form() -> None:
    """The role in the suite's form now (the paragraph above): one read
    when nothing changed it, converge when something did."""
    if not _brought or await _the_form() != _brought[0]:
        await bring_the_role_to_its_form()


@pytest.fixture
async def the_role_in_its_form(apply_migrations: None) -> None:
    await _role_in_its_form()


@pytest.fixture(scope="session", autouse=True)
async def _the_reader_closed() -> AsyncGenerator[None, None]:
    yield
    for engine in _reader.values():
        await engine.dispose()
    _reader.clear()


@pytest.fixture(autouse=True)
async def door_role(
    request: pytest.FixtureRequest, clean_db: None,
) -> AsyncGenerator[None, None]:
    """The code under test logs in as comms_auth, for a test of the door
    (the paragraph above), the role in its form; the owner's engine again
    after it."""
    if not runs_as_the_door(request.node):
        yield
        return
    await _role_in_its_form()
    owner = settings.database_url
    await dispose_engine()
    settings.database_url = role_url()
    try:
        yield
    finally:
        await dispose_engine()
        settings.database_url = owner


@asynccontextmanager
async def as_the_owner() -> AsyncGenerator[None, None]:
    """Inside a test of the door, a step of another process's code that
    opens its own sessions -- the product's start of a code (comms-app) --,
    run as the owner, as that process logs in on a box; the role after it.
    A step that takes the session from the test needs none: the test
    passes an owner's."""
    role = settings.database_url
    await dispose_engine()
    settings.database_url = OWNER_URL
    try:
        yield
    finally:
        await dispose_engine()
        settings.database_url = role


# -----------------------------------------------------------------------------
# Tests of a plan or a cost (H14)
# -----------------------------------------------------------------------------
#
# A test that reads a plan -- EXPLAIN -- answers for the code under test
# only if the tables it explains are in a state THE TEST built. clean_db
# deletes rows; it leaves their dead tuples, their dead index entries,
# the space they freed and the planner statistics an earlier test took.
# In one process (the stand's) a plan test then measured what the suite
# left: the fold's probe read 554 buffers through another index, and a
# premise about the order of rows in the heap failed (H12, H13 reports).
#
# pristine_tables gives such a test tables as on a new box: TRUNCATE of
# every table of the schema (new files: no dead tuples, no dead index
# entries, no free space -- rows lie in the order they are written) and
# no planner statistics at all (pg_statistic emptied for them: TRUNCATE
# and ANALYZE of an empty table both keep the old ones), with autovacuum
# off on them until the test ends (its ANALYZE would come at a moment
# no test chose). The test then takes exactly the statistics it means
# to, by ANALYZE where it says.
# The same again after the test: its tens of thousands of rows do not
# become the next test's clean_db, which DELETEs (cheap on the small
# tables of every other test -- 1 ms against TRUNCATE's 27, measured).
#
# CONTINUE IDENTITY, as DELETE: no test sees an identity restart.
# Deleting from pg_statistic needs a superuser -- the test database's
# role is one (the postgres image's POSTGRES_USER, CI and local alike);
# a role that is not is refused loudly, never skipped.
#
# THE WATCHMAN, explain_needs_pristine below: a test that executes an
# EXPLAIN without pristine_tables fails, whatever wrote the statement --
# the test, a helper of another module, a raw driver call.

_PRISTINE_LOCK_TIMEOUT = "5s"


async def make_tables_pristine(*, autovacuum: bool = False) -> None:
    """Truncate every table of the schema and drop their statistics;
    autovacuum off on them (on again with autovacuum=True, at the end).

    Autovacuum OFF while a plan test runs: its ANALYZE after a bulk seed
    would come at a moment no test chose -- the "none" statistics turned
    into whatever it took, mid-test."""
    async with get_engine().connect() as connection:
        autocommit = await connection.execution_options(
            isolation_level="AUTOCOMMIT",
        )
        superuser = (await autocommit.execute(text(
            "SELECT rolsuper FROM pg_roles WHERE rolname = current_user"
        ))).scalar_one()
        if not superuser:
            pytest.fail(
                "pristine_tables: the test database role is not a superuser, "
                "so the planner statistics of the tables cannot be dropped "
                "(pg_statistic); a plan test would read what the suite left"
            )
        tables = list((await autocommit.execute(text(
            "SELECT quote_ident(tablename) FROM pg_tables "
            "WHERE schemaname = 'public' AND tablename <> 'alembic_version' "
            "ORDER BY tablename"
        ))).scalars())
        # A TRUNCATE that waits for another session's lock is a harness
        # defect (a session a test left open): refused, loudly, by name.
        await autocommit.execute(text(
            f"SET lock_timeout = '{_PRISTINE_LOCK_TIMEOUT}'"
        ))
        await autocommit.execute(text(
            f"TRUNCATE {', '.join(tables)} CONTINUE IDENTITY"
        ))
        await autocommit.execute(text(
            "DELETE FROM pg_statistic WHERE starelid IN ("
            "SELECT c.oid FROM pg_class c JOIN pg_namespace n "
            "ON n.oid = c.relnamespace WHERE n.nspname = 'public')"
        ))
        for table in tables:
            await autocommit.execute(text(
                f"ALTER TABLE {table} RESET (autovacuum_enabled)"
                if autovacuum else
                f"ALTER TABLE {table} SET (autovacuum_enabled = false)"
            ))
        await autocommit.execute(text("RESET lock_timeout"))


async def analyze_with_nothing_waiting(session: Any) -> None:
    """The statistics CI H13 met (H14 FIX): taken when no delivery was
    waiting, then the waiting ones back -- the planner estimates ~1
    waiting row while 5 001 are, and every index on status holds as many
    dead `pending` entries beside them (the inbox index among them: the
    plan H13 caught read 10 002). The waiting rows are flipped to sent,
    ANALYZE runs, they are flipped back; the caller commits."""
    # Set-based, in heap order (H15; row by row until then, 2 x 5 001
    # UPDATEs a case). With index scans off -- for THIS transaction only
    # (SET LOCAL), and only for the order of the heap -- every statement
    # here reads notification_deliveries sequentially, in ctid order: the
    # waiting rows are captured in that order, and each UPDATE writes
    # their new versions in that order at the table's end (no vacuum ran,
    # the pages are full). So they keep the order the test laid them in
    # -- the callers check that premise (behind). The caller commits; the
    # queries the test measures then run with the planner's defaults
    # (tests/test_harness_pristine.py TestNothingWaiting holds both).
    await session.execute(text("SET LOCAL enable_indexscan = off"))
    await session.execute(text("SET LOCAL enable_bitmapscan = off"))
    await session.execute(text(
        "CREATE TEMP TABLE h14_waiting ON COMMIT DROP AS "
        "SELECT id FROM notification_deliveries WHERE status = 'pending'"
    ))
    await session.execute(text(
        "UPDATE notification_deliveries SET status = 'sent' "
        "WHERE status = 'pending'"
    ))
    await session.execute(text("ANALYZE notification_deliveries"))
    await session.execute(text(
        "UPDATE notification_deliveries SET status = 'pending' "
        "WHERE id IN (SELECT id FROM h14_waiting)"
    ))


@pytest.fixture
async def pristine_tables(clean_db: None) -> AsyncGenerator[None, None]:
    """Tables as on a new box, for a test of a plan or a cost (H14).

    clean_db has emptied the tables; a row found here was written by a
    fixture that ran BEFORE this one -- an autouse seed of the test's
    class, which pytest sets up ahead of a usefixtures mark -- and the
    TRUNCATE would silently take the seed away. Refused, by name: the
    seed must take pristine_tables as its argument."""
    await refuse_rows_before_pristine()
    await make_tables_pristine()
    yield
    await make_tables_pristine(autovacuum=True)


async def refuse_rows_before_pristine() -> None:
    """Fail the test if a table already holds a row (pristine_tables)."""
    left = await _rows_left()
    if left:
        pytest.fail(
            f"pristine_tables: rows written before it ({', '.join(left)}) "
            f"-- a fixture seeding the test must depend on pristine_tables"
        )


async def _rows_left() -> list[str]:
    """The tables of the schema that hold a row."""
    async with get_engine().connect() as connection:
        tables = list((await connection.execute(text(
            "SELECT quote_ident(tablename) FROM pg_tables "
            "WHERE schemaname = 'public' AND tablename <> 'alembic_version' "
            "ORDER BY tablename"
        ))).scalars())
        left = [
            table for table in tables
            if (await connection.execute(text(
                f"SELECT EXISTS (SELECT 1 FROM {table})"
            ))).scalar_one()
        ]
        await connection.rollback()
    return left


class ExplainWatch:
    """Every EXPLAIN executed through any engine while it listens."""

    def __init__(self) -> None:
        self.seen: list[str] = []

    def __call__(
        self, conn: Any, cursor: Any, statement: str, parameters: Any,
        context: Any, executemany: bool,
    ) -> None:
        if sql_shape(statement).verb == "EXPLAIN":
            self.seen.append(" ".join(statement.split())[:120])

    def __enter__(self) -> ExplainWatch:
        event.listen(Engine, "before_cursor_execute", self)
        return self

    def __exit__(self, *exc: object) -> None:
        event.remove(Engine, "before_cursor_execute", self)


@pytest.fixture(autouse=True)
def explain_needs_pristine(
    request: pytest.FixtureRequest,
) -> Generator[None, None, None]:
    """The watchman: an EXPLAIN in a test without pristine_tables fails it."""
    if "pristine_tables" in request.fixturenames:
        yield
        return
    with ExplainWatch() as watch:
        yield
    complaint = explain_complaint(
        request.node.nodeid, request.fixturenames, watch.seen,
    )
    if complaint is not None:
        pytest.fail(complaint)


def explain_complaint(
    nodeid: str, fixturenames: list[str], seen: list[str],
) -> str | None:
    """The watchman's verdict on one test: what it ran, with what."""
    if not seen or "pristine_tables" in fixturenames:
        return None
    return (
        f"{nodeid} reads a plan without pristine_tables "
        f"(tests/conftest.py): {seen[0]}"
    )


@pytest.fixture(autouse=True)
def stub_profile() -> Generator[None, None, None]:
    """Install the on-disk fixture profile for every test.

    Goes through the REAL loader/installer path, so the registry state
    tests see is exactly what a production startup would produce from
    the same files.
    """
    registry.reset()
    install_profile(_FIXTURE_PROFILE)
    yield
    registry.reset()


@pytest.fixture(scope="session", autouse=True)
def network_tripwire() -> Generator[None, None, None]:
    """Any real Telegram API request fails the test that made it.

    Patched at aiogram's transport, below every Bot: a fake Bot never
    reaches it, a real one always would.
    """
    from aiogram.client.session.aiohttp import AiohttpSession

    async def _refuse(*args: object, **kwargs: object) -> object:
        raise RuntimeError(
            "network tripwire: a test reached the real Telegram API"
        )

    patcher = pytest.MonkeyPatch()
    patcher.setattr(AiohttpSession, "make_request", _refuse)
    yield
    patcher.undo()


@pytest.fixture(scope="session", autouse=True)
def http_network_tripwire() -> Generator[None, None, None]:
    """Any real HTTP request fails the test that made it.

    Patched at httpx's transport, below every client: a client built on
    a MockTransport never reaches it, a real one always would.
    """
    from httpx import AsyncHTTPTransport

    async def _refuse(*args: object, **kwargs: object) -> object:
        raise RuntimeError(
            "network tripwire: a test reached the real network over HTTP"
        )

    patcher = pytest.MonkeyPatch()
    patcher.setattr(AsyncHTTPTransport, "handle_async_request", _refuse)
    yield
    patcher.undo()


@pytest.fixture(autouse=True)
def fresh_formatters() -> Generator[None, None, None]:
    """Every test starts with no channel registry built.

    The registry is built from settings on first use; a test that
    patches settings must not inherit a registry built before it.
    """
    reset_formatters()
    yield
    reset_formatters()


@pytest.fixture(autouse=True)
def suite_token(monkeypatch: pytest.MonkeyPatch) -> None:
    """The suite's token is the one in force, so that no environment the
    suite runs in hands a test a token it did not set. Tests that
    exercise auth set their own token."""
    monkeypatch.setattr(settings, "comms_service_token", SUITE_SERVICE_TOKEN)


# The header `client` and `bare_client` send by default; a header the
# test passes itself replaces it.
_SUITE_AUTHORIZATION = {"Authorization": f"Bearer {SUITE_SERVICE_TOKEN}"}


# ---------------------------------------------------------------------------
# Common fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
async def db_session() -> AsyncGenerator[AsyncSession, None]:
    """AsyncSession from the app's session factory."""
    factory = get_session_factory()
    async with factory() as session:
        yield session
        await session.rollback()


@pytest.fixture
async def client() -> AsyncGenerator[AsyncClient, None]:
    """AsyncClient driving the FastAPI app via ASGITransport.

    Every request it sends WITHOUT an Idempotency-Key gets a fresh one
    (F1.4: the two calls that create require the header). This keeps the
    suite's many create-and-assert tests about their own subject; the
    requirement itself, and the replay / conflict rules, are asserted
    through `bare_client`, which adds nothing.
    """
    from app.main import app

    async def _fresh_key(request: Any) -> None:
        if "idempotency-key" not in request.headers:
            request.headers["Idempotency-Key"] = f"test:{uuid.uuid4()}"

    transport = ASGITransport(app=app)
    async with AsyncClient(
        transport=transport, base_url="http://testserver",
        headers=_SUITE_AUTHORIZATION,
        event_hooks={"request": [_fresh_key]},
    ) as ac:
        yield ac


@pytest.fixture
async def bare_client() -> AsyncGenerator[AsyncClient, None]:
    """The same client with no Idempotency-Key added -- for the key's
    own tests. It presents the suite's token, as `client` does."""
    from app.main import app

    transport = ASGITransport(app=app)
    async with AsyncClient(
        transport=transport, base_url="http://testserver",
        headers=_SUITE_AUTHORIZATION,
    ) as ac:
        yield ac


@pytest.fixture
async def anonymous_client() -> AsyncGenerator[AsyncClient, None]:
    """A client that sends no Authorization header at all -- for the
    tests of a request without a token (401, and /health, /ready open).
    Not `client` with a token the test does not set: that would ask
    about a wrong token, not a missing one."""
    from app.main import app

    transport = ASGITransport(app=app)
    async with AsyncClient(
        transport=transport, base_url="http://testserver"
    ) as ac:
        yield ac
