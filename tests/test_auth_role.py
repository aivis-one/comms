"""R-F: comms-auth's own role of the database (app/core/auth_role.py,
migration 0058, migrations/env.py).

The whole door is walked AS THE ROLE -- the process's engine logs in as
comms_auth --: the keys, the copy of a client's document, /authorize, the
sign-in by a code and its letter, the consent, the exchange, the refresh,
/revoke, the published keys. A table of the door without its right is a
refusal of the database on this way. What the role must never do is
asked of the database as the role, and refused: a letter's texts, the
journal, the code of a letter, the people's contacts and flags, DDL.

The role's login is set by `alembic` at every run, from the key of
`migrate`, as the machine runs it (a process of its own, here too).

Mutations (one run, each red here):
  Mr1  SELECT on notifications            Mr4  recipients without the column
  Mr2  CREATE on the schema                    UPDATE FOR SHARE asks for
  Mr3  a door's table without its right   Mr5  the login set by the migration
                                               alone, not by every run
                                          Mr6  the option off, the role LOGIN
"""

import asyncio
import base64
import hashlib
import os
import re
import subprocess
import sys
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import asyncpg
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

import app.auth as auth
from app.core.auth_role import (
    CONNECTION_LIMIT,
    PASSWORD_KEY,
    RIGHTS,
    ROLE,
    RolePasswordError,
    converge,
    login_statement,
)
from app.core.config import settings
from app.core.database import POOLS, ProcessRole, get_session_factory
from app.core.email_address import EmailFlaw, email_address
from app.core.sanitize import sanitize_text
from app.core.schema import refuse_foreign_schema
from app.engine.login_letter import start_code_with_letter
from app.login.attempts import (
    NotTaken,
    TakenAttempt,
    purge_login_attempts,
    start_attempt,
    take_attempt,
)
from app.login.codes import (
    CodeAccepted,
    CodeRefused,
    CodeStarted,
    CodeWrong,
    Purpose,
    Surface,
    _address_key,
    _code_hash,
    _ip_key,
    check_code,
    purge_login_codes,
    start_code,
)
from app.oauth.cimd import Client
from app.oauth.copies import store_copy
from app.oauth.keys import ensure_keys
from app.oauth.limits import AddressLimit
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from tests.conftest import (
    SUITE_ROLE_PASSWORD,
    as_the_owner,
    bring_the_role_to_its_form,
)
from tests.helpers import owner_session_factory, upsert_snapshot
from tests.test_login_letter import _profile_dir
from tests.test_oauth_authorize import _CHALLENGE, _door
from tests.test_oauth_consent import _next

_REPO = Path(__file__).resolve().parents[1]
_ISSUER = "https://auth.unit.example/"
_RESOURCE = "https://api.unit.example/mcp/"
_CLIENT_ID = "https://client.unit.example/oauth/client.json"
_CALLBACK = "https://client.unit.example/cb"
# RFC 7636 appendix B: the verifier of _CHALLENGE.
_VERIFIER = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
_ADDRESS = "anna@example.com"
# Values of the machine's alphabet, assembled at run time (§0 §10).
_PASSWORD = "unitAuthRole" + "x" * 24
_OTHER_PASSWORD = "unitAuthRole" + "y" * 24


def _as(url: str, password: str) -> str:
    return make_url(url).set(username=ROLE, password=password).render_as_string(
        hide_password=False,
    )


async def _owner(*statements: str) -> None:
    async with owner_session_factory()() as session:
        for statement in statements:
            await session.execute(text(statement))
        await session.commit()


@pytest.fixture(scope="module")
def letter_profile(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return _profile_dir(tmp_path_factory.mktemp("rf_profile"))


@pytest.fixture
def box(monkeypatch: pytest.MonkeyPatch, letter_profile: Path) -> Iterator[None]:
    """comms-auth's values with the option and the e-mail sign-in on; the
    profile with the code's letter; the door; fresh limits."""
    for name, value in {
        "oauth_issuer": _ISSUER, "oauth_resource_url": _RESOURCE,
        "oauth_client_hosts": "claude.ai,client.unit.example",
        "languages": "en,ru", "default_language": "en",
        "login_enabled": "true", "login_email_enabled": "true",
        "login_code_pepper": "unit" + "-rf-" + "pepper",
        "telegram_bot_id": "123456789",
        "telegram_login_client_secret": "unit" + "-rf-" + "secret",
    }.items():
        monkeypatch.setattr(settings, name, value)
    for name in ("LIMIT", "SIGNIN_LIMIT", "TOKEN_LIMIT"):
        monkeypatch.setattr(auth, name, AddressLimit(requests=100))
    registry.reset()
    install_profile(load_profile(FileProfileSource(letter_profile)))
    registry.register_oauth(_door())
    yield
    registry.reset()


def _application() -> FastAPI:
    """Every address of comms-auth with the option and the e-mail sign-in
    on (app/auth.py), with its one handler of errors."""
    application = FastAPI()
    application.middleware("http")(auth.one_handler_of_errors)
    for path, route, method in (
        ("/.well-known/jwks.json", auth.jwks, "GET"),
        ("/authorize", auth.authorize_route, "GET"),
        ("/signin", auth.signin_route, "GET"),
        ("/signin/telegram", auth.signin_telegram_route, "POST"),
        ("/signin/email", auth.signin_email_route, "POST"),
        ("/signin/email/code", auth.signin_code_route, "POST"),
        ("/signin/go", auth.signin_go_route, "GET"),
        ("/consent", auth.consent_route, "GET"),
        ("/consent", auth.consent_decided_route, "POST"),
        ("/consent/go", auth.consent_go_route, "GET"),
        ("/token", auth.token_route, "POST"),
        ("/revoke", auth.revoke_route, "POST"),
    ):
        application.add_api_route(path, route, methods=[method])
    return application


def _form(page_text: str) -> str:
    (token,) = set(re.findall(r'name="form" value="([^"]+)"', page_text))
    return token


async def _person(telegram_id: int | None = None) -> UUID:
    rid = uuid4()
    async with owner_session_factory()() as session:
        await upsert_snapshot(session, **{
            "recipient_id": rid, "telegram_id": telegram_id, "email": _ADDRESS,
            "locale": "en", "timezone": None, "active": True, "roles": ("user",),
        })
        await session.commit()
    return rid


@pytest.mark.usefixtures("box")
async def test_the_whole_door_as_the_role(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mr3, Mr4. Every step of the door, as the role -- as every test of
    the door (tests/conftest.py door_role) --, from its start -- the
    schema, the keys -- to /revoke, Telegram's sign-in to the take of its
    attempt (the call to Telegram is no step of the database), one walk:
    the database refuses none."""
    rid = await _person()
    codes: list[str] = []
    start = auth.start_code_with_letter

    async def capture(**given: Any) -> Any:
        started = await start(**given)
        if isinstance(started, CodeStarted) and started.code is not None:
            codes.append(started.code)
        return started

    monkeypatch.setattr(auth, "start_code_with_letter", capture)
    # comms-auth's start (app/auth.py lifespan): the schema, the keys.
    await refuse_foreign_schema()
    await ensure_keys()
    async with get_session_factory()() as session:
        await store_copy(session, Client(_CLIENT_ID, (_CALLBACK,), "Unit", None))
        await session.commit()
    async with AsyncClient(
        transport=ASGITransport(app=_application(), client=("203.0.113.7", 1)),
        base_url="https://auth.unit.example",
    ) as browser:
        answer = await browser.get("/authorize", params={
            "response_type": "code", "client_id": _CLIENT_ID,
            "redirect_uri": _CALLBACK, "code_challenge": _CHALLENGE,
            "code_challenge_method": "S256", "resource": _RESOURCE,
            "scope": "read", "state": "s-1",
        })
        assert answer.status_code == 302, answer.text
        page = await browser.get(answer.headers["location"])
        assert page.status_code == 200, page.text
        form = _form(page.text)
        telegram = await browser.post("/signin/telegram", data={"form": form})
        assert telegram.status_code in (302, 303), telegram.text
        (state,) = parse_qs(urlsplit(telegram.headers["location"]).query)["state"]
        assert isinstance(
            await take_attempt(state, surface=Surface.DOOR), TakenAttempt,
        )
        sent = await browser.get(_next(await browser.post(
            "/signin/email", data={"form": form, "address": _ADDRESS},
        )))
        assert sent.status_code == 200, sent.text
        signed = await browser.get(_next(await browser.post(
            "/signin/email/code", data={"form": form, "code": codes[-1]},
        )))
        assert signed.status_code == 302, signed.text
        consent = await browser.get("/consent")
        assert consent.status_code == 200, consent.text
        between = await browser.post("/consent", data={
            "form": _form(consent.text), "decision": "allow", "right": "read",
        })
        assert between.status_code == 200, between.text
        decided = await browser.get(_next(between))
        assert decided.status_code == 302, decided.text
        (code,) = parse_qs(urlsplit(decided.headers["location"]).query)["code"]
        given = await browser.post("/token", data={
            "grant_type": "authorization_code", "code": code,
            "code_verifier": _VERIFIER, "redirect_uri": _CALLBACK,
            "client_id": _CLIENT_ID,
        })
        assert given.status_code == 200, given.text
        again = await browser.post("/token", data={
            "grant_type": "refresh_token", "client_id": _CLIENT_ID,
            "refresh_token": given.json()["refresh_token"],
        })
        assert again.status_code == 200, again.text
        revoked = await browser.post("/revoke", data={
            "token": again.json()["refresh_token"], "client_id": _CLIENT_ID,
        })
        assert revoked.status_code == 200, revoked.text
        keys = await browser.get("/.well-known/jwks.json")
        assert keys.status_code == 200 and keys.json()["keys"]
    async with owner_session_factory()() as session:
        connection = (await session.execute(text(
            "SELECT recipient_id, revoked_at FROM oauth_connections",
        ))).one()
        letters = await session.scalar(text("SELECT count(*) FROM login_letters"))
    assert connection.recipient_id == rid and connection.revoked_at is not None
    assert letters == 1


# What the role must never do, asked of the database as the role.
_REFUSED = {
    "letter-texts": "SELECT title, body FROM notifications",
    "letter-targets": "SELECT target_value FROM notifications",
    "letter-codes": "SELECT code FROM login_letters",
    "email-content": "SELECT * FROM email_contents",
    "journal": "SELECT * FROM notification_transitions",
    "deliveries": "SELECT * FROM notification_deliveries",
    # The address book (R-H): no row of it, but through the functions.
    "addresses": "SELECT email FROM recipients",
    "telegram": "SELECT telegram_id FROM recipients",
    "people": "SELECT id FROM recipients",
    "hold": "SELECT 1 FROM recipients WHERE id IS NULL FOR SHARE",
    "contact": "UPDATE recipients SET email = NULL",
    "flag": "UPDATE recipients SET active = false",
    "key": "UPDATE recipients SET id = id",
    "forget": "DELETE FROM recipients",
    "drop": "DROP TABLE oauth_sessions",
    "truncate": "TRUNCATE oauth_sessions",
    "create": "CREATE TABLE public.rf_unit (id int)",
    "alter": "ALTER TABLE oauth_sessions ADD COLUMN x int",
}


@pytest.mark.parametrize("statement", list(_REFUSED.values()), ids=list(_REFUSED))
async def test_what_the_role_never_does(statement: str) -> None:
    """Mr1, Mr2. Refused by the database, as the role."""
    async with get_session_factory()() as session:
        with pytest.raises(DBAPIError) as refused:
            await session.execute(text(statement))
        await session.rollback()
    assert type(refused.value.orig).__name__ == "InsufficientPrivilegeError" or (
        "permission denied" in str(refused.value.orig)
        or "must be owner" in str(refused.value.orig)
    )


async def test_what_the_role_does() -> None:
    """The pair: the role finds a person by a Telegram id and by an
    address -- of another case --, asks whether one is active, holds one
    FOR SHARE (O-9), reads their roles: through the functions of 0059,
    the id and the locale, and the address it asked."""
    rid = await _person(telegram_id=4242)
    async with get_session_factory()() as session:
        by_telegram = (await session.execute(text(
            "SELECT id, locale FROM door_person_by_telegram(4242)",
        ))).all()
        by_email = (await session.execute(text(
            "SELECT id, locale, email FROM door_person_by_email(:a)",
        ), {"a": _ADDRESS.upper()})).all()
        nobody = (await session.execute(text(
            "SELECT id FROM door_person_by_telegram(4243)",
        ))).all()
        active = await session.scalar(
            text("SELECT door_person_active(:id)"), {"id": rid},
        )
        unknown = await session.scalar(
            text("SELECT door_person_active(:id)"), {"id": uuid4()},
        )
        held = await session.scalar(
            text("SELECT door_person_held(:id)"), {"id": rid},
        )
        roles = await session.scalar(text(
            "SELECT count(*) FROM recipient_roles WHERE recipient_id = :id",
        ), {"id": rid})
        async with owner_session_factory()() as owner:
            locked = await owner.scalar(text(
                "SELECT count(*) FROM pg_locks l JOIN pg_class c"
                " ON c.oid = l.relation WHERE c.relname = 'recipients'"
                " AND l.mode = 'RowShareLock' AND l.pid <> pg_backend_pid()",
            ))
        await session.rollback()
    assert by_telegram == [(rid, "en")]
    assert by_email == [(rid, "en", _ADDRESS)]
    assert nobody == [] and unknown is None
    assert active is True and held is True and roles == 1
    assert locked == 1  # FOR SHARE, held by the role's transaction


# ---------------------------------------------------------------------------
# the login, set by alembic at every run
# ---------------------------------------------------------------------------


def _alembic(
    *, oauth: str, password: str | None, command: tuple[str, ...] = ("upgrade", "head"),
) -> subprocess.CompletedProcess[str]:
    """An alembic command -- `upgrade head` by default, as the machine's
    `migrate` runs it: a process of its own, in comms-app's environment
    and the key."""
    environment = {**os.environ, "OAUTH_ENABLED": oauth}
    if oauth == "true":
        environment.update({
            "OAUTH_CLIENT_HOSTS": "claude.ai", "OAUTH_ISSUER": _ISSUER,
            "OAUTH_RESOURCE_URL": _RESOURCE, "LOGIN_EMAIL_ENABLED": "true",
            "LOGIN_CODE_PEPPER": "unit" + "-rf-" + "pepper",
            "EMAIL_ENABLED": "true", "EMAIL_MAILGUN_API_KEY": "unit" + "-rf-key",
            "EMAIL_MAILGUN_DOMAIN": "mg.unit.example",
            "EMAIL_FROM_ADDRESS": "no-reply@unit.example",
            "EMAIL_MAILGUN_REGION": "eu",
        })
    environment.pop(PASSWORD_KEY, None)
    if password is not None:
        environment[PASSWORD_KEY] = password
    return subprocess.run(
        [sys.executable, "-m", "alembic", *command], cwd=_REPO,
        env=environment, capture_output=True, text=True, timeout=120, check=False,
    )


async def _logs_in(password: str) -> bool:
    engine = create_async_engine(_as(settings.database_url, password))
    try:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
        return True
    except (DBAPIError, OSError, asyncpg.PostgresError):
        return False
    finally:
        await engine.dispose()


async def test_the_login_at_every_run() -> None:
    """Mr5, Mr6. Each run of alembic sets the role's login from the key: a
    new value replaces the old one; the option off leaves no login."""
    try:
        ran = _alembic(oauth="true", password=_PASSWORD)
        assert ran.returncode == 0, ran.stderr[-2000:]
        assert await _logs_in(_PASSWORD)
        ran = _alembic(oauth="true", password=_OTHER_PASSWORD)
        assert ran.returncode == 0, ran.stderr[-2000:]
        assert not await _logs_in(_PASSWORD)
        assert await _logs_in(_OTHER_PASSWORD)
        ran = _alembic(oauth="false", password="primer-switched-off")
        assert ran.returncode == 0, ran.stderr[-2000:]
        assert not await _logs_in(_OTHER_PASSWORD)
    finally:
        await bring_the_role_to_its_form()


async def test_no_key_no_migrate() -> None:
    """The option on and no value of the machine's: `migrate` refuses,
    naming the key and never a value."""
    try:
        for given in (None, "short", "x" * 31, "has space " + "x" * 30):
            ran = _alembic(oauth="true", password=given)
            assert ran.returncode != 0
            assert PASSWORD_KEY in ran.stderr
            if given:
                assert given not in ran.stderr
    finally:
        await bring_the_role_to_its_form()


@pytest.mark.parametrize("password", [None, "", "x" * 31, "x" * 31 + "'"])
def test_the_statement_refuses_what_is_not_minted(password: str | None) -> None:
    with pytest.raises(RolePasswordError, match=PASSWORD_KEY) as refused:
        login_statement(oauth_on=True, password=password)
    if password:
        assert password not in str(refused.value)
    assert login_statement(oauth_on=False, password=password) == (
        f"ALTER ROLE {ROLE} NOLOGIN PASSWORD NULL"
    )


def test_the_statement_of_a_minted_value() -> None:
    """Mg4. The statement holds the verifier, never the password."""
    digest = hashlib.sha256(b"rf").digest()
    value = base64.urlsafe_b64encode(digest).decode().rstrip("=")
    statement = login_statement(oauth_on=True, password=value)
    assert value not in statement
    assert re.fullmatch(
        rf"ALTER ROLE {ROLE} LOGIN PASSWORD 'SCRAM-SHA-256\$4096:"
        r"[A-Za-z0-9+/=]{24}\$[A-Za-z0-9+/=]{44}:[A-Za-z0-9+/=]{44}'",
        statement,
    ), statement


class _Refusing:
    """A connection whose database has the role and refuses the statement
    that sets its login -- the refusal carrying the statement, as a
    driver's may."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    def execute(self, statement: Any, values: Any = None) -> Any:
        class _Result:
            def scalar(self) -> int:
                return 1

            def scalar_one(self) -> str:
                return "unit_db"

            def scalars(self) -> Any:
                class _All:
                    def all(self) -> list[str]:
                        return []

                return _All()

        return _Result()

    def exec_driver_sql(self, statement: str) -> None:
        self.sent.append(statement)
        if "PASSWORD" in statement:
            raise DBAPIError(statement, None, RuntimeError(f"refused: {statement}"))


def test_a_refusal_carries_no_password() -> None:
    """The database refusing the login's statement: the error says the
    class, never the statement -- which holds the verifier, never the
    password (Mg4); nor does the sanitizer have to find it (the key by its
    name, the URL's password)."""
    connection = _Refusing()
    with pytest.raises(RuntimeError) as refused:
        converge(connection, oauth_on=True, password=_PASSWORD)  # type: ignore[arg-type]
    login = connection.sent[-1]
    assert "SCRAM-SHA-256$" in login  # the pair: the login was sent
    assert all(_PASSWORD not in sent for sent in connection.sent)
    told = str(refused.value)
    assert "SCRAM" not in told and ROLE in told
    assert refused.value.__cause__ is None and refused.value.__suppress_context__
    for line in (
        f"{PASSWORD_KEY}={_PASSWORD}",
        f"postgresql+asyncpg://{ROLE}:{_PASSWORD}@comms-postgres:5432/comms",
    ):
        assert _PASSWORD not in sanitize_text(line), line


# ---------------------------------------------------------------------------
# every `migrate` brings the role to its form (R-G)
# ---------------------------------------------------------------------------


async def _one(statement: str, **values: Any) -> Any:
    async with owner_session_factory()() as session:
        return await session.scalar(text(statement), values)


async def _rows(statement: str, **values: Any) -> list[Any]:
    async with owner_session_factory()() as session:
        return list((await session.execute(text(statement), values)).all())


async def test_a_dump_without_the_role() -> None:
    """N2, Mg3. A database restored from a dump on a new server: the
    schema at the head, no role -- `migrate` makes it, its rights, its
    login; comms-auth logs in. Was a silent exit: no role, no start."""
    try:
        await _owner(f"DROP OWNED BY {ROLE}", f"DROP ROLE {ROLE}")
        assert await _one(
            "SELECT count(*) FROM pg_roles WHERE rolname = :r", r=ROLE,
        ) == 0  # the pair: no role
        ran = _alembic(oauth="true", password=_PASSWORD)
        assert ran.returncode == 0, ran.stderr[-2000:]
        assert await _logs_in(_PASSWORD)
        assert not await _logs_in(_OTHER_PASSWORD)
        for target, _ in RIGHTS:
            if target.startswith("FUNCTION "):
                assert await _one(
                    "SELECT has_function_privilege(:r, :f, 'EXECUTE')",
                    r=ROLE, f=target.removeprefix("FUNCTION "),
                ), target
                continue
            assert await _one(
                "SELECT has_any_column_privilege(:r, :t, 'SELECT, INSERT')",
                r=ROLE, t=target,
            ), target
    finally:
        await bring_the_role_to_its_form()


async def test_the_form_restored() -> None:
    """N2, N4, Mg5, Mg6, Mg7; R-K N3. A role found otherwise -- its own
    settings, a right too many and one missing, a membership, an
    attribute, no limit, a password valid until a date passed, a
    procedure of its own -- is brought back: exactly RIGHTS, nothing set,
    the limit, valid for ever."""
    database = await _one("SELECT current_database()")
    try:
        await _owner(
            "CREATE PROCEDURE public.unit_procedure() LANGUAGE sql AS $$ SELECT 1 $$",
            "REVOKE ALL ON PROCEDURE public.unit_procedure() FROM PUBLIC",
            f"GRANT EXECUTE ON PROCEDURE public.unit_procedure() TO {ROLE}",
            f"ALTER ROLE {ROLE} VALID UNTIL '2000-01-01'",
        )
        await _owner(
            f"ALTER ROLE {ROLE} SET statement_timeout = '1h'",
            f'ALTER ROLE {ROLE} IN DATABASE "{database}" SET work_mem = \'64MB\'',
            f"ALTER ROLE {ROLE} CREATEDB CONNECTION LIMIT -1",
            f"GRANT SELECT ON notifications TO {ROLE}",
            f"GRANT CREATE ON SCHEMA public TO {ROLE}",
            f"GRANT pg_read_all_data TO {ROLE}",
            f"REVOKE DELETE ON oauth_client_documents FROM {ROLE}",
        )
        await bring_the_role_to_its_form()
        assert await _one(
            "SELECT count(*) FROM pg_db_role_setting s JOIN pg_roles r"
            " ON r.oid = s.setrole WHERE r.rolname = :r", r=ROLE,
        ) == 0
        assert await _one(
            "SELECT rolconnlimit FROM pg_roles WHERE rolname = :r", r=ROLE,
        ) == CONNECTION_LIMIT
        assert await _one(
            "SELECT rolcreatedb OR rolsuper OR rolcreaterole OR rolinherit"
            " FROM pg_roles WHERE rolname = :r", r=ROLE,
        ) is False
        assert await _one(
            "SELECT count(*) FROM pg_auth_members m JOIN pg_roles r"
            " ON r.oid = m.member WHERE r.rolname = :r", r=ROLE,
        ) == 0
        assert await _one(
            "SELECT has_table_privilege(:r, 'notifications', 'SELECT')", r=ROLE,
        ) is False
        assert await _one(
            "SELECT has_schema_privilege(:r, 'public', 'CREATE')", r=ROLE,
        ) is False
        assert await _one(
            "SELECT has_table_privilege(:r, 'oauth_client_documents', 'DELETE')",
            r=ROLE,
        ) is True
        stored = await _one(
            "SELECT rolpassword FROM pg_authid WHERE rolname = :r", r=ROLE,
        )
        assert stored.startswith("SCRAM-SHA-256$4096:")
        assert await _one(
            "SELECT rolvaliduntil = 'infinity' FROM pg_authid WHERE rolname = :r",
            r=ROLE,
        ) is True
        assert await _one(
            "SELECT has_function_privilege(:r, 'public.unit_procedure()', 'EXECUTE')",
            r=ROLE,
        ) is False
        assert await _logs_in(SUITE_ROLE_PASSWORD)
        assert not await _logs_in(_PASSWORD)
    finally:
        await _owner("DROP PROCEDURE IF EXISTS public.unit_procedure()")
        await bring_the_role_to_its_form()


async def _the_role() -> tuple[Any, ...]:
    return tuple((await _rows(
        "SELECT rolcanlogin, rolpassword, rolvaliduntil, rolconnlimit"
        " FROM pg_authid WHERE rolname = :r", r=ROLE,
    ))[0])


@pytest.mark.parametrize(
    "command", [("current",), ("check",)], ids=["current", "check"],
)
async def test_a_command_that_reads_leaves_the_role(command: tuple[str, ...]) -> None:
    """R-K N2. `alembic current`, `alembic check` read: the role stays as it
    was -- the option off would have made it NOLOGIN."""
    await bring_the_role_to_its_form()
    before = await _the_role()
    ran = _alembic(oauth="false", password=None, command=command)
    assert ran.returncode == 0, ran.stderr[-1500:]
    assert await _the_role() == before
    assert before[0] is True  # the pair: the suite's role logs in


async def test_a_command_that_reads_needs_no_password() -> None:
    """R-K N2. In a container with the option on and no key of the role --
    comms-worker's -- `alembic current` answers; `upgrade` still refuses."""
    try:
        read = _alembic(oauth="true", password=None, command=("current",))
        assert read.returncode == 0, read.stderr[-1500:]
        refused = _alembic(oauth="true", password=None)
        assert refused.returncode != 0 and PASSWORD_KEY in refused.stderr
    finally:
        await bring_the_role_to_its_form()


def test_the_limit_is_the_pools() -> None:
    """Twice comms-auth's pool at full overflow (app/core/database.py)."""
    pool = POOLS[ProcessRole.AUTH]
    assert CONNECTION_LIMIT == 2 * (pool.size + pool.overflow) > 0


# ---------------------------------------------------------------------------
# the job the role may write: the door's letter of a code, and no other (R-H)
# ---------------------------------------------------------------------------

# The door's job as app/engine/login_letter.py writes it, by its columns:
# the pair of every refusal below.
_LETTER: dict[str, str] = {
    "type": "'login.email_code'", "title": "''", "body": "''",
    "target_type": "'address'", "target_value": "repeat('cd', 32)",
    "idempotency_key": "'login.email_code:' || repeat('ab', 32)",
    "fingerprint": "repeat('ef', 32)", "channels": "'[\"email\"]'::jsonb",
    "action_data": "'{\"purpose\": \"sign_in\", \"expires_minutes\": 10}'::jsonb",
    "email": "NULL", "push_on": "'none'", "recipient_schedule": "'respect'",
    "lane": "'interactive'", "retry_max_attempts": "1",
    "retry_backoff_seconds": "1", "scheduled_at": "now()",
    "expiry_at": "now() + interval '10 minutes'", "expiry_layer": "'envelope'",
    "status": "'pending'", "pipeline_attempts": "0",
    "created_at": "now()",
}


def _job(*, returning: bool = True, **changed: str) -> str:
    """The insert of a job -- without RETURNING, a refusal is the policy of
    INSERT's alone, not the reading back's."""
    columns = {**_LETTER, **changed}
    return (
        f"INSERT INTO notifications (id, {', '.join(columns)})"
        f" VALUES (gen_random_uuid(), {', '.join(columns.values())})"
        + (" RETURNING id" if returning else "")
    )


_INTAKE = (
    "INSERT INTO notification_transitions (notification_id, subject, step,"
    " outcome, attempt) VALUES (:id, 'job', 'intake', 'pending', 0)"
)
_LETTER_ROW = (
    "INSERT INTO login_letters (notification_id, address, code, link_label,"
    " language) VALUES (:id, 'someone@unit.example', '123456', :label, 'en')"
)


def _refused_by_policy(refused: pytest.ExceptionInfo[DBAPIError]) -> None:
    assert "row-level security policy" in str(refused.value.orig), refused.value


@pytest.mark.usefixtures("box")
async def test_the_door_letter_as_before() -> None:
    """R-H 1, the pair of every refusal below: as the role, in one
    transaction, the job of the door's letter, its first step of the
    journal, its row of login_letters -- and the door's own start of a
    code with its letter."""
    async with get_session_factory()() as session:
        job = await session.scalar(text(_job()))
        await session.execute(text(_INTAKE), {"id": job})
        await session.execute(text(_LETTER_ROW), {"id": job, "label": None})
        await session.commit()
    started = await start_code_with_letter(
        surface=Surface.DOOR, purpose=Purpose.SIGN_IN,
        address="door@unit.example",
    )
    assert isinstance(started, CodeStarted) and started.code is not None
    async with owner_session_factory()() as owner:
        letters = await owner.scalar(text("SELECT count(*) FROM login_letters"))
        steps = await owner.scalar(text(
            "SELECT count(*) FROM notification_transitions",
        ))
    assert letters == 2 and steps == 2


_NOT_THE_LETTER = {
    "type": {"type": "'promo'"},
    "target-all": {"target_type": "'all'", "target_value": "'*'"},
    "target-user": {"target_type": "'user'"},
    "title": {"title": "'Buy now'"},
    "body": {"body": "'http://evil.example'"},
    "email-block": {"email": "'{\"subject\": \"s\", \"text\": \"t\"}'::jsonb"},
    "channels": {"channels": "'[\"email\", \"telegram\"]'::jsonb"},
    "action-key": {"action_data": (
        "'{\"purpose\": \"sign_in\", \"expires_minutes\": 10,"
        " \"link\": \"http://evil.example\"}'::jsonb"
    )},
    "action-purpose": {"action_data": (
        "'{\"purpose\": \"verify\", \"expires_minutes\": 10}'::jsonb"
    )},
    "action-minutes": {"action_data": (
        "'{\"purpose\": \"sign_in\", \"expires_minutes\": \"soon\"}'::jsonb"
    )},
    "action-none": {"action_data": "NULL"},
    # R-K: ten minutes, as the code writes -- a number the database spells
    # in 5001 digits, which no reader of the row decodes, refused first.
    "minutes-1e5000": {"action_data": (
        "'{\"purpose\": \"sign_in\", \"expires_minutes\": 1e5000}'::jsonb"
    )},
    "minutes-9999": {"action_data": (
        "'{\"purpose\": \"sign_in\", \"expires_minutes\": 9999}'::jsonb"
    )},
    "minutes-fraction": {"action_data": (
        "'{\"purpose\": \"sign_in\", \"expires_minutes\": 10.5}'::jsonb"
    )},
    "minutes-text": {"action_data": (
        "'{\"purpose\": \"sign_in\", \"expires_minutes\": \"10\"}'::jsonb"
    )},
    "expiry-past": {"expiry_at": "now() - interval '1 hour'"},
    "expiry-now": {"expiry_at": "now()"},
    "key": {"idempotency_key": "'a-product-key'"},
    "key-of-another-form": {"idempotency_key": "'login.email_code:x'"},
    "no-expiry": {"expiry_at": "NULL", "expiry_layer": "'default'"},
    # FIX-A: no block of Telegram's -- a reference that is no UUID failed
    # the worker's every pass of the job.
    "telegram-file": {"telegram": "'{\"file\": \"not-a-uuid\"}'::jsonb"},
    "telegram-edit": {"telegram": "'{\"edit_of\": \"not-a-uuid\"}'::jsonb"},
    "telegram-empty": {"telegram": "'{}'::jsonb"},
    # FIX-C1: what the code of the door writes, column by column -- any
    # other value the CHECKs took was the role's to give.
    "status-sent": {"status": "'sent'"},
    "status-failed": {"status": "'failed'"},
    "lane": {"lane": "'bulk'"},
    "correlation": {"correlation": "'x'"},
    "created-never": {"created_at": "'infinity'"},
    "created-long-ago": {"created_at": "now() - interval '1 year'"},
    "scheduled-never": {"scheduled_at": "'infinity'"},
    "scheduled-later": {"scheduled_at": "now() + interval '1 second'"},
    "scheduled-before": {"scheduled_at": "now() - interval '1 second'"},
    "expiry-never": {"expiry_at": "'infinity'"},
    "expiry-later": {"expiry_at": "now() + interval '10 minutes 1 second'"},
    "expiry-layer": {"expiry_layer": "'default'"},
    "target-in-the-clear": {"target_value": "'someone@x.example'"},
    "fingerprint": {"fingerprint": "'any words'"},
    # A job past the ceiling of attempts no lane takes and nothing closes.
    "pipeline": {
        "pipeline_attempts": "2147483647", "pipeline_step": "'deliver'",
        "pipeline_error": "'x'",
    },
    "pipeline-gate": {
        "pipeline_attempts": "1", "pipeline_step": "'deliver'",
        "pipeline_error": "'x'", "pipeline_retry_at": "'infinity'",
    },
}


@pytest.mark.parametrize(
    "changed", list(_NOT_THE_LETTER.values()), ids=list(_NOT_THE_LETTER),
)
async def test_no_job_but_the_letter(changed: dict[str, str]) -> None:
    """R-H 1. A job other than the door's letter -- another type, target,
    a text, a block, a channel, a variable of the template, a key of a
    product's -- refused by the database, as the role."""
    async with get_session_factory()() as session:
        with pytest.raises(DBAPIError) as refused:
            await session.execute(text(_job(returning=False, **changed)))
        await session.rollback()
    _refused_by_policy(refused)


# ---------------------------------------------------------------------------
# the attempts of a code: the door's rows, their count and their end (FIX-A)
# ---------------------------------------------------------------------------

_VICTIM = "victim@unit.example"


async def _started(surface: Surface, address: str) -> CodeStarted:
    started = await start_code(
        surface=surface, purpose=Purpose.SIGN_IN, address=address,
    )
    assert isinstance(started, CodeStarted) and started.code is not None
    return started


async def _products(address: str) -> CodeStarted:
    """The product's start (comms-app)."""
    async with as_the_owner():
        return await _started(Surface.PRODUCT, address)


async def _the_product_takes(attempt: str, code: str) -> Any:
    async with as_the_owner():
        return await check_code(attempt, code, surface=Surface.PRODUCT)


def _hash(attempt: str) -> str:
    return hashlib.sha256(attempt.encode()).hexdigest()


async def _as_the_role(statement: str, **values: Any) -> Any:
    async with get_session_factory()() as session:
        result = await session.execute(text(statement), values)
        await session.commit()
    return result


async def _code_row(attempt: str) -> Any:
    return (await _rows(
        "SELECT surface, address, code_hash, failures, taken_at, exhausted_at"
        " FROM login_codes WHERE attempt_hash = :h", h=_hash(attempt),
    ))[0]


@pytest.mark.usefixtures("box")
@pytest.mark.parametrize("assignment", [
    "address = 'victim@unit.example'", "address = NULL",
    "code_hash = repeat('a', 64)", "purpose = 'reset'",
    "address_key = repeat('a', 64)", "expires_at = now() + interval '1 day'",
    "surface = 'product'", "attempt_hash = repeat('a', 64)",
])
async def test_the_role_bends_no_attempt(assignment: str) -> None:
    """The address, the code, the purpose, the term, the surface of a row
    -- its own included -- are not the role's to change: a door broken
    into wrote the victim's address in an attempt of its own, and the
    product took it for the victim's sign-in."""
    started = await _started(Surface.DOOR, "own@unit.example")
    before = await _code_row(started.attempt)
    with pytest.raises(DBAPIError) as refused:
        await _as_the_role(f"UPDATE login_codes SET {assignment}")
    assert "permission denied" in str(refused.value.orig), refused.value
    assert await _code_row(started.attempt) == before


@pytest.mark.usefixtures("box")
async def test_the_role_meets_no_attempt_of_the_products() -> None:
    """The role holds the pepper: a row of the product's read is its code
    found, its count set back is a code guessed without end. It sees none
    and changes none -- the pair: its own row it does both to."""
    products = await _products(_VICTIM)
    doors = await _started(Surface.DOOR, "own@unit.example")
    seen = (await _as_the_role("SELECT attempt_hash FROM login_codes")).scalars()
    assert list(seen) == [_hash(doors.attempt)]
    changed = await _as_the_role("UPDATE login_codes SET failures = 3")
    assert changed.rowcount == 1
    assert (await _code_row(products.attempt)).failures == 0
    assert (await _code_row(doors.attempt)).failures == 3
    accepted = await _the_product_takes(products.attempt, str(products.code))
    assert isinstance(accepted, CodeAccepted) and accepted.address == _VICTIM


_CODE_ROW = (
    "INSERT INTO login_codes (attempt_hash, purpose, address, address_key,"
    " code_hash, failures, created_at, expires_at{column}) VALUES (:h,"
    " 'sign_in', :a, repeat('a', 64), :c, 0, now(),"
    " now() + interval '10 minutes'{value})"
)


@pytest.mark.usefixtures("box")
@pytest.mark.parametrize("surface", ["product", None], ids=["product", "unsaid"])
async def test_the_role_makes_no_attempt_of_the_products(surface: str | None) -> None:
    """A row of the victim's address with a code of the door's own
    choosing: refused as the product's, and as one that does not say whose
    it is; as the door's it is written, and the product does not know it."""
    attempt, code = "Z" * 43, "111111"
    values = {
        "h": _hash(attempt), "a": _VICTIM, "c": _code_hash(_hash(attempt), code),
    }
    with pytest.raises(DBAPIError) as refused:
        await _as_the_role(_CODE_ROW.format(
            column="" if surface is None else ", surface",
            value="" if surface is None else f", '{surface}'",
        ), **values)
    _refused_by_policy(refused)
    await _as_the_role(
        _CODE_ROW.format(column=", surface", value=", 'door'"), **values,
    )
    assert await _the_product_takes(attempt, code) is CodeRefused.UNKNOWN


@pytest.mark.usefixtures("box")
async def test_the_role_ends_its_attempts_erased() -> None:
    """What the door does by its code, as the role: a wrong code counted,
    the right one taken, five wrong ones the end -- the address and the
    code's HMAC erased at both ends by the table's trigger."""
    taken = await _started(Surface.DOOR, "taken@unit.example")
    code = str(taken.code)
    wrong = f"{(int(code) + 1) % 10**6:06d}"
    assert await check_code(taken.attempt, wrong, surface=Surface.DOOR) == CodeWrong(4)
    assert (await _code_row(taken.attempt)).address == "taken@unit.example"
    accepted = await check_code(taken.attempt, code, surface=Surface.DOOR)
    assert isinstance(accepted, CodeAccepted)
    assert accepted.address == "taken@unit.example"
    assert await check_code(taken.attempt, code, surface=Surface.DOOR) is (
        CodeRefused.REPLAYED
    )
    dead = await _started(Surface.DOOR, "dead@unit.example")
    wrong = f"{(int(str(dead.code)) + 1) % 10**6:06d}"
    for _ in range(5):
        last = await check_code(dead.attempt, wrong, surface=Surface.DOOR)
    assert last is CodeRefused.EXHAUSTED
    for started, end in ((taken, "taken_at"), (dead, "exhausted_at")):
        row = await _code_row(started.attempt)
        assert (row.address, row.code_hash) == (None, None)
        assert getattr(row, end) is not None


async def _planted_by_the_role(*, rows: int, ip_key: str | None = None) -> None:
    """Fresh rows of the door's under the product's keys of the victim: all
    that the role may insert under them."""
    await _as_the_role(
        "INSERT INTO login_codes (attempt_hash, surface, purpose, address,"
        " address_key, ip_key, code_hash, failures, created_at, expires_at)"
        " SELECT encode(sha256(convert_to('p' || i, 'UTF8')), 'hex'), 'door',"
        " 'sign_in', 'x@y', :k, :ip, repeat('a', 64), 0, now(),"
        " now() + interval '10 minutes' FROM generate_series(1, :n) i",
        k=_address_key(_VICTIM, Surface.PRODUCT), ip=ip_key, n=rows,
    )


@pytest.mark.usefixtures("box")
@pytest.mark.parametrize("dead", [False, True], ids=["fresh", "dead"])
async def test_the_role_shuts_no_sign_in_of_the_products(dead: bool) -> None:
    """The review's probes: as many rows as shut an address -- fresh, or
    ended by the role, which it may do to its own --, and the product's
    start is answered as without them, its code good."""
    ip = "203.0.113.9"
    await _planted_by_the_role(rows=20, ip_key=_ip_key(ip, Surface.PRODUCT))
    if dead:
        ended = await _as_the_role(
            "UPDATE login_codes SET failures = 5, exhausted_at = now()",
        )
        assert ended.rowcount == 20
    async with as_the_owner():
        started = await start_code(
            surface=Surface.PRODUCT, purpose=Purpose.SIGN_IN, address=_VICTIM,
            client_ip=ip,
        )
    assert isinstance(started, CodeStarted) and started.code is not None
    accepted = await _the_product_takes(started.attempt, started.code)
    assert isinstance(accepted, CodeAccepted)


# A fresh open sign-in of the door's, by its columns: the pair of every
# refusal below.
_FRESH_CODE: dict[str, str] = {
    "attempt_hash": "repeat('b', 64)", "surface": "'door'",
    "purpose": "'sign_in'", "address": "'x@y'",
    "address_key": "repeat('a', 64)", "code_hash": "repeat('a', 64)",
    "failures": "0", "created_at": "now()",
    "expires_at": "now() + interval '10 minutes'",
}
_FRESH_ATTEMPT: dict[str, str] = {
    "state_hash": "repeat('b', 64)", "surface": "'door'",
    "provider": "'telegram'", "redirect_uri": "'https://auth.unit.example/r'",
    "code_verifier": "repeat('v', 64)", "bot_access": "false",
    "created_at": "now()", "expires_at": "now() + interval '10 minutes'",
}


def _insert(table: str, columns: dict[str, str]) -> str:
    return (
        f"INSERT INTO {table} ({', '.join(columns)})"
        f" VALUES ({', '.join(columns.values())})"
    )


_ENDED = {"address": "NULL", "code_hash": "NULL"}


@pytest.mark.parametrize(("table", "fresh", "changed"), [
    ("login_codes", _FRESH_CODE, {"surface": "'product'"}),
    ("login_codes", _FRESH_CODE, {"surface": "DEFAULT"}),
    ("login_codes", _FRESH_CODE, {"purpose": "'verify'"}),
    ("login_codes", _FRESH_CODE, {"created_at": "'infinity'"}),
    ("login_codes", _FRESH_CODE, {"created_at": "now() - interval '1 second'"}),
    ("login_codes", _FRESH_CODE, {"expires_at": "'infinity'"}),
    ("login_codes", _FRESH_CODE, {"expires_at": "now()"}),
    ("login_codes", _FRESH_CODE, {"failures": "1"}),
    ("login_codes", _FRESH_CODE, {**_ENDED, "taken_at": "now()"}),
    (
        "login_codes", _FRESH_CODE,
        {**_ENDED, "failures": "5", "exhausted_at": "now()"},
    ),
    ("login_attempts", _FRESH_ATTEMPT, {"surface": "'product'"}),
    ("login_attempts", _FRESH_ATTEMPT, {"surface": "DEFAULT"}),
    ("login_attempts", _FRESH_ATTEMPT, {"created_at": "'infinity'"}),
    ("login_attempts", _FRESH_ATTEMPT, {"expires_at": "'infinity'"}),
    ("login_attempts", _FRESH_ATTEMPT, {"expires_at": "now()"}),
    ("login_attempts", _FRESH_ATTEMPT, {"bot_access": "true"}),
    (
        "login_attempts", _FRESH_ATTEMPT,
        {"code_verifier": "NULL", "taken_at": "now()"},
    ),
], ids=[
    "code-products", "code-unsaid", "code-purpose", "code-never",
    "code-before", "code-long", "code-over", "code-counted", "code-taken",
    "code-dead", "attempt-products", "attempt-unsaid", "attempt-never",
    "attempt-long", "attempt-over", "attempt-bot",
    "attempt-taken",
])
async def test_the_role_inserts_a_fresh_attempt_only(
    table: str, fresh: dict[str, str], changed: dict[str, str],
) -> None:
    """A row the door's code never writes is refused by the policy, and the
    pair, one the code does write, is taken. (One begun at 'infinity' made
    the product's start a 500, and no purge took it.)"""
    with pytest.raises(DBAPIError) as refused:
        await _as_the_role(_insert(table, {**fresh, **changed}))
    _refused_by_policy(refused)
    await _as_the_role(_insert(table, fresh))


# ---------------------------------------------------------------------------
# the attempts through Telegram: the door's rows, taken (FIX-C1)
# ---------------------------------------------------------------------------


async def _telegram_attempt(surface: Surface) -> str:
    """An attempt of `surface`, by its process; its state."""
    factory = (
        get_session_factory() if surface is Surface.DOOR
        else owner_session_factory()
    )
    async with factory() as session:
        started = await start_attempt(
            session, surface=surface, redirect_uri="https://unit.example/r",
            bot_access=False, client_id="123456",
        )
        await session.commit()
    return started.state


async def test_the_role_meets_no_telegram_attempt_of_the_products() -> None:
    """The review's: the role read the verifier of a product's attempt and
    ended any. It sees and ends its own alone -- without a WHERE, the
    policy of UPDATE by itself --, and the product's is taken after it."""
    products = await _telegram_attempt(Surface.PRODUCT)
    doors = await _telegram_attempt(Surface.DOOR)
    seen = (await _as_the_role("SELECT state_hash FROM login_attempts")).scalars()
    assert list(seen) == [_hash(doors)]
    ended = await _as_the_role("UPDATE login_attempts SET taken_at = now()")
    assert ended.rowcount == 1
    assert await take_attempt(doors, surface=Surface.DOOR) is NotTaken.REPLAYED
    async with as_the_owner():
        taken = await take_attempt(products, surface=Surface.PRODUCT)
    assert isinstance(taken, TakenAttempt)


@pytest.mark.parametrize("statement", [
    "UPDATE login_attempts SET code_verifier = repeat('w', 64)",
    "UPDATE login_attempts SET redirect_uri = 'https://evil.example/'",
    "UPDATE login_attempts SET expires_at = 'infinity'",
    "UPDATE login_attempts SET surface = 'product'",
    "LOCK TABLE login_attempts IN ACCESS EXCLUSIVE MODE",
    "LOCK TABLE login_codes IN ACCESS EXCLUSIVE MODE",
], ids=["verifier", "return", "term", "surface", "lock", "lock-codes"])
async def test_the_role_writes_the_take_and_nothing_else(statement: str) -> None:
    """Of a row of its own: refused by its rights -- and with them the lock
    of the table, which stopped every sign-in of the product's."""
    await _telegram_attempt(Surface.DOOR)
    with pytest.raises(DBAPIError) as refused:
        await _as_the_role(statement)
    assert "permission denied" in str(refused.value.orig), refused.value


async def test_an_attempt_taken_is_never_untaken() -> None:
    """The verifier is gone with the take, so taken_at back to NULL breaks
    ck_login_attempts_verifier_until_taken; before, the role wrote both."""
    state = await _telegram_attempt(Surface.DOOR)
    assert isinstance(
        await take_attempt(state, surface=Surface.DOOR), TakenAttempt,
    )
    with pytest.raises(DBAPIError) as refused:
        await _as_the_role("UPDATE login_attempts SET taken_at = NULL")
    assert "ck_login_attempts_verifier_until_taken" in str(refused.value.orig)


async def _job_of_another_transaction(**changed: str) -> Any:
    async with owner_session_factory()() as owner:
        job = await owner.scalar(text(_job(**changed)))
        if "type" not in changed:  # a sign-in's letter, whole
            await owner.execute(text(_LETTER_ROW), {"id": job, "label": None})
        await owner.commit()
    return job


@pytest.mark.parametrize("statement", [_INTAKE, _LETTER_ROW], ids=["journal", "letter"])
@pytest.mark.parametrize("whose", ["an-older-letter", "a-product-job"])
async def test_no_row_to_another_job(statement: str, whose: str) -> None:
    """R-H 1. A step of the journal, a row of login_letters: only to the
    door's letter made in the same transaction -- not to an older one, not
    to a product's job."""
    job = await _job_of_another_transaction(**(
        {} if whose == "an-older-letter" else {
            "type": "'promo'", "title": "'t'", "body": "'b'",
            "target_type": "'all'", "target_value": "'*'",
            "idempotency_key": "'rh-product'", "action_data": "NULL",
        }
    ))
    async with get_session_factory()() as session:
        with pytest.raises(DBAPIError) as refused:
            await session.execute(text(statement), {"id": job, "label": None})
        await session.rollback()
    _refused_by_policy(refused)


_ROW_OF = (
    "INSERT INTO login_letters (notification_id, address, code, language)"
    " VALUES (:id, :address, :code, 'en')"
)


async def _committed(session: AsyncSession, letter: dict[str, Any] | None) -> None:
    """The job of a code's letter and, given, its row; committed."""
    job = await session.scalar(text(_job()))
    if letter is not None:
        await session.execute(text(_ROW_OF), {"id": job, **letter})
    await session.commit()


async def _jobs_kept() -> int:
    return int((await _rows("SELECT count(*) FROM notifications"))[0][0])


@pytest.mark.parametrize("deferred", [False, True], ids=["plain", "deferred"])
async def test_no_letter_without_its_row(deferred: bool) -> None:
    """FIX-D1. As the role: the job alone is refused at the commit, and
    putting the constraint off does not get past it. Before, it was kept
    and every attempt of it raised, ahead of honest letters."""
    async with get_session_factory()() as session:
        if deferred:
            await session.execute(text("SET CONSTRAINTS ALL DEFERRED"))
        with pytest.raises(DBAPIError) as refused:
            await _committed(session, None)
    assert "login_letters" in str(refused.value.orig), refused.value
    assert await _jobs_kept() == 0


@pytest.mark.parametrize("letter", [
    None, {"address": None, "code": None},
], ids=["no-row", "no-address"])
async def test_the_owner_writes_a_letter_whole(letter: dict[str, Any] | None) -> None:
    """The owner meets no policy, and the constraint all the same; a job of
    another type has no such row and needs none."""
    async with owner_session_factory()() as owner:
        with pytest.raises(DBAPIError) as refused:
            await _committed(owner, letter)
        await owner.rollback()
        cause: Any = refused.value.orig.__cause__  # type: ignore[union-attr]
        assert cause.constraint_name == "login_letter_there"
        assert await _jobs_kept() == 0
    await _job_of_another_transaction(
        type="'promo'", title="'t'", body="'b'", target_type="'all'",
        target_value="'*'", idempotency_key="'d1-promo'", action_data="NULL",
    )
    assert await _jobs_kept() == 1


@pytest.mark.usefixtures("box")
@pytest.mark.parametrize("purpose", list(Purpose))
async def test_the_products_letter_as_before(purpose: Purpose) -> None:
    """The product's start (comms-app, the owner) by its own way
    (enqueue_login_letter): job and row, committed."""
    link = (
        {"link_label": "a label", "link_key": "k"} if purpose is Purpose.LINK else {}
    )
    async with as_the_owner():
        started = await start_code_with_letter(
            surface=Surface.PRODUCT, purpose=purpose, address=_VICTIM, **link,
        )
    assert isinstance(started, CodeStarted) and started.code is not None
    assert [tuple(row) for row in await _rows(
        "SELECT l.address, l.link_label FROM login_letters l"
        " JOIN notifications n ON n.id = l.notification_id",
    )] == [(_VICTIM, link.get("link_label"))]


_NO_ONE_ADDRESS = {
    "null": None, "empty": "", "list": "a@b.example, d@e.example",
    "list-tight": "a@b.example,d@e.example", "semicolon": "a@b.example;d@e.example",
    "name": "A <a@b.example>", "header": "a@b.example\r\nBcc: v@e.example",
    "line": "a@b.example\n", "space": "a b@c.example", "two-ats": "a@b@c.example",
    "no-at": "a.b.example", "no-name": "@b.example", "no-domain": "a@",
    "empty-label": "a@b..example", "last-dot": "a@b.example.",
    "quoted": '"a"@b.example', "literal": "a@[192.0.2.1]", "backslash": "a\\@b.example",
    "no-break-space": "a\u00a0@b.example", "zero-width": "a\u200b@b.example",
    "ideographic-space": "a@b\u3000.example", "tag": "a\U000e0041@b.example",
}


@pytest.mark.parametrize(
    "address", list(_NO_ONE_ADDRESS.values()), ids=list(_NO_ONE_ADDRESS),
)
async def test_the_role_writes_one_address(address: str | None) -> None:
    """What the form of the sign-in refuses (app/core/email_address.py), the
    database refuses in the role's row, and NULL, the address of an outcome."""
    assert isinstance(email_address(address), EmailFlaw)  # the code's own word
    async with get_session_factory()() as session:
        with pytest.raises(DBAPIError) as refused:
            await _committed(session, {
                "address": address, "code": None if address is None else "123456",
            })
    _refused_by_policy(refused)


@pytest.mark.parametrize("address", [
    "someone@unit.example", "a+b.c'd@b-c.example", "a@localhost",
    "\u0438\u043c\u044f@\u043f\u043e\u0447\u0442\u0430.\u0440\u0444",
    "a" * (320 - len("@b.example")) + "@b.example",
], ids=["plain", "marks", "one-label", "cyrillic", "longest"])
async def test_the_role_writes_an_address_as_the_code_takes_it(address: str) -> None:
    """The pair: what the form takes, the database does."""
    assert not isinstance(email_address(address), EmailFlaw)
    async with get_session_factory()() as session:
        await _committed(session, {"address": address, "code": "123456"})
    assert await _jobs_kept() == 1


# ---------------------------------------------------------------------------
# the purge of the attempts passes a row held by the role (FIX-D1)
# ---------------------------------------------------------------------------


_OLD_ROWS = {
    "login_codes": (
        "INSERT INTO login_codes (attempt_hash, surface, purpose, address,"
        " address_key, code_hash, failures, created_at, expires_at)"
        " SELECT repeat(i::text, 64), 'product', 'sign_in', 'x@y',"
        " repeat('a', 64), repeat('a', 64), 0, now() - interval '2 days',"
        " now() - interval '2 days' FROM generate_series(1, 9) i"
    ),
    "login_attempts": (
        "INSERT INTO login_attempts (state_hash, surface, provider,"
        " redirect_uri, code_verifier, bot_access, created_at, expires_at)"
        " SELECT repeat(i::text, 64), 'product', 'telegram', 'https://p/',"
        " repeat('v', 64), false, now() - interval '2 days',"
        " now() - interval '2 days' FROM generate_series(1, 9) i"
    ),
}
_HOLD_OWN = "SELECT 1 FROM {table} FOR UPDATE"
_MARK_ANOTHERS = "INSERT INTO login_code_locked_starts VALUES (repeat('5', 64))"


@pytest.mark.parametrize(("table", "fresh", "purge", "hold", "left"), [
    ("login_codes", _FRESH_CODE, purge_login_codes, _HOLD_OWN, "b"),
    ("login_codes", _FRESH_CODE, purge_login_codes, _MARK_ANOTHERS, "5"),
    ("login_attempts", _FRESH_ATTEMPT, purge_login_attempts, _HOLD_OWN, "b"),
], ids=["codes", "codes-by-a-mark", "attempts"])
async def test_the_role_stops_no_purge(
    table: str, fresh: dict[str, str], purge: Callable[[], Awaitable[int]],
    hold: str, left: str,
) -> None:
    """A second session of the role holds an old row -- its own FOR UPDATE,
    or one of the product's by its mark's foreign key -- in a transaction
    it does not end: the purge takes the others at once and leaves that
    one, which goes when it is let go. Before, the purge waited to its
    lock_timeout and every old row stayed, addresses and verifiers."""
    key = "attempt_hash" if table == "login_codes" else "state_hash"
    await _as_the_role(_insert(table, fresh))
    async with owner_session_factory()() as owner:
        await owner.execute(text(_OLD_ROWS[table]))
        await owner.execute(text(
            f"UPDATE {table} SET created_at = now() - interval '2 days'"
            " WHERE surface = 'door'"
        ))
        await owner.commit()
    engine = create_async_engine(settings.database_url)
    try:
        async with engine.connect() as holder:
            assert await holder.scalar(text("SELECT current_user")) == ROLE
            await holder.execute(text(hold.format(table=table)))
            async with as_the_owner():
                assert await asyncio.wait_for(purge(), 20) == 9
            kept = await _rows(f"SELECT {key} FROM {table}")
            assert [row[0] for row in kept] == [left * 64]
            async with as_the_owner():  # nothing but a row held: none, no wait
                assert await asyncio.wait_for(purge(), 20) == 0
            await holder.rollback()
        async with as_the_owner():
            assert await purge() == 1
    finally:
        await engine.dispose()


async def test_no_label_of_a_link() -> None:
    """R-H 1. The door's letter carries no label of a link (the door never
    gives one): a row with it is refused, its own job or not."""
    async with get_session_factory()() as session:
        job = await session.scalar(text(_job()))
        with pytest.raises(DBAPIError) as refused:
            await session.execute(
                text(_LETTER_ROW), {"id": job, "label": "Open evil.example"},
            )
        await session.rollback()
    _refused_by_policy(refused)


_INTAKE_ROW: dict[str, str] = {
    "notification_id": ":id", "subject": "'job'", "step": "'intake'",
    "outcome": "'pending'", "attempt": "0",
}


def _journal_row(**changed: str) -> str:
    columns = {**_INTAKE_ROW, **changed}
    overriding = " OVERRIDING SYSTEM VALUE" if "id" in changed else ""
    return (
        f"INSERT INTO notification_transitions ({', '.join(columns)})"
        f"{overriding} VALUES ({', '.join(columns.values())})"
    )


# R-K N1: the role's row of the journal is its letter's first step, and
# nothing else -- no answer of a channel the health would count or fail
# on, no text a product reads in the job's journal.
_NOT_THE_INTAKE = {
    "a-refused-answer": {
        "subject": "'channel'", "step": "'answer'", "outcome": "'refused'",
        "attempt": "1", "channel": "'email'", "failure_class": "'configuration'",
    },
    "an-unknown-outcome": {"outcome": "'bogus'"},
    "another-step": {"step": "'expire'", "outcome": "'expired'"},
    "another-subject": {"subject": "'delivery'"},
    "an-attempt": {"attempt": "1"},
    "a-channel": {"channel": "'email'"},
    "a-recipient": {"recipient_id": "gen_random_uuid()"},
    "a-class": {"failure_class": "'configuration'"},
    "a-category": {"category": "'unit'"},
    "an-error": {"error": "'Open http://evil.example'"},
    "a-provider-text": {"provider_text": "'Open http://evil.example'"},
    "a-wait": {
        "wait_reason": "'pipeline_retry'", "wait_until": "now() + interval '1 day'",
    },
    "unresolved": {"template_unresolved": "ARRAY['x']"},
}


@pytest.mark.parametrize(
    "changed", list(_NOT_THE_INTAKE.values()), ids=list(_NOT_THE_INTAKE),
)
async def test_no_journal_row_but_the_intake(changed: dict[str, str]) -> None:
    """R-K N1. To its own letter, the role writes the first step alone."""
    async with get_session_factory()() as session:
        job = await session.scalar(text(_job()))
        with pytest.raises(DBAPIError) as refused:
            await session.execute(text(_journal_row(**changed)), {"id": job})
        await session.rollback()
    _refused_by_policy(refused)


@pytest.mark.parametrize("column, value", [
    ("id", "2147483000"),
    ("xact_id", "'1'::xid8"),
    ("at", "now() + interval '1 day'"),
], ids=["id", "xact_id", "at"])
async def test_the_journal_numbers_its_rows(column: str, value: str) -> None:
    """R-K N1. The row's id, its transaction, its time are the database's:
    the role names none -- a future id of the journal taken would fail the
    owner's every row after it (the intake, the attempts, the outcomes)."""
    async with get_session_factory()() as session:
        job = await session.scalar(text(_job()))
        with pytest.raises(DBAPIError) as refused:
            await session.execute(
                text(_journal_row(**{column: value})), {"id": job},
            )
        await session.rollback()
    assert "permission denied" in str(refused.value.orig), refused.value


async def test_the_role_sees_no_other_job() -> None:
    """R-H 1. The columns the role may read of the jobs, it reads of the
    jobs of its own transaction alone."""
    await _job_of_another_transaction()
    async with get_session_factory()() as session:
        seen = await session.scalar(text("SELECT count(*) FROM notifications"))
        await session.rollback()
    assert seen == 0


async def test_the_owner_meets_no_policy() -> None:
    """R-H, the pair of row security: comms' processes log in as the
    owner -- a superuser -- and write any job, as before."""
    async with owner_session_factory()() as owner:
        job = await owner.scalar(text(_job(
            type="'promo'", title="'t'", body="'b'", target_type="'all'",
            target_value="'*'", idempotency_key="'rh-owner'", action_data="NULL",
        )))
        await owner.execute(text(_INTAKE), {"id": job})
        await owner.execute(text(_LETTER_ROW), {"id": job, "label": "label"})
        await owner.rollback()
    assert job is not None


# ---------------------------------------------------------------------------
# the door's functions: EXECUTE the role's alone, their search_path pinned
# ---------------------------------------------------------------------------

_FUNCTIONS = [
    target.removeprefix("FUNCTION ") for target, _ in RIGHTS
    if target.startswith("FUNCTION ")
]


async def test_the_functions_are_the_roles_alone() -> None:
    """R-H 3, Mh3. After `migrate` the role may run the door's functions
    and PUBLIC may not -- an EXECUTE given to PUBLIC since is taken back."""
    assert len(_FUNCTIONS) == 4
    try:
        await _owner(f"GRANT EXECUTE ON FUNCTION {_FUNCTIONS[0]} TO PUBLIC")
        await bring_the_role_to_its_form()
        for function in _FUNCTIONS:
            assert await _one(
                "SELECT has_function_privilege('public', :f, 'EXECUTE')",
                f=function,
            ) is False, function
            assert await _one(
                "SELECT has_function_privilege(:r, :f, 'EXECUTE')",
                r=ROLE, f=function,
            ) is True, function
    finally:
        await bring_the_role_to_its_form()


async def test_the_functions_pin_their_path() -> None:
    """R-H, Mh8. A state of the database after `migrate`, as the role's
    limit of connections: each function of the door runs as its owner
    with search_path pg_catalog, pg_temp."""
    for function in _FUNCTIONS:
        row = (await _rows(
            "SELECT prosecdef, proconfig FROM pg_proc"
            " WHERE oid = to_regprocedure(:f)", f=function,
        ))[0]
        assert row.prosecdef is True, function
        assert row.proconfig == ["search_path=pg_catalog, pg_temp"], function
