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

import base64
import hashlib
import os
import re
import subprocess
import sys
from collections.abc import Iterator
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
from sqlalchemy.ext.asyncio import create_async_engine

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
from app.core.sanitize import sanitize_text
from app.core.schema import refuse_foreign_schema
from app.login.attempts import TakenAttempt, take_attempt
from app.login.codes import CodeStarted
from app.oauth.cimd import Client
from app.oauth.copies import store_copy
from app.oauth.keys import ensure_keys
from app.oauth.limits import AddressLimit
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from tests.conftest import SUITE_ROLE_PASSWORD, bring_the_role_to_its_form
from tests.helpers import owner_session_factory, upsert_snapshot
from tests.test_login_letter import _profile_dir
from tests.test_oauth_authorize import _CHALLENGE, _door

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
        ("/consent", auth.consent_route, "GET"),
        ("/consent", auth.consent_decided_route, "POST"),
        ("/token", auth.token_route, "POST"),
        ("/revoke", auth.revoke_route, "POST"),
    ):
        application.add_api_route(path, route, methods=[method])
    return application


def _form(page_text: str) -> str:
    (token,) = set(re.findall(r'name="form" value="([^"]+)"', page_text))
    return token


async def _person() -> UUID:
    rid = uuid4()
    async with owner_session_factory()() as session:
        await upsert_snapshot(session, **{
            "recipient_id": rid, "telegram_id": None, "email": _ADDRESS,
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
        assert isinstance(await take_attempt(state), TakenAttempt)
        sent = await browser.post(
            "/signin/email", data={"form": form, "address": _ADDRESS},
        )
        assert sent.status_code == 200, sent.text
        signed = await browser.post(
            "/signin/email/code", data={"form": form, "code": codes[-1]},
        )
        assert signed.status_code == 302, signed.text
        consent = await browser.get("/consent")
        assert consent.status_code == 200, consent.text
        decided = await browser.post("/consent", data={
            "form": _form(consent.text), "decision": "allow", "right": "read",
        })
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
    "letter-rows": "SELECT id FROM notifications",
    "letter-codes": "SELECT code FROM login_letters",
    "email-content": "SELECT * FROM email_contents",
    "journal": "SELECT * FROM notification_transitions",
    "deliveries": "SELECT * FROM notification_deliveries",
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
    """The pair: the role reads the people and their roles, holds a
    person FOR SHARE, writes the door's rows."""
    rid = await _person()
    async with get_session_factory()() as session:
        held = await session.scalar(text(
            "SELECT active FROM recipients WHERE id = :id FOR SHARE",
        ), {"id": rid})
        roles = await session.scalar(text(
            "SELECT count(*) FROM recipient_roles WHERE recipient_id = :id",
        ), {"id": rid})
        await session.rollback()
    assert held is True and roles == 1


# ---------------------------------------------------------------------------
# the login, set by alembic at every run
# ---------------------------------------------------------------------------


def _alembic(*, oauth: str, password: str | None) -> subprocess.CompletedProcess[str]:
    """`alembic upgrade head`, as the machine's `migrate` runs it: a process
    of its own, in comms-app's environment and the key."""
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
        [sys.executable, "-m", "alembic", "upgrade", "head"], cwd=_REPO,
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
        for table, _ in RIGHTS:
            assert await _one(
                "SELECT has_table_privilege(:r, :t, 'SELECT')"
                " OR has_table_privilege(:r, :t, 'INSERT')", r=ROLE, t=table,
            ), table
    finally:
        await bring_the_role_to_its_form()


async def test_the_form_restored() -> None:
    """N2, N4, Mg5, Mg6, Mg7. A role found otherwise -- its own settings,
    a right too many and one missing, a membership, an attribute, no
    limit -- is brought back: exactly RIGHTS, nothing set, the limit."""
    database = await _one("SELECT current_database()")
    try:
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
        assert await _logs_in(SUITE_ROLE_PASSWORD)
        assert not await _logs_in(_PASSWORD)
    finally:
        await bring_the_role_to_its_form()


def test_the_limit_is_the_pools() -> None:
    """Twice comms-auth's pool at full overflow (app/core/database.py)."""
    pool = POOLS[ProcessRole.AUTH]
    assert CONNECTION_LIMIT == 2 * (pool.size + pool.overflow) > 0
