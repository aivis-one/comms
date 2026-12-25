# =============================================================================
# COMMS Service -- the sign-in on the door's page: the request, the browser,
# the person, the session (O-6b)
# =============================================================================
#
# After /authorize the person signs in on comms' page (app/auth.py, the
# routes under /signin) by a sign-in the instance has on -- Telegram's
# (app/login/attempts.py start_attempt, app/login/complete.py
# complete_sign_in) or a code sent by e-mail (app/engine/login_letter.py
# start_code_with_letter, app/login/codes.py check_code): the very functions
# comms-app runs, called here as they are. This module holds what is the
# door's own:
#
# THE REQUEST of /authorize is read ONLY ALIVE (live_request): its token's
# SHA-256 and `expires_at > now()`, the database's clock. A request that
# died between two steps refuses the next one.
#
# THE BROWSER is held to its steps by a cookie of comms-auth
# (SIGNIN_COOKIE, `__Host-`: Secure, Path=/, no Domain -- auth.<domain>
# alone; HttpOnly; SameSite=Lax, so it comes back with Telegram's redirect,
# a top-level GET): the request's token, the FORM TOKEN of this browser (32
# random bytes), the attempt of the step in course -- Telegram's state,
# or the attempt of a code -- and what the person entered in the form they
# just sent, the address or the code, until the step that takes it
# (app/auth.py signin_go_route): it goes by the cookie, never by an address,
# which a proxy would log. The page of the consent takes the cookie away.
# Every form carries the form token too, and a
# form whose token is not the cookie's -- or with no cookie -- is refused
# (a forged request from another site cannot read the cookie to copy it:
# the double submit, no secret needed). Telegram's return is held by its
# state, which must be the cookie's. Two tabs of one browser: the last one
# started owns the cookie, the other is told to begin again.
#
# THE PERSON is found in the product's address book (the form, section 5
# item 3): by the Telegram id Telegram proved, or by the address the code
# proved -- read as the sign-in by a code reads it (app/login/codes.py
# normalized: Python's lower case, never the database's). The database
# narrows by its own lower() on both sides -- recipients has no index on
# the address, a scan of the table --, Python decides. Active -- a
# forgotten person is not: its tombstone is inactive by the database's
# CHECK (ck_recipients_tombstone). EXACTLY ONE such person is found; none,
# or more than one --
# data of the product's that cannot name a person -- is no person: comms
# never picks one of several (a wrong addressee).
#
# THE SESSION (OAuthSession) is a row: the SHA-256 of a cookie's random
# value (SESSION_COOKIE, the same flags), the person, the request it serves,
# the person's language; SESSION_LIFETIME from the sign-in, the database's
# clock, held by the database's CHECK too. It is made only while its request
# lives, in ONE statement -- INSERT ... SELECT from the live request -- and
# nothing is made when the request died. A session is read only alive; the
# worker's purge deletes the dead ones (purge_sessions).
#
# THE WRITERS of a session row, and why no cycle: the sign-in INSERTs a new
# row (a random key; its foreign key takes KEY SHARE on the person's row,
# which neither a snapshot's FOR NO KEY UPDATE nor the forgetting's update
# of the tombstone -- no key changes -- waits for or makes wait); the purge
# DELETEs the dead ones in one statement, SKIP LOCKED: it waits for no row.
# No row is held while another is waited for.
#
# NOTHING OF A PERSON, A TOKEN OR A CODE is logged here or by the routes: a
# line names the provider, the word of an outcome, a count.
# =============================================================================

import base64
import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass, field, replace
from datetime import timedelta
from uuid import UUID

from sqlalchemy import Interval, bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_session_factory, wait_briefly_for_locks
from app.login.codes import normalized

SIGNIN_COOKIE = "__Host-comms_signin"
SESSION_COOKIE = "__Host-comms_session"
SESSION_LIFETIME = timedelta(minutes=30)
# How long the sign-in's cookie lives in the browser: the request's life
# (app/oauth/authorize.py REQUEST_LIFETIME) -- it is no use past it.
SIGNIN_COOKIE_SECONDS = 1800
TOKEN_BYTES = 32
# What a form of the e-mail's sign-in leaves in the cookie (SignInCookie
# `entered`): the kind, then the value as base64url of its UTF-8.
ADDRESS = "a"
CODE = "c"
_ENTERED = re.compile(rf"([{ADDRESS}{CODE}])([A-Za-z0-9_-]+)")
# A token of comms' (token_urlsafe of TOKEN_BYTES), as a cookie or a form
# carries it: 43 characters of base64url.
_TOKEN = re.compile(r"[A-Za-z0-9_-]{43}")
# Where the person goes once signed in (O-7).
CONSENT_PATH = "/consent"
# Where the page that answers the consent's form sends the browser: the
# decision is taken there (app/auth.py consent_go_route).
CONSENT_GO_PATH = "/consent/go"
# Where the page that answers a form of the e-mail's sign-in sends the
# browser: the letter is sent and the code checked there (app/auth.py
# signin_go_route).
SIGNIN_GO_PATH = "/signin/go"
# Where Telegram sends the browser back: the address the bot's Allowed URLs
# must name, `<issuer>/signin/telegram/return`.
TELEGRAM_RETURN_PATH = "/signin/telegram/return"


def fingerprint(token: str) -> str:
    """What a table keeps of a token: its SHA-256, hex."""
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def new_token() -> str:
    return secrets.token_urlsafe(TOKEN_BYTES)


@dataclass(frozen=True)
class SignInCookie:
    """The sign-in's cookie: the request's token, the form token, the
    attempt in course ("" -- none), what was entered and not yet taken
    ("" -- nothing; entering, entered). Kept out of the repr."""

    request: str = field(repr=False)
    form: str = field(repr=False)
    attempt: str = field(default="", repr=False)
    given: str = field(default="", repr=False)

    def value(self) -> str:
        return f"{self.request}.{self.form}.{self.attempt}.{self.given}"

    @classmethod
    def read(cls, value: str | None) -> "SignInCookie | None":
        """The cookie of `value`, or None when it is not one comms set."""
        parts = (value or "").split(".")
        if len(parts) != 4:
            return None
        request, form, attempt, given = parts
        if not (_TOKEN.fullmatch(request) and _TOKEN.fullmatch(form)):
            return None
        if attempt and not _TOKEN.fullmatch(attempt):
            return None
        return cls(request=request, form=form, attempt=attempt, given=given)

    def entering(self, kind: str, value: str) -> "SignInCookie":
        """The cookie with `value` of `kind` (ADDRESS, CODE) entered."""
        packed = base64.urlsafe_b64encode(value.encode()).decode().rstrip("=")
        return replace(self, given=f"{kind}{packed}")

    def entered(self) -> tuple[str, str] | None:
        """What was entered and not yet taken: its kind and value -- None:
        nothing, or nothing comms wrote."""
        found = _ENTERED.fullmatch(self.given)
        if found is None:
            return None
        kind, packed = found.groups()
        try:
            return kind, base64.urlsafe_b64decode(
                packed + "=" * (-len(packed) % 4),
            ).decode()
        except ValueError:
            return None

    def holds_form(self, form_token: str | None) -> bool:
        """The form's token is this browser's (the header): in constant
        time."""
        return form_token is not None and hmac.compare_digest(
            form_token.encode(), self.form.encode(),
        )

    def holds_attempt(self, attempt: str | None) -> bool:
        return bool(self.attempt) and attempt is not None and hmac.compare_digest(
            attempt.encode(), self.attempt.encode(),
        )


_LIVE = text(
    "SELECT key_hash FROM oauth_authorization_requests"
    " WHERE key_hash = :key_hash AND expires_at > now()"
)


async def live_request(token: str | None) -> str | None:
    """The key of the request of `token` while it lives, else None."""
    if token is None or not _TOKEN.fullmatch(token):
        return None
    async with get_session_factory()() as session:
        key: str | None = await session.scalar(
            _LIVE, {"key_hash": fingerprint(token)},
        )
        await session.rollback()
    return key


@dataclass(frozen=True)
class Person:
    """The one person found: who, and the language they read."""

    recipient_id: UUID
    locale: str | None


@dataclass(frozen=True)
class NoPerson:
    """No person to sign in: `found` the number of the address book's
    active people that matched -- 0, or more than 1."""

    found: int


# The book, through the functions of migration 0059: the role reads no
# row of it (app/core/auth_role.py).
_BY_TELEGRAM = text(
    "SELECT id, locale FROM door_person_by_telegram(:telegram_id)"
)
_BY_EMAIL = text("SELECT id, locale, email FROM door_person_by_email(:address)")


def _one(rows: list[tuple[UUID, str | None]]) -> Person | NoPerson:
    if len(rows) != 1:
        return NoPerson(found=len(rows))
    recipient_id, locale = rows[0]
    return Person(recipient_id=recipient_id, locale=locale)


async def person_by_telegram(telegram_id: int) -> Person | NoPerson:
    """The active person of a Telegram id (the header)."""
    async with get_session_factory()() as session:
        rows = (await session.execute(
            _BY_TELEGRAM, {"telegram_id": telegram_id},
        )).all()
        await session.rollback()
    return _one([(row.id, row.locale) for row in rows])


async def person_by_email(subject: str) -> Person | NoPerson:
    """The active person of the address a code proved -- `subject`, the
    address in lower case (app/login/codes.py CodeAccepted.subject): read
    by the one rule, normalized (the header)."""
    async with get_session_factory()() as session:
        rows = (await session.execute(_BY_EMAIL, {"address": subject})).all()
        await session.rollback()
    return _one([
        (row.id, row.locale) for row in rows if normalized(row.email) == subject
    ])


_OPEN = text(
    "INSERT INTO oauth_sessions (key_hash, recipient_id, request_key_hash,"
    " language, created_at, expires_at)"
    " SELECT :key_hash, :recipient_id, key_hash, :language, now(),"
    " now() + :lifetime FROM oauth_authorization_requests"
    " WHERE key_hash = :request_key_hash AND expires_at > now()"
).bindparams(bindparam("lifetime", SESSION_LIFETIME, type_=Interval()))


async def open_session(
    *, recipient_id: UUID, request_key_hash: str, language: str,
) -> str | None:
    """A session of the person for the request, while it lives: the
    cookie's value, or None when the request died (the header)."""
    token = new_token()
    async with get_session_factory()() as session:
        result = await session.execute(_OPEN, {
            "key_hash": fingerprint(token), "recipient_id": recipient_id,
            "request_key_hash": request_key_hash, "language": language,
        })
        await session.commit()
    made: int = getattr(result, "rowcount", 0) or 0
    return token if made == 1 else None


_ERASE = text(
    "DELETE FROM oauth_sessions WHERE key_hash IN ("
    " SELECT key_hash FROM oauth_sessions"
    " WHERE recipient_id = :recipient_id FOR UPDATE SKIP LOCKED)"
)


async def erase_sessions_of(session: AsyncSession, recipient_id: UUID) -> None:
    """The forgetting's (app/forgetting.py): the person's sessions
    deleted, but a session a consent holds in flight -- SKIP LOCKED: the
    consent holds it and waits for the person's row the forgetting holds;
    it deletes the session itself. Uncommitted."""
    await session.execute(_ERASE, {"recipient_id": recipient_id})


# = ANY(ARRAY(...)), not IN: app/core/database.py PURGES AND THEIR PLAN.
_PURGE = text(
    "DELETE FROM oauth_sessions WHERE key_hash = ANY(ARRAY("
    " SELECT key_hash FROM oauth_sessions WHERE expires_at <= now()"
    " FOR UPDATE SKIP LOCKED))"
)
# The worker's purge, every so often (app/worker.py).
PURGE_INTERVAL_SECONDS = 3600


async def purge_sessions() -> int:
    """The worker's purge (app/worker.py): the dead sessions, in one
    statement, committed; how many. It passes by a row another transaction
    holds, and waits briefly for the table (wait_briefly_for_locks)."""
    async with get_session_factory()() as session:
        await wait_briefly_for_locks(session)
        result = await session.execute(_PURGE)
        await session.commit()
    count: int = getattr(result, "rowcount", 0) or 0
    return count
