# =============================================================================
# COMMS Service -- the consent: what the client asks, what the person grants,
# the code of authorization (O-7)
# =============================================================================
#
# After the sign-in (app/oauth/signin.py) the person sees the client and the
# rights it asks, and allows or denies (the form of 4.6, section 5 items 4
# and 5). The routes are app/auth.py's; here what they read and write.
#
# THE SESSION is read only alive (live_session): its cookie's SHA-256 and
# `expires_at > now()`. Its value also makes THE FORM TOKEN of the consent
# (form_token): the SHA-256 of "consent\0" and the value, base64url -- a
# site that cannot read the HttpOnly cookie cannot make it; no other
# cookie, no secret, no column. It is checked against the cookie alone, no
# row read: so a form of a session already ended is still known as its own
# (app/auth.py _decision).
#
# THE RIGHTS TO GRANT are the request's `scope` (every right of the profile
# when the client asked for none, app/oauth/authorize.py) and the rights of
# the person's roles (app/profile/oauth.py rights_of), intersected -- and,
# when the person allows, intersected again with the rights the page showed
# (the form carries them): what is granted is never more than what was shown,
# and never more than the person's roles give at the moment of the grant.
#
# THE DECISION (decide) is ONE TRANSACTION, whatever it is:
#   1. the request is TAKEN -- DELETE ... RETURNING of the row alive: once,
#      ever; a second decision of the same session finds nothing and
#      decides nothing;
#   2. the session is deleted -- its request is spent;
#   3. allowed, the person active, rights left: the code's row (its
#      foreign key takes KEY SHARE on the person's row).
# Denied, the person inactive (a forgotten one is: its tombstone is inactive
# by the database's CHECK), or no right left: no code, and the client is told
# access_denied -- the client is known, so every refusal after it goes to
# its redirect_uri (the form, section 5 item 1).
#
# It is taken on GET /consent/go, not on the form's POST (app/auth.py
# consent_decided_route says why); the POST decides nothing.
#
# THE LOCK ORDER of the decision: the request's row (the DELETE), then the
# session's row (the DELETE), then the person's row in KEY SHARE (the code's
# foreign key). The others who hold these rows: a second decision of the same
# session -- it waits on the request's row, then finds it gone and touches
# nothing more; the worker's purges -- one statement each, each of one table
# (requests, sessions, codes), waiting for no row (SKIP LOCKED);
# a snapshot of the person -- FOR NO KEY UPDATE of its row, which KEY SHARE
# neither waits for nor makes wait; the forgetting of the person -- FOR
# UPDATE of its row, which the code's KEY SHARE waits for, but it never
# waits for the session's row this decision holds: it takes the person's
# sessions SKIP LOCKED (app/forgetting.py). No cycle.
#
# THE CODE: CODE_BYTES random bytes (base64url), kept as its SHA-256, for
# CODE_LIFETIME -- held by the database's CHECK too; with what it was given
# for: the client, its redirect_uri, the challenge, the rights, the resource,
# the person. It is exchanged once by /token (O-8); the worker deletes the
# dead ones (purge_codes).
#
# NOTHING OF A PERSON, A TOKEN OR A CODE is logged here.
# =============================================================================

import base64
import hashlib
import hmac
import secrets
from collections.abc import Collection
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

from sqlalchemy import Interval, bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience.sync import recipient_roles
from app.core.database import get_session_factory, wait_briefly_for_locks
from app.oauth.authorize import with_query
from app.oauth.signin import fingerprint
from app.profile.oauth import OAuthDoor, rights_of

CODE_LIFETIME = timedelta(seconds=60)
CODE_BYTES = 32
# The worker's purge, every so often (app/worker.py).
PURGE_INTERVAL_SECONDS = 3600
ACCESS_DENIED = "access_denied"
_DENIED = "the person did not grant access"


@dataclass(frozen=True)
class LiveSession:
    """A session alive: its key, the person, the request, the language."""

    key_hash: str
    recipient_id: UUID
    request_key_hash: str
    language: str


_SESSION = text(
    "SELECT key_hash, recipient_id, request_key_hash, language"
    " FROM oauth_sessions WHERE key_hash = :key_hash AND expires_at > now()"
)


async def live_session(token: str | None) -> LiveSession | None:
    """The session of the cookie's value `token` while it lives."""
    if not token or not token.isascii():
        return None
    async with get_session_factory()() as session:
        row = (await session.execute(
            _SESSION, {"key_hash": fingerprint(token)},
        )).one_or_none()
        await session.rollback()
    if row is None:
        return None
    return LiveSession(
        key_hash=row.key_hash, recipient_id=row.recipient_id,
        request_key_hash=row.request_key_hash, language=row.language,
    )


def form_token(token: str) -> str:
    """The form token of the consent of the session `token` (the header)."""
    digest = hashlib.sha256(b"consent\0" + token.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def holds_form(token: str, given: str | None) -> bool:
    """Whether the form's token is that of the cookie's value `token`,
    which may be anything a browser sent: a value beyond ASCII is none of
    comms'."""
    return given is not None and token.isascii() and hmac.compare_digest(
        given.encode(), form_token(token).encode(),
    )


@dataclass(frozen=True)
class Asked:
    """A request of /authorize alive, as the consent reads it."""

    client_id: str
    redirect_uri: str
    scopes: tuple[str, ...]


_REQUEST = text(
    "SELECT client_id, redirect_uri, scopes FROM oauth_authorization_requests"
    " WHERE key_hash = :key_hash AND expires_at > now()"
)
# Through the function of migration 0059 (app/core/auth_role.py).
_ACTIVE = text("SELECT door_person_active(:id)")


async def asked(request_key_hash: str) -> Asked | None:
    """The request alive of the session, or None."""
    async with get_session_factory()() as session:
        row = (await session.execute(
            _REQUEST, {"key_hash": request_key_hash},
        )).one_or_none()
        await session.rollback()
    if row is None:
        return None
    return Asked(row.client_id, row.redirect_uri, tuple(row.scopes))


async def person_rights(recipient_id: UUID, door: OAuthDoor) -> frozenset[str] | None:
    """The rights the person may give now, or None when they are not
    active."""
    async with get_session_factory()() as session:
        active = await session.scalar(_ACTIVE, {"id": recipient_id})
        roles = await recipient_roles(session, recipient_id)
        await session.rollback()
    return rights_of(roles, door) if active else None


def to_grant(
    asked_scopes: Collection[str], rights: Collection[str],
    shown: Collection[str] | None = None,
) -> tuple[str, ...]:
    """The rights to grant (the header), sorted."""
    granted = set(asked_scopes) & set(rights)
    if shown is not None:
        granted &= set(shown)
    return tuple(sorted(granted))


@dataclass(frozen=True)
class Decided:
    """Where the browser goes: the client's redirect_uri with the code, or
    with access_denied."""

    location: str
    granted: bool


_TAKE = text(
    "DELETE FROM oauth_authorization_requests"
    " WHERE key_hash = :key_hash AND expires_at > now()"
    " RETURNING client_id, redirect_uri, code_challenge, scopes, resource, state"
)
_END_SESSION = text("DELETE FROM oauth_sessions WHERE key_hash = :key_hash")
_CODE = text(
    "INSERT INTO oauth_authorization_codes (key_hash, client_id, redirect_uri,"
    " code_challenge, scopes, resource, recipient_id, created_at, expires_at)"
    " VALUES (:key_hash, :client_id, :redirect_uri, :code_challenge, :scopes,"
    " :resource, :recipient_id, now(), now() + :lifetime)"
).bindparams(bindparam("lifetime", CODE_LIFETIME, type_=Interval()))


async def decide(
    live: LiveSession, *, allow: bool, shown: Collection[str], door: OAuthDoor,
) -> Decided | None:
    """The person's decision on the session's request (the header): where
    the browser goes, or None when the request was not taken -- dead, or
    decided already."""
    async with get_session_factory()() as session:
        request = (await session.execute(
            _TAKE, {"key_hash": live.request_key_hash},
        )).one_or_none()
        if request is None:
            await session.rollback()
            return None
        await session.execute(_END_SESSION, {"key_hash": live.key_hash})
        state = [] if request.state is None else [("state", request.state)]
        granted: tuple[str, ...] = ()
        if allow and await session.scalar(_ACTIVE, {"id": live.recipient_id}):
            roles = await recipient_roles(session, live.recipient_id)
            granted = to_grant(request.scopes, rights_of(roles, door), shown)
        if not granted:
            await session.commit()
            return Decided(with_query(request.redirect_uri, [
                ("error", ACCESS_DENIED), ("error_description", _DENIED), *state,
            ]), granted=False)
        code = secrets.token_urlsafe(CODE_BYTES)
        await session.execute(_CODE, {
            "key_hash": fingerprint(code), "client_id": request.client_id,
            "redirect_uri": request.redirect_uri,
            "code_challenge": request.code_challenge, "scopes": list(granted),
            "resource": request.resource, "recipient_id": live.recipient_id,
        })
        await session.commit()
    return Decided(
        with_query(request.redirect_uri, [("code", code), *state]), granted=True,
    )


# = ANY(ARRAY(...)), not IN: app/core/database.py PURGES AND THEIR PLAN.
_PURGE = text(
    "DELETE FROM oauth_authorization_codes WHERE key_hash = ANY(ARRAY("
    " SELECT key_hash FROM oauth_authorization_codes WHERE expires_at <= now()"
    " FOR UPDATE SKIP LOCKED))"
)


_ERASE = text(
    "DELETE FROM oauth_authorization_codes WHERE key_hash IN ("
    " SELECT key_hash FROM oauth_authorization_codes"
    " WHERE recipient_id = :recipient_id FOR UPDATE SKIP LOCKED)"
)


async def erase_codes_of(session: AsyncSession, recipient_id: UUID) -> None:
    """The forgetting's (app/forgetting.py): the person's codes deleted,
    but a code an exchange holds in flight -- SKIP LOCKED: the exchange
    holds it and waits for the person's row the forgetting holds; it reads
    the person forgotten after, refuses, and deletes the code itself.
    Uncommitted."""
    await session.execute(_ERASE, {"recipient_id": recipient_id})


async def purge_codes() -> int:
    """The worker's purge (app/worker.py): the dead codes, in one
    statement, committed; how many. It passes by a row another transaction
    holds, and waits briefly for the table (wait_briefly_for_locks)."""
    async with get_session_factory()() as session:
        await wait_briefly_for_locks(session)
        result = await session.execute(_PURGE)
        await session.commit()
    count: int = getattr(result, "rowcount", 0) or 0
    return count
