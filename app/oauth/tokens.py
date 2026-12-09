# =============================================================================
# COMMS Service -- the tokens of the AI clients: the exchange of a code, the
# refresh, the revocation (O-8; the form of v4.6, sections 2, 4, 6, 8)
# =============================================================================
#
# The routes are app/auth.py's (POST /token, POST /revoke); here what they
# read and write. A client is public: it names itself by its client_id
# and proves nothing else (the PKCE of the code does); the route refuses
# any other way of authentication before it comes here.
#
# THE EXCHANGE (exchange) is ONE TRANSACTION:
#   1. the code is TAKEN -- DELETE ... RETURNING of the row alive: once,
#      ever; a second exchange finds nothing;
#   2. what it was given for is compared: the client, its redirect_uri,
#      S256 of the verifier against the challenge, the resource when the
#      client names one. A mismatch is a refusal AND THE CODE IS SPENT --
#      the transaction commits its deletion;
#   3. the person is read again: inactive (a forgotten one is: its
#      tombstone is inactive by the database's CHECK) or no right left of
#      the code's among the rights of their roles now -- a refusal, the
#      code spent, no connection;
#   4. A CONNECTION -- a row of its own for every exchange (two accounts
#      of one client may connect one person twice): the person, the
#      client, the rights granted (the code's met with the roles now) --,
#      its first refresh token, and the access token signed IN THIS
#      TRANSACTION before its commit (app/oauth/keys.py
#      sign_access_token): a signature that fails rolls everything back
#      and the code stays alive; a commit that fails after it loses a
#      token nobody was given.
# A second exchange of a code finds nothing and is refused; the tokens the
# first one gave are not revoked (KNOWN CEILING below).
#
# THE REFRESH (refresh), ONE TRANSACTION, ROTATES: the token presented is
# used once; a new one replaces it, 30 days from now. The connection IS
# the chain of its tokens: a used token is kept, with its used_at, until
# its own time, so that one presented again is known -- and it is taken
# for a theft: the whole connection is revoked (the form, section 6).
# Two refreshes by one token at once are the same: the second waits for
# the first on the connection's row, then finds the token used.
# Every token given carries the rights of the connection met with the
# rights of the person's roles NOW (and with the `scope` asked, which may
# only narrow); the connection keeps what the person granted -- a role
# lost and given back gives the right back. The person inactive, or no
# right of the connection left among their roles -- a refusal, and the
# connection revoked. The `aud` of a refreshed token is the resource of
# the instance now (OAUTH_RESOURCE_URL): a connection keeps no resource
# (the form, section 8).
#
# THE REVOCATION (revoke) by a refresh token of the client's own, live or
# used, revokes its connection: the chain is the connection. A token
# unknown -- an access token, one expired, one of another client -- revokes
# nothing (RFC 7009: the answer is the same).
#
# A REVOKED CONNECTION has revoked_at and no token: its tokens are deleted
# with the revocation. A token of it given in a refresh that raced the
# revocation is refused by the connection's revoked_at, and purged at its
# time.
#
# THE LOCK ORDER (this module's; its rows' only writers but the cascades
# and the purge):
#   the exchange   the code's row (the DELETE), then the person's row in
#                  KEY SHARE (the connection's foreign key), then its own
#                  new rows, then the current signing key FOR SHARE;
#   the refresh,   the connection's row FOR NO KEY UPDATE -- found by the
#   the revocation token's row without a lock, then locked, then the
#                  token's state read again under it -- then the rows of
#                  its tokens (the UPDATE, the INSERT, the DELETE), then
#                  the current signing key FOR SHARE.
# The others: the worker's purges -- one statement each, each of one table
# (codes, tokens), holding no row of another while it waits; a snapshot or
# the forgetting of the person -- FOR NO KEY UPDATE of the person's row,
# which KEY SHARE neither waits for nor makes wait, and the person's row
# is read here without a lock; ensure_keys -- the signing keys alone
# (app/oauth/keys.py). No cycle.
#
# NOTHING OF A PERSON, A TOKEN OR A CODE is logged here.
#
# KNOWN CEILING: a code presented again does not revoke the tokens its
# first exchange gave (RFC 6749 section 4.1.2: SHOULD). The code's row is
# gone after the exchange and the connection keeps no fingerprint of it
# (the form, section 8). A code lives 60 seconds and is bound to its PKCE
# verifier. To mend when a code can be stolen with its verifier: keep the
# code's fingerprint on the connection and revoke it on a second exchange.
# =============================================================================

import base64
import hashlib
import hmac
import re
import secrets
import time
from collections.abc import Collection
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import structlog
from sqlalchemy import Interval, bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience.sync import recipient_roles
from app.core.database import get_session_factory
from app.oauth.keys import ACCESS_TOKEN_LIFETIME, sign_access_token
from app.oauth.signin import fingerprint
from app.profile.oauth import OAuthDoor, rights_of

logger = structlog.get_logger()

# The form of 4.6, section 6.
REFRESH_LIFETIME = timedelta(days=30)
REFRESH_BYTES = 32
PURGE_INTERVAL_SECONDS = 3600

# The words of RFC 6749 section 5.2 and RFC 8707 section 2.
INVALID_GRANT = "invalid_grant"
INVALID_SCOPE = "invalid_scope"
INVALID_TARGET = "invalid_target"

# A code verifier (RFC 7636 section 4.1).
_VERIFIER = re.compile(r"[A-Za-z0-9._~-]{43,128}")


@dataclass(frozen=True)
class Issued:
    """The tokens given: the access token, the refresh token, its rights."""

    access_token: str
    refresh_token: str
    scopes: tuple[str, ...]


@dataclass(frozen=True)
class Refused:
    """A refusal by its word (INVALID_GRANT, INVALID_SCOPE, INVALID_TARGET)."""

    error: str


def _challenge_of(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def _holds(challenge: str, verifier: str) -> bool:
    """S256 of `verifier` is `challenge` (RFC 7636 section 4.6)."""
    return bool(_VERIFIER.fullmatch(verifier)) and hmac.compare_digest(
        _challenge_of(verifier).encode(), challenge.encode(),
    )


_ACTIVE = text("SELECT active FROM recipients WHERE id = :id")


async def _rights_now(
    session: AsyncSession, recipient_id: UUID, door: OAuthDoor,
) -> frozenset[str] | None:
    """The rights the person's roles give now; None when they are not
    active. A read: no lock."""
    if not await session.scalar(_ACTIVE, {"id": recipient_id}):
        return None
    return rights_of(await recipient_roles(session, recipient_id), door)


_NEW_TOKEN = text(
    "INSERT INTO oauth_refresh_tokens (key_hash, connection_id, created_at,"
    " expires_at) VALUES (:key_hash, :connection_id, now(), now() + :lifetime)"
).bindparams(bindparam("lifetime", REFRESH_LIFETIME, type_=Interval()))


async def _issue(
    session: AsyncSession, *, connection_id: UUID, recipient_id: UUID,
    client_id: str, scopes: tuple[str, ...], audience: str, issuer: str,
) -> Issued:
    """A new refresh token of the connection and an access token, signed
    in `session` (the header); the caller commits."""
    refresh_token = secrets.token_urlsafe(REFRESH_BYTES)
    await session.execute(_NEW_TOKEN, {
        "key_hash": fingerprint(refresh_token), "connection_id": connection_id,
    })
    now = int(time.time())
    claims: dict[str, Any] = {
        "iss": issuer, "aud": audience, "sub": str(recipient_id),
        "client_id": client_id, "scope": " ".join(scopes), "iat": now,
        "exp": now + int(ACCESS_TOKEN_LIFETIME.total_seconds()),
        "jti": secrets.token_urlsafe(16),
    }
    access_token = await sign_access_token(session, claims)
    return Issued(access_token, refresh_token, scopes)


# ---------------------------------------------------------------------------
# the exchange
# ---------------------------------------------------------------------------

_TAKE_CODE = text(
    "DELETE FROM oauth_authorization_codes"
    " WHERE key_hash = :key_hash AND expires_at > now()"
    " RETURNING client_id, redirect_uri, code_challenge, scopes, resource,"
    " recipient_id"
)
_NEW_CONNECTION = text(
    "INSERT INTO oauth_connections (id, recipient_id, client_id, scopes,"
    " created_at) VALUES (:id, :recipient_id, :client_id, :scopes, now())"
)


async def exchange(
    *, code: str, verifier: str, client_id: str, redirect_uri: str,
    resource: str | None, door: OAuthDoor, issuer: str,
) -> Issued | Refused:
    """The exchange of a code (the header): the tokens, or a refusal."""
    if not code.isascii() or not verifier.isascii():
        return Refused(INVALID_GRANT)
    async with get_session_factory()() as session:
        given = (await session.execute(
            _TAKE_CODE, {"key_hash": fingerprint(code)},
        )).one_or_none()
        if given is None:
            await session.rollback()
            return Refused(INVALID_GRANT)
        refused = _mismatch(given, client_id, redirect_uri, verifier, resource)
        rights = None if refused else await _rights_now(
            session, given.recipient_id, door,
        )
        granted = tuple(sorted(set(given.scopes) & (rights or frozenset())))
        if refused is None and not granted:
            refused = INVALID_GRANT
        if refused is not None:
            # The code is spent (the header).
            await session.commit()
            return Refused(refused)
        connection_id = uuid4()
        await session.execute(_NEW_CONNECTION, {
            "id": connection_id, "recipient_id": given.recipient_id,
            "client_id": given.client_id, "scopes": list(granted),
        })
        issued = await _issue(
            session, connection_id=connection_id,
            recipient_id=given.recipient_id, client_id=given.client_id,
            scopes=granted, audience=given.resource, issuer=issuer,
        )
        await session.commit()
    return issued


def _mismatch(
    given: Any, client_id: str, redirect_uri: str, verifier: str,
    resource: str | None,
) -> str | None:
    """The word of a refusal for what the code was not given for, or None."""
    if (
        given.client_id != client_id or given.redirect_uri != redirect_uri
        or not _holds(given.code_challenge, verifier)
    ):
        return INVALID_GRANT
    if resource is not None and resource != given.resource:
        return INVALID_TARGET
    return None


# ---------------------------------------------------------------------------
# the refresh and the revocation
# ---------------------------------------------------------------------------

_CONNECTION_OF = text(
    "SELECT connection_id FROM oauth_refresh_tokens WHERE key_hash = :key_hash"
)
_LIVE_CONNECTION_OF = text(
    "SELECT connection_id FROM oauth_refresh_tokens"
    " WHERE key_hash = :key_hash AND expires_at > now()"
)
_LOCK_CONNECTION = text(
    "SELECT id, recipient_id, client_id, scopes, revoked_at"
    " FROM oauth_connections WHERE id = :id FOR NO KEY UPDATE"
)
_TOKEN = text(
    "SELECT used_at, expires_at > now() AS alive FROM oauth_refresh_tokens"
    " WHERE key_hash = :key_hash"
)
_USE = text(
    "UPDATE oauth_refresh_tokens SET used_at = now() WHERE key_hash = :key_hash"
)
_REVOKE = text(
    "UPDATE oauth_connections SET revoked_at = now()"
    " WHERE id = :id AND revoked_at IS NULL"
)
_FORGET_TOKENS = text(
    "DELETE FROM oauth_refresh_tokens WHERE connection_id = :id"
)


async def _locked(session: AsyncSession, key_hash: str, *, live: bool) -> Any:
    """The connection of a token, locked (the header's order); None when
    there is none."""
    found = await session.scalar(
        _LIVE_CONNECTION_OF if live else _CONNECTION_OF, {"key_hash": key_hash},
    )
    if found is None:
        return None
    return (await session.execute(_LOCK_CONNECTION, {"id": found})).one_or_none()


async def _revoke(session: AsyncSession, connection_id: UUID) -> None:
    """Revoke the connection and forget its tokens (the header)."""
    await session.execute(_REVOKE, {"id": connection_id})
    await session.execute(_FORGET_TOKENS, {"id": connection_id})


async def refresh(
    *, token: str, client_id: str, scope: Collection[str] | None,
    resource: str | None, door: OAuthDoor, issuer: str, resource_url: str,
) -> Issued | Refused:
    """The refresh of a connection by its token (the header)."""
    if not token.isascii():
        return Refused(INVALID_GRANT)
    key_hash = fingerprint(token)
    async with get_session_factory()() as session:
        connection = await _locked(session, key_hash, live=False)
        state = None if connection is None else (await session.execute(
            _TOKEN, {"key_hash": key_hash},
        )).one_or_none()
        if (
            connection is None or state is None or not state.alive
            or connection.revoked_at is not None
            or connection.client_id != client_id
        ):
            await session.rollback()
            return Refused(INVALID_GRANT)
        if state.used_at is not None:
            await _revoke(session, connection.id)
            await session.commit()
            logger.warning("oauth_connection_revoked", reason="refresh_replayed")
            return Refused(INVALID_GRANT)
        refused = _beyond(connection.scopes, scope, resource, resource_url)
        if refused is not None:
            await session.rollback()
            return Refused(refused)
        rights = await _rights_now(session, connection.recipient_id, door)
        left = set(connection.scopes) & (rights or frozenset())
        if not left:
            await _revoke(session, connection.id)
            await session.commit()
            logger.info(
                "oauth_connection_revoked",
                reason="person_inactive" if rights is None else "no_right_left",
            )
            return Refused(INVALID_GRANT)
        granted = tuple(sorted(left if scope is None else left & set(scope)))
        if not granted:
            await session.rollback()
            return Refused(INVALID_SCOPE)
        await session.execute(_USE, {"key_hash": key_hash})
        issued = await _issue(
            session, connection_id=connection.id,
            recipient_id=connection.recipient_id, client_id=connection.client_id,
            scopes=granted, audience=resource_url, issuer=issuer,
        )
        await session.commit()
    return issued


def _beyond(
    granted: Collection[str], scope: Collection[str] | None,
    resource: str | None, resource_url: str,
) -> str | None:
    """The word of a refusal for a scope beyond the connection's or another
    resource, or None."""
    if scope is not None and not set(scope) <= set(granted):
        return INVALID_SCOPE
    if resource is not None and resource != resource_url:
        return INVALID_TARGET
    return None


async def revoke(*, token: str, client_id: str) -> bool:
    """The revocation by a refresh token (the header): whether a connection
    was revoked now."""
    if not token.isascii():
        return False
    async with get_session_factory()() as session:
        connection = await _locked(session, fingerprint(token), live=True)
        if (
            connection is None or connection.revoked_at is not None
            or connection.client_id != client_id
        ):
            await session.rollback()
            return False
        await _revoke(session, connection.id)
        await session.commit()
    logger.info("oauth_connection_revoked", reason="client_revoked")
    return True


_PURGE = text("DELETE FROM oauth_refresh_tokens WHERE expires_at <= now()")


async def purge_refresh_tokens() -> int:
    """The worker's purge (app/worker.py): the refresh tokens past their
    time, used or not, in one statement, committed; how many."""
    async with get_session_factory()() as session:
        result = await session.execute(_PURGE)
        await session.commit()
    count: int = getattr(result, "rowcount", 0) or 0
    return count
