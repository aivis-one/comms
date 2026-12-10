# =============================================================================
# COMMS Service -- the signing keys of comms-auth: made, changed, published;
# the signature of an access token (O-4; the form of v4.6, sections 2, 6-8)
# =============================================================================
#
# ONE SET OF KEYS PER INSTANCE (ES256, P-256), in oauth_signing_keys, each
# in one of three states:
#   next      published ahead, signs nothing yet;
#   current   signs every access token;
#   previous  signs nothing; published, and kept, ACCESS_TOKEN_LIFETIME
#             after it stopped being current -- the last token it signed
#             lives that long -- then deleted with its private part.
# The database keeps at most one current and one next
# (uq_oauth_signing_keys_live, migration 0051).
#
# ensure_keys -- comms-auth's, at its start before it answers and every
# CHECK_INTERVAL_SECONDS after (app/auth.py), with the option `oauth` on
# only -- makes what is missing, changes the current key once it has been
# current KEY_LIFETIME (the next becomes current, a new next is made, the
# old current becomes previous) and deletes the previous keys past their
# time. One transaction.
#
# "THE PREVIOUS KEY LIVES ACCESS_TOKEN_LIFETIME AFTER ITS LAST SIGNATURE",
# BY THE ORDER OF LOCKS, NOT BY A CLOCK MARGIN: sign_access_token reads the
# current key FOR SHARE in its caller's transaction and signs before that
# transaction ends; the change
# takes the same row FOR UPDATE first -- it waits for every signature in
# flight -- and only then writes retired_at = clock_timestamp(). So every
# signature by a key comes before its retired_at, and a token's exp is at
# most ACCESS_TOKEN_LIFETIME after its signature (sign_access_token
# refuses a later one): no token outlives the key that verifies it.
# A signature that waited for that lock finds, after the change's commit,
# the row previous, and the new current was `next` in its statement's
# snapshot: it reads the current key once more, in a new snapshot, and
# signs by the new one. None at the second read -- no current key at all.
#
# THE ORDER OF LOCKS (this table's): ensure_keys takes the transaction's
# advisory lock (_LOCK) first -- two of them, from two processes or a
# restart that overlaps, run one after the other, the second finding the
# keys the first made -- then the rows of the live keys FOR UPDATE in the
# order of their state ('current' before 'next'). sign_access_token takes
# the current row FOR SHARE, last, in the transaction of its caller
# (app/oauth/tokens.py: after the rows of a code, a person, a connection,
# none of which ensure_keys takes); the publication takes no lock. No one
# takes the advisory lock after a row, nor a row it does not hold the
# advisory lock for but the signature's one row: no cycle, no deadlock to
# build.
#
# THE SIGNATURE TAKES NO CONNECTION OF ITS OWN: it is signed in the session
# of the request that issues the token. A session of its own would be a
# second connection while the request's transaction holds the first -- N
# requests at once would want 2N of comms-auth's pool and, past it, wait
# on one another.
#
# NOTHING IS LOGGED HERE, and the private part is never in a repr or an
# error: the rows are read as bytes and turned into a key object only to
# sign.
# =============================================================================

import base64
import hashlib
import json
import time
from collections.abc import Mapping
from datetime import timedelta
from enum import StrEnum
from typing import Any

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from sqlalchemy import Interval, bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_session_factory

# The form of 4.6, section 6.
KEY_LIFETIME = timedelta(days=90)
ACCESS_TOKEN_LIFETIME = timedelta(minutes=10)
ALGORITHM = "ES256"
# How often comms-auth runs ensure_keys after its start (app/auth.py): a
# previous key lives ACCESS_TOKEN_LIFETIME and at most this more.
CHECK_INTERVAL_SECONDS = 60
# The key of the advisory lock of ensure_keys: "oauthkey" as a number.
_LOCK = int.from_bytes(b"oauthkey", "big") & 0x7FFF_FFFF_FFFF_FFFF


class KeyState(StrEnum):
    NEXT = "next"
    CURRENT = "current"
    PREVIOUS = "previous"


class NoSigningKeyError(Exception):
    """No current key: ensure_keys has not run with the option on."""


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _new_key() -> dict[str, Any]:
    """A new key pair as its row's values (the state and times aside)."""
    private = ec.generate_private_key(ec.SECP256R1())
    numbers = private.public_key().public_numbers()
    x = _b64url(numbers.x.to_bytes(32, "big"))
    y = _b64url(numbers.y.to_bytes(32, "big"))
    # RFC 7638: the required members, sorted, no whitespace.
    canonical = json.dumps(
        {"crv": "P-256", "kty": "EC", "x": x, "y": y},
        separators=(",", ":"), sort_keys=True,
    )
    return {
        "kid": _b64url(hashlib.sha256(canonical.encode("ascii")).digest()),
        "private_key": private.private_bytes(
            serialization.Encoding.DER,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ),
        "public_x": x,
        "public_y": y,
    }


_LIVE = text(
    "SELECT kid, state, activated_at <= clock_timestamp() - :lifetime AS due"
    " FROM oauth_signing_keys WHERE state IN ('current', 'next')"
    " ORDER BY state FOR UPDATE"
).bindparams(bindparam("lifetime", KEY_LIFETIME, type_=Interval()))

_INSERT = text(
    "INSERT INTO oauth_signing_keys"
    " (kid, state, private_key, public_x, public_y, created_at, activated_at)"
    " VALUES (:kid, :state, :private_key, :public_x, :public_y,"
    " clock_timestamp(),"
    " CASE WHEN CAST(:activate AS boolean) THEN clock_timestamp() END)"
)

_RETIRE = text(
    "UPDATE oauth_signing_keys"
    " SET state = 'previous', retired_at = clock_timestamp()"
    " WHERE kid = :kid AND state = 'current'"
)

_ACTIVATE = text(
    "UPDATE oauth_signing_keys"
    " SET state = 'current', activated_at = clock_timestamp()"
    " WHERE kid = :kid AND state = 'next'"
)

_EXPIRE = text(
    "DELETE FROM oauth_signing_keys"
    " WHERE state = 'previous' AND retired_at < clock_timestamp() - :lifetime"
).bindparams(bindparam("lifetime", ACCESS_TOKEN_LIFETIME, type_=Interval()))

_SIGNER = text(
    "SELECT kid, private_key FROM oauth_signing_keys"
    " WHERE state = 'current' FOR SHARE"
)

_PUBLISHED = text(
    "SELECT kid, public_x, public_y FROM oauth_signing_keys"
    " WHERE state <> 'previous'"
    " OR retired_at >= clock_timestamp() - :lifetime"
    " ORDER BY CASE state WHEN 'current' THEN 0 WHEN 'next' THEN 1 ELSE 2 END,"
    " retired_at DESC"
).bindparams(bindparam("lifetime", ACCESS_TOKEN_LIFETIME, type_=Interval()))


async def ensure_keys() -> None:
    """Make, change and delete keys as their states and times say (the
    header). One transaction, committed."""
    async with get_session_factory()() as session:
        await keep_keys(session)
        await session.commit()


async def keep_keys(session: AsyncSession) -> None:
    """ensure_keys in `session`, uncommitted (the caller commits)."""
    await session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK})
    live = {row.state: row for row in (await session.execute(_LIVE)).all()}
    current, upcoming = live.get(KeyState.CURRENT), live.get(KeyState.NEXT)
    if current is not None and current.due:
        await session.execute(_RETIRE, {"kid": current.kid})
        current = None
    if current is None:
        if upcoming is not None:
            await session.execute(_ACTIVATE, {"kid": upcoming.kid})
        else:
            await session.execute(
                _INSERT, {**_new_key(), "state": KeyState.CURRENT, "activate": True},
            )
        upcoming = None
    if upcoming is None:
        await session.execute(
            _INSERT, {**_new_key(), "state": KeyState.NEXT, "activate": False},
        )
    await session.execute(_EXPIRE)


async def sign_access_token(
    session: AsyncSession, claims: Mapping[str, Any],
) -> str:
    """An access token of `claims` (iss, aud, sub, client_id, scope, iat,
    exp, jti -- the caller's), signed by the current key, its kid in the
    header -- in `session`, its row FOR SHARE until the caller's
    transaction ends (the header). Raises ValueError for an `exp` that is
    not a number of seconds at most ACCESS_TOKEN_LIFETIME from now,
    NoSigningKeyError without a current key."""
    exp = claims.get("exp")
    limit = time.time() + ACCESS_TOKEN_LIFETIME.total_seconds()
    if not isinstance(exp, int) or isinstance(exp, bool) or exp > limit:
        raise ValueError(
            "an access token lives at most ACCESS_TOKEN_LIFETIME: exp must be "
            "an integer no later than that from now"
        )
    # Read once more when the first read finds none: a signature that
    # waited for the change's lock finds the row it waited for previous,
    # and the new current was `next` in its statement's snapshot (the
    # header). A second read, a new snapshot, sees it; none then -- there
    # is no current key.
    row = (await session.execute(_SIGNER)).one_or_none()
    if row is None:
        row = (await session.execute(_SIGNER)).one_or_none()
    if row is None:
        raise NoSigningKeyError
    key = serialization.load_der_private_key(bytes(row.private_key), None)
    # Every row is a key _new_key made: P-256, by the table's CHECKs and
    # the one writer.
    assert isinstance(key, ec.EllipticCurvePrivateKey)
    # Signed under the lock, before the caller's commit (the header).
    return jwt.encode(
        dict(claims), key, algorithm=ALGORITHM, headers={"kid": row.kid},
    )


async def public_jwks(session: AsyncSession) -> dict[str, list[dict[str, str]]]:
    """The published keys -- current, next, and each previous one while it
    may still verify a token -- as a JWK Set: public members only."""
    rows = (await session.execute(_PUBLISHED)).all()
    return {"keys": [
        {
            "kty": "EC", "crv": "P-256", "x": row.public_x, "y": row.public_y,
            "kid": row.kid, "use": "sig", "alg": ALGORITHM,
        }
        for row in rows
    ]}
