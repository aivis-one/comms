# =============================================================================
# COMMS Service -- the connections of the AI clients as the product sees
# them, and their purge (O-9; the form of v4.6, sections 7 and 8)
# =============================================================================
#
# A CONNECTION IS LIVE while it is not revoked AND has a live refresh token
# (unused, not expired): the one a client may still refresh. One whose
# token expired -- 30 days without a refresh -- is DEAD: no refresh can
# take it again (a refresh needs a live token; an exchange makes a new
# connection), so the worker marks it revoked, and it is deleted with the
# revoked ones.
#
# live_connections -- the product's listing (app/api/oauth.py): the live
# connections of a person, newest first, a page at a time (app/api/
# paging.py): the client by its document's copy -- its name and logo when
# comms keeps a copy (app/oauth/copies.py), whatever its age; none, none
# --, the rights the person granted, when it was made, and when it was
# last refreshed: the time of its live token, made by the exchange or the
# last refresh. Reads only.
#
# purge_connections -- the worker's, every PURGE_INTERVAL_SECONDS: the dead
# connections marked revoked, then the ones revoked REVOKED_KEPT ago and
# more deleted with their tokens, PURGED_AT_ONCE at a time (the form,
# section 8). Two transactions, the second holding nothing of the first.
# THE DELETION takes the connections first, then their tokens (the lock
# order, app/oauth/tokens.py), then deletes the connections left without
# one. Not by the foreign key's cascade: it waits for a token somebody
# holds, whatever SKIP LOCKED said of the connection, and a wait begun anew
# with every holder ends only with the statement. A connection whose token is
# held stays, with that token, for the next pass; none is written meanwhile:
# a token's foreign key waits for the connection held here.
# THE MARK cannot race a refresh into a wrong state: a connection it marks
# has no live token, so no refresh of it can succeed (app/oauth/tokens.py,
# the lock order).
# NOTHING HERE WAITS FOR A ROW: each statement takes its rows FOR ... SKIP
# LOCKED and passes by one a refresh, a revocation or a forgetting holds --
# taken by the next pass. Those take a person's connections by id; a purge
# taking its rows in the heap's order and waiting would close a cycle with
# them (40P01). Waiting for nobody, it is in no cycle; they may wait for the
# rows it holds, until its commit.
# Its revoked_at = now() keeps ck_oauth_connections_revoked: a connection
# made after the mark's transaction began has the live token its exchange
# gave it, and the mark takes none such.
#
# The revocation and the erasure of a person's connections are
# app/oauth/tokens.py's (revoke_of_person, erase_of_person): one
# revocation for every caller.
# =============================================================================

from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import Interval, bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_session_factory, wait_briefly_for_locks

# The form of 4.6, section 8.
REVOKED_KEPT = timedelta(days=30)
PURGE_INTERVAL_SECONDS = 3600

_LIVE = (
    "SELECT c.id, c.client_id, d.client_name, d.logo_uri, c.scopes,"
    " c.created_at, t.refreshed_at"
    " FROM oauth_connections c"
    " CROSS JOIN LATERAL (SELECT max(created_at) AS refreshed_at"
    "   FROM oauth_refresh_tokens"
    "   WHERE connection_id = c.id AND used_at IS NULL AND expires_at > now()) t"
    " LEFT JOIN oauth_client_documents d ON d.client_id = c.client_id"
    " WHERE c.recipient_id = :recipient_id AND c.revoked_at IS NULL"
    " AND t.refreshed_at IS NOT NULL"
)
_PAGE = text(_LIVE + " ORDER BY c.created_at DESC, c.id DESC LIMIT :rows")
_PAGE_AFTER = text(
    _LIVE + " AND (c.created_at, c.id) < (:created_at, :id)"
    " ORDER BY c.created_at DESC, c.id DESC LIMIT :rows"
)


async def live_connections(
    session: AsyncSession, *, recipient_id: UUID, limit: int,
    cursor: tuple[datetime, UUID] | None,
) -> tuple[list[dict[str, Any]], tuple[datetime, UUID] | None]:
    """One page of the person's live connections (the header), newest
    first; the next page's cursor or None. `limit` is the route's,
    bounded already."""
    values: dict[str, Any] = {"recipient_id": recipient_id, "rows": limit + 1}
    if cursor is None:
        rows = (await session.execute(_PAGE, values)).all()
    else:
        values["created_at"], values["id"] = cursor
        rows = (await session.execute(_PAGE_AFTER, values)).all()
    more = len(rows) > limit
    rows = rows[:limit]
    items = [
        {
            "client_id": row.client_id, "client_name": row.client_name,
            "logo_uri": row.logo_uri, "scopes": list(row.scopes),
            "created_at": row.created_at, "refreshed_at": row.refreshed_at,
        }
        for row in rows
    ]
    return items, (rows[-1].created_at, rows[-1].id) if more else None


# How many connections one purge deletes at most: their ids pass through the
# worker. The rest go with the next.
PURGED_AT_ONCE = 10_000

# Each passes by a row another transaction holds (SKIP LOCKED, the header).
# = ANY(ARRAY(...)), not IN: app/core/database.py PURGES AND THEIR PLAN.
_MARK_DEAD = text(
    "UPDATE oauth_connections SET revoked_at = now() WHERE id = ANY(ARRAY("
    " SELECT c.id FROM oauth_connections c"
    " WHERE c.revoked_at IS NULL AND NOT EXISTS ("
    "   SELECT 1 FROM oauth_refresh_tokens t WHERE t.connection_id = c.id"
    "   AND t.used_at IS NULL AND t.expires_at > now())"
    " FOR NO KEY UPDATE OF c SKIP LOCKED))"
)
_TAKE_REVOKED = text(
    "SELECT id FROM oauth_connections WHERE revoked_at <= now() - :kept"
    " LIMIT :at_once FOR UPDATE SKIP LOCKED"
).bindparams(
    bindparam("kept", REVOKED_KEPT, type_=Interval()),
    bindparam("at_once", PURGED_AT_ONCE),
)
_DELETE_TOKENS = text(
    "DELETE FROM oauth_refresh_tokens WHERE key_hash = ANY(ARRAY("
    " SELECT key_hash FROM oauth_refresh_tokens"
    " WHERE connection_id = ANY(CAST(:ids AS uuid[])) FOR UPDATE SKIP LOCKED))"
)
_DELETE_TAKEN = text(
    "DELETE FROM oauth_connections c WHERE c.id = ANY(CAST(:ids AS uuid[]))"
    " AND NOT EXISTS (SELECT 1 FROM oauth_refresh_tokens t"
    " WHERE t.connection_id = c.id)"
)


async def purge_connections() -> int:
    """The worker's purge (the header): the dead connections marked
    revoked, the ones revoked REVOKED_KEPT ago deleted; how many
    connections were marked or deleted."""
    async with get_session_factory()() as session:
        await wait_briefly_for_locks(session)
        marked = await session.execute(_MARK_DEAD)
        await session.commit()
    touched: int = getattr(marked, "rowcount", 0) or 0
    async with get_session_factory()() as session:
        await wait_briefly_for_locks(session)
        ids = list((await session.scalars(_TAKE_REVOKED)).all())
        if not ids:
            return touched
        await session.execute(_DELETE_TOKENS, {"ids": ids})
        deleted = await session.execute(_DELETE_TAKEN, {"ids": ids})
        await session.commit()
    return touched + (getattr(deleted, "rowcount", 0) or 0)
