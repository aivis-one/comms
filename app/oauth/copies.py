# =============================================================================
# COMMS Service -- an AI client known by its document, and the copy kept
# (O-5; the form of v4.6, section 3)
# =============================================================================
#
# client_of(client_id, hosts) is the one way to know a client: the address
# is checked (app/oauth/cimd.py check_client_id) -- a refusal there costs no
# read of the database and no request; then the copy decides:
#
#   a copy younger than FRESH        serves, and nothing is fetched;
#   none, or one older than FRESH    the document is fetched and checked:
#     - it is a document             kept (fetched_at = now()) and served;
#     - it could not be had (OUTAGES: the network, the time, not 200)
#                                    a copy younger than SERVES serves,
#                                    else the word;
#     - any other answer (not a JSON object, past the bound, in another
#       coding, a name that leads inside, a document that fails the
#       rules)                       the word -- and the copy is deleted,
#                                    so no later outage serves it.
# A copy older than SERVES is no copy, whether or not the purge has come.
#
# THE TERMS (the ruling of the gate, 08.12): a document lives FRESH, 24
# hours, from the fetch that gave it; when it cannot be fetched again the
# copy serves until SERVES, 48 hours; the worker deletes the older ones
# (purge_client_documents, every PURGE_INTERVAL_SECONDS, app/worker.py).
#
# ONE CLOCK: every time here is the database's now().
#
# NO TRANSACTION IS OPEN WHILE THE DOCUMENT IS FETCHED: the copy is read in
# a session that is closed before the request, and the outcome is written
# in a new one after it.
#
# THE WRITERS of a row, and why they never wait on one another in a
# cycle: the fetch writes ONE row (INSERT ... ON CONFLICT DO UPDATE,
# store_copy); the refusal of a crooked document deletes ONE row, and only
# if it is not newer than the copy that was read (_drop); the purge
# deletes the rows older than SERVES in one statement (purge_copies). Each
# writer but the purge takes one row, and the purge holds no row while it
# waits for one: no cycle can form, no lock order to keep, no deadlock to
# build. No foreign key points at or from the table. Of a fetch and the
# purge on one row: a purge after a fetch passes it by (SKIP LOCKED), and
# the fetch commits it fresh; a fetch after a purge waits for it and inserts
# the row anew (tests/test_oauth_cimd_copies.py TestTheRace).
#
# NOTHING IS LOGGED HERE; a refusal is a word of NotAClient.
# =============================================================================

from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import Interval, bindparam, func, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_session_factory, wait_briefly_for_locks
from app.oauth.cimd import (
    OUTAGES,
    Client,
    NotAClient,
    check_client_id,
    fetch_document,
    read_document,
)
from app.oauth.models import ClientDocument

# The terms of the copy (the header).
FRESH = timedelta(hours=24)
SERVES = timedelta(hours=48)
# How often the worker's purge runs (app/worker.py): a row lives at most
# SERVES plus this; client_of does not depend on it.
PURGE_INTERVAL_SECONDS = 3600


@dataclass(frozen=True)
class _Copy:
    client: Client
    fresh: bool
    fetched_at: datetime


_READ = text(
    "SELECT client_name, logo_uri, redirect_uris, fetched_at,"
    " fetched_at > now() - :fresh AS fresh"
    " FROM oauth_client_documents"
    " WHERE client_id = :client_id AND fetched_at > now() - :serves"
).bindparams(
    bindparam("fresh", FRESH, type_=Interval()),
    bindparam("serves", SERVES, type_=Interval()),
)

_DROP = text(
    "DELETE FROM oauth_client_documents"
    " WHERE client_id = :client_id AND fetched_at <= :seen"
)

# = ANY(ARRAY(...)), not IN: app/core/database.py PURGES AND THEIR PLAN.
_PURGE = text(
    "DELETE FROM oauth_client_documents WHERE client_id = ANY(ARRAY("
    " SELECT client_id FROM oauth_client_documents"
    " WHERE fetched_at < now() - :serves FOR UPDATE SKIP LOCKED))"
).bindparams(bindparam("serves", SERVES, type_=Interval()))


async def client_of(client_id: str, hosts: Collection[str]) -> Client | NotAClient:
    """The client whose document is at `client_id`, on one of `hosts` --
    or why not (the header)."""
    url = check_client_id(client_id, hosts)
    if isinstance(url, NotAClient):
        return url
    copy = await _read(client_id)
    if copy is not None and copy.fresh:
        return copy.client
    fetched = await fetch_document(url)
    outcome = (
        fetched if isinstance(fetched, NotAClient)
        else read_document(client_id, fetched)
    )
    if isinstance(outcome, Client):
        async with get_session_factory()() as session:
            await store_copy(session, outcome)
            await session.commit()
        return outcome
    if outcome in OUTAGES:
        return copy.client if copy is not None else outcome
    if copy is not None:
        await _drop(client_id, copy.fetched_at)
    return outcome


async def store_copy(session: AsyncSession, client: Client) -> None:
    """Write the copy of `client`'s document, fetched now, in `session`
    (the caller commits): one row, inserted or replaced."""
    values = {
        "client_id": client.client_id,
        "client_name": client.client_name,
        "logo_uri": client.logo_uri,
        "redirect_uris": list(client.redirect_uris),
        "fetched_at": func.now(),
    }
    statement = insert(ClientDocument).values(**values)
    await session.execute(statement.on_conflict_do_update(
        index_elements=[ClientDocument.client_id],
        set_={key: statement.excluded[key] for key in values if key != "client_id"},
    ))


async def purge_copies(session: AsyncSession) -> int:
    """Delete every copy older than SERVES that nobody holds in `session`
    (the caller commits); how many."""
    result = await session.execute(_PURGE)
    count: int = result.rowcount  # type: ignore[attr-defined]
    return count


async def purge_client_documents() -> int:
    """The worker's purge (app/worker.py): purge_copies, committed; it
    waits briefly for the table (wait_briefly_for_locks)."""
    async with get_session_factory()() as session:
        await wait_briefly_for_locks(session)
        count = await purge_copies(session)
        await session.commit()
    return count


async def _read(client_id: str) -> _Copy | None:
    """The copy of `client_id` younger than SERVES, or None. The session
    is closed before the caller fetches anything."""
    async with get_session_factory()() as session:
        row = (await session.execute(
            _READ, {"client_id": client_id},
        )).one_or_none()
        await session.commit()
    if row is None:
        return None
    return _Copy(
        client=Client(
            client_id=client_id,
            redirect_uris=tuple(row.redirect_uris),
            client_name=row.client_name,
            logo_uri=row.logo_uri,
        ),
        fresh=bool(row.fresh),
        fetched_at=row.fetched_at,
    )


async def _drop(client_id: str, seen: datetime) -> None:
    """Delete the copy of a client whose document came crooked -- unless a
    fetch wrote a newer one since it was read."""
    async with get_session_factory()() as session:
        await session.execute(_DROP, {"client_id": client_id, "seen": seen})
        await session.commit()
