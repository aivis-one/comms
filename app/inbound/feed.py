# =============================================================================
# COMMS Service -- the feed of what people send the bot (TI-2, v4.7)
# =============================================================================
#
# ONE WRITER AT A TIME. add_event is the only way into the feed: it takes the
# feed's advisory lock, THEN the event's number, and the lock is let go after
# the commit. So the numbers are committed in their order, a snapshot that
# sees one sees all below it, and a cursor on the number steps over nothing.
# The feed of the jobs (app/engine/changes.py) holds rows back behind every
# open transaction instead -- up to a delivery's timeout, which a person
# waiting for the bot's answer would feel.
#
# THE LOCK ORDER: the poll's row of the bot (app/inbound/cursor.py), the
# feed's lock, the inserts. The lock is the last a writer takes before its
# commit, so whoever holds it waits for nobody.
#
# THE CURSOR'S read_at is the database's clock of the read that handed it
# out, refreshed by every read, an empty one too. An event is deleted
# EVENT_KEPT after it came; a cursor read less than CURSOR_KEPT ago has all
# that came after it still there, an older one is refused (410). The hour
# between the two covers a transaction open while the cursor was read.
#
# WHO THE PERSON IS is answered at the read: the one recipient of the address
# book with that telegram_id -- one the product created after the /start too.
# Several with one telegram_id: null, comms does not choose.
#
# WHAT IS KEPT, HOW LONG (purge_inbound, the worker's, once an hour whatever
# the option): an event 7 days, a file's reference 30, how its copy ended 30
# from the request. In batches, a transaction each, of one table and by the
# rows somebody holds (SKIP LOCKED): it waits for no row of the three, so it
# is in no cycle with the forgetting, which takes them in its own order. An
# event takes along the entry of the stream still owed for it (the foreign
# key's cascade), which the relay holds only for its own short DELETE.
# erase_of forgets a person's all at once
# (app/forgetting.py) -- unless the address book has another person with the
# same telegram_id, active or not: what came from it is theirs as well.
#
# KNOWN CEILING (the forgetting of one of several with one telegram_id):
#   1. Mechanics: the events and files of the one forgotten stay while
#      another recipient has that telegram_id, and are not deleted when that
#      other one is given a new telegram_id later.
#   2. Status: acknowledged by design (the dispatcher's decision of FIX-B):
#      they live their 7 and 30 days.
#   3. Promotion trigger: a person asks for the erasure of what they sent
#      while a second record of them stays.
#   4. Agreed fix: none.
#   5. Rejected: deleting all the same -- the other person's file under way
#      vanished without its `file_result`.
#
# KNOWN CEILING (the forgetting, by the telegram_id of today):
#   1. Mechanics: a person whose telegram_id the product changed before the
#      deletion keeps the events and files under the former one.
#   2. Status: acknowledged by design (the dispatcher's gate of TI-2): they
#      live their 7 and 30 days.
#   3. Promotion trigger: a product that changes telegram_id as a rule.
#   4. Agreed fix: none; the candidate is to forget the former one when a
#      snapshot replaces it.
#   5. Rejected: the recipient kept in the event -- unknown at the /start.
# =============================================================================

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Interval,
    TextClause,
    bindparam,
    delete,
    func,
    insert,
    select,
    text,
)
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience.models import Recipient
from app.core.database import PurgeBehindError, purge_rows
from app.core.exceptions import CursorExpiredError, ValidationError
from app.inbound.models import InboundCopy, InboundEvent, InboundOutbox
from app.telegram.models import InboundFile

EVENT_KEPT = timedelta(days=7)
FILE_KEPT = timedelta(days=30)
CURSOR_KEPT = EVENT_KEPT - timedelta(hours=1)
COPY_KEPT = FILE_KEPT
PURGE_INTERVAL_SECONDS = 3600

FILE_RESULT = "file_result"
"""The kind of the event that ends a file's copy (app/inbound/copies.py):
comms' own, not the person's."""

# The key of the feed's advisory lock: "inbound" as a number.
_LOCK = int.from_bytes(b"inbound", "big")


async def add_event(
    session: AsyncSession,
    *,
    kind: str,
    at: datetime,
    telegram_id: int,
    payload: dict[str, Any],
) -> None:
    """One more event at the end of the feed, and the entry of the stream
    owed for it (the header). The caller commits, and soon: the feed's other
    writers wait."""
    await session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK})
    event = InboundEvent(
        kind=kind, at=at, telegram_id=telegram_id, payload=payload,
        received_at=func.clock_timestamp(),
    )
    session.add(event)
    await session.flush()
    await session.execute(insert(InboundOutbox).values(event=event.id))


@dataclass(frozen=True)
class FeedEvent:
    """An event as the product reads it."""

    event_id: UUID
    kind: str
    at: datetime
    telegram_id: int
    recipient_id: UUID | None
    payload: dict[str, Any]


@dataclass(frozen=True)
class FeedPage:
    events: list[FeedEvent]
    position: int
    read_at: datetime


async def _people(
    session: AsyncSession, telegram_ids: set[int],
) -> dict[int, UUID]:
    """The recipient of each telegram_id that has exactly one."""
    found: dict[int, list[UUID]] = {}
    rows = await session.execute(
        select(Recipient.telegram_id, Recipient.id)
        .where(Recipient.telegram_id.in_(telegram_ids))
    )
    for telegram_id, recipient_id in rows.tuples():
        if telegram_id is not None:
            found.setdefault(telegram_id, []).append(recipient_id)
    return {key: ids[0] for key, ids in found.items() if len(ids) == 1}


async def list_events(
    session: AsyncSession,
    *,
    limit: int,
    position: int | None,
    read_at: datetime | None,
) -> FeedPage:
    """One page of the events after `position`, in the order they came;
    reads only. Both None -- from the start of what is kept. A cursor read
    later than now is a ValidationError (422), one older than CURSOR_KEPT a
    CursorExpiredError (410)."""
    now = (await session.execute(select(func.now()))).scalar_one()
    if read_at is not None:
        if read_at > now:
            raise ValidationError("Malformed cursor: it is from the future")
        if read_at < now - CURSOR_KEPT:
            raise CursorExpiredError(
                "the cursor is older than comms keeps the events -- some that "
                "came after it may be deleted; start again without a cursor"
            )
    rows = (
        await session.scalars(
            select(InboundEvent)
            .where(InboundEvent.id > (position or 0))
            .order_by(InboundEvent.id)
            .limit(limit)
        )
    ).all()
    people = await _people(session, {row.telegram_id for row in rows})
    return FeedPage(
        events=[
            FeedEvent(
                event_id=row.event_id, kind=row.kind, at=row.at,
                telegram_id=row.telegram_id,
                recipient_id=people.get(row.telegram_id), payload=row.payload,
            )
            for row in rows
        ],
        position=rows[-1].id if rows else (position or 0),
        read_at=now,
    )


async def erase_of(session: AsyncSession, telegram_id: int) -> None:
    """Every file, copy and event of a person -- nothing while another
    recipient has that telegram_id (the header); the caller has taken it from
    the one forgotten, and commits.

    ONE FORGETTING OF A telegram_id AT A TIME: its advisory lock first, held
    to the commit. Two people forgotten at once would each see the other
    still there and leave everything to them; the second waits, and its
    question sees the first one gone. The lock comes after the person's own
    row and before the rows here, and whoever holds it asks for no other
    person's row: no cycle. A person created meanwhile is not waited for --
    not seen by the question, they came after the forgetting.

    IN THIS ORDER, each statement a snapshot of its own: a copy being asked for
    holds its file, one being ended its row (app/inbound/copies.py LOCKS) --
    waited for here, and what it wrote is deleted by the next statement."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"inbound:{telegram_id}"},
    )
    another = await session.scalar(
        select(Recipient.id).where(Recipient.telegram_id == telegram_id).limit(1),
    )
    if another is not None:
        return
    await session.execute(
        delete(InboundFile).where(InboundFile.telegram_id == telegram_id),
    )
    await session.execute(
        delete(InboundCopy).where(InboundCopy.telegram_id == telegram_id),
    )
    await session.execute(
        delete(InboundEvent).where(InboundEvent.telegram_id == telegram_id),
    )


def _past(table: str, key: str, column: str, kept: timedelta) -> TextClause:
    """The purge of a table: a batch of the rows whose `column` is older than
    `kept`. = ANY(ARRAY(...)), not IN: app/core/database.py PURGES AND THEIR
    PLAN."""
    return text(
        f"DELETE FROM {table} WHERE {key} = ANY(ARRAY("
        f" SELECT {key} FROM {table} WHERE {column} < now() - :kept"
        " LIMIT :batch FOR UPDATE SKIP LOCKED))"
    ).bindparams(bindparam("kept", kept, type_=Interval()))


_PURGES = (
    _past("inbound_events", "id", "received_at", EVENT_KEPT),
    _past("inbound_files", "ref", "received_at", FILE_KEPT),
    _past("inbound_copies", "idempotency_key", "created_at", COPY_KEPT),
)
PURGED_TABLES = ("inbound_events", "inbound_files", "inbound_copies")


async def purge_inbound() -> int:
    """Delete the events, the files and the copies past their time (the
    header), each table in a budget of its own: a tail of one does not keep
    the others from going (app/core/database.py purge_in_batches); how many.
    PurgeBehindError when any has more."""
    gone = 0
    behind = False
    for statement in _PURGES:
        try:
            gone += await purge_rows(statement)
        except PurgeBehindError as tail:
            gone += tail.rows
            behind = True
    if behind:
        raise PurgeBehindError(gone)
    return gone
