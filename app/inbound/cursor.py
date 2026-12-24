# =============================================================================
# COMMS Service -- the cursor of the bot's updates (TI-1, v4.7)
# =============================================================================
#
# AN UPDATE IS TAKEN ONCE: one update, one transaction (take) -- the bot's
# row held FOR NO KEY UPDATE, the handler, the cursor past the update, the
# commit. A handler or a commit that fails leaves the cursor where it was,
# and Telegram gives the update again -- unless the poll judges the update
# bad and takes it with nothing to hand over; a restart in the middle of a batch
# goes on from the first one not taken.
#
# LOCKS: the bot's row first, then whatever the handler locks (a message
# pressed, app/telegram/messages.py; the feed's lock, app/inbound/feed.py).
# Nobody else writes the row, but the note of a conflict, in a transaction of its own.
#
# A CURSOR GROWS OLD (CURSOR_TRUSTED). Telegram numbers updates one after
# another -- but after a week without one the next number is random (the Bot
# API, Update.update_id), and it may be below the cursor: an offset above it
# would have Telegram forget the update, unseen. Telegram keeps an update 24
# hours at most, so one taken longer ago cannot come again. Between the two
# the cursor is trusted for 48 hours: past them the poll asks without an
# offset and any number is new.
#
# Every time is the database's clock.
# =============================================================================

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_session_factory
from app.inbound.models import InboundCursor

CURSOR_TRUSTED = timedelta(hours=48)

UpdateKind = Literal["message", "callback_query"]


@dataclass(frozen=True)
class InboundUpdate:
    """One update of a private chat, as Telegram sent it: `body` is the
    object under the name `kind`, not read further here."""

    bot_id: int
    update_id: int
    kind: UpdateKind
    body: dict[str, Any]


Handler = Callable[[AsyncSession, InboundUpdate], Awaitable[None]]
"""Takes an update into the database, in the transaction that moves the
cursor past it: it never commits and never calls the network. What it
raises rolls both back; whether the update comes again or is dropped is
the poll's to judge (app/inbound/poll.py)."""

_TRUSTED = InboundCursor.taken_at > func.now() - CURSOR_TRUSTED


async def next_offset(bot_id: int) -> int | None:
    """The offset the next poll asks from; None -- without one: no update
    taken yet, or the cursor too old to trust (the header)."""
    async with get_session_factory()() as session:
        offset: int | None = await session.scalar(
            select(InboundCursor.next_offset).where(
                InboundCursor.bot_id == bot_id, _TRUSTED,
            )
        )
    return offset


async def take(
    bot_id: int, update_id: int, found: InboundUpdate | None, handler: Handler,
) -> bool:
    """Take one update (the header): False when it was taken before. An
    update with nothing to hand over (`found` None) only moves the cursor."""
    async with get_session_factory()() as session, session.begin():
        await session.execute(
            insert(InboundCursor).values(bot_id=bot_id).on_conflict_do_nothing()
        )
        offset, trusted = (
            await session.execute(
                select(InboundCursor.next_offset, _TRUSTED)
                .where(InboundCursor.bot_id == bot_id)
                .with_for_update(key_share=True)
            )
        ).one()
        if trusted and update_id < offset:
            return False
        if found is not None:
            await handler(session, found)
        await session.execute(
            update(InboundCursor)
            .where(InboundCursor.bot_id == bot_id)
            .values(next_offset=update_id + 1, taken_at=func.now())
        )
    return True


async def note_conflict(bot_id: int) -> None:
    """Telegram said that another receiver takes the bot's updates."""
    async with get_session_factory()() as session, session.begin():
        await session.execute(
            insert(InboundCursor)
            .values(bot_id=bot_id, conflict_at=func.now())
            .on_conflict_do_update(
                index_elements=[InboundCursor.bot_id],
                set_={"conflict_at": func.now()},
            )
        )


async def in_conflict(bot_id: int, within: timedelta) -> bool:
    """Whether Telegram said so within the last `within`."""
    async with get_session_factory()() as session:
        found = await session.scalar(
            select(InboundCursor.bot_id).where(
                InboundCursor.bot_id == bot_id,
                InboundCursor.conflict_at > func.now() - within,
            )
        )
    return found is not None
