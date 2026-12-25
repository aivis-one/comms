# =============================================================================
# COMMS Service -- a message sent to Telegram and its buttons (TI-4, v4.7)
# =============================================================================
#
# REMEMBERED: every message Telegram took, with or without buttons, in the
# transaction of the channel's answer (app/engine/journal.py
# record_channel_answer), so an attempt that tears later loses nothing.
# FORGOTTEN: with its job (the cascade), or with the person (erase_of,
# app/forgetting.py). After that a press of it is a stranger's.
#
# A PRESS IS GENUINE when its `data` is of the buttons of THIS message.
# comms compares it, byte by byte, and never reads it.
#
# ONE PRESS OF A `one_shot` MESSAGE (take_press): the UPDATE is the arbiter
# -- of two at once the second waits for the row, finds pressed_at set and
# changes nothing. The removal of the buttons is owed in the same
# transaction, so no `press` reaches the product without it. The message is
# locked before its buttons are read (pressed_message): an edit that ends
# meanwhile (settle_edit) is waited for, and the press is judged by what the
# message is after it.
#
# THE LOCK ORDER of a press: the poll's row of the bot
# (app/inbound/cursor.py), the message -- FOR NO KEY UPDATE, whatever the
# press comes to --, its queue, the feed's lock
# (app/inbound/feed.py). The job's row is never locked here: retention takes
# the job and then, by the cascade, the message.
#
# ONE AT A TIME (TI-5). Two things change a message in Telegram: an edit --
# a job of the product, sent by its attempt (app/engine/service.py
# _deliver_single) -- and the removal of its buttons (app/telegram/changes.py).
# Whoever is about to call Telegram first takes the message in a short
# transaction of its own (claim_edit; changes.py _take): busy_until is the
# lease, longer than the call, and gone with the call's answer. A holder that
# died leaves a lease that ends.
#
# THE ORDER. A removal goes before any edit that has not gone: the edit waits
# for it, so the buttons it brings are not taken away -- unless the message
# is open again (pressed_at gone): that removal is of buttons replaced
# already. Of the edits the one accepted last wins: the intake writes its job
# into last_edit in the job's own transaction, and an earlier one finds it
# there when its turn comes -- superseded, Telegram not asked. An edit
# Telegram took opens the message again (settle_edit): the buttons are the
# edit's, pressed_at is gone. A press taken while that edit was on its way
# owes a removal of buttons that are replaced already, and changes.py drops
# it without a call.
#
# HOW AN EDIT WAITS (app/engine/service.py _standing_by): a little where it
# stands -- the change before it is one call to Telegram, and a person looks at
# the screen --, then as a deferred delivery (WaitReason.message_queue), to the
# moment claim_edit names: the end of the lease, or the removal's next try.
# NOBODY WAKES IT: whoever frees the message would have to write the delivery
# with the message held, while an attempt holds its delivery and asks for the
# message in another session -- a cycle over two connections that Postgres
# does not see. So while the change before it is on its way, or the loop of
# the removals will take the one that is due, the edit asks again soon after
# that loop's own pause, and not at the end of the lease, which is far longer
# than a call. The moment the edit is due wakes its lane
# (app/engine/processor.py _attempt); the lane's poll is the safeguard.
#
# KNOWN CEILING (the window of the channel's answer):
#   1. Mechanics: a process that dies between Telegram's answer and the
#      commit of the row, or a write of it that fails, leaves a message comms
#      does not know: its presses are answered and dropped, its buttons
#      stay. So with an edit: until the commit the buttons it brought are not
#      the message's, and a press of them is dropped.
#   2. Status: acknowledged by design (the dispatcher's gate of TI-4) -- the
#      window of app/engine/journal.py record_channel_answer, P2-1.
#   3. Promotion trigger: `journal_channel_answer_error` in the log for the
#      channel telegram, or `telegram_press_dropped` right after a restart.
#   4. Agreed fix: the one of P2-1.
#   5. Rejected: an "intent" row before the send -- it has no message_id, and
#      a press names nothing else.
#
# KNOWN CEILING (an edit that waits for a removal nobody makes):
#   1. Mechanics: the removals go with the option telegram_inbound on
#      (app/worker.py). Turned off with one still owed, the option leaves an
#      edit of that message waiting to its own expiry, asking again every
#      OVERDUE_SECONDS; without one, for as long as comms remembers the
#      message. They are older than a fresh letter of their lane and are
#      attempted before it, a full batch at once after another
#      (app/engine/processor.py process_lane): it waits by their number, a
#      moment for tens of them; thousands would fill the lane.
#   2. Status: acknowledged by design (the dispatcher's gate of TI-5).
#   3. Promotion trigger: a delivery with the wait reason `message_queue`
#      on an instance with the option off.
#   4. Agreed fix: the loop of the removals started with the channel
#      telegram, whatever the option.
#   5. Rejected: the edit going first -- the removal would take its buttons.
#
# KNOWN CEILING (an edit superseded by one that does not go):
#   1. Mechanics: last_edit is written at the intake. If the later edit is
#      then cancelled, expires, or is silenced by the person's settings, the
#      earlier one is superseded all the same, and the message stays as it
#      was.
#   2. Status: acknowledged by design (the dispatcher's gate of TI-5): the
#      product accepted later is the product's last word.
#   3. Promotion trigger: a job `superseded` whose message has no edit sent
#      after it.
#   4. Agreed fix: the product sends the edit again under a new key.
#   5. Rejected: the outcome of the later edit asked by the earlier one -- a
#      lock across two jobs.
# =============================================================================

import enum
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_session_factory
from app.telegram.models import TelegramMessage, TelegramMessageChange

OVERDUE_SECONDS = 30.0
"""How soon an edit asks again about a removal that is due and that nobody
takes: the inbound is off."""

TEXT = "text"
"""TelegramMessage.sent_as of a message without a file."""


@dataclass(frozen=True)
class SentMessage:
    """Where a message is, as Telegram answered."""

    bot_id: int
    chat_id: int
    message_id: int


def remembered(
    sent: SentMessage,
    *,
    notification_id: UUID,
    recipient_id: UUID,
    block: dict[str, Any] | None,
    sent_as: str,
) -> TelegramMessage:
    """The row of a message sent; `block` -- the request's `telegram`."""
    return TelegramMessage(
        notification_id=notification_id,
        recipient_id=recipient_id,
        bot_id=sent.bot_id,
        chat_id=sent.chat_id,
        message_id=sent.message_id,
        buttons=[] if block is None else _data_of(block),
        one_shot=block is not None and block["one_shot"],
        sent_as=sent_as,
    )


def _data_of(block: dict[str, Any]) -> list[str]:
    return [button["data"] for row in block["buttons"] for button in row]


# ---------------------------------------------------------------------------
# An edit (ONE AT A TIME, THE ORDER)
# ---------------------------------------------------------------------------


async def accept_edit(
    session: AsyncSession, ref: UUID, *, recipient_id: UUID, job: UUID,
) -> bool:
    """Make `job` the last edit of the message, in the transaction of its
    intake; False -- comms remembers no such message of this person."""
    found = await session.scalar(
        update(TelegramMessage)
        .where(
            TelegramMessage.ref == ref,
            TelegramMessage.recipient_id == recipient_id,
        )
        .values(last_edit=job)
        .returning(TelegramMessage.ref)
        .execution_options(synchronize_session=False)
    )
    return found is not None


class NoEdit(enum.Enum):
    """Why an edit will not go."""

    GONE = "gone"
    ANOTHER_BOT = "another bot"
    ANOTHER_CHAT = "another chat"
    SUPERSEDED = "superseded"


@dataclass(frozen=True)
class Claim:
    """The message taken for one edit: where it is, what it is, and the
    lease (busy_until as written) that settle_edit gives back."""

    ref: UUID
    place: SentMessage
    sent_as: str
    lease: datetime


@dataclass(frozen=True)
class Wait:
    """The message is not free: until the end of the lease it is under
    (`busy`), or until the removal it owes is due."""

    until: datetime
    busy: bool


async def claim_edit(
    ref: UUID, *, job: UUID, seconds: float,
    chat: tuple[int, int | None] | None,
) -> Claim | NoEdit | Wait:
    """Take the message for the edit `job` for `seconds`, above its call --
    or why it will not go, or until when it waits (the header) -- a moment
    already past: the removal is due, and nobody has taken it yet.

    `chat` -- the bot that would edit it and its chat with the person today
    (app/engine/formatters.py chat_with). A message elsewhere is refused
    BEFORE it is taken or waited for: nothing is left to give back. Another
    bot has a message of its own by that number; in another chat somebody
    else would read the letter. A person without a chat is refused by the
    channel, as with every letter."""
    async with get_session_factory()() as session, session.begin():
        message = await session.scalar(
            select(TelegramMessage)
            .where(TelegramMessage.ref == ref)
            .with_for_update(key_share=True)
        )
        if message is None:
            return NoEdit.GONE
        if message.last_edit != job:
            return NoEdit.SUPERSEDED
        if chat is not None:
            bot_id, chat_id = chat
            if bot_id != message.bot_id:
                return NoEdit.ANOTHER_BOT
            if chat_id is not None and chat_id != message.chat_id:
                return NoEdit.ANOTHER_CHAT
        # After the lock: a wait for it is over.
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if message.busy_until is not None and message.busy_until > now:
            return Wait(message.busy_until, busy=True)
        if message.pressed_at is not None:
            removal: datetime | None = await session.scalar(
                select(func.max(TelegramMessageChange.next_try_at)).where(
                    TelegramMessageChange.message == ref,
                )
            )
            if removal is not None:
                return Wait(removal, busy=False)
        message.busy_until = now + timedelta(seconds=seconds)
        return Claim(
            ref=ref,
            place=SentMessage(message.bot_id, message.chat_id, message.message_id),
            sent_as=message.sent_as,
            lease=message.busy_until,
        )


async def settle_edit(
    session: AsyncSession, claim: Claim, block: dict[str, Any] | None,
) -> None:
    """Give the message back; `block` -- the edit's `telegram` when Telegram
    took it: its buttons are the message's, and it is not pressed yet. The
    caller commits."""
    taken: dict[str, Any] = {} if block is None else {
        "buttons": _data_of(block),
        "one_shot": block["one_shot"],
        "pressed_at": None,
    }
    await session.execute(
        update(TelegramMessage)
        .where(
            TelegramMessage.ref == claim.ref,
            TelegramMessage.busy_until == claim.lease,
        )
        .values(busy_until=None, **taken)
        .execution_options(synchronize_session=False)
    )


async def pressed_message(
    session: AsyncSession, place: SentMessage, data: str | None,
) -> TelegramMessage | None:
    """The message a genuine press is of (the header), or None. Its row is
    held to the end of the caller's transaction, and read as it is once
    held."""
    message = await session.scalar(
        select(TelegramMessage)
        .where(
            TelegramMessage.bot_id == place.bot_id,
            TelegramMessage.chat_id == place.chat_id,
            TelegramMessage.message_id == place.message_id,
        )
        .with_for_update(key_share=True)
        .execution_options(populate_existing=True)
    )
    return message if message is not None and data in message.buttons else None


async def take_press(session: AsyncSession, message: TelegramMessage) -> bool:
    """Whether the press goes to the product; the first one of a `one_shot`
    message owes the removal of its buttons (the header)."""
    if not message.one_shot:
        return True
    first = await session.scalar(
        update(TelegramMessage)
        .where(
            TelegramMessage.ref == message.ref,
            TelegramMessage.pressed_at.is_(None),
        )
        .values(pressed_at=func.now())
        .returning(TelegramMessage.ref)
        .execution_options(synchronize_session=False)
    )
    if first is None:
        return False
    session.add(TelegramMessageChange(message=first))
    await session.flush()
    return True


async def erase_of(session: AsyncSession, recipient_id: UUID) -> None:
    """Every message sent to a person; the caller commits."""
    await session.execute(
        delete(TelegramMessage).where(TelegramMessage.recipient_id == recipient_id),
    )
