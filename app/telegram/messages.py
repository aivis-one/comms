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
# transaction, so no `press` reaches the product without it.
#
# THE LOCK ORDER of a press: the poll's row of the bot
# (app/inbound/cursor.py), the message, its queue, the feed's lock
# (app/inbound/feed.py). The job's row is never locked here: retention takes
# the job and then, by the cascade, the message.
#
# KNOWN CEILING (the window of the channel's answer):
#   1. Mechanics: a process that dies between Telegram's answer and the
#      commit of the row, or a write of it that fails, leaves a message comms
#      does not know: its presses are answered and dropped, its buttons stay.
#   2. Status: acknowledged by design (the dispatcher's gate of TI-4) -- the
#      window of app/engine/journal.py record_channel_answer, P2-1.
#   3. Promotion trigger: `journal_channel_answer_error` in the log for the
#      channel telegram, or `telegram_press_dropped` right after a restart.
#   4. Agreed fix: the one of P2-1.
#   5. Rejected: an "intent" row before the send -- it has no message_id, and
#      a press names nothing else.
# =============================================================================

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.telegram.models import TelegramMessage, TelegramMessageChange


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
) -> TelegramMessage:
    """The row of a message sent; `block` -- the request's `telegram`."""
    rows = [] if block is None else block["buttons"]
    return TelegramMessage(
        notification_id=notification_id,
        recipient_id=recipient_id,
        bot_id=sent.bot_id,
        chat_id=sent.chat_id,
        message_id=sent.message_id,
        buttons=[button["data"] for row in rows for button in row],
        one_shot=block is not None and block["one_shot"],
    )


async def pressed_message(
    session: AsyncSession, place: SentMessage, data: str | None,
) -> TelegramMessage | None:
    """The message a genuine press is of (the header), or None."""
    message = await session.scalar(
        select(TelegramMessage).where(
            TelegramMessage.bot_id == place.bot_id,
            TelegramMessage.chat_id == place.chat_id,
            TelegramMessage.message_id == place.message_id,
        )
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
