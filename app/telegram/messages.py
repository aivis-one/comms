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
# THE ORDER. Of the edits the one accepted last wins: the intake writes its
# job into last_edit in the job's own transaction, and an earlier one finds it
# there when its turn comes -- superseded, Telegram not asked.
#
# AN EDIT DOES NOT WAIT FOR A REMOVAL THAT IS OWED (FIX-E1). It says its own
# buttons, always (`buttons` is required of it, an empty list too), so it takes
# the old ones away by itself. Once Telegram took it the message is open again
# (settle_edit: the buttons are the edit's, pressed_at is gone), and
# changes.py drops the removal without a call: it was owed for buttons that
# are replaced. An edit Telegram refused leaves pressed_at, and the removal
# goes as if there had been none.
#
# AN EDIT WITHOUT AN ANSWER (FIX-F1): its timeout, the network, a 5xx, a
# process that died. Telegram may have carried it out, and the buttons on the
# screen may be its own. So busy_until is not cleared, it is over: free for
# the next call, and a mark that the last one had no answer. While the job of
# the last edit is open the removal is not taken (changes.py _take) -- that job
# tries again, the first time EDIT_AGAIN_SECONDS later, which spends no attempt
# of its type (app/engine/service.py): an edit made twice is one edit. Closed
# without an answer -- out of attempts, expired, cancelled --, it leaves the
# message to the removal, whatever buttons are on it.
#
# WHOSE THE MARK IS (H1): the edit's in last_edit, always. An edit overtaken
# will not try again, so nobody waits for it: the intake that moves last_edit
# drops the mark of the one before (accept_edit), and an edit overtaken during
# its call leaves none (settle_edit). An edit not sent yet holds nothing back.
# A removal that died leaves a lease that is over too, and that is no mark. It
# is told by one sign: busy_until EQUALS next_try_at of its row in the queue --
# changes.py _take writes one value into both, and nothing else writes that
# value (of_dead_removal).
#
# HOW LONG A REMOVAL WAITS for an edit without an answer (H1): to the end of
# the edit's job at most -- one second, the pauses of its type, and the calls,
# one more than its attempts, each up to its lane's timeout; and after each
# pause of the type the lane's poll, which finds the edit (the second alone is
# woken for): an idle lane looks 5, 15, 35, 75, 135 s after the pass that began
# the last call, then every NOTIFICATION_MAX_BACKOFF_SECONDS (60):
#   by default (3 attempts, pauses of 30 and 60 s, a timeout of 30 s) --
#     1 + 30 + 60 + 4 * 30 = 211 s and the polls: 271 s, about four and a half
#     minutes, on an idle lane; at most 211 + 2 * 60 = 331 s, five and a half.
#     When Telegram answers 5xx at once -- 111 s on an idle lane (measured);
#   with retry_max_attempts 100, the most there is, and the pauses capped at
#     600 s -- 60361 + 99 * 60 = 66301 s, up to 18.5 hours.
# On top of that: each 429 puts the edit off by Telegram's wait, up to 1.5 *
# NOTIFICATION_MAX_RETRY_AFTER_SECONDS (1.5 hours), at most
# NOTIFICATION_MAX_RATE_LIMIT_DEFERRALS times (10) -- 15 hours; and the
# person's quiet hours, if they begin between two tries, to their end. The
# expiry of the job ends all of it.
#
# HOW AN EDIT WAITS: only while a call that changes its message is on its way,
# as a deferred delivery (WaitReason.message_queue; app/engine/service.py
# _EDIT_FIRST_WAIT_SECONDS). When it is due it wakes its lane
# (app/engine/processor.py _attempt); the lane's poll is the safeguard. It
# never compares the lease, which is the database's time, with its own clock.
#
# HOW MANY WAIT AT ONCE: no more than there are messages in a call -- in each
# worker process one removal and an edit in each place of its lanes
# (app/engine/service.py lane_jobs), ten in a process with every lane by
# comms' own numbers, and after a crash the same
# number for the rest of their leases. Each asks once a second. Edits that are
# ready are letters like any other; a letter behind a queue of them waits for
# one batch, not for all (app/engine/processor.py process_lane, THE LETTERS
# BEHIND THE EDITS).
# Measured on the lane `interactive`, a call of 100 ms, 600 and 1000 edits
# ready before a letter: the letter is out in 0.9 s either way, the edits at
# 13 a second -- 1000 of them in 77 s, and nothing asks after that.
#
# KNOWN CEILING (a removal Telegram carries out after an edit):
#   1. Mechanics: the call of a removal ends without an answer (its timeout,
#      the network), the message is given back, an edit goes -- and Telegram
#      carries the removal out only then. The edit's buttons are gone from the
#      screen; comms remembers them.
#   2. Status: acknowledged by design (the dispatcher's gate of FIX-E1).
#   3. Promotion trigger: `telegram_buttons_not_removed_yet` with a timeout
#      right before an edit, and a person who does not see its buttons.
#   4. Agreed fix: the product sends the edit again under a new key.
#   5. Rejected: the edit waiting for the removal to succeed -- a queue of
#      edits as long as the removals are behind, asking all the while.
#
# KNOWN CEILING (a dead call of an edit overtaken before its lease ended, H1):
#   1. Mechanics: a process dies in the call of an edit, a later edit is
#      accepted before that lease is over (up to 40 s) and is put off (quiet
#      hours, a 429). The lease does not say whose it was, and once over it is
#      taken for the later edit's: the removal waits for that one.
#   2. Status: acknowledged by design (the dispatcher's gate of H1).
#   3. Promotion trigger: a restart of the worker, and pressed buttons that
#      stay while the last edit of their message is put off.
#   4. Agreed fix: a column of the message naming the job that left the mark.
#   5. Rejected: that column now -- a migration for a process's death within
#      seconds of an edit that is then put off.
#
# KNOWN CEILING (the window of the channel's answer):
#   1. Mechanics: a process that dies between Telegram's answer and the
#      commit of the row, or a write of it that fails, leaves a message comms
#      does not know: its presses are answered and dropped, its buttons
#      stay. So with an edit: until the commit the buttons it brought are not
#      the message's, and a press of them is dropped -- of an edit without an
#      answer, until its next try is answered: about a second after a 5xx;
#      after a timeout, the timeout of the call (app/core/channels.py) and
#      that second. If that try has no answer either, the usual pauses of the
#      job's retries follow.
#   2. Status: acknowledged by design (the dispatcher's gate of TI-4) -- the
#      window of app/engine/journal.py record_channel_answer, P2-1.
#   3. Promotion trigger: `journal_channel_answer_error` in the log for the
#      channel telegram, or `telegram_press_dropped` right after a restart.
#   4. Agreed fix: the one of P2-1.
#   5. Rejected: an "intent" row before the send -- it has no message_id, and
#      a press names nothing else.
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

from sqlalchemy import ColumnElement, and_, case, delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_session_factory
from app.telegram.models import TelegramMessage, TelegramMessageChange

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
    intake; False -- comms remembers no such message of this person. The
    mark of the edit before goes (WHOSE THE MARK IS); a lease that runs is a
    call on its way, and stays."""
    found = await session.scalar(
        update(TelegramMessage)
        .where(
            TelegramMessage.ref == ref,
            TelegramMessage.recipient_id == recipient_id,
        )
        .values(
            last_edit=job,
            busy_until=case(
                (
                    TelegramMessage.busy_until > func.clock_timestamp(),
                    TelegramMessage.busy_until,
                ),
                else_=None,
            ),
        )
        .returning(TelegramMessage.ref)
        .execution_options(synchronize_session=False)
    )
    return found is not None


class NoEdit(enum.Enum):
    """Why an edit will not go -- `BUSY`: not now, another call is changing
    its message."""

    GONE = "gone"
    ANOTHER_BOT = "another bot"
    ANOTHER_CHAT = "another chat"
    SUPERSEDED = "superseded"
    BUSY = "busy"


@dataclass(frozen=True)
class Claim:
    """The message taken for the edit `job`: where it is, what it is, how
    the call before ended, and the lease (busy_until as written) that
    settle_edit gives back."""

    ref: UUID
    job: UUID
    place: SentMessage
    sent_as: str
    lease: datetime
    # The call of this edit before had no answer (AN EDIT WITHOUT AN ANSWER).
    unanswered: bool


def of_dead_removal() -> ColumnElement[bool]:
    """The lease on the message is the one a removal took, the row of the
    queue joined to it: busy_until EQUALS next_try_at. The decision stands on
    that equality -- _take (app/telegram/changes.py) writes both. Of a lease
    that is over: the removal died in its call, and no edit is behind it."""
    return and_(
        TelegramMessageChange.message == TelegramMessage.ref,
        TelegramMessageChange.next_try_at == TelegramMessage.busy_until,
    )


async def claim_edit(
    ref: UUID, *, job: UUID, seconds: float,
    chat: tuple[int, int | None] | None,
) -> Claim | NoEdit:
    """Take the message for the edit `job` for `seconds`, above its call --
    or why it will not go (the header).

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
            return NoEdit.BUSY
        # A lease that is over: this edit's own call without an answer --
        # unless busy_until EQUALS next_try_at of the queue's row, the sign of
        # a removal that died (of_dead_removal).
        unanswered = message.busy_until is not None and not await session.scalar(
            select(
                select(TelegramMessageChange.id)
                .join(TelegramMessage, of_dead_removal())
                .where(TelegramMessage.ref == ref)
                .exists()
            )
        )
        message.busy_until = now + timedelta(seconds=seconds)
        return Claim(
            ref=ref,
            job=job,
            place=SentMessage(message.bot_id, message.chat_id, message.message_id),
            sent_as=message.sent_as,
            lease=message.busy_until,
            unanswered=unanswered,
        )


@dataclass(frozen=True)
class EditEnd:
    """How the call of an edit ended. `taken` -- the edit's `telegram` when
    Telegram took it; `unanswered` -- nobody knows whether it did."""

    claim: Claim
    taken: dict[str, Any] | None = None
    unanswered: bool = False


async def settle_edit(session: AsyncSession, end: EditEnd) -> None:
    """Give the message back. Taken: the edit's buttons are the message's,
    and it is not pressed yet. Unanswered: free, and marked so -- unless a
    later edit was accepted meanwhile (WHOSE THE MARK IS). The caller
    commits."""
    claim, block = end.claim, end.taken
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
        .values(
            busy_until=case(
                (TelegramMessage.last_edit == claim.job, func.clock_timestamp()),
                else_=None,
            ) if end.unanswered else None,
            **taken,
        )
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
