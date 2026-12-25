# =============================================================================
# COMMS Service -- the removals of buttons owed to Telegram (TI-4, v4.7)
# =============================================================================
#
# ONE LOOP of comms-worker (app/worker.py run_worker_loop), with the inbound
# on: it takes the buttons away from the messages whose one press was taken
# (app/telegram/messages.py take_press) -- all of them, the link too. A press
# wakes it; without one it looks every IDLE_SECONDS, for what a restart or a
# failure left.
#
# A CHANGE IS LEASED, NOT LOCKED: taken in one transaction, its next_try_at
# and its message's busy_until moved LEASE_SECONDS ahead, sent to Telegram
# outside any transaction, then deleted. A process that dies in between leaves
# the row, and it is due again when the lease ends -- to take the same buttons
# away twice is harmless. The lease is longer than the call (CLIENT_SECONDS).
# The message's lease is the one an edit takes too (app/telegram/messages.py,
# ONE AT A TIME): while the message is busy its removal is not taken. The
# message's row is locked first, then the queue's, as everywhere.
#
# DONE WITHOUT A CALL (_take): the message is open again -- pressed_at gone,
# an edit went first and replaced the buttons this change was owed for -- or
# it is of another bot: its number in the same chat is somebody else's message.
#
# NOT TAKEN YET (_take): the last edit of the message was sent and had no
# answer, and its job is open -- the edit may be on the screen, and tries again
# (app/telegram/messages.py, AN EDIT WITHOUT AN ANSWER; there too how long that
# is at most). A lease a removal left by dying is not that: its busy_until
# EQUALS next_try_at of its row here, and it is taken again when both are over.
#
# WHAT AN ANSWER DOES:
#   taken, or "message is not modified" -- done;
#   429 -- again after Telegram's own wait, no longer than
#       NOTIFICATION_MAX_RETRY_AFTER_SECONDS;
#   5xx, the network, an answer that is no JSON, a token refused (401) or
#       a failure of the code -- again, the pause doubled to
#       LONGEST_PAUSE_SECONDS, as long as the message is remembered;
#   any other refusal -- the message is gone, or the person blocked the bot:
#       done, with a line. Nobody is left to see the buttons.
# =============================================================================

import asyncio
import contextlib
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

import structlog
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramConflictError,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
    TelegramUnauthorizedError,
)
from sqlalchemy import (
    Delete,
    and_,
    column,
    delete,
    exists,
    func,
    or_,
    select,
    table,
    update,
)

from app.core import liveness
from app.core.config import settings
from app.core.database import get_session_factory
from app.core.sanitize import pipeline_error_of
from app.telegram.messages import of_dead_removal
from app.telegram.models import TelegramMessage, TelegramMessageChange

logger = structlog.get_logger()

# The jobs, by name: this package does not import app.engine. The two
# statuses of an open one (app/engine/constants.py NotificationStatus).
_jobs = table("notifications", column("id"), column("status"))
_OPEN = ("pending", "processing")

CLIENT_SECONDS = 10.0
"""The client's bound of one call."""
LEASE_SECONDS = 30.0
"""How long a change taken is nobody else's: above the call."""
IDLE_SECONDS = 5.0
"""The pause while nothing is due, and after a failure of the database."""
FIRST_PAUSE_SECONDS = 1.0
LONGEST_PAUSE_SECONDS = 300.0

_NOT_MODIFIED = "message is not modified"


@dataclass(frozen=True)
class _Due:
    """A change taken: which, how often tried, the message's place and the
    lease."""

    change: int
    attempts: int
    ref: UUID
    chat_id: int
    message_id: int
    lease: datetime


async def _take(bot_id: int) -> _Due | bool:
    """The oldest change due whose message is not busy, leased; True -- it
    needed no call and is done; False -- nothing is due (the header)."""
    async with get_session_factory()() as session, session.begin():
        found = (
            await session.execute(
                select(TelegramMessage, TelegramMessageChange.id)
                .join(
                    TelegramMessageChange,
                    TelegramMessageChange.message == TelegramMessage.ref,
                )
                .where(
                    TelegramMessageChange.next_try_at <= func.now(),
                    or_(
                        TelegramMessage.busy_until.is_(None),
                        and_(
                            TelegramMessage.busy_until <= func.now(),
                            or_(
                                # busy_until EQUALS next_try_at, as written
                                # below: a removal died, no edit is behind it.
                                of_dead_removal(),
                                ~exists().where(
                                    _jobs.c.id == TelegramMessage.last_edit,
                                    _jobs.c.status.in_(_OPEN),
                                ),
                            ),
                        ),
                    ),
                )
                .order_by(TelegramMessageChange.id)
                .limit(1)
                .with_for_update(
                    key_share=True, skip_locked=True, of=TelegramMessage,
                )
            )
        ).one_or_none()
        if found is None:
            return False
        message, change = found
        if message.pressed_at is None or message.bot_id != bot_id:
            await session.execute(_deleted(change))
            return True
        lease = (
            await session.execute(
                select(func.clock_timestamp() + timedelta(seconds=LEASE_SECONDS)),
            )
        ).scalar_one()
        # ONE VALUE IN BOTH, here and in next_try_at below: their equality is
        # how a removal that died is told from an edit without an answer
        # (app/telegram/messages.py of_dead_removal). Never move one alone.
        message.busy_until = lease
        attempts = (
            await session.execute(
                update(TelegramMessageChange)
                .where(TelegramMessageChange.id == change)
                .values(
                    attempts=TelegramMessageChange.attempts + 1,
                    # EQUAL to the message's busy_until, see above.
                    next_try_at=lease,
                )
                .returning(TelegramMessageChange.attempts)
                .execution_options(synchronize_session=False)
            )
        ).scalar_one_or_none()
        if attempts is None:
            # Done by another worker between the two rows.
            message.busy_until = None
            return True
        return _Due(
            change, attempts, message.ref, message.chat_id, message.message_id,
            lease,
        )


def _deleted(change: int) -> Delete:
    return delete(TelegramMessageChange).where(TelegramMessageChange.id == change)


async def _settle(due: _Due, pause: float | None) -> None:
    """The change done, or -- with a pause -- due again after it; the
    message given back."""
    async with get_session_factory()() as session, session.begin():
        await session.execute(
            update(TelegramMessage)
            .where(
                TelegramMessage.ref == due.ref,
                TelegramMessage.busy_until == due.lease,
            )
            .values(busy_until=None)
            .execution_options(synchronize_session=False)
        )
        await session.execute(
            _deleted(due.change) if pause is None else
            update(TelegramMessageChange)
            .where(TelegramMessageChange.id == due.change)
            .values(next_try_at=func.now() + timedelta(seconds=pause))
        )


def _pause_after(exc: Exception, attempts: int) -> float | None:
    """The wait before the next try, or None: there is no next one (the
    table of the header)."""
    if isinstance(exc, TelegramRetryAfter):
        return float(
            min(exc.retry_after, settings.notification_max_retry_after_seconds)
        )
    if isinstance(exc, TelegramAPIError) and not isinstance(
        exc,
        (
            TelegramServerError, TelegramNetworkError,
            TelegramUnauthorizedError, TelegramConflictError,
        ),
    ):
        return None
    doubled = FIRST_PAUSE_SECONDS * 2.0 ** min(attempts - 1, 20)
    return min(doubled, LONGEST_PAUSE_SECONDS)


async def change_once(bot: Bot) -> bool:
    """Take one change due and send it; False -- nothing was due. A failure
    of the database is raised: the lease brings the change back."""
    due = await _take(bot.id)
    if isinstance(due, bool):
        return due
    try:
        await bot.edit_message_reply_markup(
            chat_id=due.chat_id, message_id=due.message_id, reply_markup=None,
        )
    except Exception as exc:
        pause = _pause_after(exc, due.attempts)
        if pause is not None:
            logger.warning(
                "telegram_buttons_not_removed_yet",
                attempts=due.attempts, pause=pause, error=pipeline_error_of(exc),
            )
            await _settle(due, pause)
            return True
        if not (
            isinstance(exc, TelegramAPIError)
            and _NOT_MODIFIED in exc.message.lower()
        ):
            logger.info(
                "telegram_buttons_unreachable", error=pipeline_error_of(exc),
            )
    await _settle(due, None)
    return True


def _own_bot() -> Bot:
    return Bot(
        token=settings.telegram_bot_token,
        session=AiohttpSession(timeout=CLIENT_SECONDS),
    )


async def run_changes(wake: asyncio.Event) -> None:
    """The loop, until cancelled; its bot's session closed however it
    ends."""
    bot = _own_bot()
    try:
        with liveness.watched(
            "telegram_changes", CLIENT_SECONDS + liveness.STEP_MARGIN_SECONDS,
        ):
            while True:
                wake.clear()
                liveness.step()
                try:
                    if await change_once(bot):
                        continue
                except Exception as exc:
                    logger.error(
                        "telegram_changes_error", error=pipeline_error_of(exc),
                    )
                liveness.rest(IDLE_SECONDS)
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(IDLE_SECONDS):
                        await wake.wait()
    finally:
        await bot.session.close()
