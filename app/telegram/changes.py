# =============================================================================
# COMMS Service -- the changes of sent messages owed to Telegram (TI-4, v4.7)
# =============================================================================
#
# ONE LOOP of comms-worker (app/worker.py run_worker_loop), with the inbound
# on: it takes the buttons away from the messages whose one press was taken
# (app/telegram/messages.py take_press) -- all of them, the link too. A press
# wakes it; without one it looks every IDLE_SECONDS, for what a restart or a
# failure left.
#
# A CHANGE IS LEASED, NOT LOCKED: taken in one transaction, its next_try_at
# moved LEASE_SECONDS ahead, sent to Telegram outside any transaction, then
# deleted. A process that dies in between leaves the row, and it is due again
# when the lease ends -- to take the same buttons away twice is harmless. The
# lease is longer than the call (CLIENT_SECONDS), so no two calls for one
# change are ever on their way.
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
from datetime import timedelta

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
from sqlalchemy import delete, func, select, update

from app.core import liveness
from app.core.config import settings
from app.core.database import get_session_factory
from app.core.sanitize import pipeline_error_of
from app.telegram.models import TelegramMessage, TelegramMessageChange

logger = structlog.get_logger()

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
    """A change taken: which, how often tried, and the message's place."""

    change: int
    attempts: int
    chat_id: int
    message_id: int


async def _take() -> _Due | None:
    """The oldest change due, leased (the header)."""
    async with get_session_factory()() as session, session.begin():
        change = await session.scalar(
            select(TelegramMessageChange.id)
            .where(TelegramMessageChange.next_try_at <= func.now())
            .order_by(TelegramMessageChange.id)
            .limit(1)
            .with_for_update(key_share=True, skip_locked=True)
        )
        if change is None:
            return None
        found = (
            await session.execute(
                update(TelegramMessageChange)
                .where(
                    TelegramMessageChange.id == change,
                    TelegramMessage.ref == TelegramMessageChange.message,
                )
                .values(
                    attempts=TelegramMessageChange.attempts + 1,
                    next_try_at=func.now() + timedelta(seconds=LEASE_SECONDS),
                )
                .returning(
                    TelegramMessageChange.attempts,
                    TelegramMessage.chat_id,
                    TelegramMessage.message_id,
                )
                .execution_options(synchronize_session=False)
            )
        ).one()
    return _Due(change, *found)


async def _done(change: int) -> None:
    async with get_session_factory()() as session, session.begin():
        await session.execute(
            delete(TelegramMessageChange).where(TelegramMessageChange.id == change),
        )


async def _again(change: int, pause: float) -> None:
    async with get_session_factory()() as session, session.begin():
        await session.execute(
            update(TelegramMessageChange)
            .where(TelegramMessageChange.id == change)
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
    due = await _take()
    if due is None:
        return False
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
            await _again(due.change, pause)
            return True
        if not (
            isinstance(exc, TelegramAPIError)
            and _NOT_MODIFIED in exc.message.lower()
        ):
            logger.info(
                "telegram_buttons_unreachable", error=pipeline_error_of(exc),
            )
    await _done(due.change)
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
