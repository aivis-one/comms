# =============================================================================
# COMMS Service -- the poll of the bot's updates (TI-1, v4.7)
# =============================================================================
#
# ONE LOOP of comms-worker (app/worker.py run_worker_loop), started only
# with the option `telegram_inbound` and the channel `telegram` both on
# (Settings.telegram_inbound_on). It asks Telegram's getUpdates, waiting
# POLL_SECONDS for something to come, and takes what came one by one
# (app/inbound/cursor.py). It shares nothing with the lanes: a bot and an
# HTTP session of its own, no slot, no lane's timeout; while it waits for
# Telegram it holds no connection of the database, and while it takes an
# update one (app/worker.py INBOUND_SESSIONS).
#
# READ RAW: an update is a dict, never aiogram's model of it -- one update
# of a form aiogram does not know would fail the whole answer, and the poll
# would ask for the same answer for ever.
#
# ONLY PRIVATE CHATS: a message, or a press, of any other chat is passed
# over; the cursor moves past it.
#
# A PRESS IS ANSWERED (answerCallbackQuery), so the person's button stops
# waiting: every press of a private chat, a stranger's and one that is no
# event too, right after its transaction and beside the poll -- a slow answer
# holds nothing up. One that fails is not repeated: Telegram lets the button
# go by itself. Not answered: a press whose update was not taken; it comes
# again.
#
# WHAT A REFUSAL DOES (_judge). None ends the loop, and none reaches the
# lanes: it waits and asks again, so the inbound comes back by itself.
#   409 -- another receiver: a webhook, or another poll of the same bot.
#       comms takes no webhook away. Noted in the database for /health
#       (app/inbound/warnings.py), asked again in RETRY_SECONDS.
#   429 -- Telegram's own wait, no longer than
#       NOTIFICATION_MAX_RETRY_AFTER_SECONDS.
#   5xx, the network, an answer that is no JSON, an update not taken for
#       now (below) -- a pause doubled to RETRY_SECONDS.
#   anything else (401, 404: the token) -- RETRY_SECONDS.
# Said once per turn: again after another failure's kind, or after
# QUIET_SECONDS without one. The class and the place, never the text: an
# aiogram error's may carry the token's URL.
#
# ONE UPDATE NEVER STOPS THE POLL, AND NONE IS LOST TO A FAILURE THAT PASSES
# (_bad). A failure while an update is taken is one of the two:
#   THE UPDATE'S -- it cannot be read (app/inbound/events.py BadUpdateError), or
#       the database refuses its data (SQLSTATE of class 22 or 23): the same
#       every time. Dropped at once: said (telegram_inbound_dropped: the
#       update's number, its kind, the class and place of the failure --
#       never the text or the names), and the cursor moves past it;
#   COMMS' -- any other failure of the database, a table missing or a disk
#       full included: the cursor stays, asked again without a count. A
#       count would drop every update of an outage, one after another;
#   of anything else in the code nobody knows whose it is: TRIES times with
#       the pauses, then the update's. The count is the process's own: a
#       restart begins it again.
#
# KNOWN CEILING: one poll per bot is one comms-worker. A second worker
# container of a deploy (COMMS_WORKER_LANES) would poll too, and the two
# would answer each other with 409. deploy/docker-compose.yml has one. When
# there are two: the lane set names the one that polls. Rejected: a lock of
# the database held for the process's life -- a connection for nothing.
# =============================================================================

import asyncio
import time
from dataclasses import dataclass
from typing import Any

import structlog
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.exceptions import (
    ClientDecodeError,
    TelegramAPIError,
    TelegramConflictError,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
)
from aiogram.methods import AnswerCallbackQuery, TelegramMethod
from asyncpg.exceptions import PostgresError
from sqlalchemy.exc import DBAPIError

from app.core import liveness
from app.core.channels import telegram_bot_id
from app.core.config import settings
from app.core.database import is_refused_data, is_transient_db_error
from app.core.sanitize import pipeline_error_of
from app.inbound.cursor import (
    Handler,
    InboundUpdate,
    UpdateKind,
    next_offset,
    note_conflict,
    take,
)
from app.inbound.events import BadUpdateError, record_update

logger = structlog.get_logger()

POLL_SECONDS = 25
"""How long Telegram holds the request while there is nothing to give."""
CLIENT_SECONDS = 35.0
"""The client's bound of one request: above Telegram's own wait."""
RETRY_SECONDS = 60.0
"""The pause after a refusal that a person has to end, and the most of the
pause after one that passes."""
FIRST_PAUSE_SECONDS = 1.0
QUIET_SECONDS = 180.0
"""Without a failure so long, the next one is said again."""

ANSWER_SECONDS = 5
"""The client's bound of the answer to a press."""

TRIES = 3
"""How often an update is tried that fails neither by its form nor by the
database."""

_KINDS: tuple[UpdateKind, ...] = ("message", "callback_query")


class GetRawUpdates(TelegramMethod[list[dict[str, Any]]]):
    """getUpdates, its answer as Telegram sent it (READ RAW, the header)."""

    __returning__ = list[dict[str, Any]]
    __api_method__ = "getUpdates"

    offset: int | None = None
    timeout: int
    allowed_updates: list[str]


def private_update(raw: dict[str, Any], bot_id: int) -> InboundUpdate | None:
    """The update to hand over, or None: not a private chat's, or of a kind
    not asked for."""
    for kind in _KINDS:
        body = raw.get(kind)
        if body is None:
            continue
        # A press of an inline message has no `message`, so no chat.
        message = body if kind == "message" else body.get("message") or {}
        if message.get("chat", {}).get("type") == "private":
            return InboundUpdate(bot_id, raw["update_id"], kind, body)
    return None


@dataclass(frozen=True)
class _Refusal:
    """What a failure is called, how loud, how long to wait; `pause` None:
    the growing one."""

    name: str
    level: str
    pause: float | None


def _judge(exc: Exception) -> _Refusal:
    """The table of the header."""
    if isinstance(exc, TelegramConflictError):
        return _Refusal("another_receiver", "error", RETRY_SECONDS)
    if isinstance(exc, TelegramRetryAfter):
        asked = min(exc.retry_after, settings.notification_max_retry_after_seconds)
        return _Refusal("rate_limited", "warning", float(asked))
    if isinstance(
        exc, (TelegramServerError, TelegramNetworkError, ClientDecodeError),
    ):
        return _Refusal("unavailable", "warning", None)
    if isinstance(exc, TelegramAPIError):
        return _Refusal("refused", "error", RETRY_SECONDS)
    return _Refusal("not_taken", "error", None)


def poll_step_bound() -> float:
    """The longest the loop may take between two steps
    (app/core/liveness.py): one request, and the database around it."""
    return CLIENT_SECONDS + liveness.STEP_MARGIN_SECONDS


def _own_bot() -> Bot:
    return Bot(
        token=settings.telegram_bot_token,
        session=AiohttpSession(timeout=CLIENT_SECONDS),
    )


class Poll:
    """The loop's state: the bot, the handler, the pause, what was said."""

    def __init__(
        self,
        bot: Bot,
        bot_id: int,
        handler: Handler,
        pressed: asyncio.Event | None = None,
    ) -> None:
        self._bot = bot
        self._bot_id = bot_id
        self._handler = handler
        self._pressed = pressed
        self._answers: set[asyncio.Task[None]] = set()
        self._pause = FIRST_PAUSE_SECONDS
        self._said: str | None = None
        self._failed_at = 0.0
        self._tried: tuple[int, int] = (0, 0)  # an update_id, how often

    async def once(self) -> float:
        """One request and the updates it brought; the seconds to wait
        before the next -- 0 after an answer."""
        try:
            await self._ask()
        except Exception as exc:
            return await self._refused(exc)
        self._pause = FIRST_PAUSE_SECONDS
        return 0.0

    async def _ask(self) -> None:
        offset = await next_offset(self._bot_id)
        updates = await self._bot(GetRawUpdates(
            offset=offset, timeout=POLL_SECONDS, allowed_updates=list(_KINDS),
        ))
        handed = passed = 0
        for raw in updates:
            liveness.step()
            found = await self._one(raw)
            handed += found is True
            passed += found is False
        if updates:
            logger.info("telegram_inbound_taken", handed=handed, passed_over=passed)

    async def _one(self, raw: dict[str, Any]) -> bool | None:
        """Take one update: whether it was handed over; None -- taken before,
        or dropped (the header). Raises what the poll has to wait out."""
        update_id: int = raw["update_id"]
        found = None
        try:
            found = private_update(raw, self._bot_id)
            taken = await take(self._bot_id, update_id, found, self._handler)
        except Exception as exc:
            reason = self._bad(update_id, exc)
            if reason is None:
                raise
            await take(self._bot_id, update_id, None, self._handler)
            self._answer(found)
            logger.error(
                "telegram_inbound_dropped",
                update_id=update_id,
                kind=found.kind if found else None,
                reason=reason,
                error=pipeline_error_of(exc),
            )
            return None
        if not taken:
            return None
        self._answer(found)
        return found is not None

    def _answer(self, found: InboundUpdate | None) -> None:
        """A press was taken: its answer to Telegram, beside the poll (A
        PRESS IS ANSWERED, the header), and the word to whoever takes the
        buttons away."""
        if found is None or found.kind != "callback_query":
            return
        if self._pressed is not None:
            self._pressed.set()
        task = asyncio.create_task(self._answer_press(str(found.body.get("id"))))
        self._answers.add(task)
        task.add_done_callback(self._answers.discard)

    async def _answer_press(self, query_id: str) -> None:
        try:
            await self._bot(
                AnswerCallbackQuery(callback_query_id=query_id),
                request_timeout=ANSWER_SECONDS,
            )
        except Exception as exc:
            logger.info(
                "telegram_press_not_answered", error=pipeline_error_of(exc),
            )

    async def close(self) -> None:
        """Cancel the answers still on their way."""
        answers = list(self._answers)
        for task in answers:
            task.cancel()
        await asyncio.gather(*answers, return_exceptions=True)

    def _bad(self, update_id: int, exc: Exception) -> str | None:
        """Why the update is dropped, or None: it is asked for again."""
        if isinstance(exc, BadUpdateError):
            return f"unreadable: {exc}"
        if is_refused_data(exc):
            return "refused by the database"
        if isinstance(exc, (DBAPIError, PostgresError)) or is_transient_db_error(exc):
            return None
        last, count = self._tried
        count = count + 1 if last == update_id else 1
        self._tried = (update_id, count)
        return f"failed {count} times" if count >= TRIES else None

    async def _refused(self, exc: Exception) -> float:
        refusal = _judge(exc)
        now = time.monotonic()
        if self._said != refusal.name or now - self._failed_at > QUIET_SECONDS:
            self._said = refusal.name
            say = logger.error if refusal.level == "error" else logger.warning
            say(
                "telegram_inbound_stopped",
                reason=refusal.name,
                error=pipeline_error_of(exc),
            )
        self._failed_at = now
        if isinstance(exc, TelegramConflictError):
            try:
                await note_conflict(self._bot_id)
            except Exception as noted:
                logger.error(
                    "telegram_inbound_conflict_not_noted",
                    error=pipeline_error_of(noted),
                )
        if refusal.pause is not None:
            return refusal.pause
        pause, self._pause = self._pause, min(self._pause * 2, RETRY_SECONDS)
        return pause


async def run_inbound(
    pressed: asyncio.Event, handler: Handler = record_update,
) -> None:
    """The loop, until cancelled; its bot's session closed however it ends.
    `pressed` is set after every press taken."""
    bot = _own_bot()
    poll = Poll(
        bot, int(telegram_bot_id(settings.telegram_bot_token)), handler, pressed,
    )
    try:
        with liveness.watched("telegram_inbound", poll_step_bound()):
            while True:
                liveness.step()
                pause = await poll.once()
                if pause:
                    liveness.rest(pause)
                    await asyncio.sleep(pause)
    finally:
        await poll.close()
        await bot.session.close()
