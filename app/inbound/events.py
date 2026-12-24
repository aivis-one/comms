# =============================================================================
# COMMS Service -- from an update of Telegram to an event (TI-2, v4.7)
# =============================================================================
#
# record_update is the poll's handler (app/inbound/cursor.py Handler): an
# update of a private chat becomes one event of the feed, in the transaction
# that moves the poll's cursor.
#
# THE KIND IS THE MESSAGE'S FORM, never its meaning: `start` -- the command
# /start alone or with a code of Telegram's form; `text` -- any other text;
# `file` -- an audio or a document; `other` -- the rest, without content, so
# the product can answer. A GIF is `other`: Telegram gives it a `document`
# too, for old clients, so `animation` is asked first. A press is no event
# yet (TI-4). What a person wrote under a file is its `caption`, whole, a
# command or not: the kind is `file`.
#
# READING IS PURE (read_message): no database, no clock. What cannot be read
# is BadUpdateError -- the same update fails the same way every time, so the poll
# drops it (app/inbound/poll.py). A character the database cannot store -- a
# NUL, a lone surrogate -- becomes U+FFFD: the message is a person's, and
# good.
#
# THE LIMIT: PER_MINUTE events of one person in one minute OF TELEGRAM'S
# CLOCK, `other` counted as every kind. Not of ours: after an hour down the
# messages of that hour come at once, and none of them is a flood. The end of
# a file's copy (feed.FILE_RESULT) is no act of the person. Over the limit
# the update is passed over, said once per person and minute -- without the
# person's id.
# =============================================================================

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import structlog
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.inbound.cursor import InboundUpdate
from app.inbound.feed import FILE_RESULT, add_event
from app.inbound.models import InboundEvent, InboundFile

logger = structlog.get_logger()

PER_MINUTE = 30
_MINUTE = timedelta(minutes=1)

_BIGINT_MAX = 2**63 - 1
_UNSTORABLE = re.compile("[\x00\ud800-\udfff]")
_START = re.compile(r"/start(?:@\w+)?(?: +([A-Za-z0-9_-]{1,64}))? *", re.ASCII)
_FILES = ("audio", "document")


class BadUpdateError(ValueError):
    """An update that cannot be read; the text names the field, never what
    it holds."""


@dataclass(frozen=True)
class SentFile:
    """A file as Telegram describes it: what the reference keeps."""

    file_id: str
    file_unique: str
    sent_as: str
    mime_type: str | None
    size: int | None


@dataclass(frozen=True)
class Message:
    """What a message says, ready for the feed."""

    kind: str
    at: datetime
    telegram_id: int
    payload: dict[str, Any] = field(repr=False)
    file: SentFile | None = field(default=None, repr=False)


def _object(holder: dict[str, Any], name: str) -> dict[str, Any]:
    value = holder.get(name)
    if not isinstance(value, dict):
        raise BadUpdateError(f"{name} is not an object")
    return value


def _text(holder: dict[str, Any], name: str) -> str | None:
    value = holder.get(name)
    if value is None:
        return None
    if not isinstance(value, str):
        raise BadUpdateError(f"{name} is not a string")
    return _UNSTORABLE.sub("\ufffd", value)


def _number(holder: dict[str, Any], name: str) -> int | None:
    value = holder.get(name)
    if value is None:
        return None
    if type(value) is not int or not 0 <= value <= _BIGINT_MAX:
        raise BadUpdateError(f"{name} is not a number of its range")
    return value


def _required[T](value: T | None, name: str) -> T:
    if value is None:
        raise BadUpdateError(f"{name} is missing")
    return value


def _sent_file(
    message: dict[str, Any], sent_as: str,
) -> tuple[SentFile, dict[str, Any]]:
    given = _object(message, sent_as)
    file = SentFile(
        file_id=_required(_text(given, "file_id"), "file_id"),
        file_unique=_required(_text(given, "file_unique_id"), "file_unique_id"),
        sent_as=sent_as,
        mime_type=_text(given, "mime_type"),
        size=_number(given, "file_size"),
    )
    return file, {
        "file_unique": file.file_unique,
        "as": sent_as,
        "size": file.size,
        "mime_type": file.mime_type,
        "file_name": _text(given, "file_name"),
        "title": _text(given, "title"),
        "performer": _text(given, "performer"),
        "duration": _number(given, "duration"),
        "caption": _text(message, "caption"),
    }


def read_message(message: dict[str, Any]) -> Message:
    """The event a message is (the header), or BadUpdateError."""
    person = _object(message, "from")
    telegram_id = _required(_number(person, "id"), "from.id")
    date = _required(_number(message, "date"), "date")
    try:
        at = datetime.fromtimestamp(date, UTC)
    except (OverflowError, ValueError, OSError):
        raise BadUpdateError("date is out of range") from None
    names = (_text(person, "first_name"), _text(person, "last_name"))
    payload: dict[str, Any] = {
        "name": " ".join(name for name in names if name),
        "language": _text(person, "language_code"),
    }
    kind, file = "other", None
    text = _text(message, "text")
    if text is not None:
        start = _START.fullmatch(text)
        if start is not None:
            kind, own = "start", {"code": start[1]}
        else:
            kind, own = "text", {"text": text}
        payload |= own
    elif message.get("animation") is None:
        for sent_as in _FILES:
            if message.get(sent_as) is not None:
                kind = "file"
                file, own = _sent_file(message, sent_as)
                payload |= own
                break
    return Message(kind, at, telegram_id, payload, file)


class _Said:
    """The windows of the limit already said in this process; forgotten
    together when they are many."""

    _MOST = 1000

    def __init__(self) -> None:
        self._seen: set[tuple[int, datetime]] = set()

    def first(self, window: tuple[int, datetime]) -> bool:
        if window in self._seen:
            return False
        if len(self._seen) >= self._MOST:
            self._seen.clear()
        self._seen.add(window)
        return True


_said = _Said()


async def _over_the_limit(session: AsyncSession, message: Message) -> bool:
    minute = message.at.replace(second=0)
    count = await session.scalar(
        select(func.count()).select_from(InboundEvent).where(
            InboundEvent.telegram_id == message.telegram_id,
            InboundEvent.kind != FILE_RESULT,
            InboundEvent.at >= minute,
            InboundEvent.at < minute + _MINUTE,
        )
    )
    if (count or 0) < PER_MINUTE:
        return False
    if _said.first((message.telegram_id, minute)):
        logger.warning("telegram_inbound_limited", per_minute=PER_MINUTE)
    return True


async def record_update(session: AsyncSession, found: InboundUpdate) -> None:
    """The poll's handler: the update as an event of the feed (the header)."""
    if found.kind != "message":
        return
    message = read_message(found.body)
    if await _over_the_limit(session, message):
        return
    payload = message.payload
    if message.file is not None:
        kept = InboundFile(
            telegram_id=message.telegram_id,
            file_id=message.file.file_id,
            file_unique=message.file.file_unique,
            sent_as=message.file.sent_as,
            mime_type=message.file.mime_type,
            size=message.file.size,
            received_at=func.clock_timestamp(),
        )
        session.add(kept)
        await session.flush()
        payload = {**payload, "file": str(kept.ref)}
    await add_event(
        session, kind=message.kind, at=message.at,
        telegram_id=message.telegram_id, payload=payload,
    )
