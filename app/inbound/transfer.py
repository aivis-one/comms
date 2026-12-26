# =============================================================================
# COMMS Service -- a file from Telegram into the product's storage (TI-3)
# =============================================================================
#
# run_copies is a loop of comms-worker (app/worker.py), started with the poll:
# it claims the copies that are due (app/inbound/copies.py), PLACES at a time,
# and transfer() makes one try of one.
#
# THROUGH, NEVER KEPT: the body goes from Telegram's answer into the PUT chunk
# by chunk; the next is read when the last was taken. Nothing is written to a
# disk, and what is in memory is a few chunks whatever the file.
#
# THE LENGTH IS SAID BEFORE THE BODY (Content-Length, never chunked): by
# Telegram's answer to the download, or by getFile, or by the message. A body
# of another length is cut off before its last chunk, so the storage never
# has a whole object of the wrong bytes, and the try is made again.
#
# A STORAGE REFUSES A LINK WITH THE BODY UNREAD, and closes. The answer comes
# while the body is still being sent, and the next write fails. aiohttp reads
# while it sends, but not always first: the write fails, the socket is closed
# with the answer in it, and what is left is a network's failure (measured, a
# storage in a process of its own: 269 refusals of 300 lost on 20 MB). So the
# PUT has a client of its own and a second handle of its socket (_put); when
# the connection fails, the status line is read off that handle. Read -- it is
# the storage's answer; not read -- the network's failure, tried again.
#
# ONE PUT A TRY: by itself aiohttp repeats a PUT whose connection failed, and
# the body goes on from its middle. _put does not let it.
#
# It sends three headers and no other: Host, Content-Length, Content-Type.
#
# HOST IS THE LINK'S OWN, to the letter (_host): the link's signature covers
# it, and a client that builds it leaves out a port that is the scheme's
# default -- the storage would refuse `store:80` signed and `store` sent.
#
# A GUEST WRITES THE TYPE: mime_type is what their client said. One that is
# no type (_TYPE) goes as application/octet-stream.
#
# WHAT ENDS A COPY AND WHAT IS TRIED AGAIN -- transfer() and its helpers. The
# network, a 5xx, 408, 429 and a file Telegram has not at hand are tried
# TRIES times (PAUSES between); every other refusal ends it at once.
#
# IN A LOG: the class of the end and of the failure. Never the link, which is
# signed, nor Telegram's address of the file, which carries the token -- so
# never a client's exception text, only its class.
#
# KNOWN CEILING (a link good for one PUT only):
#   1. Mechanics: a worker killed between the storage's answer and the
#      commit copies again. A link that allows one PUT refuses the second,
#      and the product reads storage_refused of a file that is there.
#   2. Status: acknowledged (the gate of TI-3): the product's links allow it.
#   3. Promotion trigger: a product whose storage signs links for one use.
#   4. Agreed fix: none.
#   5. Rejected: a mark "the PUT began" -- it cannot tell done from cut off.
#
# KNOWN CEILING (a refusal that cannot be read is tried again):
#   1. Mechanics: a reset that overtakes the answer on a lossy network, or a
#      status line aiohttp took the beginning of, leaves no status to read.
#      Over TLS the handle holds ciphertext: no status either, never a wrong
#      one. A link is http:// alone (Settings.inbound_link_prefix), so TLS is
#      met only on the port of an http link.
#   2. Status: acknowledged (the gate of TF1): the copy ends as `unavailable`
#      if all six tries are lost so.
#   3. Promotion trigger: links by https allowed.
#   4. Agreed fix: none.
#   5. Rejected: Expect: 100-continue -- a fourth header, and a storage that
#      does not know it hangs the try.
# =============================================================================

import asyncio
import re
import socket
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

import aiohttp
import structlog
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramEntityTooLarge,
    TelegramRetryAfter,
)
from aiogram.methods import GetFile
from yarl import URL

from app.core import liveness
from app.core.channels import body_link_allowed
from app.core.config import settings
from app.core.sanitize import pipeline_error_of
from app.inbound.copies import (
    Claim,
    CopyFailure,
    claim_copy,
    end_copy,
    release,
    try_again,
)

logger = structlog.get_logger()

MOST_BYTES = 20 * 1024 * 1024
"""The most the Bot API gives a bot."""
CHUNK_BYTES = 64 * 1024
PLACES = 3
"""Files copied at once; a connection of the database each at most
(app/worker.py COPY_SESSIONS)."""
ATTEMPT_SECONDS = 180.0
"""One try, everything in it; below the lease (copies.LEASE)."""
SILENCE_SECONDS = 20.0
"""How long either side may say nothing while it is listened to."""
CONNECT_SECONDS = 5.0
PAUSES: tuple[float, ...] = (5.0, 15.0, 45.0, 120.0, 300.0)
TRIES = len(PAUSES) + 1
IDLE_SECONDS = 1.0
"""Between two looks for a copy that is due."""

_TYPE = re.compile(r"[!-~]+/[!-~]+(?:; ?[ -~]+)?")
_NO_TYPE = "application/octet-stream"
_STATUS = re.compile(rb"HTTP/1\.[01] ([2-5][0-9]{2})[ \r]")
_STATUS_BYTES = 4096
"""The most that is read for a status line."""


@dataclass(frozen=True)
class Stored:
    size: int


@dataclass(frozen=True)
class Refused:
    """The copy ends here."""

    failure: CopyFailure


@dataclass(frozen=True)
class Again:
    """Another try may do it; `failure` -- what it is when none is left."""

    failure: CopyFailure
    after: float | None = None
    error: str | None = None


Result = Stored | Refused | Again


class _LengthError(Exception):
    """The body is not of the length that was said."""


class _CutError(Exception):
    """The connection of a PUT failed; `status` -- the storage's answer, if
    it had given one."""

    def __init__(self, status: int | None) -> None:
        super().__init__(status)
        self.status = status


def new_client(
    connector: aiohttp.BaseConnector | None = None,
) -> aiohttp.ClientSession:
    """The client of both sides (the header): no header of its own, no proxy
    of the environment, no cookie, the bytes as they come."""
    return aiohttp.ClientSession(
        connector=connector,
        skip_auto_headers=("User-Agent", "Accept", "Accept-Encoding"),
        auto_decompress=False,
        cookie_jar=aiohttp.DummyCookieJar(),
        timeout=aiohttp.ClientTimeout(
            total=None, sock_connect=CONNECT_SECONDS, sock_read=SILENCE_SECONDS,
        ),
    )


async def _body(source: aiohttp.StreamReader, size: int) -> AsyncIterator[bytes]:
    """The body, its last chunk held back until its length is known right."""
    held, read = b"", 0
    async for chunk in source.iter_chunked(CHUNK_BYTES):
        read += len(chunk)
        if read > size:
            raise _LengthError
        if held:
            yield held
        held = chunk
    if read != size:
        raise _LengthError
    if held:
        yield held


async def _address(bot: Bot, claim: Claim) -> tuple[str, int | None] | Refused | Again:
    """Where Telegram has the file now, and its size if it says one."""
    try:
        file = await bot(GetFile(file_id=claim.file_id))
    except TelegramEntityTooLarge:
        return Refused(CopyFailure.TOO_LARGE)
    except TelegramBadRequest as exc:
        said = exc.message.lower()
        if "too big" in said:
            return Refused(CopyFailure.TOO_LARGE)
        if "temporarily unavailable" in said:
            return Again(CopyFailure.GONE)
        return Refused(CopyFailure.GONE)
    except TelegramRetryAfter as exc:
        after = min(exc.retry_after, settings.notification_max_retry_after_seconds)
        return Again(CopyFailure.UNAVAILABLE, float(after))
    if file.file_path is None:
        return Again(CopyFailure.GONE)
    return bot.session.api.file_url(bot.token, file.file_path), file.file_size


def _stored(status: int, size: int) -> Result:
    """What the storage's answer means."""
    if 200 <= status < 300:
        return Stored(size)
    if status in (408, 429) or status >= 500:
        return Again(CopyFailure.UNAVAILABLE, error=f"storage {status}")
    return Refused(CopyFailure.STORAGE_REFUSED)


def _host(link: str) -> str:
    """The host of a link as it is written there, its port with it."""
    return urlsplit(link).netloc


def _said(handles: list[socket.socket]) -> int | None:
    """The status a storage gave before its connection failed: what is in the
    socket now, nothing waited for."""
    for handle in handles:
        line = b""
        try:
            while b"\r\n" not in line and len(line) < _STATUS_BYTES:
                more = handle.recv(_STATUS_BYTES)
                if not more:
                    break
                line += more
        except OSError:
            pass  # nothing more, or never connected
        found = _STATUS.match(line)
        if found is not None:
            return int(found[1])
    return None


async def _put(
    link: str, headers: Mapping[str, str], body: AsyncIterator[bytes],
) -> int:
    """One PUT, never a second; the status of its answer. _CutError -- the
    connection failed before the body was through."""
    handles: list[socket.socket] = []

    def opened(info: aiohttp.AddrInfoType) -> socket.socket:
        family, kind, protocol = info[:3]
        made = socket.socket(family, kind, protocol)
        made.setblocking(False)
        handles.append(made.dup())
        return made

    async def once(
        request: aiohttp.ClientRequest, handler: aiohttp.ClientHandlerType,
    ) -> aiohttp.ClientResponse:
        try:
            return await handler(request)
        except aiohttp.ClientConnectionError as exc:
            # Not aiohttp's own error any more: it repeats a PUT on that.
            raise _CutError(_said(handles)) from exc

    try:
        async with (
            new_client(aiohttp.TCPConnector(socket_factory=opened)) as http,
            http.put(
                # As it was signed: not a character quoted anew.
                URL(link, encoded=True),
                data=body, headers=headers, allow_redirects=False,
                middlewares=(once,),
            ) as answer,
        ):
            return answer.status
    finally:
        for handle in handles:
            handle.close()


async def _copy(http: aiohttp.ClientSession, bot: Bot, claim: Claim) -> Result:
    if not body_link_allowed(claim.put_url, settings.inbound_link_prefix):
        # Taken before the storage's address changed (a restart).
        return Refused(CopyFailure.STORAGE_REFUSED)
    if (claim.declared_size or 0) > MOST_BYTES:
        return Refused(CopyFailure.TOO_LARGE)
    found = await _address(bot, claim)
    if not isinstance(found, tuple):
        return found
    address, told = found
    async with http.get(URL(address)) as source:
        if source.status != 200:
            gone = source.status in (404, 410)
            return Again(
                CopyFailure.GONE if gone else CopyFailure.UNAVAILABLE,
                error=f"telegram {source.status}",
            )
        sizes = (source.content_length, told, claim.declared_size)
        size = next((each for each in sizes if each is not None), None)
        if size is None:
            return Again(CopyFailure.UNAVAILABLE, error="no length")
        if size > MOST_BYTES:
            return Refused(CopyFailure.TOO_LARGE)
        whole = False

        async def body() -> AsyncIterator[bytes]:
            nonlocal whole
            async for chunk in _body(source.content, size):
                yield chunk
            whole = True

        kind = claim.mime_type or ""
        headers = {
            "Host": _host(claim.put_url),
            "Content-Length": str(size),
            "Content-Type": kind if _TYPE.fullmatch(kind) else _NO_TYPE,
        }
        try:
            result = _stored(await _put(claim.put_url, headers, body()), size)
        except _CutError as cut:
            if cut.status is None:
                error = pipeline_error_of(cut.__cause__ or cut)
                return Again(CopyFailure.UNAVAILABLE, error=error)
            # A 2xx to a body cut off is no object.
            whole, result = False, _stored(cut.status, size)
    if isinstance(result, Stored) and not whole:
        return Again(CopyFailure.UNAVAILABLE, error="answered before the end")
    return result


async def transfer(
    http: aiohttp.ClientSession, bot: Bot, claim: Claim,
) -> Result:
    """One try of one copy; raises nothing but a cancellation."""
    try:
        async with asyncio.timeout(ATTEMPT_SECONDS):
            return await _copy(http, bot, claim)
    except Exception as exc:
        return Again(CopyFailure.UNAVAILABLE, error=pipeline_error_of(exc))


async def _one(http: aiohttp.ClientSession, bot: Bot, claim: Claim) -> None:
    """One claimed copy: the try and what is written of it. What cannot be
    written is left to the lease."""
    try:
        if claim.attempts > TRIES:
            # Every try of it was cut off with its worker.
            result: Result = Refused(CopyFailure.UNAVAILABLE)
        else:
            result = await transfer(http, bot, claim)
    except asyncio.CancelledError:
        try:
            async with asyncio.timeout(CONNECT_SECONDS):
                await release(claim)
        except Exception as exc:
            logger.warning("inbound_copy_not_released", error=pipeline_error_of(exc))
        raise
    try:
        if isinstance(result, Again) and claim.attempts < TRIES:
            pause = PAUSES[claim.attempts - 1]
            if result.after is not None:
                pause = max(pause, result.after)
            await try_again(claim, pause)
            logger.info(
                "inbound_copy_again", reason=result.failure.value,
                attempts=claim.attempts, error=result.error,
            )
        elif isinstance(result, Stored):
            if await end_copy(claim, size=result.size):
                logger.info(
                    "inbound_copy_stored", size=result.size, attempts=claim.attempts,
                )
        elif await end_copy(claim, failure=result.failure):
            logger.warning(
                "inbound_copy_failed", reason=result.failure.value,
                attempts=claim.attempts, error=getattr(result, "error", None),
            )
    except Exception as exc:
        logger.error("inbound_copy_not_written", error=pipeline_error_of(exc))


def copies_step_bound() -> float:
    """The longest between two steps of the loop (app/core/liveness.py): the
    wait for a place -- one try -- and the database around it."""
    return ATTEMPT_SECONDS + liveness.STEP_MARGIN_SECONDS


def _own_bot() -> Bot:
    return Bot(
        token=settings.telegram_bot_token,
        session=AiohttpSession(timeout=SILENCE_SECONDS),
    )


async def run_copies() -> None:
    """The loop, until cancelled: the tries under way are cut off, given back
    and waited for, then the clients closed."""
    bot, http = _own_bot(), new_client()
    places = asyncio.Semaphore(PLACES)
    failed = False

    async def place(claim: Claim) -> None:
        try:
            await _one(http, bot, claim)
        finally:
            places.release()

    try:
        async with asyncio.TaskGroup() as tries:
            with liveness.watched("inbound_copies", copies_step_bound()):
                while True:
                    liveness.step()
                    await places.acquire()
                    claim = None
                    try:
                        claim = await claim_copy()
                        failed = False
                    except Exception as exc:
                        if not failed:
                            failed = True
                            logger.error(
                                "inbound_copies_not_read",
                                error=pipeline_error_of(exc),
                            )
                    if claim is None:
                        places.release()
                        liveness.rest(IDLE_SECONDS)
                        await asyncio.sleep(IDLE_SECONDS)
                        continue
                    tries.create_task(place(claim))
    finally:
        await http.close()
        await bot.session.close()
