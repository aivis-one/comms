"""TI-3: a person's file into the product's storage -- the caption, the
request, the copy, its end in the feed.

Telegram and the storage are servers on this host: Telegram's gives a file
by getFile and its address, as the Bot API does; the storage takes a PUT off
the bare socket, so what the wire carries is what the tests see -- and
refuses as a real one does, with the body unread and the connection closed.
_Apart is a storage in a thread of its own: on the loop of the test the answer
is read before the write fails, and what is lost elsewhere is not seen.

Mutations (each red here): the caption not passed (M1); a caption /start a
`start` (M2); the link's host not checked (M3); the body gathered in memory
(M4); chunked (M5); `file_result` counted in the limit (M6); a second event
of one key (M7); a copy lost with its worker (M8); an early 403 taken for a
network's failure (M9); a short body stored (M10); the guest's type sent as
it is (M11); the link in a log or kept past the end (M12); the forgetting
blind to the copies (M13); another link under the key taken (M14); Host
built by the client (M16); an answer lost to a write that failed (M17); a
connection cut with no answer taken for a refusal (M18); a second PUT in one
try (M19); a 2xx to a body cut off taken for stored (M20). Not killed: the
second handle of a socket left open -- it is closed when collected; the
numbers of tries, pauses and lease -- a choice; their order is held.
"""

import asyncio
import hashlib
import socket
import threading
import tracemalloc
from collections.abc import AsyncIterator, Iterator
from typing import Any
from uuid import uuid4

import aiohttp
import pytest
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiohttp import ThreadedResolver, web
from aiohttp.abc import ResolveResult
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError
from structlog.testing import capture_logs

from app.core.config import settings
from app.core.database import get_session_factory
from app.inbound import copies, events, transfer
from app.inbound.copies import Claim, CopyFailure
from app.inbound.models import InboundCopy, InboundEvent
from app.telegram.models import InboundFile
from tests.conftest import _SUITE_AUTHORIZATION
from tests.helpers import create_recipient
from tests.test_derive import local_bot_api  # noqa: F401 -- a fixture
from tests.test_inbound_events import (  # noqa: F401 -- a fixture among them
    _AT,
    _AUDIO,
    _PERSON,
    _count,
    _read,
    _sent,
    api,
)
from tests.test_options_off import _the_images_app
from tests.test_telegram_inbound import _BOT_ID, _TOKEN, _stop, _switch

MB = 1024 * 1024
_SIGN = "zq7" + "SIGNATURE"


class _Storage:
    """A storage's PUT off the bare socket."""

    def __init__(self) -> None:
        self.status = 200
        self.reads = True  # False: it answers with the body unread, and closes
        self.heads: list[str] = []
        self.objects: list[tuple[int, str]] = []  # whole ones alone
        self.cut = 0
        self.enough: int | None = None  # answers after so many bytes
        self.got = asyncio.Event()
        self.hold: asyncio.Event | None = None

    async def serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1")
            self.heads.append(head)
            if self.reads:
                await self._take(head, reader)
            writer.write(
                f"HTTP/1.1 {self.status} X\r\nContent-Length: 0\r\n"
                "Connection: close\r\n\r\n".encode(),
            )
            await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            self.cut += 1
        finally:
            writer.close()

    async def _take(self, head: str, reader: asyncio.StreamReader) -> None:
        (size,) = [
            int(line.split(":")[1]) for line in head.lower().split("\r\n")
            if line.startswith("content-length:")
        ]
        digest, left = hashlib.sha256(), size
        while left:
            chunk = await reader.read(min(left, 65536))
            if not chunk:
                raise asyncio.IncompleteReadError(b"", left)
            digest.update(chunk)
            left -= len(chunk)
            self.got.set()
            if self.enough is not None and size - left >= self.enough:
                return
            if self.hold is not None:
                await self.hold.wait()
        self.objects.append((size, digest.hexdigest()))


def _says(status: int) -> bytes:
    return (
        f"HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    ).encode()


class _Apart:
    """A storage in a thread of its own: it reads the head of a PUT, says
    `said` with the body unread, and closes."""

    def __init__(self) -> None:
        self.said = b""
        self.heads: list[bytes] = []
        self._over = threading.Event()
        self._socket = socket.create_server(("127.0.0.1", 0))
        self._socket.settimeout(0.1)
        self.port = self._socket.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._over.is_set():
            try:
                taken, _ = self._socket.accept()
            except TimeoutError:
                continue
            with taken:
                taken.settimeout(5)
                head = b""
                while b"\r\n\r\n" not in head and (more := taken.recv(4096)):
                    head += more
                self.heads.append(head)
                if self.said:
                    taken.sendall(self.said)

    def close(self) -> None:
        self._over.set()
        self._thread.join(5)
        self._socket.close()


class _Files:
    """Telegram's getFile and the file at its address."""

    def __init__(self) -> None:
        self.size = 100_000
        self.says_size: int | None = None  # the Content-Length, if another
        self.length = True  # False: no Content-Length
        self.told: int | None = None  # getFile's file_size
        self.refusal: tuple[int, str] | None = None
        self.status = 200
        self.slow = 0.0
        self.asked = 0

    @staticmethod
    def _chunk(number: int) -> bytes:
        return number.to_bytes(4, "big") * 16384

    def digest(self) -> str:
        whole = hashlib.sha256()
        for number, left in enumerate(range(self.size, 0, -65536)):
            whole.update(self._chunk(number)[:left])
        return whole.hexdigest()

    async def answer(self, request: web.Request) -> web.StreamResponse:
        if request.path.endswith("/getFile"):
            self.asked += 1
            if self.refusal is not None:
                code, said = self.refusal
                return web.json_response(
                    {"ok": False, "error_code": code, "description": said,
                     "parameters": {"retry_after": 77} if code == 429 else {}},
                    status=code,
                )
            return web.json_response({"ok": True, "result": {
                "file_id": "f", "file_unique_id": "u", "file_path": "music/a b.mp3",
                **({} if self.told is None else {"file_size": self.told}),
            }})
        assert request.path == f"/file/bot{_TOKEN}/music/a b.mp3"
        if self.status != 200:
            return web.Response(status=self.status)
        response = web.StreamResponse()
        if self.length:
            response.content_length = (
                self.size if self.says_size is None else self.says_size
            )
        else:
            response.force_close()
        await response.prepare(request)
        for number, left in enumerate(range(self.size, 0, -65536)):
            await asyncio.sleep(self.slow)
            await response.write(self._chunk(number)[:left])
        return response


@pytest.fixture
async def storage(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Storage]:
    """The storage at INBOUND_STORAGE_ADDRESS, the inbound on."""
    served = _Storage()
    server = await asyncio.start_server(served.serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    _switch(monkeypatch)
    monkeypatch.setattr(settings, "inbound_storage_address", f"127.0.0.1:{port}")
    yield served
    server.close()


@pytest.fixture
def apart(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Apart]:
    """That one at INBOUND_STORAGE_ADDRESS, the inbound on."""
    served = _Apart()
    _switch(monkeypatch)
    monkeypatch.setattr(
        settings, "inbound_storage_address", f"127.0.0.1:{served.port}",
    )
    yield served
    served.close()


@pytest.fixture
async def files(
    local_bot_api: None, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
) -> AsyncIterator[_Files]:
    """Telegram, and the copies' own bot pointed at it."""
    served = _Files()
    app = web.Application()
    app.router.add_route("*", "/{path:.*}", served.answer)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    host, port = runner.addresses[0][:2]
    api_server = TelegramAPIServer.from_base(f"http://{host}:{port}")
    monkeypatch.setattr(
        transfer, "_own_bot",
        lambda: Bot(_TOKEN, session=AiohttpSession(api=api_server, timeout=5)),
    )
    yield served
    await runner.cleanup()


async def _file(person: int = _PERSON, **fields: Any) -> str:
    """A file a person sent, by its reference."""
    async with get_session_factory()() as session, session.begin():
        kept = InboundFile(**{
            "telegram_id": person, "file_id": "tg-1", "file_unique": "u",
            "sent_as": "audio", "mime_type": "audio/mpeg", "size": None,
            "received_at": func.now(), **fields,
        })
        session.add(kept)
        await session.flush()
        return str(kept.ref)


def _link(path: str = "guest/1.mp3") -> str:
    return (
        f"http://{settings.inbound_storage_address}/bucket/{path}"
        f"?X-Sig={_SIGN}%2Fb+c"
    )


async def _ask(
    api: AsyncClient, file: str, key: str = "k-1", **fields: Any,  # noqa: F811
) -> Any:
    return await api.post("/api/v1/inbound/files", json={
        "file": file, "put_url": _link(), "idempotency_key": key, **fields,
    })


async def _state(api: AsyncClient, key: str = "k-1") -> dict[str, Any]:  # noqa: F811
    answer = await api.get("/api/v1/inbound/files", params={"key": key})
    assert answer.status_code == 200, answer.text
    body: dict[str, Any] = answer.json()
    return body


async def _try_once() -> None:
    """One try of the copy that is due, as the worker makes it."""
    claim = await copies.claim_copy()
    assert claim is not None, "a copy is due"
    bot, http = transfer._own_bot(), transfer.new_client()
    try:
        await transfer._one(http, bot, claim)
    finally:
        await http.close()
        await bot.session.close()


async def _all_tries() -> list[float]:
    """Every try to the end; the pauses between, by the database's clock."""
    pauses = []
    while True:
        await _try_once()
        async with get_session_factory()() as session, session.begin():
            wait = await session.scalar(
                select(func.extract("epoch", InboundCopy.due_at - func.now()))
                .where(InboundCopy.outcome == "pending"),
            )
            if wait is None:
                return pauses
            pauses.append(round(float(wait)))
            await session.execute(update(InboundCopy).values(due_at=func.now()))


def _results(page: dict[str, Any]) -> list[dict[str, Any]]:
    return [item for item in page["items"] if item["kind"] == "file_result"]


# ---------------------------------------------------------------------------
# 1 -- the caption
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("given", "read"), [
    ("x" * 3000, "x" * 3000), (None, None), ("/start abc", "/start abc"),
    ("a\x00b\udfff", "a\ufffdb\ufffd"),
], ids=["whole", "none", "start", "unstorable"])
@pytest.mark.parametrize("sent_as", ["audio", "document"])
def test_the_caption(sent_as: str, given: str | None, read: str | None) -> None:
    """M1, M2."""
    content = {sent_as: _AUDIO, **({} if given is None else {"caption": given})}
    found = events.read_message(_sent(1, **content)["message"])
    assert (found.kind, found.payload["caption"]) == ("file", read)


# ---------------------------------------------------------------------------
# 2 -- the request
# ---------------------------------------------------------------------------


class TestTheRequest:
    async def test_taken_and_taken_again(
        self, api: AsyncClient, storage: _Storage,  # noqa: F811
    ) -> None:
        """M14. The same request is the same copy; another file or link under
        its key is a conflict."""
        file, other = await _file(), await _file()
        pending = {
            "idempotency_key": "k-1", "outcome": "pending", "class": None,
            "size": None,
        }
        for _ in range(2):
            answer = await _ask(api, file)
            assert (answer.status_code, answer.json()) == (202, pending)
        assert await _state(api) == pending
        for changed in ({"file": other}, {"put_url": _link("guest/2.mp3")}):
            answer = await _ask(api, **{"file": file, **changed})
            assert answer.status_code == 409
            assert answer.json()["error"]["class"] == "conflict"
            assert _SIGN not in answer.text
        assert await _count(InboundCopy) == 1

    async def test_two_at_once(
        self, api: AsyncClient, storage: _Storage,  # noqa: F811
    ) -> None:
        file = await _file()
        answers = await asyncio.gather(*(_ask(api, file) for _ in range(6)))
        assert [a.status_code for a in answers] == [202] * 6
        assert await _count(InboundCopy) == 1

    @pytest.mark.parametrize("link", [
        "https://{at}/x", "http://{at}.evil.example/x", "http://u@{at}/x",
        "http://evil.example/x?h={at}", "http://{at}", "ftp://x", " http://{at}/x",
        "http://{at}/" + "x" * 4096,
    ])
    async def test_a_link_elsewhere(
        self, api: AsyncClient, storage: _Storage, link: str,  # noqa: F811
    ) -> None:
        """M3. The refusal shows nothing of the link."""
        url = link.format(at=settings.inbound_storage_address) + _SIGN
        with capture_logs() as logs:
            answer = await _ask(api, await _file(), put_url=url)
        assert answer.status_code == 422, answer.text
        assert answer.json()["error"]["class"] == "validation"
        assert _SIGN not in answer.text + str(logs)
        assert await _count(InboundCopy) == 0

    async def test_no_storage(
        self, api: AsyncClient, storage: _Storage,  # noqa: F811
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        link = _link()
        monkeypatch.setattr(settings, "inbound_storage_address", "")
        assert (await _ask(api, await _file(), put_url=link)).status_code == 422

    @pytest.mark.parametrize("key", ["", "   ", "x" * 201])
    async def test_a_key_that_is_none(
        self, api: AsyncClient, storage: _Storage, key: str,  # noqa: F811
    ) -> None:
        assert (await _ask(api, await _file(), key)).status_code == 422

    @pytest.mark.parametrize("file", [str(uuid4()), "no reference", "x" * 200])
    async def test_a_file_comms_does_not_know(
        self, api: AsyncClient, storage: _Storage, file: str,  # noqa: F811
    ) -> None:
        answer = await _ask(api, file)
        assert answer.status_code == 404
        assert answer.json()["error"]["class"] == "not_found"
        unknown = await api.get("/api/v1/inbound/files", params={"key": "k-1"})
        assert unknown.status_code == 404

    async def test_the_key_stands_after_the_file(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """Its reference gone, a request taken is copied, and repeated is
        answered."""
        file = await _file()
        await _ask(api, file)
        async with get_session_factory()() as session, session.begin():
            await session.execute(text("DELETE FROM inbound_files"))
        await _try_once()
        answer = await _ask(api, file)
        assert (answer.status_code, answer.json()["outcome"]) == (202, "stored")


# ---------------------------------------------------------------------------
# 3 -- the copy
# ---------------------------------------------------------------------------


class TestTheCopy:
    async def test_byte_for_byte_with_three_headers(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """M5, M7, M12."""
        files.size = 200_001
        file = await _file()
        with capture_logs() as logs:
            await _ask(api, file)
            await _try_once()
        assert storage.objects == [(200_001, files.digest())]
        (head,) = storage.heads
        line, *headers = head.strip().split("\r\n")
        at = f"http://{settings.inbound_storage_address}"
        assert line == f"PUT {_link().removeprefix(at)} HTTP/1.1", "as signed"
        assert sorted(headers) == [
            "Content-Length: 200001", "Content-Type: audio/mpeg",
            f"Host: {settings.inbound_storage_address}",
        ]
        stored = {"idempotency_key": "k-1", "outcome": "stored", "class": None,
                  "size": 200_001}
        assert await _state(api) == stored
        assert (await _ask(api, file)).json() == stored
        (event,) = (await _read(api))["items"]
        assert event.pop("event_id") and event.pop("at")
        assert event == {**stored, "kind": "file_result"}
        assert await copies.claim_copy() is None, "nothing is copied twice"
        assert "inbound_copy_stored" in str(logs), "the pair: it is said"
        assert _SIGN not in str(logs) and _TOKEN.split(":")[1] not in str(logs)
        async with get_session_factory()() as session:
            assert (await session.scalars(select(InboundCopy.put_url))).all() == [None]

    @pytest.mark.parametrize("address", [
        "store-files:80", "store-files:443", "store-files:9000", "store-files",
    ])
    async def test_host_is_the_links_own(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        monkeypatch: pytest.MonkeyPatch, address: str,
    ) -> None:
        """M16: the signature covers Host -- with the port the link has, the
        scheme's default too, and without one where it has none. The name
        leads to the storage of this test, whatever its port."""
        port = int(settings.inbound_storage_address.rsplit(":", 1)[1])
        made = transfer.new_client

        class _Here(ThreadedResolver):
            async def resolve(self, *_: Any, **__: Any) -> list[ResolveResult]:
                return [{
                    "hostname": "store-files", "host": "127.0.0.1", "port": port,
                    "family": socket.AF_INET, "proto": 0, "flags": 0,
                }]

        def client(*given: Any) -> aiohttp.ClientSession:
            http = made(*given)
            assert isinstance(http.connector, aiohttp.TCPConnector)
            http.connector._resolver = _Here()
            return http

        monkeypatch.setattr(transfer, "new_client", client)
        monkeypatch.setattr(settings, "inbound_storage_address", address)
        await _ask(api, await _file())
        await _try_once()
        (head,) = storage.heads
        hosts = [h for h in head.split("\r\n") if h.lower().startswith("host:")]
        assert hosts == [f"Host: {address}"]
        assert (await _state(api))["outcome"] == "stored"

    async def test_a_link_past_the_end_is_refused_by_the_database(self) -> None:
        """M12: ck_inbound_copies_link_while_pending, both ways."""
        row = (
            "INSERT INTO inbound_copies (idempotency_key, fingerprint, telegram_id,"
            " file_id, put_url, outcome, attempts, due_at, created_at)"
            " VALUES ('k', 'f', 1, 'f', :link, :outcome, 0, now(), now())"
        )
        for link, outcome in (("x", "stored"), (None, "pending")):
            async with get_session_factory()() as session:
                with pytest.raises(IntegrityError, match="link_while_pending"):
                    await session.execute(
                        text(row), {"link": link, "outcome": outcome},
                    )

    async def test_through_not_kept(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """M4: 20 MB, a few chunks of it in memory at a time."""
        files.size = 20 * MB
        await _ask(api, await _file())
        tracemalloc.start()
        try:
            await _try_once()
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert storage.objects == [(20 * MB, files.digest())]
        assert peak < 4 * MB, peak

    @pytest.mark.parametrize(("given", "sent"), [
        (None, "application/octet-stream"),
        ("text/plain; charset=utf-8", "text/plain; charset=utf-8"),
        ("a/b\r\nX-Evil: 1", "application/octet-stream"),
        ("аудио/mpeg", "application/octet-stream"),
        ("audio", "application/octet-stream"), ("", "application/octet-stream"),
    ])
    async def test_the_type(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        given: str | None, sent: str,
    ) -> None:
        """M11: a guest's client wrote it."""
        await _ask(api, await _file(mime_type=given))
        await _try_once()
        assert f"\r\nContent-Type: {sent}\r\n" in storage.heads[0]
        assert "X-Evil" not in storage.heads[0]

    @pytest.mark.parametrize(("told", "declared"), [(100_000, None), (None, 100_000)])
    async def test_the_length_from_elsewhere(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        told: int | None, declared: int | None,
    ) -> None:
        files.length, files.told = False, told
        await _ask(api, await _file(size=declared))
        await _try_once()
        assert storage.objects == [(100_000, files.digest())]

    async def test_an_empty_file(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        files.size = 0
        await _ask(api, await _file())
        await _try_once()
        assert (await _state(api))["size"] == 0
        assert "\r\nContent-Length: 0\r\n" in storage.heads[0]

    async def test_a_slow_file_is_no_silence(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The storage says nothing while it is sent to, longer than the
        silence allowed: it is waited for."""
        monkeypatch.setattr(transfer, "SILENCE_SECONDS", 0.4)
        files.size, files.slow = 8 * 65536, 0.15
        await _ask(api, await _file())
        await _try_once()
        assert (await _state(api))["outcome"] == "stored"


class TestTheFailures:
    async def _ended(
        self, api: AsyncClient, storage: _Storage,  # noqa: F811
        failure: str, pauses: list[float],
    ) -> None:
        with capture_logs() as logs:
            assert await _all_tries() == pauses
        assert _SIGN not in str(logs) and _TOKEN.split(":")[1] not in str(logs)
        state = await _state(api)
        assert (state["outcome"], state["class"], state["size"]) == (
            "failed", failure, None,
        )
        (event,) = _results(await _read(api))
        assert (event["outcome"], event["class"], event["size"]) == (
            "failed", failure, None,
        )
        assert storage.objects == [] or storage.status != 200

    @pytest.mark.parametrize("status", [403, 404, 400, 301])
    @pytest.mark.parametrize("reads", [True, False], ids=["read", "unread"])
    async def test_the_storage_refuses(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        status: int, reads: bool,
    ) -> None:
        """M9: with the body unread and the connection closed, too."""
        files.size = 20 * MB if not reads else 1000
        storage.status, storage.reads = status, reads
        await _ask(api, await _file())
        await self._ended(api, storage, "storage_refused", [])

    @pytest.mark.parametrize(("said", "result"), [
        (_says(403), transfer.Refused(CopyFailure.STORAGE_REFUSED)),
        (_says(301), transfer.Refused(CopyFailure.STORAGE_REFUSED)),
        (_says(503), transfer.Again(CopyFailure.UNAVAILABLE)),
        (_says(200), transfer.Again(CopyFailure.UNAVAILABLE)),
        (b"", transfer.Again(CopyFailure.UNAVAILABLE)),
        # TLS on the port of an http link: an alert, and no status in it.
        (b"\x15\x03\x01\x00\x02\x02\x46", transfer.Again(CopyFailure.UNAVAILABLE)),
    ], ids=["403", "301", "503", "200", "cut", "tls"])
    async def test_a_storage_elsewhere_leaves_the_body_unread(
        self, apart: _Apart, files: _Files, said: bytes, result: transfer.Result,
    ) -> None:
        """M17, M18, M19, M20: the same end every time, by one PUT a try. To
        a 200 -- only what the sockets cannot take whole: a body that is all
        gone and answered so is stored."""
        apart.said = said
        sizes = [20 * MB] * 10
        if said != _says(200):
            sizes = [MB] * 20 + [20 * MB] * 3 + [1000] * 3
        claim = Claim(
            idempotency_key="k", attempts=1, file_id="tg-1", mime_type=None,
            declared_size=None, put_url=_link(),
        )
        ends = []
        bot, http = transfer._own_bot(), transfer.new_client()
        try:
            for size in sizes:
                files.size = size
                end = await transfer.transfer(http, bot, claim)
                if isinstance(end, transfer.Again):
                    end = transfer.Again(end.failure, end.after)
                ends.append(end)
        finally:
            await http.close()
            await bot.session.close()
        assert ends == [result] * len(sizes)
        assert len(apart.heads) == len(sizes)

    @pytest.mark.parametrize("status", [500, 503, 408, 429])
    async def test_the_storage_is_not_well(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        status: int,
    ) -> None:
        storage.status = status
        await _ask(api, await _file())
        await self._ended(api, storage, "unavailable", list(transfer.PAUSES))
        assert len(storage.heads) == transfer.TRIES

    async def test_the_storage_is_away(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        server = await asyncio.start_server(storage.serve, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        server.close()
        monkeypatch.setattr(settings, "inbound_storage_address", f"127.0.0.1:{port}")
        await _ask(api, await _file())
        await self._ended(api, storage, "unavailable", list(transfer.PAUSES))

    @pytest.mark.parametrize(("declared", "says", "refusal", "asked"), [
        (21 * MB, None, None, 0),
        (None, 21 * MB, None, 1),
        (None, None, (400, "Bad Request: file is too big"), 1),
    ], ids=["the-message", "the-download", "getFile"])
    async def test_too_large(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        declared: int | None, says: int | None,
        refusal: tuple[int, str] | None, asked: int,
    ) -> None:
        files.refusal, files.says_size = refusal, says
        await _ask(api, await _file(size=declared))
        await self._ended(api, storage, "too_large", [])
        assert (files.asked, storage.heads) == (asked, [])

    @pytest.mark.parametrize(("refusal", "status", "failure", "pauses"), [
        ((400, "Bad Request: invalid file_id"), 200, "gone", []),
        ((400, "Bad Request: wrong file_id or the file is temporarily unavailable"),
         200, "gone", list(transfer.PAUSES)),
        (None, 404, "gone", list(transfer.PAUSES)),
        (None, 502, "unavailable", list(transfer.PAUSES)),
        ((401, "Unauthorized"), 200, "unavailable", list(transfer.PAUSES)),
        ((502, "Bad Gateway"), 200, "unavailable", list(transfer.PAUSES)),
        ((429, "Too Many Requests"), 200, "unavailable",
         [max(pause, 77) for pause in transfer.PAUSES]),
    ])
    async def test_telegram_does_not_give_it(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        refusal: tuple[int, str] | None, status: int, failure: str,
        pauses: list[float],
    ) -> None:
        files.refusal, files.status = refusal, status
        await _ask(api, await _file())
        await self._ended(api, storage, failure, pauses)
        assert storage.heads == []

    @pytest.mark.parametrize("told", [99_999, 100_001, 65536, 131072])
    async def test_a_body_of_another_length_is_no_object(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        told: int,
    ) -> None:
        """M10. Cut off before its last chunk, so nothing whole arrives --
        65536 is the first chunk to the byte."""
        files.length, files.told = False, told
        await _ask(api, await _file())
        await _try_once()
        assert (await _state(api))["outcome"] == "pending"
        assert storage.objects == [] and files.asked == 1

    async def test_answered_well_before_the_end(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """M10: a 200 of a storage that did not take the body."""
        files.size, storage.reads = 20 * MB, False
        await _ask(api, await _file())
        await _try_once()
        assert (await _state(api))["outcome"] == "pending"

    async def test_a_storage_content_with_less(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """M10: it says 200 to every byte Telegram gave, fewer than were
        said: no object of the file."""
        files.length, files.told, storage.enough = False, 131072, 100_000
        await _ask(api, await _file())
        await _try_once()
        assert (await _state(api))["outcome"] == "pending"

    async def test_the_address_changed_since(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await _ask(api, await _file())
        monkeypatch.setattr(settings, "inbound_storage_address", "other:9000")
        await self._ended(api, storage, "storage_refused", [])
        assert storage.heads == []


class TestTheRestart:
    def test_the_lease_outlives_a_try(self) -> None:
        assert copies.LEASE.total_seconds() > transfer.ATTEMPT_SECONDS

    async def test_a_worker_told_to_stop_gives_it_back(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """M8: in the middle of the PUT; the next worker copies it at once,
        and the try is not counted."""
        files.size, storage.hold = 5 * MB, asyncio.Event()
        await _ask(api, await _file())
        first = asyncio.create_task(transfer.run_copies())
        await asyncio.wait_for(storage.got.wait(), 5)
        await _stop(first)
        async with get_session_factory()() as session:
            row = await session.scalar(select(InboundCopy))
            assert row is not None and (row.outcome, row.attempts) == ("pending", 0)
        storage.hold.set()
        second = asyncio.create_task(transfer.run_copies())
        try:
            for _ in range(500):
                if (await _state(api))["outcome"] == "stored":
                    break
                await asyncio.sleep(0.02)
        finally:
            await _stop(second)
        assert storage.objects == [(5 * MB, files.digest())]
        assert len(_results(await _read(api))) == 1

    async def test_a_worker_killed_leaves_the_lease(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """M8: claimed and never ended; due again when the lease is out. The
        one that comes back after it writes nothing (M7)."""
        await _ask(api, await _file())
        killed = await copies.claim_copy()
        assert killed is not None and await copies.claim_copy() is None
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(InboundCopy).values(due_at=InboundCopy.due_at - copies.LEASE),
            )
        await _try_once()
        assert await copies.end_copy(killed, failure=CopyFailure.GONE) is False
        await copies.try_again(killed, 0)
        assert (await _state(api))["outcome"] == "stored"
        assert len(_results(await _read(api))) == 1

    async def test_one_that_always_takes_its_worker_along_ends(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        await _ask(api, await _file())
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(InboundCopy).values(attempts=transfer.TRIES))
        await _try_once()
        assert (await _state(api))["class"] == "unavailable"
        assert storage.heads == []

    async def test_no_more_than_the_places(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        storage.hold = asyncio.Event()
        for number in range(transfer.PLACES + 2):
            await _ask(api, await _file(), f"k-{number}")
        task = asyncio.create_task(transfer.run_copies())
        try:
            for _ in range(200):
                if len(storage.heads) >= transfer.PLACES:
                    break
                await asyncio.sleep(0.02)
            await asyncio.sleep(0.3)
            assert len(storage.heads) == transfer.PLACES
            storage.hold.set()
            for _ in range(300):
                if len(storage.objects) == transfer.PLACES + 2:
                    break
                await asyncio.sleep(0.02)
            assert len(storage.objects) == transfer.PLACES + 2
        finally:
            await _stop(task)


# ---------------------------------------------------------------------------
# 4 -- the end in the feed, the limit, how long, the forgetting
# ---------------------------------------------------------------------------


class TestTheImagesApp:
    async def test_the_feed_and_the_files(
        self, storage: _Storage, files: _Files,
    ) -> None:
        """FIX-B: through the `app` the image runs, the option on."""
        async with AsyncClient(
            transport=ASGITransport(app=_the_images_app()),
            base_url="http://test", headers=_SUITE_AUTHORIZATION,
        ) as image:
            assert (await _read(image))["items"] == []
            answer = await _ask(image, await _file())
            assert answer.status_code == 202, answer.text
            assert (await _state(image))["outcome"] == "pending"


class TestTheEnd:
    async def test_the_ends_of_copies_are_no_flood(self) -> None:
        """M6: 31 of them in the person's minute, and their text is taken."""
        at = events.read_message(_sent(1, text="x")["message"]).at
        async with get_session_factory()() as session, session.begin():
            for number in range(31):
                session.add(InboundEvent(
                    kind="file_result", at=at, telegram_id=_PERSON,
                    received_at=func.now(), payload={"n": number},
                ))
        async with get_session_factory()() as session, session.begin():
            await events.record_update(session, events.InboundUpdate(
                _BOT_ID, 1, "message", _sent(1, text="x", date=_AT)["message"],
            ))
        async with get_session_factory()() as session:
            kinds = (await session.scalars(select(InboundEvent.kind))).all()
        assert kinds.count("text") == 1

    async def test_30_days(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        from datetime import timedelta

        from app.inbound.feed import purge_inbound

        await _ask(api, await _file())
        for days, left in ((29, 1), (31, 0)):
            async with get_session_factory()() as session, session.begin():
                await session.execute(update(InboundCopy).values(
                    created_at=func.now() - timedelta(days=days),
                ))
            await purge_inbound()
            assert await _count(InboundCopy) == left

    async def test_forgotten_with_the_person(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """M13: the copy ended and the copy under way; what the latter would
        write is not written. Another person's stay."""
        async with get_session_factory()() as session:
            person = await create_recipient(session, telegram_id=_PERSON)
            await session.commit()
        await _ask(api, await _file(), "ended")
        await _try_once()
        await _ask(api, await _file(person=_PERSON + 1), "another")
        await _try_once()
        await _ask(api, await _file(), "under-way")
        claim = await copies.claim_copy()
        assert claim is not None
        answer = await api.request(
            "DELETE", f"/api/v1/recipients/{person.id}", json={"version": 10**6},
        )
        assert answer.status_code == 200
        assert await copies.end_copy(claim, size=1) is False
        for key, status in (("ended", 404), ("under-way", 404), ("another", 200)):
            found = await api.get("/api/v1/inbound/files", params={"key": key})
            assert found.status_code == status, key
        assert [r["idempotency_key"] for r in _results(await _read(api))] == [
            "another",
        ]

    async def test_of_two_with_one_telegram_id_one_forgotten(
        self, api: AsyncClient, storage: _Storage, files: _Files,  # noqa: F811
    ) -> None:
        """FIX-B: the copy under way is the other's too, and comes to its
        end in the feed."""
        async with get_session_factory()() as session:
            person = await create_recipient(session, telegram_id=_PERSON)
            await create_recipient(session, telegram_id=_PERSON)
            await session.commit()
        await _ask(api, await _file(), "theirs")
        answer = await api.request(
            "DELETE", f"/api/v1/recipients/{person.id}", json={"version": 10**6},
        )
        assert answer.status_code == 200
        await _try_once()
        assert (await _state(api, "theirs"))["outcome"] == "stored"
        assert len(storage.objects) == 1
        assert [r["idempotency_key"] for r in _results(await _read(api))] == [
            "theirs",
        ]

    async def test_a_copy_ended_while_its_person_is_forgotten(
        self, api: AsyncClient, storage: _Storage,  # noqa: F811
    ) -> None:
        """The order of the forgetting: it waits for the end being written,
        and takes its event along."""
        from app.inbound.feed import FILE_RESULT, add_event, erase_of

        await _ask(api, await _file())
        factory = get_session_factory()

        async def forget() -> None:
            async with factory() as session, session.begin():
                await erase_of(session, _PERSON)

        async with factory() as ending:
            await ending.execute(update(InboundCopy).values(
                outcome="stored", put_url=None,
            ))
            forgetting = asyncio.create_task(forget())
            waits = text(
                "SELECT count(*) FROM pg_stat_activity WHERE"
                " wait_event_type = 'Lock' AND datname = current_database()"
            )
            async with factory() as reader:
                for _ in range(100):
                    waiting = await reader.scalar(waits)
                    await reader.rollback()
                    if waiting or forgetting.done():
                        break
                    await asyncio.sleep(0.05)
            assert waiting == 1 and not forgetting.done()
            await add_event(
                ending, kind=FILE_RESULT, telegram_id=_PERSON, payload={},
                at=events.read_message(_sent(1, text="x")["message"]).at,
            )
            await ending.commit()
        await forgetting
        assert await _count(InboundCopy) == await _count(InboundEvent) == 0


