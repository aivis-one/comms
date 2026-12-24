"""TI-1: what people send the Telegram bot -- the option, the poll, the
cursor, the lines of /health.

Telegram is a Bot API server on this host that keeps its updates as the
real one does: an offset confirms and forgets everything below it. aiogram's
own transport talks to it (tests/test_derive.py local_bot_api).

Mutations (one run, each red here): the poll started with the option off
(M1); the cursor moved before the handler, in a commit of its own (M2); 409
in `checks` (M3); the start refused without telegram (M4); the comparison
with the cursor gone (M5); the 48 hours gone (M6); one cursor for every bot
(M7); a group handed over (M8); the webhook taken away on 409 (M9); the
address read whatever the option (M10); an empty `warnings` sent (M11); the
bot's row not locked (M12). Not killed, and not tried: the values of the
pauses and of the poll -- a choice; only their order is held.
"""

import asyncio
import json
import socket
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiohttp import web
from httpx import AsyncClient
from pydantic import ValidationError
from sqlalchemy import func, text, update
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

import app.main as main_module
from app import worker
from app.api import report as report_module
from app.core.config import Settings, format_startup_error, settings
from app.core.database import get_session_factory
from app.engine.constants import NotificationStatus
from app.engine.formatters import TelegramFormatter
from app.inbound import cursor, poll
from app.inbound import warnings as inbound_warnings_module
from app.inbound.cursor import InboundUpdate
from app.inbound.models import InboundCursor
from app.inbound.warnings import ANOTHER_RECEIVER, CONFLICT_SHOWN, NO_TELEGRAM
from tests.helpers import create_recipient, redis_answering
from tests.test_derive import local_bot_api  # noqa: F401 -- a fixture
from tests.test_lanes import _fast_loops, _intake, _sent_within, _status, _stop

_LINES = json.loads(
    (Path(__file__).parent / "fixtures" / "health_warnings.json").read_text(),
)
_BOT_ID = 987654321
# Assembled at run time: a literal of a token's shape trips secret scanning.
_SECRET = "Ti" * 17 + "1"
_TOKEN = f"{_BOT_ID}:{_SECRET}"
_LITERAL = "primer-switched-off"
_STORE = "store-files:9000"


# ---------------------------------------------------------------------------
# Telegram on this host
# ---------------------------------------------------------------------------


def _message(update_id: int, chat: str = "private") -> dict[str, Any]:
    return {
        "update_id": update_id,
        "message": {"message_id": update_id, "date": 1, "text": f"text-{update_id}",
                    "chat": {"id": 5, "type": chat}, "from": {"id": 5}},
    }


def _press(update_id: int, chat: str | None = "private") -> dict[str, Any]:
    body: dict[str, Any] = {"id": str(update_id), "data": "d", "from": {"id": 5}}
    if chat is not None:
        body["message"] = {"message_id": 1, "date": 1, "chat": {"id": 5, "type": chat}}
    return {"update_id": update_id, "callback_query": body}


class _Telegram:
    """The Bot API as the poll meets it."""

    def __init__(self) -> None:
        self.updates: list[dict[str, Any]] = []
        self.refusal: tuple[int, str] | None = None
        self.asked: list[dict[str, str]] = []
        self.other: list[str] = []
        self.calls = asyncio.Event()

    async def answer(self, request: web.Request) -> web.StreamResponse:
        method = request.path.rsplit("/", 1)[1]
        form = {k: str(v) for k, v in (await request.post()).items()}
        if method != "getUpdates":
            self.other.append(method)
            return web.json_response({"ok": True, "result": {
                "message_id": 1, "date": 1, "chat": {"id": 5, "type": "private"},
            }})
        self.asked.append(form)
        self.calls.set()
        if self.refusal is not None:
            status, body = self.refusal
            return web.Response(status=status, text=body)
        if "offset" in form:
            offset = int(form["offset"])
            self.updates = [u for u in self.updates if u["update_id"] >= offset]
        if not self.updates:
            await asyncio.sleep(0.02)
        return web.json_response({"ok": True, "result": self.updates})


def _refused(status: int, text: str, **parameters: int) -> tuple[int, str]:
    return status, json.dumps({
        "ok": False, "error_code": status, "description": text,
        "parameters": parameters,
    })


_CONFLICT = _refused(
    409, "Conflict: can't use getUpdates method while webhook is active",
)


@asynccontextmanager
async def _serving(telegram: _Telegram) -> AsyncIterator[Callable[[], Bot]]:
    app = web.Application()
    app.router.add_post("/{path:.*}", telegram.answer)
    runner = web.AppRunner(app)
    await runner.setup()
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    await web.SockSite(runner, sock).start()
    api = TelegramAPIServer.from_base(f"http://127.0.0.1:{sock.getsockname()[1]}")
    bots: list[Bot] = []

    def bot() -> Bot:
        bots.append(Bot(_TOKEN, session=AiohttpSession(api=api, timeout=5)))
        return bots[-1]

    try:
        yield bot
    finally:
        for each in bots:
            await each.session.close()
        await runner.cleanup()


@pytest.fixture
async def telegram(
    local_bot_api: None, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
) -> AsyncIterator[_Telegram]:
    """A Telegram, and the poll's own bot pointed at it."""
    served = _Telegram()
    async with _serving(served) as bot:
        monkeypatch.setattr(poll, "_own_bot", bot)
        yield served


def _switch(
    monkeypatch: pytest.MonkeyPatch, inbound: str = "true", telegram: str = "true",
) -> None:
    monkeypatch.setattr(settings, "telegram_inbound_enabled", inbound)
    monkeypatch.setattr(settings, "telegram_enabled", telegram)
    monkeypatch.setattr(
        settings, "telegram_bot_token", _TOKEN if telegram == "true" else _LITERAL,
    )
    monkeypatch.setattr(settings, "telegram_bot_url", "https://t.me/comms_unit_bot")
    monkeypatch.setattr(settings, "inbound_storage_address", _STORE)


class _Taker:
    """A handler that keeps what it was given; `fails` -- the update_ids it
    raises on, once each."""

    def __init__(self, *fails: int) -> None:
        self.got: list[InboundUpdate] = []
        self.fails = set(fails)

    async def __call__(self, session: AsyncSession, found: InboundUpdate) -> None:
        if found.update_id in self.fails:
            self.fails.discard(found.update_id)
            raise RuntimeError("handler")
        self.got.append(found)

    @property
    def ids(self) -> list[int]:
        return [found.update_id for found in self.got]


def _poll(handler: Any, bot_id: int = _BOT_ID) -> poll.Poll:
    """A process's poll: a new one is a restart."""
    return poll.Poll(poll._own_bot(), bot_id, handler)


async def _row(bot_id: int = _BOT_ID) -> InboundCursor | None:
    async with get_session_factory()() as session:
        return await session.get(InboundCursor, bot_id)


async def _age(hours: float) -> None:
    async with get_session_factory()() as session, session.begin():
        await session.execute(update(InboundCursor).values(
            taken_at=func.now() - timedelta(hours=hours),
        ))


# ---------------------------------------------------------------------------
# 1 -- the option
# ---------------------------------------------------------------------------

_BASE: dict[str, Any] = {
    "database_url": "postgresql+asyncpg://u:p@db/comms_unit",
    "comms_service_token": "unit-test-service-token",
    "languages": "en",
    "default_language": "en",
    "telegram_bot_url": "https://t.me/comms_unit_bot",
}


def _start(flag: str | None, telegram: str, address: str) -> Settings:
    return Settings(**{
        **_BASE, "telegram_inbound_enabled": flag, "telegram_enabled": telegram,
        "telegram_bot_token": _TOKEN if telegram == "true" else _LITERAL,
        "inbound_storage_address": address,
    })


class TestTheOption:
    @pytest.mark.parametrize("address", [_STORE, "", _LITERAL])
    @pytest.mark.parametrize(
        ("flag", "telegram", "on"),
        [("false", "true", False), ("false", "false", False),
         ("true", "false", False), ("true", "true", True)],
    )
    def test_the_start(
        self, flag: str, telegram: str, on: bool, address: str,
    ) -> None:
        """Without telegram no refusal (M4); the address is read with the
        inbound on alone (M10): on, the machine's literal is no address."""
        if on and address == _LITERAL:
            with pytest.raises(ValidationError) as caught:
                _start(flag, telegram, address)
            said = format_startup_error(caught.value)
            assert "INBOUND_STORAGE_ADDRESS is not <host>:<port>" in said
            assert _LITERAL not in said
            return
        assert _start(flag, telegram, address).telegram_inbound_on is on

    @pytest.mark.parametrize("flag", [None, "", "TRUE", "1"])
    def test_a_flag_that_is_no_switch(self, flag: str | None) -> None:
        with pytest.raises(ValidationError) as caught:
            _start(flag, "true", _STORE)
        assert "TELEGRAM_INBOUND_ENABLED" in format_startup_error(caught.value)

    @pytest.mark.parametrize(
        ("flag", "telegram", "polls", "said"),
        [("false", "true", 0, 0), ("false", "false", 0, 0),
         ("true", "false", 0, 1), ("true", "true", 1, 0)],
    )
    async def test_the_worker_polls_with_both_on_alone(
        self, monkeypatch: pytest.MonkeyPatch,
        flag: str, telegram: str, polls: int, said: int,
    ) -> None:
        """M1. The changes of sent messages (TI-4) go with the poll."""
        started: list[str] = []

        async def nothing(*args: Any, **kwargs: Any) -> None:
            return None

        async def inbound(pressed: asyncio.Event) -> None:
            started.append("inbound")

        async def copies() -> None:
            started.append("copies")

        async def changes(pressed: asyncio.Event) -> None:
            started.append("changes")

        _switch(monkeypatch, flag, telegram)
        monkeypatch.setattr(worker, "_poll_loop", nothing)
        monkeypatch.setattr(worker, "listen_for_wakes", nothing)
        monkeypatch.setattr(worker, "run_inbound", inbound)
        monkeypatch.setattr(worker, "run_copies", copies)
        monkeypatch.setattr(worker, "run_changes", changes)
        with capture_logs() as logs:
            await asyncio.wait_for(worker.run_worker_loop(), 10)
        # Every loop of the inbound, or none (the copies since TI-3, the
        # changes since TI-4).
        assert started == ["inbound", "copies", "changes"] * polls
        assert [e["event"] for e in logs].count(
            "telegram_inbound_without_telegram",
        ) == said


# ---------------------------------------------------------------------------
# 3 -- the poll and its cursor
# ---------------------------------------------------------------------------


class TestThePoll:
    async def test_what_it_asks(self, telegram: _Telegram) -> None:
        taker = _Taker()
        assert await _poll(taker).once() == 0.0
        (asked,) = telegram.asked
        assert asked["timeout"] == str(poll.POLL_SECONDS)
        assert json.loads(asked["allowed_updates"]) == ["message", "callback_query"]
        assert "offset" not in asked, "no update was ever taken"
        assert taker.got == [] and await _row() is None

    def test_the_client_waits_longer_than_telegram(self) -> None:
        assert poll.POLL_SECONDS < poll.CLIENT_SECONDS < poll.poll_step_bound()

    async def test_only_private_chats(self, telegram: _Telegram) -> None:
        """M8. What is passed over moves the cursor all the same."""
        telegram.updates = [
            _message(1), _message(2, "group"), _message(3, "supergroup"),
            _message(4, "channel"), _press(5), _press(6, "group"), _press(7, None),
            {"update_id": 8, "something_new": {"chat": {"type": "private"}}},
        ]
        taker = _Taker()
        with capture_logs() as logs:
            await _poll(taker).once()
        assert [(f.update_id, f.kind) for f in taker.got] == [
            (1, "message"), (5, "callback_query"),
        ]
        assert taker.got[0].body["text"] == "text-1", "as Telegram sent it"
        row = await _row()
        assert row is not None and row.next_offset == 9
        (line,) = [e for e in logs if e["event"] == "telegram_inbound_taken"]
        assert (line["handed"], line["passed_over"]) == (2, 6)
        assert "text-1" not in str(logs)

    async def test_once_through_a_restart(self, telegram: _Telegram) -> None:
        telegram.updates = [_message(10), _message(11)]
        taker = _Taker()
        await _poll(taker).once()
        telegram.updates.append(_message(12))
        await _poll(taker).once()  # another process: the cursor is the database's
        await _poll(taker).once()
        assert taker.ids == [10, 11, 12]
        assert [a.get("offset") for a in telegram.asked] == [None, "12", "13"]

    async def test_a_handler_that_fails_gets_the_update_again(
        self, telegram: _Telegram,
    ) -> None:
        """M2. The ones before it stay taken, the ones after wait."""
        telegram.updates = [_message(20), _message(21), _message(22)]
        taker = _Taker(21)
        with capture_logs() as logs:
            assert await _poll(taker).once() == poll.FIRST_PAUSE_SECONDS
        assert taker.ids == [20]
        row = await _row()
        assert row is not None and row.next_offset == 21
        (line,) = [e for e in logs if e["event"] == "telegram_inbound_stopped"]
        assert (line["log_level"], line["reason"]) == ("error", "not_taken")
        await _poll(taker).once()
        assert taker.ids == [20, 21, 22]

    async def test_what_the_handler_writes_goes_with_the_cursor(self) -> None:
        """One transaction: a handler that wrote and failed wrote nothing."""
        other = _BOT_ID + 1

        async def writes(session: AsyncSession, found: InboundUpdate) -> None:
            session.add(InboundCursor(bot_id=other, next_offset=found.update_id))
            await session.flush()
            if found.update_id == 1:
                raise RuntimeError("after the write")

        for update_id in (1, 2):
            found = InboundUpdate(_BOT_ID, update_id, "message", {})
            if update_id == 1:
                with pytest.raises(RuntimeError):
                    await cursor.take(_BOT_ID, update_id, found, writes)
                assert await _row() is None and await _row(other) is None
            else:
                assert await cursor.take(_BOT_ID, update_id, found, writes)
                assert await _row() is not None and await _row(other) is not None

    async def test_an_update_given_twice_is_taken_once(self) -> None:
        """M5: Telegram gives the batch again when the answer was lost."""
        taker = _Taker()
        found = InboundUpdate(_BOT_ID, 30, "message", {})
        assert await cursor.take(_BOT_ID, 30, found, taker) is True
        assert await cursor.take(_BOT_ID, 30, found, taker) is False
        assert await cursor.take(_BOT_ID, 29, found, taker) is False
        assert taker.ids == [30]

    async def test_two_at_once_take_it_once(self) -> None:
        """M12: real sessions, the first held in its handler while the
        second waits for the bot's row."""
        await cursor.take(_BOT_ID, 39, None, _Taker())
        inside, release = asyncio.Event(), asyncio.Event()
        got: list[str] = []

        async def held(session: AsyncSession, found: InboundUpdate) -> None:
            got.append("first")
            inside.set()
            await release.wait()

        async def second(session: AsyncSession, found: InboundUpdate) -> None:
            got.append("second")

        found = InboundUpdate(_BOT_ID, 40, "message", {})
        one = asyncio.create_task(cursor.take(_BOT_ID, 40, found, held))
        await asyncio.wait_for(inside.wait(), 5)
        two = asyncio.create_task(cursor.take(_BOT_ID, 40, found, second))
        waits = text(
            "SELECT count(*) FROM pg_stat_activity"
            " WHERE datname = current_database() AND wait_event_type = 'Lock'"
        )
        async with get_session_factory()() as session:
            for _ in range(100):
                waiting = await session.scalar(waits)
                await session.rollback()
                if waiting or two.done():
                    break
                await asyncio.sleep(0.05)
        assert waiting == 1 and not two.done()
        release.set()
        assert await asyncio.gather(one, two) == [True, False]
        assert got == ["first"]

    @pytest.mark.parametrize(("hours", "taken"), [(47, False), (49, True)])
    async def test_a_random_number_after_a_silence(
        self, telegram: _Telegram, hours: float, taken: bool,
    ) -> None:
        """M6: after a week without an update the next number is random. A
        cursor older than 48 hours is not sent -- Telegram would forget what
        is below it -- and does not turn the update away."""
        taker = _Taker()
        telegram.updates = [_message(9000)]
        await _poll(taker).once()
        await _age(hours)
        telegram.updates = [_message(7)]
        await _poll(taker).once()
        assert taker.ids == ([9000, 7] if taken else [9000])
        assert ("offset" in telegram.asked[-1]) is not taken
        if taken:
            row = await _row()
            assert row is not None and row.next_offset == 8, "it goes on from there"

    async def test_another_bot_has_a_cursor_of_its_own(
        self, telegram: _Telegram,
    ) -> None:
        """M7: the token of the instance changed to another bot's."""
        taker = _Taker()
        telegram.updates = [_message(9000)]
        await _poll(taker).once()
        telegram.updates = [_message(7)]
        await _poll(taker, bot_id=_BOT_ID + 1).once()
        assert taker.ids == [9000, 7]

    async def test_the_loop_goes_on_and_closes_its_bot(
        self, telegram: _Telegram, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The loop itself: batch after batch, stopped by a cancel."""
        _switch(monkeypatch)
        telegram.updates = [_message(1)]
        taker = _Taker()
        bots: list[Bot] = []
        served = poll._own_bot

        def own() -> Bot:
            bots.append(served())
            return bots[-1]

        async def taken(*ids: int) -> None:
            for _ in range(500):
                if taker.ids == list(ids):
                    return
                await asyncio.sleep(0.01)
            raise AssertionError(taker.ids)

        monkeypatch.setattr(poll, "_own_bot", own)
        task = asyncio.create_task(poll.run_inbound(asyncio.Event(), taker))
        try:
            await taken(1)
            telegram.updates.append(_message(2))
            await taken(1, 2)
            (bot,) = bots
            assert isinstance(bot.session, AiohttpSession)
            connection = bot.session._session
            assert connection is not None and not connection.closed
        finally:
            await _stop(task)
        assert connection.closed


# ---------------------------------------------------------------------------
# what Telegram's refusals do
# ---------------------------------------------------------------------------


class TestTheRefusals:
    @pytest.mark.parametrize(
        ("refusal", "reason", "level", "pauses"),
        [
            (_CONFLICT, "another_receiver", "error", [60, 60]),
            (_refused(401, "Unauthorized"), "refused", "error", [60, 60]),
            (_refused(404, "Not Found"), "refused", "error", [60, 60]),
            (_refused(400, "Bad Request"), "refused", "error", [60, 60]),
            (_refused(429, "Too Many Requests", retry_after=7),
             "rate_limited", "warning", [7, 7]),
            (_refused(429, "Too Many Requests", retry_after=999_999),
             "rate_limited", "warning", [3600, 3600]),
            (_refused(502, "Bad Gateway"), "unavailable", "warning",
             [1, 2, 4, 8, 16, 32, 60, 60]),
            ((502, "<html>"), "unavailable", "warning", [1, 2]),
        ],
        ids=["409", "401", "404", "400", "429", "429-absurd", "502", "no-json"],
    )
    async def test_the_table(
        self, telegram: _Telegram, refusal: tuple[int, str], reason: str,
        level: str, pauses: list[float],
    ) -> None:
        """Said once, without the token or Telegram's text; asked again after
        the pause, and the updates come when the refusal ends. M9: nothing
        but getUpdates is ever called."""
        telegram.refusal = refusal
        taker = _Taker()
        running = _poll(taker)
        with capture_logs() as logs:
            assert [await running.once() for _ in pauses] == pauses
        (line,) = [e for e in logs if e["event"] == "telegram_inbound_stopped"]
        assert (line["reason"], line["log_level"]) == (reason, level)
        assert _SECRET not in str(logs) and "webhook" not in str(logs)
        assert telegram.other == []
        row = await _row()
        assert (row is not None and row.conflict_at is not None) is (
            reason == "another_receiver"
        )
        telegram.refusal = None
        telegram.updates = [_message(1)]
        assert await running.once() == 0.0
        assert taker.ids == [1]

    async def test_said_again_after_a_quiet_time(
        self, telegram: _Telegram, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        telegram.refusal = _CONFLICT
        running = _poll(_Taker())
        with capture_logs() as logs:
            await running.once()
            await running.once()
            monkeypatch.setattr(poll, "QUIET_SECONDS", -1.0)
            await running.once()
        said = [e for e in logs if e["event"] == "telegram_inbound_stopped"]
        assert len(said) == 2

    async def test_a_server_that_is_away(
        self, telegram: _Telegram, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The network: nothing listens."""
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        gone = Bot(_TOKEN, session=AiohttpSession(
            api=TelegramAPIServer.from_base(f"http://127.0.0.1:{port}"), timeout=2,
        ))
        with capture_logs() as logs:
            assert await poll.Poll(gone, _BOT_ID, _Taker()).once() == 1.0
        await gone.session.close()
        (line,) = [e for e in logs if e["event"] == "telegram_inbound_stopped"]
        assert line["reason"] == "unavailable"
        assert _SECRET not in str(logs)

    async def test_letters_go_while_the_inbound_stands(
        self, telegram: _Telegram, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """409 to the poll, in the whole worker: a letter to Telegram is
        sent."""
        _switch(monkeypatch)
        telegram.refusal = _CONFLICT

        async def idle() -> int:
            return 0

        monkeypatch.setattr(worker, "run_maintenance_pass", idle)
        async with get_session_factory()() as session:
            person = await create_recipient(session, telegram_id=5)
            await session.commit()
        channel = TelegramFormatter(poll._own_bot(), settings.telegram_bot_url)
        with (
            _fast_loops(monkeypatch),
            patch("app.engine.service.get_formatter", return_value=channel),
        ):
            task = asyncio.create_task(worker.run_worker_loop())
            try:
                await asyncio.wait_for(telegram.calls.wait(), 5)
                letter = await _intake("unit_event", person.id)
                assert await _sent_within(letter, 5)
            finally:
                await _stop(task)
        assert await _status(letter) == NotificationStatus.SENT
        assert telegram.other == ["sendMessage"]
        assert len(telegram.asked) == 1, "the poll waits its pause"


# ---------------------------------------------------------------------------
# 2 -- `warnings` of /health
# ---------------------------------------------------------------------------


async def _health(
    client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
) -> dict[str, Any]:
    redis_answering(monkeypatch)
    answer = await client.get("/health")
    assert answer.status_code == 200
    assert (await client.get("/ready")).status_code == 200
    body: dict[str, Any] = answer.json()
    assert body["status"] == "ok"
    assert set(body["checks"]) == {"db", "redis"}
    return body


class TestTheWarnings:
    async def test_the_option_without_telegram(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _switch(monkeypatch, telegram="false")
        monkeypatch.setattr(settings, "inbound_storage_address", "")
        body = await _health(client, monkeypatch)
        assert body["warnings"] == [NO_TELEGRAM]
        assert body["seams"]["requires_satisfied"] is True, "nothing reads it"

    async def test_another_receiver(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
        telegram: _Telegram,
    ) -> None:
        """M3: from the poll's 409 to the answer; `status` stays ok. The line
        goes when Telegram has not said it for CONFLICT_SHOWN."""
        _switch(monkeypatch)
        assert "warnings" not in await _health(client, monkeypatch), "M11"
        telegram.refusal = _CONFLICT
        await _poll(_Taker()).once()
        assert (await _health(client, monkeypatch))["warnings"] == [ANOTHER_RECEIVER]
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(InboundCursor).values(
                conflict_at=func.now() - CONFLICT_SHOWN,
            ))
        assert "warnings" not in await _health(client, monkeypatch)

    async def test_the_option_off_says_nothing(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Off, the answer is the one without the option: a mark of a time
        it was on is not read, nor the seam asked for."""
        _switch(monkeypatch, inbound="false")
        monkeypatch.setattr(settings, "inbound_storage_address", _LITERAL)
        await cursor.note_conflict(_BOT_ID)
        body = await _health(client, monkeypatch)
        assert "warnings" not in body
        assert body["seams"]["requires_satisfied"] is True

    @pytest.mark.parametrize(("address", "given"), [(_STORE, True), ("", False)])
    async def test_the_seam_of_the_inbound(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
        address: str, given: bool,
    ) -> None:
        _switch(monkeypatch)
        monkeypatch.setattr(settings, "inbound_storage_address", address)
        body = await _health(client, monkeypatch)
        assert body["seams"]["requires_satisfied"] is given

    def test_the_fixture_is_every_line(self) -> None:
        """What CI hands to the machine's reader is what comms says."""
        assert _LINES == [NO_TELEGRAM, ANOTHER_RECEIVER]

    @pytest.mark.parametrize("lines", [
        ["x"] * 11, ["x" * 301], [""], ["  "], ["a\nb"], [5],
    ], ids=["many", "long", "empty", "blank", "newline", "type"])
    async def test_lines_not_in_the_form_are_left_out(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
        lines: list[Any],
    ) -> None:
        main_module.report.reset_turns()

        async def said() -> list[Any]:
            return lines

        monkeypatch.setattr(main_module, "inbound_warnings", said)
        with capture_logs() as logs:
            for _ in range(2):
                assert "warnings" not in await _health(client, monkeypatch)
        events = [e["event"] for e in logs]
        assert events.count("health_warnings_refused") == 1

    async def test_the_most_goes(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        most = ["x" * report_module.WARNING_LONGEST] * report_module.WARNINGS_MOST

        async def said() -> list[str]:
            return most

        monkeypatch.setattr(main_module, "inbound_warnings", said)
        assert (await _health(client, monkeypatch))["warnings"] == most

    async def test_a_database_that_does_not_answer_them(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        main_module.report.reset_turns()
        _switch(monkeypatch)

        async def silent(*args: Any) -> bool:
            await asyncio.sleep(30)
            return True

        monkeypatch.setattr(report_module, "CHECK_TIMEOUT_S", 0.5)
        monkeypatch.setattr(inbound_warnings_module, "in_conflict", silent)
        assert "warnings" not in await _health(client, monkeypatch)
