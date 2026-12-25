"""TI-2: what people send the bot -- the events, the bad update, the feed,
its hints, how long it is kept.

Telegram is the Bot API server of tests/test_telegram_inbound.py on this
host; the updates come through the poll, as they do on a box.

Mutations (each red here): the cursor moved on a passing failure (M1); the
poll stopped by a bad update (M2); a failure of the database that is not of
the data counted as the update's (M3); the limit blind to `other` (M4); the
limit by our clock (M5); the text in the log (M6); the file's reference gone
with the text (M7); the forgetting blind to the events (M8), to the files
(M9); the feed's lock gone (M10); an old cursor taken (M11); the debt deleted
before the XADD (M12); a GIF a file (M13); the recipient fixed at the intake
(M14); the forgetting of one of two with one telegram_id (M15), the two
forgotten at once, each left to the other (M16). Not killed: the hour between
the two times -- a choice; its sign is held.
"""

import asyncio
import json
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from fakeredis import FakeServer
from fakeredis import aioredis as fakeaioredis
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

import app.consumer as entrypoint
from app.api.paging import FeedCursor, encode_feed_cursor
from app.core.config import settings
from app.core.database import get_session_factory
from app.forgetting import forget_recipient
from app.inbound import events, feed, poll
from app.inbound.cursor import InboundUpdate
from app.inbound.models import InboundEvent, InboundOutbox
from app.main import create_app
from app.telegram.models import InboundFile
from app.transport import inbound_relay
from app.worker import reset_inbound_purge_gate, run_maintenance_pass
from tests.conftest import _SUITE_AUTHORIZATION
from tests.helpers import create_recipient
from tests.test_derive import local_bot_api  # noqa: F401 -- a fixture
from tests.test_telegram_inbound import (  # noqa: F401 -- a fixture among them
    _poll,
    _press,
    _row,
    _switch,
    _Telegram,
    telegram,
)

# A minute's start, by Telegram's clock.
_AT = 1_766_534_400
_PERSON = 5551234
# Never a substring of anything routine.
_SECRET_TEXT = "zq7" + "INBOUNDTEXT"
_SECRET_NAME = "zq7" + "INBOUNDNAME"

_AUDIO = {
    "file_id": "tg-file-1", "file_unique_id": "uniq-1", "duration": 200,
    "performer": "P", "title": "T", "file_name": "a.mp3",
    "mime_type": "audio/mpeg", "file_size": 12345,
}


def _sent(
    update_id: int, *, date: Any = _AT, person: int = _PERSON, **content: Any,
) -> dict[str, Any]:
    sender = {"id": person, "is_bot": False, "first_name": _SECRET_NAME,
              "last_name": "L", "language_code": "ru"}
    return {"update_id": update_id, "message": {
        "message_id": update_id, "date": date, "from": sender,
        "chat": {"id": person, "type": "private"}, **content,
    }}


@pytest.fixture
async def api() -> AsyncIterator[AsyncClient]:
    """comms-app with the option on."""
    app: FastAPI = create_app(frozenset({"telegram_inbound"}))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test",
        headers=_SUITE_AUTHORIZATION,
    ) as client:
        yield client


async def _receive(telegram: _Telegram, *updates: dict[str, Any]) -> None:  # noqa: F811
    telegram.updates = list(updates)
    assert await _poll(events.record_update).once() == 0.0


async def _read(api: AsyncClient, **query: Any) -> dict[str, Any]:
    answer = await api.get("/api/v1/inbound", params=query)
    assert answer.status_code == 200, answer.text
    body: dict[str, Any] = answer.json()
    return body


async def _count(model: Any) -> int:
    async with get_session_factory()() as session:
        return await session.scalar(select(func.count()).select_from(model)) or 0


async def _age(model: Any, age: timedelta) -> None:
    async with get_session_factory()() as session, session.begin():
        await session.execute(update(model).values(received_at=func.now() - age))


# ---------------------------------------------------------------------------
# 1 -- the events
# ---------------------------------------------------------------------------


class TestTheEvents:
    async def test_every_kind_with_its_fields(
        self, telegram: _Telegram, api: AsyncClient,  # noqa: F811
    ) -> None:
        document = {"file_id": "tg-file-2", "file_unique_id": "uniq-2"}
        await _receive(
            telegram,
            _sent(1, text="/start abc_-9"),
            _sent(2, text="/start"),
            _sent(3, text=_SECRET_TEXT),
            _sent(4, audio=_AUDIO, caption=_SECRET_TEXT),
            _sent(5, document=document),
            _sent(6, voice={"file_id": "v", "file_unique_id": "v"}),
        )
        items = (await _read(api))["items"]
        common = {
            "at": "2025-12-24T00:00:00Z", "telegram_id": _PERSON,
            "recipient_id": None, "name": f"{_SECRET_NAME} L", "language": "ru",
        }
        references = [item.pop("file") for item in items if item["kind"] == "file"]
        assert len({UUID(item.pop("event_id")) for item in items}) == 6
        assert items == [
            {**common, "kind": "start", "code": "abc_-9"},
            {**common, "kind": "start", "code": None},
            {**common, "kind": "text", "text": _SECRET_TEXT},
            {**common, "kind": "file", "file_unique": "uniq-1", "as": "audio",
             "size": 12345, "mime_type": "audio/mpeg", "file_name": "a.mp3",
             "title": "T", "performer": "P", "duration": 200,
             "caption": _SECRET_TEXT},
            {**common, "kind": "file", "file_unique": "uniq-2", "as": "document",
             "size": None, "mime_type": None, "file_name": None, "title": None,
             "performer": None, "duration": None, "caption": None},
            {**common, "kind": "other"},
        ]
        async with get_session_factory()() as session:
            kept = await session.get(InboundFile, UUID(references[0]))
        assert kept is not None
        assert (kept.file_id, kept.sent_as, kept.telegram_id, kept.mime_type,
                kept.size) == ("tg-file-1", "audio", _PERSON, "audio/mpeg", 12345)
        assert "tg-file-1" not in references, "the reference is comms' own"

    @pytest.mark.parametrize(("content", "kind", "own"), [
        ({"text": "/start@comms_unit_bot abc"}, "start", {"code": "abc"}),
        ({"text": "/start two words"}, "text", {"text": "/start two words"}),
        ({"text": "/start " + "a" * 65}, "text", {"text": "/start " + "a" * 65}),
        ({"text": "/started"}, "text", {"text": "/started"}),
        ({"text": "say /start"}, "text", {"text": "say /start"}),
        ({"text": "a\x00b\ud800"}, "text", {"text": "a\ufffdb\ufffd"}),
        ({"photo": [{"file_id": "p"}]}, "other", {}),
        ({"sticker": {}}, "other", {}),
        # Telegram gives a GIF a `document` too. M13.
        ({"animation": {}, "document": _AUDIO}, "other", {}),
    ])
    def test_the_kind_is_the_form(
        self, content: dict[str, Any], kind: str, own: dict[str, Any],
    ) -> None:
        found = events.read_message(_sent(1, **content)["message"])
        assert found.kind == kind
        assert found.payload == {
            "name": f"{_SECRET_NAME} L", "language": "ru", **own,
        }
        assert found.file is None

    def test_what_a_person_did_not_give(self) -> None:
        message = _sent(1, text="x")["message"]
        message["from"] = {"id": _PERSON, "first_name": "A"}
        assert events.read_message(message).payload == {
            "name": "A", "language": None, "text": "x",
        }

    async def test_a_strangers_press_and_a_group_leave_no_event(
        self, telegram: _Telegram,  # noqa: F811
    ) -> None:
        """No press was an event until TI-4; now one of a message comms sent
        is (tests/test_telegram_buttons.py), and this one is of none."""
        group = _sent(2, text="x")
        group["message"]["chat"]["type"] = "group"
        await _receive(telegram, _press(1), group)
        assert await _count(InboundEvent) == 0
        row = await _row()
        assert row is not None and row.next_offset == 3


class TestTheLimit:
    async def test_the_31st_of_a_minute(
        self, telegram: _Telegram,  # noqa: F811
    ) -> None:
        """`other` counted as every kind (M4); one line for the window; the
        next minute and another person are their own."""
        flood = [_sent(n, voice={}, date=_AT + n) for n in range(1, 31)]
        with capture_logs() as logs:
            await _receive(
                telegram, *flood,
                _sent(31, text="31", date=_AT + 40),
                _sent(32, voice={}, date=_AT + 59),
                _sent(33, text="33", date=_AT + 50, person=_PERSON + 1),
                _sent(34, text="34", date=_AT + 60),
            )
        async with get_session_factory()() as session:
            texts = [
                payload.get("text") for payload in await session.scalars(
                    select(InboundEvent.payload).order_by(InboundEvent.id),
                )
            ]
        assert len(texts) == 32 and texts[30:] == ["33", "34"]
        said = [e for e in logs if e["event"] == "telegram_inbound_limited"]
        assert len(said) == 1 and str(_PERSON) not in str(said)

    async def test_an_hour_of_messages_at_once_is_no_flood(
        self, telegram: _Telegram,  # noqa: F811
    ) -> None:
        """M5: comms was down; the window is Telegram's minute."""
        await _receive(
            telegram, *(_sent(n, text="x", date=_AT + 60 * n) for n in range(1, 61)),
        )
        assert await _count(InboundEvent) == 60


# ---------------------------------------------------------------------------
# 2 -- the bad update and the passing failure
# ---------------------------------------------------------------------------


class TestTheBadUpdate:
    @pytest.mark.parametrize(("broken", "says"), [
        (_sent(1, text="x", date=None), "date is missing"),
        (_sent(1, text="x", date=10**17), "date is out of range"),
        (_sent(1, text="x", person=2**70), "id is not a number of its range"),
        (_sent(1, text={"a": _SECRET_TEXT}), "text is not a string"),
        (_sent(1, audio={"file_id": "x"}), "file_unique_id is missing"),
        ({"update_id": 1, "message": {"chat": {"type": "private"}}},
         "from is not an object"),
    ])
    async def test_one_that_cannot_be_read_is_dropped_at_once(
        self, telegram: _Telegram, broken: dict[str, Any], says: str,  # noqa: F811
    ) -> None:
        """M2. The next one is taken in the same pass."""
        with capture_logs() as logs:
            await _receive(telegram, broken, _sent(2, text="next"))
        (line,) = [e for e in logs if e["event"] == "telegram_inbound_dropped"]
        assert line["reason"] == f"unreadable: {says}"
        assert (line["update_id"], line["kind"], line["log_level"]) == (
            1, "message", "error",
        )
        assert _SECRET_TEXT not in str(logs) and _SECRET_NAME not in str(logs)
        assert await _count(InboundEvent) == 1
        row = await _row()
        assert row is not None and row.next_offset == 3

    async def test_one_the_database_refuses_is_dropped_at_once(
        self, telegram: _Telegram,  # noqa: F811
    ) -> None:
        async def refused(session: AsyncSession, found: InboundUpdate) -> None:
            if found.update_id == 1:
                await session.execute(text("SELECT 'x'::text::int"))
            await events.record_update(session, found)

        telegram.updates = [_sent(1, text="x"), _sent(2, text="next")]
        with capture_logs() as logs:
            assert await _poll(refused).once() == 0.0
        (line,) = [e for e in logs if e["event"] == "telegram_inbound_dropped"]
        assert line["reason"] == "refused by the database"
        assert await _count(InboundEvent) == 1

    @pytest.mark.parametrize("where", ["handler", "form"])
    async def test_one_the_code_always_fails_on(
        self, telegram: _Telegram, where: str,  # noqa: F811
    ) -> None:
        """The stall of TI-1: tried, tried again, dropped -- the next taken."""
        async def fails(session: AsyncSession, found: InboundUpdate) -> None:
            if found.update_id == 1:
                raise RuntimeError(_SECRET_TEXT)
            await events.record_update(session, found)

        first = _sent(1, text="x")
        if where == "form":
            first["message"] = {"chat": "no object"}
        telegram.updates = [first, _sent(2, text="next")]
        running = _poll(fails)
        with capture_logs() as logs:
            pauses = [await running.once() for _ in range(poll.TRIES)]
        assert pauses == [1.0, 2.0, 0.0]
        (line,) = [e for e in logs if e["event"] == "telegram_inbound_dropped"]
        assert line["reason"] == f"failed {poll.TRIES} times"
        assert _SECRET_TEXT not in str(logs)
        assert await _count(InboundEvent) == 1

    @pytest.mark.parametrize("statement", [
        "SELECT * FROM no_such_table", "SELECT pg_terminate_backend(pg_backend_pid())",
    ], ids=["not-transient", "connection-gone"])
    async def test_a_failure_of_comms_loses_nothing(
        self, telegram: _Telegram, statement: str,  # noqa: F811
    ) -> None:
        """M1, M3: whatever the database fails with but the data, however
        long: the cursor stays, and the update is taken when it passes."""
        broken = True

        async def failing(session: AsyncSession, found: InboundUpdate) -> None:
            if broken:
                await session.execute(text(statement))
            await events.record_update(session, found)

        telegram.updates = [_sent(1, text="x"), _sent(2, text="y")]
        running = _poll(failing)
        with capture_logs() as logs:
            for _ in range(poll.TRIES + 3):
                assert await running.once() > 0
        assert await _row() is None
        assert [e["event"] for e in logs] == ["telegram_inbound_stopped"]
        broken = False
        assert await running.once() == 0.0
        assert await _count(InboundEvent) == 2


async def test_nothing_a_person_wrote_is_in_the_log(
    telegram: _Telegram,  # noqa: F811
) -> None:
    """M6: the ordinary way."""
    with capture_logs() as logs:
        await _receive(
            telegram, _sent(1, text=_SECRET_TEXT),
            _sent(2, audio={**_AUDIO, "title": _SECRET_TEXT}),
        )
    assert logs, "the pair: something was said"
    assert _SECRET_TEXT not in str(logs) and _SECRET_NAME not in str(logs)


# ---------------------------------------------------------------------------
# 3 -- the feed and its hints
# ---------------------------------------------------------------------------


def _texts(page: dict[str, Any]) -> list[str]:
    return [item["text"] for item in page["items"]]


class TestTheFeed:
    async def test_by_pages_in_the_order_they_came(
        self, telegram: _Telegram, api: AsyncClient,  # noqa: F811
    ) -> None:
        """A product that was away an hour reads on from its cursor. The
        order is the coming's, not Telegram's clock's."""
        first = await _read(api)
        assert first["items"] == [] and first["next_cursor"]
        await _receive(telegram, *(
            _sent(n, text=str(n), date=_AT + 60 * (9 - n)) for n in range(1, 6)
        ))
        page = await _read(api, limit=2, cursor=first["next_cursor"])
        assert _texts(page) == ["1", "2"]
        assert _texts(await _read(
            api, limit=2, cursor=first["next_cursor"],
        )) == ["1", "2"], "the same cursor, the same events"
        page = await _read(api, limit=2, cursor=page["next_cursor"])
        assert _texts(page) == ["3", "4"]
        page = await _read(api, limit=2, cursor=page["next_cursor"])
        assert _texts(page) == ["5"]
        page = await _read(api, cursor=page["next_cursor"])
        assert page["items"] == []
        telegram.updates.append(_sent(6, text="6"))
        await _poll(events.record_update).once()
        assert _texts(await _read(api, cursor=page["next_cursor"])) == ["6"]

    async def test_the_cursors_time(self, api: AsyncClient) -> None:
        """M11. Refused before the purge can overtake it."""
        assert feed.CURSOR_KEPT < feed.EVENT_KEPT
        now = datetime.now(UTC)

        async def answer(age: timedelta) -> Any:
            cursor = encode_feed_cursor(FeedCursor(0, now - age))
            return await api.get("/api/v1/inbound", params={"cursor": cursor})

        minute = timedelta(minutes=1)
        assert (await answer(feed.CURSOR_KEPT - minute)).status_code == 200
        late = await answer(feed.CURSOR_KEPT + minute)
        assert late.status_code == 410
        assert late.json()["error"]["class"] == "cursor_expired"
        ahead = await answer(-timedelta(hours=1))
        assert ahead.status_code == 422

    @pytest.mark.parametrize("cursor", [
        "x", "c2VxOjE=", encode_feed_cursor(FeedCursor(2**63, datetime.now(UTC))),
    ], ids=["garbage", "of-another-listing", "past-bigint"])
    async def test_a_cursor_comms_did_not_give(
        self, api: AsyncClient, cursor: str,
    ) -> None:
        answer = await api.get("/api/v1/inbound", params={"cursor": cursor})
        assert answer.status_code == 422
        assert answer.json()["error"]["class"] == "validation"

    async def test_a_writer_waits_for_the_one_before(self) -> None:
        """M10: an event numbered first and committed last would be stepped
        over by a cursor. The second writer waits for the first's commit --
        and an open transaction of anything else holds the feed back not at
        all."""
        at = datetime.fromtimestamp(_AT, UTC)
        factory = get_session_factory()

        async def add(session: AsyncSession, name: str) -> None:
            await feed.add_event(
                session, kind="text", at=at, telegram_id=1, payload={"n": name},
            )

        async def second() -> None:
            async with factory() as session, session.begin():
                await add(session, "second")

        waits = text(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
            " AND wait_event = 'advisory' AND datname = current_database()"
        )
        async with factory() as idle, factory() as one, factory() as reader:
            await idle.execute(text("SELECT pg_current_xact_id()"))
            await add(one, "first")
            other = asyncio.create_task(second())
            for _ in range(100):
                waiting = await reader.scalar(waits)
                await reader.rollback()
                if waiting or other.done():
                    break
                await asyncio.sleep(0.05)
            assert waiting == 1 and not other.done()
            page = await feed.list_events(reader, limit=9, position=0, read_at=None)
            assert page.events == [] and page.position == 0
            await reader.rollback()
            await one.commit()
            await other
            page = await feed.list_events(reader, limit=9, position=0, read_at=None)
        assert [e.payload["n"] for e in page.events] == ["first", "second"]

    async def test_who_the_person_is_at_the_read(
        self, telegram: _Telegram, api: AsyncClient,  # noqa: F811
    ) -> None:
        """M14: created after their /start -- known all the same; two with
        one telegram_id -- nobody."""
        async def known() -> str | None:
            (item,) = (await _read(api))["items"]
            found: str | None = item["recipient_id"]
            return found

        await _receive(telegram, _sent(1, text="/start"))
        assert await known() is None
        async with get_session_factory()() as session:
            person = await create_recipient(session, telegram_id=_PERSON)
            await create_recipient(session, telegram_id=_PERSON + 1)
            await session.commit()
        assert await known() == str(person.id)
        async with get_session_factory()() as session:
            await create_recipient(session, telegram_id=_PERSON)
            await session.commit()
        assert await known() is None


@pytest.fixture
def server() -> FakeServer:
    return FakeServer()


@pytest.fixture
def redis(server: FakeServer) -> Any:
    return fakeaioredis.FakeRedis(server=server, decode_responses=True)


@pytest.fixture
def _streams(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(settings, "comms_events_stream", "comms:events")
    yield


@pytest.mark.usefixtures("_streams")
class TestTheHints:
    async def test_one_entry_per_event_of_the_contracts_form(
        self, telegram: _Telegram, redis: Any,  # noqa: F811
    ) -> None:
        await _receive(telegram, _sent(1, text=_SECRET_TEXT), _sent(2, voice={}))
        assert await inbound_relay.relay_once(redis) == 2
        entries = [fields for _, fields in await redis.xrange("comms:events:inbound")]
        assert entries == [{"v": "1"}] * 2
        contract = json.loads(
            (Path(__file__).parents[1] / "deploy" / "contract"
             / "inbound-push.schema.json").read_text(encoding="utf-8"),
        )
        assert set(entries[0]) == set(contract["required"])
        assert await redis.keys("*") == ["comms:events:inbound"]
        assert await inbound_relay.relay_once(redis) == 0
        assert await _count(InboundOutbox) == 0

    async def test_redis_away_owes_still(
        self, telegram: _Telegram, redis: Any, server: FakeServer,  # noqa: F811
    ) -> None:
        """M12."""
        await _receive(telegram, _sent(1, text="x"))
        server.connected = False
        with pytest.raises(RedisConnectionError):
            await inbound_relay.relay_once(redis)
        assert await _count(InboundOutbox) == 1
        server.connected = True
        assert await inbound_relay.relay_once(redis) == 1

    @pytest.mark.parametrize("on", [True, False])
    async def test_the_consumer_runs_it_with_the_option(
        self, monkeypatch: pytest.MonkeyPatch, on: bool,
    ) -> None:
        started: list[str] = []

        class _OverError(Exception):
            pass

        async def consumer() -> None:
            await asyncio.sleep(0.05)
            raise _OverError

        async def hints() -> None:
            started.append("hints")
            await asyncio.sleep(3600)

        _switch(monkeypatch, inbound="true" if on else "false")
        with (
            patch.object(entrypoint, "run_consumer_loop", consumer),
            patch.object(entrypoint, "run_push_relay_loop", hints_of(started)),
            patch.object(entrypoint, "run_inbound_relay_loop", hints),
            pytest.raises(_OverError),
        ):
            await entrypoint._main()
        assert started == (["push", "hints"] if on else ["push"])


def hints_of(started: list[str]) -> Any:
    async def push() -> None:
        started.append("push")
        await asyncio.sleep(3600)

    return push


# ---------------------------------------------------------------------------
# 4 -- how long it is kept, and the forgetting
# ---------------------------------------------------------------------------


class TestHowLong:
    async def test_the_event_7_days_the_file_30(
        self, telegram: _Telegram,  # noqa: F811
    ) -> None:
        """M7. By the worker's pass, the option off."""
        async def purge() -> tuple[int, int]:
            reset_inbound_purge_gate()
            await run_maintenance_pass()
            return await _count(InboundEvent), await _count(InboundFile)

        assert settings.telegram_inbound_enabled == "false", "the pair: it is off"
        await _receive(telegram, _sent(1, audio=_AUDIO))
        minute = timedelta(minutes=1)
        for model in (InboundEvent, InboundFile):
            await _age(model, timedelta(days=7) - minute)
        assert await purge() == (1, 1)
        for model in (InboundEvent, InboundFile):
            await _age(model, timedelta(days=7) + minute)
        assert await purge() == (0, 1)
        await _age(InboundFile, timedelta(days=30) + minute)
        assert await purge() == (0, 0)
        assert await _count(InboundOutbox) == 0

    async def test_forgotten_with_the_person(
        self, telegram: _Telegram, client: AsyncClient,  # noqa: F811
    ) -> None:
        """M8, M9: by DELETE of the recipient; another person's stay."""
        async with get_session_factory()() as session:
            person = await create_recipient(session, telegram_id=_PERSON)
            await session.commit()
        await _receive(
            telegram, _sent(1, audio=_AUDIO), _sent(2, text="x"),
            _sent(3, audio=_AUDIO, person=_PERSON + 1),
        )
        answer = await client.request(
            "DELETE", f"/api/v1/recipients/{person.id}", json={"version": 10**6},
        )
        assert answer.status_code == 200, answer.text
        for model in (InboundEvent, InboundFile):
            async with get_session_factory()() as session:
                left = (await session.scalars(select(model.telegram_id))).all()
            assert left == [_PERSON + 1]

    async def test_a_deletion_of_anyone_else_takes_nothing_along(
        self, telegram: _Telegram,  # noqa: F811
    ) -> None:
        await _receive(telegram, _sent(1, text="x"))
        async with get_session_factory()() as session:
            person = await create_recipient(session)  # an id of their own
            assert await forget_recipient(
                session, recipient_id=person.id, version=10**6,
            )
            assert await forget_recipient(
                session, recipient_id=uuid4(), version=1,  # never heard of
            )
            await session.commit()
        assert await _count(InboundEvent) == 1

    @pytest.mark.parametrize("active", [True, False])
    async def test_of_two_with_one_telegram_id(
        self, telegram: _Telegram, client: AsyncClient, active: bool,  # noqa: F811
    ) -> None:
        """M15: one forgotten, all of it stays for the other -- active or
        not; the other too, it goes."""
        async with get_session_factory()() as session:
            first = await create_recipient(session, telegram_id=_PERSON)
            other = await create_recipient(
                session, telegram_id=_PERSON, active=active,
            )
            await session.commit()
        await _receive(telegram, _sent(1, audio=_AUDIO), _sent(2, text="x"))
        for person, version, left in (
            (first, 10**6, (2, 1)),
            (first, 10**6, (2, 1)),  # forgotten twice is forgotten once
            (other, 10**6, (0, 0)),
        ):
            answer = await client.request(
                "DELETE", f"/api/v1/recipients/{person.id}",
                json={"version": version},
            )
            assert answer.status_code == 200, answer.text
            assert (await _count(InboundEvent), await _count(InboundFile)) == left

    async def test_two_with_one_telegram_id_forgotten_at_once(
        self, telegram: _Telegram,  # noqa: F811
    ) -> None:
        """M16: two real sessions. The second waits for the first and finds
        nobody left -- else each would leave it to the other, for good."""
        async with get_session_factory()() as session:
            first = await create_recipient(session, telegram_id=_PERSON)
            other = await create_recipient(session, telegram_id=_PERSON)
            await session.commit()
        await _receive(telegram, _sent(1, audio=_AUDIO))
        factory = get_session_factory()

        async def forget() -> None:
            async with factory() as session, session.begin():
                assert await forget_recipient(
                    session, recipient_id=other.id, version=10**6,
                )

        async with factory() as forgetting:
            assert await forget_recipient(
                forgetting, recipient_id=first.id, version=10**6,
            )
            second = asyncio.create_task(forget())
            async with factory() as observer:
                for _ in range(100):
                    waits = await observer.scalar(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE"
                        " wait_event_type = 'Lock' AND datname = current_database()"
                    ))
                    await observer.rollback()
                    if waits or second.done():
                        break
                    await asyncio.sleep(0.02)
            assert waits == 1 and not second.done(), "the two were at once"
            await forgetting.commit()
        await asyncio.wait_for(second, 10)
        assert await _count(InboundEvent) == await _count(InboundFile) == 0
