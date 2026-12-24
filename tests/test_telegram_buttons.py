"""TI-4: the buttons of a Telegram message -- sent, pressed, pressed once.

Telegram is the Bot API server of tests/test_telegram_inbound.py on this
host, here with messages of its own numbers; a request comes as the stream
hands it over, a press through the poll.

Mutations (each red here): `data` cut instead of refused (M1); its 64 counted
in characters (M2); a press not checked (M3), or checked against any message
of the person (M4); `pressed_at IS NULL` gone from the UPDATE (M5); the
removal owed in a transaction after the press's (M6), or in memory (M7); a
press outside the limit (M8); the limit asked after `one_shot` (M9); the
message kept by the attempt's session (M10); the forgetting blind to the
messages (M11); the label escaped as HTML (M12); the link the first row
(M13); a press that is no event left unanswered (M14); a removal refused for
now taken as done (M15); the time of the message pressed taken for the
press's (M16). Not killed: the order of the two inserts inside the one
transaction -- nothing outside it can see it.
"""

import asyncio
import json
from collections.abc import AsyncIterator, Iterator
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from aiohttp import web
from httpx import AsyncClient
from sqlalchemy import func, select, text, update
from structlog.testing import capture_logs

from app import worker
from app.core.config import settings
from app.core.database import get_session_factory
from app.engine.constants import DeliveryStatus, NotificationStatus
from app.engine.formatters import TelegramFormatter
from app.engine.models import Notification, NotificationDelivery
from app.engine.processor import (
    cleanup_terminal_notifications,
    process_pending_notifications,
)
from app.engine.service import intake_outcomes_for
from app.inbound import events, poll
from app.inbound.cursor import InboundUpdate
from app.inbound.models import InboundEvent
from app.profile.registry import registry
from app.telegram import changes, messages
from app.telegram.models import TelegramMessage, TelegramMessageChange
from app.transport.events import parse_event
from app.transport.handlers import HandleResult, handle_event
from tests.helpers import create_recipient
from tests.test_derive import local_bot_api  # noqa: F401 -- a fixture
from tests.test_inbound_events import api  # noqa: F401 -- a fixture
from tests.test_lanes import _fast_loops, _stop
from tests.test_telegram_inbound import (
    _BOT_ID,
    _poll,
    _refused,
    _serving,
    _switch,
    _Telegram,
)

_PERSON = 7_770_001
_NAME = "zq7" + "PRESSNAME"
_DATA = "zq7" + "PRESSDATA"


# ---------------------------------------------------------------------------
# Telegram, a request, a press
# ---------------------------------------------------------------------------


class _Messenger(_Telegram):
    """The Bot API with messages: each sent has a number of its own."""

    def __init__(self) -> None:
        super().__init__()
        self.sent: list[dict[str, str]] = []
        self.answered: list[str] = []
        self.edited: list[dict[str, str]] = []
        self.answer_refusal: tuple[int, str] | None = None
        self.edit_refusal: tuple[int, str] | None = None
        # The edits of the text or the caption: (method, form); a refusal of
        # them; an event that holds their answers back (TI-5).
        self.changed: list[tuple[str, dict[str, str]]] = []
        self.change_refusal: tuple[int, str] | None = None
        self.held: asyncio.Event | None = None
        # A refusal of a message with a file.
        self.file_refusal: tuple[int, str] | None = None

    async def answer(self, request: web.Request) -> web.StreamResponse:
        method = request.path.rsplit("/", 1)[1]
        if method == "getUpdates":
            return await super().answer(request)
        form = {k: str(v) for k, v in (await request.post()).items()}
        self.other.append(method)
        refusal, result = None, None
        if method in ("sendMessage", "sendAudio", "sendDocument"):
            self.sent.append({**form, "method": method})
            refusal = None if method == "sendMessage" else self.file_refusal
            result = {"message_id": 100 + len(self.sent), "date": 1,
                      "chat": {"id": int(form["chat_id"]), "type": "private"}}
        elif method == "answerCallbackQuery":
            self.answered.append(form["callback_query_id"])
            refusal, result = self.answer_refusal, True
        elif method == "editMessageReplyMarkup":
            self.edited.append(form)
            refusal, result = self.edit_refusal, True
        elif method in ("editMessageText", "editMessageCaption"):
            self.changed.append((method, form))
            if self.held is not None:
                await self.held.wait()
            refusal, result = self.change_refusal, True
        if refusal is not None:
            return web.Response(status=refusal[0], text=refusal[1])
        return web.json_response({"ok": True, "result": result})

    def keyboard(self, sent: int = -1) -> list[list[dict[str, str]]]:
        rows: list[list[dict[str, str]]] = json.loads(
            self.sent[sent]["reply_markup"],
        )["inline_keyboard"]
        return rows


@pytest.fixture
async def telegram(
    local_bot_api: None, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
) -> AsyncIterator[_Messenger]:
    """The option on, and every bot of the worker pointed at one Telegram."""
    _switch(monkeypatch)
    served = _Messenger()
    async with _serving(served) as bot:
        monkeypatch.setattr(poll, "_own_bot", bot)
        monkeypatch.setattr(changes, "_own_bot", bot)
        channel = TelegramFormatter(bot(), settings.telegram_bot_url)
        with patch("app.engine.service.get_formatter", return_value=channel):
            yield served


def _button(name: str, data: str) -> dict[str, str]:
    return {"name": name, "data": data}


def _block(*data: str, one_shot: bool = False) -> dict[str, Any]:
    return {"buttons": [[_button("b", each) for each in data]], "one_shot": one_shot}


async def _person(telegram_id: int = _PERSON, locale: str = "en") -> UUID:
    async with get_session_factory()() as session, session.begin():
        person = await create_recipient(
            session, telegram_id=telegram_id, locale=locale,
        )
        return person.id


async def _ask(person: UUID | None, **fields: Any) -> tuple[HandleResult, str]:
    """A request as the stream brings it; its answer and its key."""
    key = f"key-{uuid4().hex}"
    data = {
        "v": 1, "idempotency_key": key, "type": "unit_event",
        "target_type": "user", "target_value": str(person or uuid4()),
        "title": "T", "body": "B", "action_data": {"extra": "x"}, **fields,
    }
    async with get_session_factory()() as session, session.begin():
        entry = {"event": "notification_request", "data": json.dumps(data)}
        return await handle_event(session, parse_event(entry)), key


async def _send(person: UUID, **fields: Any) -> TelegramMessage:
    """The message sent by a request, as comms remembers it."""
    result, key = await _ask(person, **fields)
    assert result is HandleResult.PROCESSED
    await process_pending_notifications()
    async with get_session_factory()() as session:
        message = await session.scalar(
            select(TelegramMessage)
            .join(Notification, Notification.id == TelegramMessage.notification_id)
            .where(Notification.idempotency_key == key)
        )
    assert message is not None
    return message


_updates = iter(range(1, 10**6))


def _pressed(
    message: TelegramMessage | int, data: str | None, *, person: int = _PERSON,
    date: int = 0,
) -> dict[str, Any]:
    """An update of a press; `message` -- one of comms, or a number."""
    number = message if isinstance(message, int) else message.message_id
    update_id = next(_updates)
    body: dict[str, Any] = {
        "id": f"q{update_id}",
        "from": {"id": person, "is_bot": False, "first_name": _NAME,
                 "language_code": "ru"},
        "chat_instance": "1",
        "message": {"message_id": number, "date": date,
                    "chat": {"id": person, "type": "private"}},
    }
    if data is None:
        body["game_short_name"] = "game"
    else:
        body["data"] = data
    return {"update_id": update_id, "callback_query": body}


async def _receive(telegram: _Messenger, *updates: dict[str, Any]) -> None:
    """The poll takes them, and every answer to a press is out."""
    telegram.updates = list(updates)
    taking = _poll(events.record_update)
    assert await taking.once() == 0.0
    await asyncio.gather(*taking._answers)


async def _presses() -> list[InboundEvent]:
    async with get_session_factory()() as session:
        return list(await session.scalars(
            select(InboundEvent).where(InboundEvent.kind == "press")
            .order_by(InboundEvent.id)
        ))


async def _count(model: Any) -> int:
    async with get_session_factory()() as session:
        return await session.scalar(select(func.count()).select_from(model)) or 0


async def _comes_to(model: Any, count: int) -> bool:
    for _ in range(500):
        if await _count(model) == count:
            return True
        await asyncio.sleep(0.02)
    return False


async def _now() -> datetime:
    async with get_session_factory()() as session:
        now: datetime = (
            await session.execute(select(func.clock_timestamp()))
        ).scalar_one()
    return now


async def _kept(ref: UUID) -> TelegramMessage | None:
    async with get_session_factory()() as session:
        return await session.get(TelegramMessage, ref)


# ---------------------------------------------------------------------------
# 1 -- the buttons
# ---------------------------------------------------------------------------


@pytest.fixture
def labels() -> Iterator[None]:
    registry.register_templates("en", {"unit_event": {"telegram": {
        "buttons.play": "Play {track}", "buttons.blank": "{empty}",
        "buttons.only_en": "English",
    }}})
    registry.register_templates("ru", {"unit_event": {"telegram": {
        "buttons.play": "Играть: {track}",
    }}})
    yield


class TestTheButtons:
    async def test_the_rows_and_the_link_last(
        self, telegram: _Messenger, labels: None,
    ) -> None:
        """2 + 2 + 1 as given; the label is the sheet's, its variable as it
        is (M12), or the name: no text anywhere, or a blank one. The link is
        the last row (M13)."""
        await _send(await _person(), telegram={"buttons": [
            [_button("play", "d1"), _button("no_text", "d2")],
            [_button("blank", "d3"), _button("only_en", "d4")],
            [_button("play", "d5")],
        ]}, action_data={"extra": "x", "track": "A & <b>", "empty": " ",
                         "action": "open"})
        rows = telegram.keyboard()
        assert [[(b["text"], b.get("callback_data")) for b in row] for row in rows] == [
            [("Play A & <b>", "d1"), ("no_text", "d2")],
            [("blank", "d3"), ("English", "d4")],
            [("Play A & <b>", "d5")],
            [("Open", None)],
        ]
        assert rows[-1][0]["url"].endswith("?startapp=open")

    async def test_the_label_by_the_persons_language(
        self, telegram: _Messenger, labels: None,
    ) -> None:
        """Field by field, as the title: theirs, then the default's."""
        await _send(await _person(locale="ru"), telegram={"buttons": [
            [_button("play", "d1"), _button("only_en", "d2")],
        ]}, action_data={"extra": "x", "track": "T"})
        assert [b["text"] for b in telegram.keyboard()[0]] == [
            "Играть: T", "English",
        ]

    @pytest.mark.parametrize("block", [None, "absent"])
    async def test_without_them_the_message_is_as_before(
        self, telegram: _Messenger, block: str | None,
    ) -> None:
        extra = {} if block == "absent" else {"telegram": None}
        message = await _send(await _person(), **extra)
        assert "reply_markup" not in telegram.sent[0]
        assert message.buttons == [] and message.one_shot is False

    @pytest.mark.parametrize(("block", "said"), [
        (_block(*"abcdefghijklm"), "13 buttons; the limit is 12"),
        ({"buttons": [[_button("b", "d")] * 7, [_button("b", "d")] * 6]},
         "13 buttons; the limit is 12"),
        (_block(_DATA + "x" * (65 - len(_DATA))), "exceeds 64 bytes"),  # M1
        (_block("я" * 33), "exceeds 64 bytes"),  # M2: 33 characters
        (_block(""), "data must be a non-empty string"),
        ({"buttons": [[{"name": "b"}]]}, "data must be a non-empty string"),
        ({"buttons": [[_button("Play", "d")]]}, "[].name must be"),
        ({"buttons": [[_button("b\n", "d")]]}, "[].name must be"),
        ({"buttons": [[_button("b" * 33, "d")]]}, "[].name must be"),
        ({"buttons": [["b"]]}, "must be a JSON object"),
        ({"buttons": [[{**_button("b", "d"), _DATA: 1}]]}, "1 unknown field(s)"),
        ({"buttons": []}, "empty only with telegram.edit_of"),
        ({"buttons": [[]]}, "list of non-empty rows"),
        ({"buttons": [_button("b", "d")]}, "list of non-empty rows"),
        ({"one_shot": True}, "must carry buttons, file or edit_of"),
        ({**_block("d"), "one_shot": 1}, "telegram.one_shot"),
        ({**_block("d"), _DATA: 1}, "1 unknown field(s)"),
        ([], "telegram must be a JSON object"),
    ])
    async def test_a_request_refused_under_its_key(
        self, telegram: _Messenger, block: Any, said: str,
    ) -> None:
        """No job, and nothing of the value in the reason."""
        result, key = await _ask(None, telegram=block)
        assert result is HandleResult.REJECTED
        async with get_session_factory()() as session:
            (outcome,) = await intake_outcomes_for(session, key)
        assert said in outcome.reason
        assert _DATA not in outcome.reason and "я" not in outcome.reason
        assert await _count(Notification) == 0

    async def test_the_most_is_taken(self, telegram: _Messenger) -> None:
        """The pair: 12 buttons, 64 bytes, a name of 32."""
        data = ["я" * 32, *"abcdefghijk"]
        rows = [[_button("b" * 32, each)] for each in data]
        message = await _send(await _person(), telegram={"buttons": rows})
        assert message.buttons == data
        assert [row[0]["callback_data"] for row in telegram.keyboard()] == data

    @pytest.mark.parametrize(("type_", "inbound", "said"), [
        ("unit_event_email", "true", "has no telegram channel"),
        ("unit_event", "false", "telegram_inbound is off"),
    ])
    async def test_where_no_press_could_come(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,
        type_: str, inbound: str, said: str,
    ) -> None:
        monkeypatch.setattr(settings, "telegram_inbound_enabled", inbound)
        result, key = await _ask(None, type=type_, telegram=_block("d"))
        assert result is HandleResult.REJECTED
        async with get_session_factory()() as session:
            (outcome,) = await intake_outcomes_for(session, key)
        assert said in outcome.reason
        result, _ = await _ask(await _person(), type=type_)
        assert result is HandleResult.PROCESSED, "the pair: without the buttons"


# ---------------------------------------------------------------------------
# 2 -- the message remembered
# ---------------------------------------------------------------------------


class TestTheMessage:
    async def test_remembered_with_its_buttons(self, telegram: _Messenger) -> None:
        person = await _person()
        message = await _send(person, telegram=_block("d1", "d2", one_shot=True))
        assert (message.bot_id, message.chat_id, message.message_id) == (
            _BOT_ID, _PERSON, 101,
        )
        assert message.recipient_id == person
        assert message.buttons == ["d1", "d2"] and message.one_shot is True

    async def test_an_attempt_that_tears_forgets_nothing(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """M10: Telegram has the message, the attempt rolled back; the press
        is genuine, and the next attempt sends nothing twice."""
        person = await _person()
        await _ask(person, telegram=_block("d"))

        async def torn(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("the attempt tears")

        with patch("app.engine.processor.rollup_notification", torn):
            await process_pending_notifications()
        assert await _count(NotificationDelivery) == 0, "rolled back"
        assert await _count(TelegramMessage) == 1
        await _receive(telegram, _pressed(101, "d"))
        assert len(await _presses()) == 1
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(Notification).values(pipeline_retry_at=None),
            )
        await process_pending_notifications()
        async with get_session_factory()() as session:
            statuses = list(await session.scalars(select(NotificationDelivery.status)))
        assert statuses == [DeliveryStatus.SENT]
        assert len(telegram.sent) == 1 and await _count(TelegramMessage) == 1

    async def test_as_long_as_the_job(self, telegram: _Messenger) -> None:
        """With the job goes the message, and a removal still owed; a press
        after that is a stranger's. Another job's message stays."""
        person = await _person()
        old = await _send(person, telegram=_block("d", one_shot=True))
        new = await _send(person, telegram=_block("d"))
        await _receive(telegram, _pressed(old, "d"))
        assert await _count(TelegramMessageChange) == 1
        async with get_session_factory()() as session, session.begin():
            await session.execute(text(
                "UPDATE notifications SET created_at = now() - interval '91 days', "
                "scheduled_at = now() - interval '91 days' WHERE id = :id"
            ), {"id": old.notification_id})
            await session.execute(text("DELETE FROM push_outbox"))
        await cleanup_terminal_notifications()
        assert await _kept(old.ref) is None and await _kept(new.ref) is not None
        assert await _count(TelegramMessageChange) == 0
        await _receive(telegram, _pressed(old, "d"))
        assert len(await _presses()) == 1

    async def test_forgotten_with_the_person(
        self, telegram: _Messenger, client: AsyncClient,
    ) -> None:
        """M11; another person's stays."""
        person, other = await _person(), await _person(_PERSON + 1)
        await _send(person, telegram=_block("d"))
        kept = await _send(other, telegram=_block("d"))
        answer = await client.request(
            "DELETE", f"/api/v1/recipients/{person}", json={"version": 10**6},
        )
        assert answer.status_code == 200, answer.text
        async with get_session_factory()() as session:
            left = list(await session.scalars(select(TelegramMessage.ref)))
        assert left == [kept.ref]


# ---------------------------------------------------------------------------
# 3 -- a press
# ---------------------------------------------------------------------------


class TestAPress:
    async def test_the_event(
        self, telegram: _Messenger, api: AsyncClient,  # noqa: F811
    ) -> None:
        """Its time is the database's now (M16): Telegram says 0 for the
        date of an old message."""
        person = await _person()
        message = await _send(person, telegram=_block(_DATA, "other"))
        before = await _now()
        await _receive(telegram, _pressed(message, _DATA, date=0))
        answer = await api.get("/api/v1/inbound")
        assert answer.status_code == 200, answer.text
        (item,) = answer.json()["items"]
        (event,) = await _presses()
        assert before <= event.at < before + timedelta(seconds=30)
        del item["event_id"], item["at"]
        assert item == {
            "kind": "press", "telegram_id": _PERSON, "recipient_id": str(person),
            "name": _NAME, "language": "ru", "data": _DATA,
            "message": str(message.ref),
        }

    async def test_every_press_without_one_shot(self, telegram: _Messenger) -> None:
        message = await _send(await _person(), telegram=_block("d1", "d2"))
        await _receive(telegram, *(_pressed(message, d) for d in ("d1", "d1", "d2")))
        assert [e.payload["data"] for e in await _presses()] == ["d1", "d1", "d2"]
        assert await _count(TelegramMessageChange) == 0

    async def test_a_strangers_is_dropped(self, telegram: _Messenger) -> None:
        """M3, M4: data of no button of this message -- another message's of
        the same person among it --, a message comms did not send, another
        person's chat, a game. Each answered (M14); one line for the minute,
        nothing of the press in it."""
        person = await _person()
        first = await _send(person, telegram=_block("d1"))
        await _send(person, telegram=_block("d2"))
        strangers = [
            _pressed(first, _DATA), _pressed(first, "d2"), _pressed(999, "d1"),
            _pressed(first, "d1", person=_PERSON + 5), _pressed(first, None),
        ]
        events._said_dropped = events._Said()
        with capture_logs() as logs:
            await _receive(telegram, *strangers)
        assert await _presses() == []
        assert sorted(telegram.answered) == sorted(
            u["callback_query"]["id"] for u in strangers
        )
        said = [e for e in logs if e["event"] == "telegram_press_dropped"]
        assert 1 <= len(said) <= 4, "one for a person and a minute"
        assert _DATA not in str(logs) and _NAME not in str(logs)
        assert str(_PERSON) not in str(logs)
        await _receive(telegram, _pressed(first, "d1"))
        assert len(await _presses()) == 1, "the pair: its own"

    async def test_the_limit_does_not_spend_the_one_press(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """M8, M9. The clock is held: the minute does not turn."""
        person = await _person()
        menu = await _send(person, telegram=_block("d"))
        once = await _send(person, telegram=_block("d", one_shot=True))
        now = await _now()
        if now.second > 45:
            await asyncio.sleep(61 - now.second)
        await _receive(
            telegram, *(_pressed(menu, "d") for _ in range(events.PER_MINUTE + 1)),
            _pressed(once, "d"),
        )
        assert len(await _presses()) == events.PER_MINUTE
        assert len(telegram.answered) == events.PER_MINUTE + 2
        kept = await _kept(once.ref)
        assert kept is not None and kept.pressed_at is None
        assert await _count(TelegramMessageChange) == 0
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(InboundEvent).values(
                at=InboundEvent.at - timedelta(minutes=2),
            ))
        await _receive(telegram, _pressed(once, "d"))
        assert (await _presses())[-1].payload["message"] == str(once.ref)

    async def test_an_answer_refused_stops_nothing(
        self, telegram: _Messenger,
    ) -> None:
        message = await _send(await _person(), telegram=_block("d"))
        telegram.answer_refusal = _refused(400, "Bad Request: query is too old")
        with capture_logs() as logs:
            await _receive(telegram, _pressed(message, "d"), _pressed(message, "d"))
        assert len(await _presses()) == 2
        assert [e["event"] for e in logs].count("telegram_press_not_answered") == 2

    async def test_one_that_cannot_be_read_is_dropped_and_answered(
        self, telegram: _Messenger,
    ) -> None:
        bad = _pressed(1, "d")
        bad["callback_query"]["data"] = 5
        with capture_logs() as logs:
            await _receive(telegram, bad)
        (line,) = [e for e in logs if e["event"] == "telegram_inbound_dropped"]
        assert line["kind"] == "callback_query"
        assert telegram.answered == [bad["callback_query"]["id"]]


# ---------------------------------------------------------------------------
# 4 -- one press, and the buttons taken away
# ---------------------------------------------------------------------------


def _found(message: TelegramMessage, data: str) -> InboundUpdate:
    raw = _pressed(message, data)
    return InboundUpdate(
        _BOT_ID, raw["update_id"], "callback_query", raw["callback_query"],
    )


async def _change() -> bool:
    return await changes.change_once(changes._own_bot())


async def _due_now() -> None:
    """The removals' pauses and the messages' leases are over."""
    async with get_session_factory()() as session, session.begin():
        await session.execute(update(TelegramMessage).values(busy_until=None))
        await session.execute(
            update(TelegramMessageChange).values(next_try_at=func.now()),
        )


class TestOnePress:
    async def test_the_first_of_any_button(self, telegram: _Messenger) -> None:
        """The later ones are answered and told to nobody (M14); the buttons
        go, the link too: no keyboard is left."""
        message = await _send(
            await _person(), telegram=_block("d1", "d2", one_shot=True),
            action_data={"extra": "x", "action": "open"},
        )
        await _receive(telegram, *(_pressed(message, d) for d in ("d2", "d1", "d2")))
        assert [e.payload["data"] for e in await _presses()] == ["d2"]
        assert len(telegram.answered) == 3
        assert await _change() is True
        (edited,) = telegram.edited
        assert (edited["chat_id"], edited["message_id"]) == (
            str(_PERSON), str(message.message_id),
        )
        assert "reply_markup" not in edited
        assert await _count(TelegramMessageChange) == 0
        assert await _change() is False and len(telegram.edited) == 1

    async def test_two_at_once(self, telegram: _Messenger) -> None:
        """M5. Two real sessions past the poll's row of the bot: the second
        waits for the message's row and finds it pressed."""
        message = await _send(await _person(), telegram=_block("d", one_shot=True))
        factory = get_session_factory()

        async def second() -> None:
            async with factory() as session, session.begin():
                await session.execute(text("SET LOCAL application_name = 'second'"))
                await events.record_update(session, _found(message, "d"))

        async with factory() as first:
            await events.record_update(first, _found(message, "d"))
            other = asyncio.create_task(second())
            async with factory() as observer:
                for _ in range(500):
                    waits = await observer.scalar(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE "
                        "application_name = 'second' AND wait_event_type = 'Lock'"
                    ))
                    await observer.rollback()
                    if waits:
                        break
                    await asyncio.sleep(0.01)
            assert waits == 1, "the two were at once"
            await first.commit()
        await asyncio.wait_for(other, 5)
        assert len(await _presses()) == 1
        assert await _count(TelegramMessageChange) == 1

    async def test_the_press_and_the_removal_are_one(
        self, telegram: _Messenger,
    ) -> None:
        """M6: no removal owed -- no press in the feed; and the update comes
        again, for both."""
        message = await _send(await _person(), telegram=_block("d", one_shot=True))
        press = _pressed(message, "d")

        def fails(**kwargs: Any) -> None:
            raise RuntimeError("the removal is not written")

        telegram.updates = [press]
        with patch.object(messages, "TelegramMessageChange", fails):
            assert await _poll(events.record_update).once() > 0
        assert await _presses() == []
        kept = await _kept(message.ref)
        assert kept is not None and kept.pressed_at is None
        assert telegram.answered == [], "not taken, not answered"
        await _receive(telegram, press)
        assert len(await _presses()) == 1
        assert await _count(TelegramMessageChange) == 1

    async def test_a_restart_before_the_removal(self, telegram: _Messenger) -> None:
        """M7: the press taken by a process that is gone; and one that died
        with the call on its way -- its lease ends."""
        message = await _send(await _person(), telegram=_block("d", one_shot=True))
        await _receive(telegram, _pressed(message, "d"))
        assert isinstance(await changes._take(_BOT_ID), changes._Due)  # and dies
        assert await _change() is False, "leased"
        async with get_session_factory()() as session:
            lease = (await session.execute(select(
                TelegramMessageChange.next_try_at - func.now(),
            ))).scalar_one()
        assert timedelta(seconds=changes.CLIENT_SECONDS) < lease
        await _due_now()
        task = asyncio.create_task(changes.run_changes(asyncio.Event()))
        try:
            assert await _comes_to(TelegramMessageChange, 0)
        finally:
            await _stop(task)
        assert len(telegram.edited) == 1
        assert await _count(TelegramMessageChange) == 0

    @pytest.mark.parametrize("refusal", [
        _refused(400, "Bad Request: message is not modified: specified new "
                      "message content and reply markup are exactly the same"),
        _refused(400, "Bad Request: message to edit not found"),
        _refused(403, "Forbidden: bot was blocked by the user"),
    ], ids=["not modified", "gone", "blocked"])
    async def test_nothing_left_to_take_away(
        self, telegram: _Messenger, refusal: tuple[int, str],
    ) -> None:
        message = await _send(await _person(), telegram=_block("d", one_shot=True))
        await _receive(telegram, _pressed(message, "d"))
        telegram.edit_refusal = refusal
        with capture_logs() as logs:
            assert await _change() is True
        assert await _count(TelegramMessageChange) == 0
        said = "telegram_buttons_unreachable" in [e["event"] for e in logs]
        assert said is ("not modified" not in refusal[1])

    @pytest.mark.parametrize(("refusal", "pauses"), [
        (_refused(429, "Too Many Requests: retry after 40", retry_after=40), (40, 40)),
        (_refused(500, "Internal Server Error"), (1, 2)),
        (_refused(401, "Unauthorized"), (1, 2)),
        ((200, "<html>"), (1, 2)),
    ], ids=["429", "500", "401", "no json"])
    async def test_a_refusal_that_passes(
        self, telegram: _Messenger, refusal: tuple[int, str],
        pauses: tuple[int, int],
    ) -> None:
        """M15: tried again after its pause, until it is done."""
        message = await _send(await _person(), telegram=_block("d", one_shot=True))
        await _receive(telegram, _pressed(message, "d"))
        telegram.edit_refusal = refusal
        for pause in pauses:
            await _due_now()
            assert await _change() is True
            async with get_session_factory()() as session:
                left = (await session.execute(select(
                    TelegramMessageChange.next_try_at - func.now(),
                ))).scalar_one()
            assert pause - 1 < left.total_seconds() <= pause
        telegram.edit_refusal = None
        await _due_now()
        assert await _change() is True
        assert await _count(TelegramMessageChange) == 0

    async def test_the_whole_worker(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Sent, pressed, answered, the buttons gone -- at once: the press
        wakes the loop, which would look by itself in an hour."""
        monkeypatch.setattr(changes, "IDLE_SECONDS", 3600.0)

        async def idle() -> int:
            return 0

        monkeypatch.setattr(worker, "run_maintenance_pass", idle)
        _, key = await _ask(await _person(), telegram=_block("d", one_shot=True))
        with _fast_loops(monkeypatch):
            task = asyncio.create_task(worker.run_worker_loop())
            try:
                assert await _comes_to(TelegramMessage, 1)
                telegram.updates.append(_pressed(101, "d"))
                assert await _comes_to(InboundEvent, 1)
                assert await _comes_to(TelegramMessageChange, 0)
                for _ in range(500):  # the answer goes beside the poll
                    if telegram.answered:
                        break
                    await asyncio.sleep(0.01)
            finally:
                await _stop(task)
        assert len(telegram.edited) == len(telegram.answered) == 1
        assert len(await _presses()) == 1
        async with get_session_factory()() as session:
            job = (await session.execute(select(Notification).where(
                Notification.idempotency_key == key))).scalar_one()
        assert job.status == NotificationStatus.SENT
