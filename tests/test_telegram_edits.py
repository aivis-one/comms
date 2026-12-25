"""TI-5: the message sent -- its reference, its edits one at a time, and a
guest's file to the host.

Telegram is the one of tests/test_telegram_buttons.py: it numbers its
messages, keeps the edits asked for and can hold an answer back. A request
comes as the stream hands it over, a job goes through the lanes' pass.

Mutations (each red here): the lease not asked, two edits on their way (M1);
an edit that waits for the removal a press owes (M3); a removal that takes the
buttons of an edit accepted by Telegram (M4); "not modified" a refusal (M5);
message_gone tried again (M6); a stranger's message edited (M7); a caption cut
(M8); a document sent as an audio (M9); an earlier edit sent after the later
one (M10); an edit that leaves the message pressed (M11); the text of a
message with a file edited (M12); another bot's message changed, by an edit
(M13) or a removal (M14); a wait that spends an attempt (M15); an edit
remembered as a new message (M16); the guest's caption sent on (M17); a
request repeated that becomes the last edit again (M18); the message not given
back with the answer (M19); an edit sent to the chat the person had before
(M20); a line and a push for every pass of a wait (M21); a press read without
the message's lock (M22); a wait that does not grow (M27), or goes by the
database's clock (M28); a refusal of comms counted as Telegram's (M30) or
leaving the message taken (M31), Telegram's own not counted (M32); the lane
not woken when an edit is due (M35), or woken for one whose attempt was rolled
back (M36); a letter behind every edit of the lane (M37), the edits left to
the poll after it (M33), the lane woken after a batch it could not take (M38)
or after one without an edit (M34); an edit comms refuses taken first (M39),
or waited for (M40), or said gone when a later one overtook it (M41); a file
not kept counted as Telegram's answer (M42); the removal taken over an edit
nobody answered (M43), or never taken once its job is closed (M44); a 429 that
forgets the try before it had no answer (M45); an edit not sent yet that holds
the removal back (M46); a holder that died taken for an answer (M47); the first
try again half a minute later (M48). Not killed: a refusal of Telegram marked
as no answer -- its job is closed, and the removal goes either way.
"""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from app import worker
from app.audience.models import Recipient
from app.core.config import settings
from app.core.database import get_session_factory
from app.core.lanes import Lane
from app.engine import processor, service
from app.engine.formatters import InAppFormatter
from app.engine.models import (
    Notification,
    NotificationDelivery,
    NotificationTransition,
    PushOutbox,
)
from app.engine.processor import process_lane, process_pending_notifications
from app.engine.service import intake_outcomes_for
from app.inbound import events
from app.telegram import changes, messages
from app.telegram.models import (
    InboundFile,
    TelegramMessage,
    TelegramMessageChange,
)
from app.transport.events import parse_event
from app.transport.handlers import HandleResult, handle_event
from tests.test_derive import local_bot_api  # noqa: F401 -- a fixture
from tests.test_telegram_buttons import (  # noqa: F401 -- a fixture among them
    _PERSON,
    _ask,
    _block,
    _button,
    _change,
    _count,
    _due_now,
    _found,
    _kept,
    _Messenger,
    _now,
    _person,
    _pressed,
    _presses,
    _receive,
    _send,
    telegram,
)
from tests.test_telegram_inbound import _BOT_ID, _refused

_CAPTION = "zq7" + "GUESTCAPTION"


def _editing(message: TelegramMessage | str, *data: str, **more: Any) -> dict[str, Any]:
    ref = message if isinstance(message, str) else str(message.ref)
    rows = [[_button("b", each) for each in data]] if data else []
    return {"edit_of": ref, "buttons": rows, **more}


async def _edit(
    person: UUID, message: TelegramMessage, *data: str, body: str = "new", **more: Any,
) -> str:
    """An edit accepted; its key."""
    result, key = await _ask(
        person, body=body, telegram=_editing(message, *data, **more),
    )
    assert result is HandleResult.PROCESSED
    return key


async def _pass() -> None:
    """One pass of the lanes, every wait over first."""
    async with get_session_factory()() as session, session.begin():
        await session.execute(
            update(NotificationDelivery)
            .where(NotificationDelivery.next_retry_at.is_not(None))
            .values(next_retry_at=func.now() - timedelta(seconds=1)),
        )
    await process_pending_notifications()


async def _state(key: str) -> tuple[str, str, str | None, str | None, int]:
    """The job's status; its delivery's, class, wait and attempts."""
    async with get_session_factory()() as session:
        row = (await session.execute(
            select(
                Notification.status, NotificationDelivery.status,
                NotificationDelivery.failure_class,
                NotificationDelivery.wait_reason, NotificationDelivery.attempts,
            )
            .join(
                NotificationDelivery,
                NotificationDelivery.notification_id == Notification.id,
            )
            .where(Notification.idempotency_key == key)
        )).one()
    return tuple(row)


_SENT = ("sent", "sent", None, None, 1)
_SUPERSEDED = ("superseded", "superseded", None, None, 0)
_WAITS = ("processing", "pending", None, "message_queue", 0)
_GONE = ("failed", "failed", "message_gone", None, 0)
_REJECTED = ("failed", "failed", "message_rejected", None, 0)


async def _reason(key: str) -> str:
    async with get_session_factory()() as session:
        (outcome,) = await intake_outcomes_for(session, key)
    return str(outcome.reason)


async def _guest_file(sent_as: str = "audio", **fields: Any) -> str:
    async with get_session_factory()() as session, session.begin():
        kept = InboundFile(**{
            "telegram_id": _PERSON + 9, "file_id": "tg-file", "file_unique": "u",
            "sent_as": sent_as, "received_at": func.now(), **fields,
        })
        session.add(kept)
        await session.flush()
        return str(kept.ref)


async def _until(done: Any) -> None:
    for _ in range(500):
        if done():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("it did not come")


# ---------------------------------------------------------------------------
# 1 -- the reference
# ---------------------------------------------------------------------------


class TestTheReference:
    async def _read(self, api: AsyncClient, key: str) -> dict[str, str | None]:
        answer = await api.get(
            "/api/v1/notifications/by-key/deliveries", params={"key": key},
        )
        assert answer.status_code == 200, answer.text
        return {i["channel"]: i["telegram_message"] for i in answer.json()["items"]}

    async def test_the_one_of_the_press_and_of_the_edit(
        self, telegram: _Messenger, client: AsyncClient,  # noqa: F811
    ) -> None:
        """Beside the delivery in Telegram alone; an edit answers with the
        message it edits; forgotten, null."""
        person = await _person()
        telegram_alone = service.get_formatter

        def by_channel(channel: str) -> Any:
            if channel == "telegram":
                return telegram_alone(channel)
            return InAppFormatter()

        _, key = await _ask(
            person, type="unit_event_telegram_in_app", telegram=_block("d"),
        )
        with patch("app.engine.service.get_formatter", by_channel):
            await process_pending_notifications()
        async with get_session_factory()() as session:
            message = (await session.scalars(select(TelegramMessage))).one()
        await _receive(telegram, _pressed(message, "d"))
        (press,) = await _presses()
        read = await self._read(client, key)
        assert read == {"telegram": press.payload["message"], "in_app": None}
        edit = await _edit(person, message)
        await _pass()
        assert await self._read(client, edit) == {"telegram": str(message.ref)}
        async with get_session_factory()() as session, session.begin():
            await session.execute(delete(TelegramMessage))
        assert await self._read(client, key) == {"telegram": None, "in_app": None}
        assert await self._read(client, edit) == {"telegram": None}


# ---------------------------------------------------------------------------
# 2 -- the edit
# ---------------------------------------------------------------------------


class TestTheEdit:
    async def test_the_text_and_the_buttons(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """No new message, in Telegram or here (M16): the row is the same,
        its buttons are the edit's, and a press of an old one is a
        stranger's."""
        person = await _person()
        message = await _send(person, telegram=_block("old"))
        key = await _edit(person, message, "new", body="A & B")
        await _pass()
        assert await _state(key) == _SENT
        ((method, form),) = telegram.changed
        assert method == "editMessageText"
        assert (form["chat_id"], form["message_id"]) == (
            str(_PERSON), str(message.message_id),
        )
        assert form["text"] == "T\n\nA &amp; B [x]"
        assert form["parse_mode"] == "HTML"
        assert json.loads(form["reply_markup"])["inline_keyboard"] == [
            [{"text": "b", "callback_data": "new"}],
        ]
        assert len(telegram.sent) == 1 and await _count(TelegramMessage) == 1
        await _receive(telegram, _pressed(message, "old"), _pressed(message, "new"))
        (press,) = await _presses()
        assert press.payload["data"] == "new"
        assert press.payload["message"] == str(message.ref)

    async def test_no_buttons_left(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        person = await _person()
        message = await _send(person, telegram=_block("old"))
        await _edit(person, message)
        await _pass()
        assert "reply_markup" not in telegram.changed[0][1]
        await _receive(telegram, _pressed(message, "old"))
        assert await _presses() == []

    @pytest.mark.parametrize("sent_as", ["audio", "document"])
    async def test_of_a_file_its_caption(
        self, telegram: _Messenger, sent_as: str,  # noqa: F811
    ) -> None:
        """M12."""
        person = await _person()
        message = await _send(person, telegram={"file": await _guest_file(sent_as)})
        assert message.sent_as == sent_as
        key = await _edit(person, message, "d")
        await _pass()
        assert await _state(key) == _SENT
        ((method, form),) = telegram.changed
        assert method == "editMessageCaption"
        assert form["caption"] == "T\n\nnew [x]" and "text" not in form
        long = await _edit(person, message, body="x" * 1018)  # 1025
        await _pass()
        assert await _state(long) == _REJECTED and len(telegram.changed) == 1

    async def test_one_press_again(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M11: pressed, answered by an edit, pressed once more."""
        person = await _person()
        message = await _send(person, telegram=_block("d", one_shot=True))
        await _receive(telegram, _pressed(message, "d"))
        assert await _change() is True
        await _edit(person, message, "d", one_shot=True)
        await _pass()
        await _receive(telegram, _pressed(message, "d"), _pressed(message, "d"))
        assert len(await _presses()) == 2
        assert await _change() is True
        assert len(telegram.edited) == 2

    @pytest.mark.parametrize(("change", "said"), [
        ({"telegram": {"edit_of": "REF"}}, "needs telegram.buttons"),
        ({"telegram": {"edit_of": "REF", "buttons": [], "file": "x"}},
         "exclude each other"),
        ({"telegram": {"edit_of": "REF", "buttons": [], "one_shot": True}},
         "one_shot needs telegram.buttons"),
        ({"telegram": {"edit_of": 5, "buttons": []}}, "telegram.edit_of must be"),
        ({"telegram": {"edit_of": "", "buttons": []}}, "telegram.edit_of must be"),
        ({"telegram": {"edit_of": "zq7REF", "buttons": []}}, "names no message"),
        ({"telegram": {"edit_of": str(uuid4()), "buttons": []}}, "names no message"),
        ({"target_value": "OTHER"}, "names no message"),
        ({"target_type": "group", "target_value": "g"}, "needs target_type 'user'"),
        ({"target_type": "all", "target_value": "*"}, "needs target_type 'user'"),
        ({"type": "unit_event_telegram_in_app"}, "another channel than telegram"),
        ({"type": "unit_event_in_app"}, "has no telegram channel"),
    ])
    async def test_refused_under_its_key(
        self, telegram: _Messenger, change: dict[str, Any], said: str,  # noqa: F811
    ) -> None:
        """M7 among them. No job, nothing of the value in the reason, and
        the message's last edit is untouched."""
        person, other = await _person(), await _person(_PERSON + 1)
        message = await _send(person)
        fields = json.loads(
            json.dumps({"telegram": _editing(message), **change})
            .replace('"REF"', f'"{message.ref}"').replace('"OTHER"', f'"{other}"'),
        )
        result, key = await _ask(person, **fields)
        assert result is HandleResult.REJECTED
        reason = await _reason(key)
        assert said in reason
        assert "zq7" not in reason and str(message.ref) not in reason
        assert await _count(Notification) == 1
        kept = await _kept(message.ref)
        assert kept is not None and kept.last_edit is None

    @pytest.mark.parametrize("form", ["edit", "file"])
    async def test_with_the_option_off(
        self, telegram: _Messenger, form: str,  # noqa: F811
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        person = await _person()
        message = await _send(person)
        file = await _guest_file()
        monkeypatch.setattr(settings, "telegram_inbound_enabled", "false")
        block = _editing(message) if form == "edit" else {"file": file}
        result, key = await _ask(person, telegram=block)
        assert result is HandleResult.REJECTED
        assert "telegram_inbound is off" in await _reason(key)


# ---------------------------------------------------------------------------
# 3 -- one at a time, the later wins
# ---------------------------------------------------------------------------


class TestTheOrder:
    async def test_the_later_of_two(
        self, telegram: _Messenger, client: AsyncClient,  # noqa: F811
    ) -> None:
        """The earlier never goes, whichever comes first to its turn; the
        product reads `superseded` by its key."""
        person = await _person()
        message = await _send(person)
        first = await _edit(person, message, body="one")
        second = await _edit(person, message, body="two")
        await _pass()
        assert await _state(first) == _SUPERSEDED
        assert await _state(second) == _SENT
        ((_, form),) = telegram.changed
        assert "two" in form["text"]
        answer = await client.get(
            "/api/v1/notifications/by-key", params={"key": first},
        )
        assert answer.json()["job"]["status"] == "superseded"

    async def test_the_earlier_after_the_later_went(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M10: the earlier was put off, the later is in Telegram."""
        person = await _person()
        message = await _send(person)
        first = await _edit(person, message, body="one")
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(Notification).where(Notification.idempotency_key == first)
                .values(scheduled_at=func.now() + timedelta(hours=1)),
            )
        second = await _edit(person, message, body="two")
        await _pass()
        assert await _state(second) == _SENT
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(Notification).values(
                scheduled_at=func.now() - timedelta(seconds=1),
            ))
        await _pass()
        assert await _state(first) == _SUPERSEDED
        assert len(telegram.changed) == 1

    async def test_a_request_repeated_is_not_a_later_edit(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M18: the first edit's bytes come again after the second."""
        person = await _person()
        message = await _send(person)
        entry = {"event": "notification_request", "data": json.dumps({
            "v": 1, "idempotency_key": "k-first", "type": "unit_event",
            "target_type": "user", "target_value": str(person), "title": "T",
            "body": "one", "telegram": _editing(message),
        })}

        async def bring() -> None:
            async with get_session_factory()() as session, session.begin():
                await handle_event(session, parse_event(entry))

        await bring()
        second = await _edit(person, message, body="two")
        await bring()
        await _pass()
        assert await _state(second) == _SENT
        assert await _state("k-first") == _SUPERSEDED

    async def test_the_next_waits_for_the_one_on_its_way(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M1, M15: the second is accepted while Telegram has the first; it
        waits, no attempt spent, and goes after it."""
        person = await _person()
        message = await _send(person)
        telegram.held = asyncio.Event()
        first = await _edit(person, message, body="one")
        going = asyncio.create_task(process_pending_notifications())
        try:
            await _until(lambda: telegram.changed)
            second = await _edit(person, message, body="two")
            await _pass()
            assert await _state(second) == _WAITS
            assert len(telegram.changed) == 1
        finally:
            telegram.held.set()
            await asyncio.wait_for(going, 10)
        assert await _state(first) == _SENT
        await _pass()
        assert await _state(second) == _SENT
        assert [f["text"][3:6] for _, f in telegram.changed] == ["one", "two"]
        kept = await _kept(message.ref)
        assert kept is not None and kept.busy_until is None

    async def test_an_edit_in_answer_to_a_press(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M3, M4: the last edit goes at once and replaces the buttons by
        itself; the removal the press owed is dropped without a call. The new
        buttons give their one press, and are then taken away -- before the
        old removal is dropped, too."""
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        await _receive(telegram, _pressed(message, "old"))
        first = await _edit(person, message, "one")
        second = await _edit(person, message, "two", one_shot=True)
        await _pass()
        assert await _state(first) == _SUPERSEDED
        assert await _state(second) == _SENT
        assert len(telegram.changed) == 1 and await _count(TelegramMessageChange) == 1
        assert await _change() is True and await _change() is False
        assert telegram.edited == [] and await _count(TelegramMessageChange) == 0

        third = await _edit(person, message, "three", one_shot=True)
        await _receive(telegram, _pressed(message, "two"))
        await _pass()
        assert await _state(third) == _SENT
        await _receive(telegram, _pressed(message, "three"))
        await _receive(telegram, _pressed(message, "three"))
        assert [e.payload["data"] for e in await _presses()] == [
            "old", "two", "three",
        ]
        while await _change():
            pass
        assert telegram.edited and await _count(TelegramMessageChange) == 0

    @pytest.mark.parametrize("inbound", ["true", "false"])
    async def test_whoever_takes_the_removals(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
        inbound: str,
    ) -> None:
        """M3: Telegram failed the removal; nobody makes it with the inbound
        off. The edit does not ask -- one that brings no buttons either: they
        are gone with it, and the removal is dropped."""
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        await _receive(telegram, _pressed(message, "old"))
        telegram.edit_refusal = _refused(500, "Internal Server Error")
        assert await _change() is True and len(telegram.edited) == 1
        key = await _edit(person, message)
        monkeypatch.setattr(settings, "telegram_inbound_enabled", inbound)
        await process_pending_notifications()
        assert await _state(key) == _SENT
        ((_, form),) = telegram.changed
        keyboard = json.loads(form.get("reply_markup", "{}"))
        assert keyboard.get("inline_keyboard", []) == []
        await _due_now()
        assert await _change() is True
        assert len(telegram.edited) == 1 and await _count(TelegramMessageChange) == 0

    async def test_an_edit_telegram_refused_leaves_the_removal(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """The old buttons are still there: the press's removal goes."""
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        await _receive(telegram, _pressed(message, "old"))
        telegram.change_refusal = _refused(400, "Bad Request: can't parse entities")
        key = await _edit(person, message, "new")
        await _pass()
        assert await _state(key) == _REJECTED
        assert await _change() is True and len(telegram.edited) == 1

    async def test_a_removal_on_its_way(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M1: Telegram has it; the edit waits for the answer, and goes."""
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        await _receive(telegram, _pressed(message, "old"))
        due = await changes._take(_BOT_ID)
        assert not isinstance(due, bool)
        key = await _edit(person, message, "new")
        await _pass()
        assert await _state(key) == _WAITS and telegram.changed == []
        await changes._settle(due, None)
        await _pass()
        assert await _state(key) == _SENT

    async def test_a_press_and_an_edit_at_once(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """Two real sessions: the press holds the message, not committed;
        the edit accepted before it waits for the row, goes, and the removal
        the press owes is dropped."""
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        key = await _edit(person, message, "new")
        factory = get_session_factory()
        async with factory() as press:
            await events.record_update(press, _found(message, "old"))
            going = asyncio.create_task(process_pending_notifications())
            async with factory() as observer:
                for _ in range(500):
                    waits = await observer.scalar(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE "
                        "wait_event_type = 'Lock' AND query LIKE "
                        "'%telegram_messages%' AND pid <> pg_backend_pid()"
                    ))
                    await observer.rollback()
                    if waits:
                        break
                    await asyncio.sleep(0.01)
            assert waits == 1, "the two were at once"
            await press.commit()
        await asyncio.wait_for(going, 10)
        assert await _state(key) == _SENT and len(await _presses()) == 1
        assert await _change() is True and telegram.edited == []

    @pytest.mark.parametrize("taken", [True, False])
    async def test_a_press_while_an_edit_is_on_its_way(
        self, telegram: _Messenger, taken: bool,  # noqa: F811
    ) -> None:
        """M4, M43. The old button pressed under the edit: Telegram took the
        edit -- its buttons are another keyboard, the removal is done without
        a call; nobody knows (a 5xx) -- the removal is not taken before the
        edit has tried again. Before FIX-F1 it took the buttons at once,
        though the edit might have been carried out."""
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        telegram.held = asyncio.Event()
        if not taken:
            telegram.change_refusal = _refused(500, "Internal Server Error")
        key = await _edit(person, message, "new", one_shot=True)
        going = asyncio.create_task(process_pending_notifications())
        try:
            await _until(lambda: telegram.changed)
            await _receive(telegram, _pressed(message, "old"))
            assert await _change() is False, "the message is busy"
        finally:
            telegram.held.set()
            await asyncio.wait_for(going, 10)
        assert await _change() is taken
        telegram.change_refusal = None
        await _pass()
        assert (await _state(key))[:2] == ("sent", "sent")
        assert await _change() is not taken
        assert telegram.edited == [] and await _count(TelegramMessageChange) == 0
        await _receive(telegram, _pressed(message, "new"))
        assert [e.payload["data"] for e in await _presses()] == ["old", "new"]

    async def test_a_holder_that_died(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """Its lease holds the message, and ends."""
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        async with get_session_factory()() as session:
            job = (await session.scalars(select(Notification.id).where(
                Notification.idempotency_key == key))).one()
        assert isinstance(
            await messages.claim_edit(
                message.ref, job=job, seconds=60, chat=None,
            ),
            messages.Claim,
        )
        await _pass()
        assert await _state(key) == _WAITS
        await _due_now()
        await _pass()
        assert await _state(key) == _SENT

    async def test_an_attempt_that_tears_edits_once(
        self, telegram: _Messenger,  # noqa: F811
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        person = await _person()
        message = await _send(person, telegram=_block("old"))
        key = await _edit(person, message, "new")

        async def torn(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("the attempt tears")

        with monkeypatch.context() as patched:
            patched.setattr("app.engine.processor.rollup_notification", torn)
            await process_pending_notifications()
        kept = await _kept(message.ref)
        assert kept is not None
        assert kept.buttons == ["new"] and kept.busy_until is None
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(Notification).values(pipeline_retry_at=None))
        await _pass()
        assert await _state(key) == _SENT and len(telegram.changed) == 1


class TestTheAnswers:
    async def test_not_modified_is_a_success(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M5."""
        person = await _person()
        message = await _send(person, telegram=_block("old"))
        telegram.change_refusal = _refused(
            400, "Bad Request: message is not modified: specified new message "
            "content and reply markup are exactly the same",
        )
        key = await _edit(person, message, "new")
        await _pass()
        assert await _state(key) == _SENT
        kept = await _kept(message.ref)
        assert kept is not None and kept.buttons == ["new"]

    @pytest.mark.parametrize(("refusal", "state"), [
        (_refused(400, "Bad Request: message to edit not found"), _GONE),
        (_refused(400, "Bad Request: message can't be edited"), _GONE),
        (_refused(400, "Bad Request: MESSAGE_ID_INVALID"), _GONE),
        (_refused(403, "Forbidden: bot was blocked by the user"), _REJECTED),
        (_refused(429, "Too Many Requests: retry after 40", retry_after=40),
         ("processing", "pending", None, "provider_rate_limit", 0)),
        (_refused(500, "Internal Server Error"),
         ("processing", "pending", None, "transient_backoff", 0)),
    ], ids=["not found", "not to edit", "id", "blocked", "429", "500"])
    async def test_a_refusal(
        self, telegram: _Messenger, refusal: tuple[int, str],  # noqa: F811
        state: tuple[Any, ...],
    ) -> None:
        """M6: a message that is gone is one call. The buttons stay as they
        were, and the message is free -- after a 5xx, marked: nobody knows
        whether Telegram has carried the edit out (FIX-F1). The 5xx spends no
        attempt: until H1 it spent one, and the repeat a second later the
        next."""
        person = await _person()
        message = await _send(person, telegram=_block("old"))
        telegram.change_refusal = refusal
        key = await _edit(person, message, "new")
        await _pass()
        assert await _state(key) == state
        kept = await _kept(message.ref)
        assert kept is not None and kept.buttons == ["old"]
        if refusal[0] == 500:
            assert kept.busy_until is not None and kept.busy_until <= await _now()
        else:
            assert kept.busy_until is None
        await _pass()
        ended = state[0] == "failed"
        assert len(telegram.changed) == (1 if ended else 2)

    @pytest.mark.parametrize("how", ["forgotten", "another bot"])
    async def test_gone_since_the_intake(
        self, telegram: _Messenger, how: str,  # noqa: F811
    ) -> None:
        """M13: Telegram is not asked."""
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                delete(TelegramMessage) if how == "forgotten" else
                update(TelegramMessage).values(bot_id=TelegramMessage.bot_id + 1),
            )
        await _pass()
        assert await _state(key) == _GONE and telegram.changed == []

    async def test_a_removal_of_another_bots_message(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M14: dropped without a call."""
        message = await _send(await _person(), telegram=_block("d", one_shot=True))
        await _receive(telegram, _pressed(message, "d"))
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(TelegramMessage).values(bot_id=TelegramMessage.bot_id + 1),
            )
        assert await _change() is True
        assert telegram.edited == [] and await _count(TelegramMessageChange) == 0


# ---------------------------------------------------------------------------
# 4 -- the guest's file
# ---------------------------------------------------------------------------


class TestTheChat:
    async def test_another_than_the_message_is_in(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M20: the person's telegram_id is another since: the message is in
        somebody else's chat, and Telegram is not asked."""
        person = await _person()
        message = await _send(person, telegram=_block("old"))
        key = await _edit(person, message, "new")
        await self._moved(person, _PERSON + 1)
        await process_pending_notifications()
        assert await _state(key) == _GONE
        assert telegram.changed == []
        kept = await _kept(message.ref)
        assert kept is not None
        assert kept.buttons == ["old"] and kept.busy_until is None
        # The pair: back again, the same edit goes.
        await self._moved(person, _PERSON)
        key = await _edit(person, message, "new")
        await process_pending_notifications()
        assert await _state(key) == _SENT

    async def test_none(self, telegram: _Messenger) -> None:  # noqa: F811
        """As of every letter: the person has no address."""
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        await self._moved(person, None)
        await process_pending_notifications()
        assert (await _state(key))[:3] == ("failed", "failed", "no_address")
        assert telegram.changed == []

    @staticmethod
    async def _moved(person: UUID, telegram_id: int | None) -> None:
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(Recipient).where(Recipient.id == person)
                .values(telegram_id=telegram_id),
            )


def _ahead(monkeypatch: pytest.MonkeyPatch, seconds: int) -> type[datetime]:
    """The worker's clock that much ahead of the database's."""

    class Clock(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            return datetime.now(tz) + timedelta(seconds=seconds)

    monkeypatch.setattr(service, "datetime", Clock)
    monkeypatch.setattr(processor, "datetime", Clock)
    return Clock


class TestTheWait:
    async def _waiting(self, person: UUID, message: TelegramMessage) -> str:
        """An edit whose job pushes its deferrals."""
        key = await _edit(person, message, "new")
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(Notification).where(Notification.idempotency_key == key)
                .values(push_on="outcome_and_deferral"),
            )
        return key

    async def _said(self, key: str) -> tuple[int, int, datetime | None]:
        """The rows of the wait, the pushes of the job, its next try."""
        async with get_session_factory()() as session:
            job = (await session.scalars(select(Notification.id).where(
                Notification.idempotency_key == key))).one()
            rows = await session.scalar(
                select(func.count()).select_from(NotificationTransition).where(
                    NotificationTransition.notification_id == job,
                    NotificationTransition.wait_until.is_not(None),
                ))
            pushes = await session.scalar(
                select(func.count()).select_from(PushOutbox)
                .where(PushOutbox.notification_id == job))
            next_try = await session.scalar(
                select(NotificationDelivery.next_retry_at)
                .where(NotificationDelivery.notification_id == job))
        return rows or 0, pushes or 0, next_try

    @pytest.mark.parametrize("ahead", [0, 2])
    async def test_said_once_and_asked_once_a_second(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
        ahead: int,
    ) -> None:
        """M21, M27, M28: the message is in a call that died, to the end of
        its lease; twenty passes come by. First about as long as a call takes,
        then a second each, by this process's clock -- two seconds ahead of
        the database's too."""
        person = await _person()
        message = await _send(person)
        key = await self._waiting(person, message)
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(TelegramMessage).values(
                busy_until=func.now() + timedelta(seconds=60)))

        clock = _ahead(monkeypatch, ahead)
        for n in range(20):
            before = clock.now(UTC)
            await _pass()
            rows, pushes, next_try = await self._said(key)
            assert (rows, pushes) == (1, 1) and next_try is not None
            pause = next_try - before
            assert pause >= timedelta(seconds=1.0 if n else 0.25)
            assert pause < timedelta(seconds=3)
        assert await _state(key) == _WAITS


async def _owing(
    served: _Messenger, person: UUID, count: int,
) -> list[TelegramMessage]:
    """Messages pressed, each owing the removal of its buttons."""
    sent = [
        await _send(person, telegram=_block("old", one_shot=True))
        for _ in range(count)
    ]
    for message in sent:
        await _receive(served, _pressed(message, "old"))
    return sent


class TestWithoutAnAnswer:
    """FIX-F1: Telegram has the edit, comms does not know."""

    async def _pressed_and_edited(
        self, telegram: _Messenger,  # noqa: F811
    ) -> tuple[UUID, TelegramMessage, str]:
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        await _receive(telegram, _pressed(message, "old"))
        return person, message, await _edit(person, message, "new", one_shot=True)

    @pytest.mark.parametrize("how", ["5xx", "timeout", "died"])
    async def test_the_removal_does_not_overtake_it(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
        how: str,
    ) -> None:
        """M43, M47: the edit's buttons may be on the screen. They stay, the
        next try is answered, and they give their press."""
        _, message, key = await self._pressed_and_edited(telegram)
        if how == "died":
            async with get_session_factory()() as session, session.begin():
                await session.execute(update(TelegramMessage).values(
                    busy_until=func.now() - timedelta(seconds=1)))
        elif how == "timeout":
            telegram.held = asyncio.Event()
            monkeypatch.setattr(
                settings, "notification_lane_normal_deliver_timeout_seconds", 1,
            )
            await _pass()
            telegram.held.set()
        else:
            telegram.change_refusal = _refused(502, "Bad Gateway")
            await _pass()
        assert await _change() is False and telegram.edited == []
        telegram.change_refusal = telegram.held = None
        await _pass()
        assert await _state(key) == _SENT, "the repeat is no attempt (H1)"
        assert await _change() is True and telegram.edited == []
        await _receive(telegram, _pressed(message, "new"))
        assert [e.payload["data"] for e in await _presses()] == ["old", "new"]

    @pytest.mark.parametrize("end", ["exhausted", "expired", "cancelled", "deleted"])
    async def test_its_job_closed(
        self, telegram: _Messenger, end: str,  # noqa: F811
    ) -> None:
        """M44: however it closed, the removal goes. Out of attempts -- after
        the repeat, which is none (H1), and the three of the type."""
        _, _, key = await self._pressed_and_edited(telegram)
        telegram.change_refusal = _refused(500, "Internal Server Error")
        await _pass()
        assert await _change() is False
        mine = Notification.idempotency_key == key
        if end == "exhausted":
            for _ in range(2):
                await _pass()
                assert await _change() is False
            await _pass()
            assert (await _state(key))[2] == "transient_exhausted"
        else:
            async with get_session_factory()() as session, session.begin():
                await session.execute({
                    "expired": update(Notification).where(mine).values(
                        expiry_at=func.now() - timedelta(seconds=1)),
                    "cancelled": update(Notification).where(mine).values(
                        status="cancelled"),
                    "deleted": delete(Notification).where(mine),
                }[end])
            if end == "expired":
                assert await processor.expire_overdue_notifications(tuple(Lane)) == 1
        assert await _change() is True
        assert len(telegram.edited) == 1

    @pytest.mark.parametrize("before", [True, False])
    async def test_too_many_requests(
        self, telegram: _Messenger, before: bool,  # noqa: F811
    ) -> None:
        """M45: Telegram did not carry out this try; the one before it, with
        no answer, it may have."""
        await self._pressed_and_edited(telegram)
        if before:
            telegram.change_refusal = _refused(500, "Internal Server Error")
            await _pass()
        telegram.change_refusal = _refused(
            429, "Too Many Requests: retry after 5", retry_after=5,
        )
        await _pass()
        assert await _change() is not before
        assert len(telegram.edited) == (0 if before else 1)

    async def test_an_edit_not_sent_yet(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M46: it holds nothing back; nor does one accepted after an edit
        without an answer (H1). Until H1 that one did, for the buttons of the
        earlier: but the earlier is overtaken and never tries again, so its
        buttons never become the message's."""
        person, _, _ = await self._pressed_and_edited(telegram)
        assert await _change() is True and len(telegram.edited) == 1

        other = await _send(person, telegram=_block("old", one_shot=True))
        await _receive(telegram, _pressed(other, "old"))
        early = await _edit(person, other, "early")
        telegram.change_refusal = _refused(500, "Internal Server Error")
        await _pass()
        assert await _change() is False
        late = await _edit(person, other, "late")
        assert await _change() is True and len(telegram.edited) == 2
        telegram.change_refusal = None
        await _pass()
        assert await _state(late) == _SENT
        assert (await _state(early))[0] == "superseded"
        assert await _change() is False

    async def test_while_the_attempt_is_not_committed(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
    ) -> None:
        """M43: the message is given back before the attempt ends; the removal
        that looks in between leaves it, too."""
        await self._pressed_and_edited(telegram)
        telegram.change_refusal = _refused(500, "Internal Server Error")
        reached, go = asyncio.Event(), asyncio.Event()
        rollup = processor.rollup_notification

        async def slow(*args: Any) -> None:
            reached.set()
            await go.wait()
            await rollup(*args)

        monkeypatch.setattr(processor, "rollup_notification", slow)
        going = asyncio.create_task(_pass())
        try:
            await asyncio.wait_for(reached.wait(), 5)
            assert await _change() is False
        finally:
            go.set()
            await asyncio.wait_for(going, 10)
        assert await _change() is False and telegram.edited == []

    async def _failed(self, telegram: _Messenger, key: str) -> None:  # noqa: F811
        """The edit out of attempts, no answer to any of them."""
        telegram.change_refusal = _refused(500, "Internal Server Error")
        for _ in range(10):
            await _pass()
            if (await _state(key))[0] == "failed":
                break
        assert (await _state(key))[2] == "transient_exhausted"
        telegram.change_refusal = None

    @pytest.mark.parametrize("later", ["not sent", "429"])
    async def test_an_edit_closed_leaves_nothing_to_the_next(
        self, telegram: _Messenger, later: str,  # noqa: F811
    ) -> None:
        """H1-1: an edit without an answer closed before the press; the next
        one Telegram has not carried out -- not asked yet, or put off by a
        429 -- does not hold the removal."""
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        await self._failed(telegram, await _edit(person, message, "lost"))
        kept = await _kept(message.ref)
        assert kept is not None and kept.busy_until is not None
        await _receive(telegram, _pressed(message, "old"))
        key = await _edit(person, message, "new")
        if later == "429":
            telegram.change_refusal = _refused(
                429, "Too Many Requests: retry after 5", retry_after=5,
            )
            await _pass()
            assert (await _state(key))[3] == "provider_rate_limit"
        assert await _change() is True and len(telegram.edited) == 1
        telegram.change_refusal = None
        await _pass()
        assert await _state(key) == _SENT
        kept = await _kept(message.ref)
        assert kept is not None and kept.buttons == ["new"]

    async def test_overtaken_while_it_is_on_its_way(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """H1-2, H1-3: the later edit is accepted under the call of the
        earlier. The call still holds the message; ended without an answer
        it leaves no mark: that edit will not try again."""
        person, message, early = await self._pressed_and_edited(telegram)
        telegram.held = asyncio.Event()
        telegram.change_refusal = _refused(500, "Internal Server Error")
        going = asyncio.create_task(process_pending_notifications())
        try:
            await _until(lambda: telegram.changed)
            late = await _edit(person, message, "late")
            assert await _change() is False, "the message is busy"
        finally:
            telegram.held.set()
            await asyncio.wait_for(going, 10)
        assert await _change() is True and len(telegram.edited) == 1
        telegram.change_refusal = None
        await _pass()
        assert (await _state(early))[0] == "superseded"
        assert await _state(late) == _SENT

    @pytest.mark.parametrize("edit", ["not sent", "429", "5xx"])
    async def test_a_removal_that_died(
        self, telegram: _Messenger, edit: str,  # noqa: F811
    ) -> None:
        """H1-4, H1-5: the lease a dead removal left is no edit without an
        answer: the removal goes, whatever the edit waits for. The pair: an
        edit that did go unanswered after it holds the removal, and has its
        repeat."""
        _, _, key = await self._pressed_and_edited(telegram)
        assert isinstance(await changes._take(_BOT_ID), changes._Due)  # and dies
        assert await _change() is False, "leased"
        async with get_session_factory()() as session, session.begin():
            ago = timedelta(seconds=changes.LEASE_SECONDS + 1)
            await session.execute(update(TelegramMessage).values(
                busy_until=TelegramMessage.busy_until - ago))
            await session.execute(update(TelegramMessageChange).values(
                next_try_at=TelegramMessageChange.next_try_at - ago))
        if edit == "429":
            telegram.change_refusal = _refused(
                429, "Too Many Requests: retry after 5", retry_after=5,
            )
            await _pass()
        elif edit == "5xx":
            telegram.change_refusal = _refused(500, "Internal Server Error")
            await _pass()
            assert (await _state(key))[3:] == ("transient_backoff", 0)
        assert await _change() is (edit != "5xx")
        assert len(telegram.edited) == (0 if edit == "5xx" else 1)

    @pytest.mark.parametrize("first", ["the end", "the intake"])
    async def test_the_end_and_the_next_intake_at_once(
        self, telegram: _Messenger, first: str,  # noqa: F811
    ) -> None:
        """H1-1, H1-2 on two sessions: the second waits for the message's
        row and judges by what the first left. Either way no mark stays."""
        person, message, key = await self._pressed_and_edited(telegram)
        async with get_session_factory()() as session:
            job = (await session.scalars(select(Notification.id).where(
                Notification.idempotency_key == key))).one()
        claim = await messages.claim_edit(
            message.ref, job=job, seconds=60, chat=None,
        )
        assert isinstance(claim, messages.Claim)
        later = uuid4()

        async def end(session: AsyncSession) -> None:
            await messages.settle_edit(
                session, messages.EditEnd(claim, unanswered=True),
            )

        async def intake(session: AsyncSession) -> None:
            assert await messages.accept_edit(
                session, message.ref, recipient_id=person, job=later,
            )

        one, two = (end, intake) if first == "the end" else (intake, end)
        factory = get_session_factory()

        async def second() -> None:
            async with factory() as session, session.begin():
                await session.execute(text("SET LOCAL application_name = 'second'"))
                await two(session)

        async with factory() as session:
            await one(session)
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
            await session.commit()
        await asyncio.wait_for(other, 5)
        kept = await _kept(message.ref)
        assert kept is not None
        assert kept.last_edit == later and kept.busy_until is None


class TestTheRepeat:
    """The try a second after an edit without an answer is no attempt."""

    async def _tries(self, key: str) -> tuple[int, float | None]:
        """The attempts spent and the pause to the next try."""
        async with get_session_factory()() as session:
            attempts, pause = (await session.execute(
                select(
                    NotificationDelivery.attempts,
                    NotificationDelivery.next_retry_at - func.now(),
                )
                .join(Notification, Notification.id
                      == NotificationDelivery.notification_id)
                .where(Notification.idempotency_key == key))).one()
        return attempts, None if pause is None else pause.total_seconds()

    @pytest.mark.parametrize(("limit", "backoff", "pauses"), [
        (1, 30, [1]), (2, 30, [1, 30]), (3, 30, [1, 30, 60]), (2, 0, [1, 0]),
    ])
    async def test_the_attempts_of_the_type_are_whole(
        self, telegram: _Messenger, limit: int, backoff: int,  # noqa: F811
        pauses: list[int],
    ) -> None:
        """H1-6, H1-7: one repeat, then the type's pauses from the first and
        every attempt of its limit."""
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(Notification).where(Notification.idempotency_key == key)
                .values(retry_max_attempts=limit, retry_backoff_seconds=backoff))
        telegram.change_refusal = _refused(500, "Internal Server Error")
        for spent, expected in enumerate(pauses):
            await _pass()
            attempts, pause = await self._tries(key)
            assert attempts == spent
            assert pause is not None and expected - 1 < pause <= expected
        await _pass()
        assert await _state(key) == (
            "failed", "failed", "transient_exhausted", None, limit,
        )
        assert len(telegram.changed) == limit + 1

    async def test_one_whatever_comes_between(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """H1-7: a 429 after the repeat was given does not give another."""
        person = await _person()
        key = await _edit(person, await _send(person))
        lost = _refused(500, "Internal Server Error")
        spent = []
        for refusal in (
            lost, _refused(429, "Too Many Requests: retry after 5", retry_after=5),
            lost, lost,
        ):
            telegram.change_refusal = refusal
            await _pass()
            spent.append((await self._tries(key))[0])
        assert spent == [0, 0, 1, 2]

    async def test_what_the_product_reads(
        self, telegram: _Messenger, client: AsyncClient,  # noqa: F811
    ) -> None:
        """No attempt in /deliveries while the repeat is waited for; in /path
        the call and its repeat are answers of one attempt."""
        person = await _person()
        key = await _edit(person, await _send(person))

        async def read(what: str) -> list[dict[str, Any]]:
            answer = await client.get(
                f"/api/v1/notifications/by-key/{what}", params={"key": key},
            )
            assert answer.status_code == 200, answer.text
            return list(answer.json()["items"])

        telegram.change_refusal = _refused(500, "Internal Server Error")
        await _pass()
        (delivery,) = await read("deliveries")
        assert (delivery["attempts"], delivery["wait_reason"]) == (
            0, "transient_backoff",
        )
        assert delivery["next_retry_at"] is not None
        telegram.change_refusal = None
        await _pass()
        (delivery,) = await read("deliveries")
        assert (delivery["status"], delivery["attempts"]) == ("sent", 1)
        path = await read("path")
        assert [
            (step["outcome"], step["attempt"]) for step in path
            if step["subject"] == "channel"
        ] == [("transient", 1), ("accepted", 1)]
        assert [
            (step["outcome"], step["attempt"]) for step in path
            if step["subject"] == "delivery" and step["step"] == "deliver"
        ] == [("pending", 0), ("sent", 1)]



class TestTheWakes:
    """The real loop of a lane, its interval far longer than a test."""

    @asynccontextmanager
    async def _loop(
        self, monkeypatch: pytest.MonkeyPatch, lane: Lane = Lane.INTERACTIVE,
    ) -> AsyncIterator[list[float]]:
        """The lane's loop, and the times of its passes."""
        monkeypatch.setattr(settings, "notification_poll_interval_seconds", 60)
        monkeypatch.setattr(settings, "notification_max_backoff_seconds", 60)
        passes: list[float] = []

        async def counted(*args: Any, **kwargs: Any) -> int:
            passes.append(asyncio.get_running_loop().time())
            return await process_lane(*args, **kwargs)

        monkeypatch.setattr(worker, "process_lane", counted)
        loop = asyncio.create_task(worker._lane_loop(lane, asyncio.Event()))
        try:
            yield passes
        finally:
            loop.cancel()
            await asyncio.gather(loop, return_exceptions=True)

    async def _in(self, lane: Lane) -> None:
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(Notification).values(lane=lane.value))

    @pytest.mark.parametrize("ahead", [0, 2])
    async def test_an_edit_goes_when_it_is_due(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
        ahead: int,
    ) -> None:
        """M35, M28: the message is taken by a call that died; its lease ends
        in two seconds, the next poll is a minute away. A clock ahead of the
        database's has the lease over already: no pass is idle for it."""
        _ahead(monkeypatch, ahead)
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        await self._in(Lane.INTERACTIVE)
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(TelegramMessage).values(
                busy_until=func.now() + timedelta(seconds=2)))
        clock = asyncio.get_running_loop().time
        async with self._loop(monkeypatch) as passes:
            began = clock()
            await _until(lambda: telegram.changed)
            took = clock() - began
            await asyncio.sleep(0.5)
        assert await _state(key) == _SENT
        assert 1.5 < took < 3.8
        # 0, 0.3, 1.4, 2.4 s: it asks, and does not spin.
        assert 2 <= len(passes) <= 5

    async def test_an_edit_without_an_answer_tries_again_in_a_second(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
    ) -> None:
        """M48: the first time; the second has the pause of its type. A letter
        has it from the first."""
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        await self._in(Lane.INTERACTIVE)
        telegram.change_refusal = _refused(500, "Internal Server Error")
        clock = asyncio.get_running_loop().time
        async with self._loop(monkeypatch):
            await _until(lambda: telegram.changed)
            began = clock()
            await _until(lambda: len(telegram.changed) == 2)
            assert 0.9 < clock() - began < 3
            await asyncio.sleep(2)
        assert len(telegram.changed) == 2
        async with get_session_factory()() as session:
            pause = await session.scalar(
                select(NotificationDelivery.next_retry_at - func.now())
                .join(Notification, Notification.id
                      == NotificationDelivery.notification_id)
                .where(Notification.idempotency_key == key))
        assert pause is not None and pause > timedelta(seconds=20)

    @pytest.mark.parametrize("where", ["before the commit", "the commit"])
    async def test_not_for_an_attempt_rolled_back(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
        where: str,
    ) -> None:
        """M36: nothing was put off."""
        person = await _person()
        message = await _send(person)
        await _edit(person, message)
        await self._in(Lane.INTERACTIVE)
        async with get_session_factory()() as session, session.begin():
            await session.execute(update(TelegramMessage).values(
                busy_until=func.now() + timedelta(seconds=1)))

        async def torn(session: AsyncSession, *_: Any) -> None:
            if where == "before the commit":
                raise RuntimeError("a defect of comms")
            session.add(NotificationDelivery())  # no job: refused as written

        monkeypatch.setattr(processor, "rollup_notification", torn)
        async with self._loop(monkeypatch) as passes:
            await asyncio.sleep(2)
        assert len(passes) == 1

    @pytest.mark.parametrize("what", ["edits", "letters"])
    async def test_a_full_batch(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
        what: str,
    ) -> None:
        """M37, M33: seven edits ready, older than a letter, a batch of three:
        it goes after one batch of them, the rest at once after it, and then
        the lane is quiet. A full batch of letters waits for the interval, as
        ever (M34)."""
        person = await _person()
        monkeypatch.setattr(
            settings, "notification_lane_interactive_batch_size", 3,
        )
        if what == "edits":
            for message in await _owing(telegram, person, 7):
                await _edit(person, message, "new")
        else:
            for _ in range(7):
                await _ask(person)
        sent, before = len(telegram.sent), len(telegram.other)
        _, letter = await _ask(person)
        await self._in(Lane.INTERACTIVE)
        async with self._loop(monkeypatch) as passes:
            await asyncio.sleep(2.5)
        if what == "edits":
            assert (await _state(letter))[0] == "sent"
            assert telegram.other[before:].index("sendMessage") <= 4
            assert len(telegram.changed) == 7
            assert len(passes) <= 7
        else:
            assert len(telegram.sent) == sent + 3
            assert len(passes) == 1

    async def test_a_full_batch_somebody_else_holds(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
    ) -> None:
        """M38: another process attempts the very edits: they stay due, and
        the lane does not spin on them."""
        monkeypatch.setattr(
            settings, "notification_lane_interactive_batch_size", 3,
        )
        person = await _person()
        for message in await _owing(telegram, person, 4):
            await _edit(person, message, "new")
        await self._in(Lane.INTERACTIVE)
        async with get_session_factory()() as other, other.begin():
            held = (await other.scalars(
                select(Notification.id).where(Notification.status == "pending")
                .with_for_update(key_share=True),
            )).all()
            assert len(held) == 4
            async with self._loop(monkeypatch) as passes:
                await asyncio.sleep(1.5)
            assert len(passes) == 1


class TestWhoseRefusal:
    async def test_the_file_comms_does_not_keep(
        self, telegram: _Messenger, client: AsyncClient,  # noqa: F811
    ) -> None:
        """M42: refused without a call, out of the count."""
        _, key = await _ask(
            await _person(), telegram={"file": await _guest_file()},
        )
        async with get_session_factory()() as session, session.begin():
            await session.execute(delete(InboundFile))
        await process_pending_notifications()
        assert await _state(key) == _REJECTED and telegram.sent == []
        assert await self._health(client) == (0, 0, None)

    @pytest.mark.parametrize("busy", [False, True])
    async def test_nothing_is_taken_for_it(
        self, telegram: _Messenger, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
        busy: bool,
    ) -> None:
        """M39, M40: the message is in another chat. The database fails
        whatever would give it back: the edit is refused by its first
        attempt all the same, and the message is as it was -- in use by the
        change before it too, which the edit does not wait for."""
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(Recipient).values(telegram_id=_PERSON + 1))
            lease = await session.scalar(
                update(TelegramMessage)
                .values(busy_until=(
                    func.now() + timedelta(seconds=40) if busy else None
                ))
                .returning(TelegramMessage.busy_until),
            )

        async def fails(*_: Any) -> None:
            raise RuntimeError("the database")

        monkeypatch.setattr(messages, "settle_edit", fails)
        await process_pending_notifications()
        assert await _state(key) == _GONE
        kept = await _kept(message.ref)
        assert kept is not None and kept.busy_until == lease

    async def test_an_overtaken_one_is_superseded(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M41: in another chat too."""
        person = await _person()
        message = await _send(person)
        early, late = await _edit(person, message), await _edit(person, message)
        async with get_session_factory()() as session, session.begin():
            await session.execute(
                update(Recipient).values(telegram_id=_PERSON + 1))
        await process_pending_notifications()
        assert await _state(early) == _SUPERSEDED
        assert await _state(late) == _GONE

    async def _health(self, client: AsyncClient) -> tuple[int, int, Any]:
        answer = await client.get("/api/v1/channels/health")
        assert answer.status_code == 200, answer.text
        found = answer.json()["channels"]["telegram"]
        return (
            found["answers"], found["refused_by_class"]["message_gone"],
            found["configuration_share"],
        )

    @pytest.mark.parametrize("how", ["another chat", "another bot", "forgotten"])
    async def test_of_comms_is_no_answer_of_telegram(
        self, telegram: _Messenger, client: AsyncClient, how: str,  # noqa: F811
    ) -> None:
        """M30: Telegram is not asked, and /channels/health does not count
        it: alone in the window, it leaves it empty. The delivery says it,
        and the message is free at once (M31)."""
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        async with get_session_factory()() as session, session.begin():
            # The sending's own answer out of the window.
            await session.execute(delete(NotificationTransition))
            await session.execute({
                "another chat": update(Recipient).values(telegram_id=_PERSON + 1),
                "another bot": update(TelegramMessage).values(
                    bot_id=TelegramMessage.bot_id + 1),
                "forgotten": delete(TelegramMessage),
            }[how])
        await process_pending_notifications()
        assert await _state(key) == _GONE and telegram.changed == []
        assert await self._health(client) == (0, 0, None)
        async with get_session_factory()() as session:
            rows = (await session.execute(
                select(
                    NotificationTransition.subject,
                    NotificationTransition.failure_class,
                ).where(NotificationTransition.failure_class.is_not(None)),
            )).all()
        assert [tuple(row) for row in rows] == [("delivery", "message_gone")]
        kept = await _kept(message.ref)
        assert (kept is None) == (how == "forgotten")
        assert kept is None or kept.busy_until is None

    async def test_of_telegram_is_counted(
        self, telegram: _Messenger, client: AsyncClient,  # noqa: F811
    ) -> None:
        """M32: the same class, said by Telegram."""
        person = await _person()
        message = await _send(person)
        key = await _edit(person, message)
        telegram.change_refusal = _refused(
            400, "Bad Request: message to edit not found",
        )
        await process_pending_notifications()
        assert await _state(key) == _GONE and len(telegram.changed) == 1
        assert await self._health(client) == (2, 1, 0.0)


class TestAPressAsAnEditEnds:
    @pytest.mark.parametrize(("data", "one_shot", "events_", "owed"), [
        (["old", "new"], False, 1, 0),
        (["old"], True, 1, 1),
        (["new"], False, 0, 0),
        ([], False, 0, 0),
    ])
    async def test_two_sessions(
        self, telegram: _Messenger, data: list[str], one_shot: bool,  # noqa: F811
        events_: int, owed: int,
    ) -> None:
        """M22: the edit's end holds the message, not committed; the press of
        the old button waits for it and is judged by what the message is
        then -- its own press, or a stranger's -- never refused by the
        database."""
        person = await _person()
        message = await _send(person, telegram=_block("old", one_shot=True))
        key = await _edit(person, message, *data)
        async with get_session_factory()() as session:
            job = (await session.scalars(select(Notification.id).where(
                Notification.idempotency_key == key))).one()
        claim = await messages.claim_edit(
            message.ref, job=job, seconds=60, chat=None,
        )
        assert isinstance(claim, messages.Claim)
        factory = get_session_factory()
        with capture_logs() as logs:
            async with factory() as ending:
                await messages.settle_edit(ending, messages.EditEnd(
                    claim, taken=_block(*data, one_shot=one_shot),
                ))
                press = asyncio.create_task(
                    _receive(telegram, _pressed(message, "old")),
                )
                async with factory() as observer:
                    for _ in range(500):
                        waits = await observer.scalar(text(
                            "SELECT count(*) FROM pg_stat_activity WHERE "
                            "wait_event_type = 'Lock' AND query LIKE "
                            "'%telegram_messages%' AND pid <> pg_backend_pid()"
                        ))
                        await observer.rollback()
                        if waits or press.done():
                            break
                        await asyncio.sleep(0.01)
                assert waits == 1, "the two were at once"
                await ending.commit()
            await asyncio.wait_for(press, 10)
        assert [e for e in logs if e["log_level"] == "error"] == []
        assert len(await _presses()) == events_
        assert await _count(TelegramMessageChange) == owed


class TestTheFile:
    @pytest.mark.parametrize(("sent_as", "method"), [
        ("audio", "sendAudio"), ("document", "sendDocument"),
    ])
    async def test_as_it_came(
        self, telegram: _Messenger, sent_as: str, method: str,  # noqa: F811
    ) -> None:
        """M9: by Telegram's own name of the file; the caption is the
        letter's, the buttons as on any message."""
        file = await _guest_file(sent_as)
        message = await _send(
            await _person(), body="A & B", telegram={"file": file, **_block("d")},
        )
        (form,) = telegram.sent
        assert form["method"] == method and form[sent_as] == "tg-file"
        assert form["caption"] == "T\n\nA &amp; B [x]"
        assert form["parse_mode"] == "HTML"
        assert telegram.keyboard() == [[{"text": "b", "callback_data": "d"}]]
        await _receive(telegram, _pressed(message, "d"))
        assert len(await _presses()) == 1

    async def test_the_guests_caption_stays_here(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """M17: the file as the bot received it, a caption under it."""
        update_ = {"update_id": 1, "message": {
            "message_id": 7, "date": 1_700_000_000, "caption": _CAPTION,
            "from": {"id": _PERSON + 9, "is_bot": False, "first_name": "G"},
            "chat": {"id": _PERSON + 9, "type": "private"},
            "document": {"file_id": "tg-doc", "file_unique_id": "u"},
        }}
        await _receive(telegram, update_)
        async with get_session_factory()() as session:
            event = (await session.scalars(select(events.InboundEvent))).one()
        assert event.payload["caption"] == _CAPTION, "the pair"
        await _send(await _person(), telegram={"file": event.payload["file"]})
        (form,) = telegram.sent
        assert form["document"] == "tg-doc" and _CAPTION not in str(form)

    @pytest.mark.parametrize(("chars", "goes"), [(1024, True), (1025, False)])
    async def test_the_length_of_the_caption(
        self, telegram: _Messenger, chars: int, goes: bool,  # noqa: F811
    ) -> None:
        """M8: over the limit it is refused before Telegram, nothing cut.
        Seven of the characters are the template's: "T\\n\\n" and " [x]"."""
        _, key = await _ask(
            await _person(), body="x" * (chars - 7),
            telegram={"file": await _guest_file()},
        )
        await process_pending_notifications()
        assert await _state(key) == (_SENT if goes else _REJECTED)
        assert len(telegram.sent) == int(goes)

    @pytest.mark.parametrize("file", [str(uuid4()), "zq7REF"])
    async def test_a_reference_comms_does_not_keep(
        self, telegram: _Messenger, file: str,  # noqa: F811
    ) -> None:
        result, key = await _ask(await _person(), telegram={"file": file})
        assert result is HandleResult.REJECTED
        reason = await _reason(key)
        assert "telegram.file names no file" in reason and file not in reason

    async def test_forgotten_between_the_intake_and_the_send(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """The job holds the reference alone."""
        _, key = await _ask(
            await _person(), telegram={"file": await _guest_file()},
        )
        async with get_session_factory()() as session, session.begin():
            await session.execute(delete(InboundFile))
        await process_pending_notifications()
        assert await _state(key) == _REJECTED and telegram.sent == []

    async def test_a_file_of_another_bot(
        self, telegram: _Messenger,  # noqa: F811
    ) -> None:
        """Telegram does not know the name: one call, no retry."""
        telegram.file_refusal = _refused(
            400, "Bad Request: wrong file identifier/HTTP URL specified",
        )
        _, key = await _ask(
            await _person(), telegram={"file": await _guest_file()},
        )
        await process_pending_notifications()
        await _pass()
        assert await _state(key) == _REJECTED
        assert telegram.other == ["sendAudio"]
