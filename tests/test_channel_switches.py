# =============================================================================
# G1 -- a recipient switches an outside channel off in their preferences
# =============================================================================
#
# The table channel_opt_outs (migration 0046), the preferences facade
# (GET / PATCH `channels`), forgetting, and the switch-offs in
# app/engine/service.py: resolve (`every` leaves the channel out,
# first_with_address passes it over, a recipient left with none of the
# job's channels is a gate row without a category) and the late gate at
# the send (SUPPRESSED). The sign-in's letter to an address is not a
# recipient's and goes.
#
# MUTATIONS these tests were written against (each turns one red):
#   G1  PATCH does not write the channels          -> TestTheFacade
#   G2  in_app taken by PATCH                      -> TestTheFacade
#   G3  GET says every channel is on               -> TestTheFacade
#   G4  forgetting keeps the switch-offs           -> TestForgetting
#   G5  the write without the recipient's lock     -> TestTheRaces
#   G6  the CHECK of the channel dropped           -> TestTheTable
#   G7  the channels committed apart from the rest -> TestTheFacade
#   G8  `every` ignores the switch-offs            -> TestEvery
#   G9  first_with_address ignores them            -> TestFirstWithAddress
#   G10 first_with_address stops at a switched one -> TestFirstWithAddress
#   G11 every external off makes a no_address      -> TestFirstWithAddress
#   G12 the switch-offs read one recipient a time  -> TestOneRead
#   G13 no gate row / no outcome for the left-out  -> TestTheGate
#   G14 the address's letter asks the switch-offs  -> TestTheSignInLetter
#   G15 no re-check of the switch-off at the send  -> TestTheLateGate
# =============================================================================

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience.models import CategoryMute, ChannelOptOut, Recipient
from app.audience.prefs import set_channel_switched
from app.core.channels import OUTSIDE_CHANNELS
from app.core.config import settings
from app.core.database import get_engine, get_session_factory
from app.engine.constants import (
    DeliveryStatus,
    JournalSubject,
    NotificationStatus,
    TargetType,
)
from app.engine.formatters import EXTERNAL_CHANNELS
from app.engine.models import Notification, NotificationDelivery, NotificationTransition
from app.engine.processor import process_pending_notifications
from app.forgetting import forget_recipient
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from tests.helpers import add_to_group, row_wait, sql_shape
from tests.test_email_channel import _Provider
from tests.test_first_with_address import (
    _NO_ADDRESS,
    _SENT,
    _UNAVAILABLE,
    _channels,
    _declare,
    _intake,
    _off,
    _recipient,
)
from tests.test_login_letter import (
    _ADDRESS,
    _PEPPER,
    _deliveries,
    _one_job,
    _profile_dir,
    _send,
    _start,
)

_THREE = ["in_app", "telegram", "email"]
_BOUND = 10.0
_INBOX = {"in_app": _SENT}


def _prefs(recipient_id: UUID) -> str:
    return f"/api/v1/recipients/{recipient_id}/preferences"


async def _switch(recipient_id: UUID, *channels: str) -> None:
    """Switch `channels` off for the recipient, through the writer."""
    async with get_session_factory()() as session:
        for channel in channels:
            await set_channel_switched(session, recipient_id, channel, on=False)
        await session.commit()


async def _rows(recipient_id: UUID) -> set[str]:
    async with get_session_factory()() as session:
        return set((await session.scalars(
            select(ChannelOptOut.channel)
            .where(ChannelOptOut.recipient_id == recipient_id)
        )).all())


async def _job_state(nid: UUID) -> tuple[str, dict[tuple[UUID, str], Any], list[Any]]:
    """The job's status, its deliveries by (recipient, channel), its gate
    rows as (recipient, category)."""
    async with get_session_factory()() as session:
        job = await session.get(Notification, nid)
        assert job is not None
        deliveries = (await session.execute(
            select(NotificationDelivery)
            .where(NotificationDelivery.notification_id == nid)
        )).scalars().all()
        gates = (await session.execute(
            select(NotificationTransition).where(
                NotificationTransition.notification_id == nid,
                NotificationTransition.subject == JournalSubject.GATE,
            )
        )).scalars().all()
        return (
            job.status,
            {
                (d.recipient_id, d.channel): (d.status, d.failure_class)
                for d in deliveries
            },
            sorted(
                ((g.recipient_id, g.category, g.outcome) for g in gates),
                key=str,
            ),
        )


async def _run(
    session: AsyncSession, channels: list[str], delivery: str | None,
    *, telegram: bool, email: str | None, off: tuple[str, ...] = (),
) -> tuple[str, dict[str, Any], list[Any]]:
    """One recipient with these addresses and switch-offs, one job of
    the type: the job's status, the recipient's deliveries by channel,
    the job's gate rows."""
    _declare(channels, delivery)
    rid = await _recipient(session, telegram=telegram, email=email)
    await _switch(rid, *off)
    nid = await _intake(session, TargetType.USER, str(rid))
    with _channels():
        await process_pending_notifications()
    status, found, gates = await _job_state(nid)
    assert {r for r, _ in found} <= {rid}
    return status, {c: outcome for (_, c), outcome in found.items()}, gates


@pytest.fixture
def both_on(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    from tests.helpers import configure_every_channel

    configure_every_channel(monkeypatch)
    return monkeypatch


# -----------------------------------------------------------------------------
# item 1 -- the list, the table, the facade, forgetting
# -----------------------------------------------------------------------------


class TestTheList:
    def test_the_outside_channels_are_the_address_gates_both_ways(self) -> None:
        assert OUTSIDE_CHANNELS
        assert set(OUTSIDE_CHANNELS) == set(EXTERNAL_CHANNELS)
        assert list(OUTSIDE_CHANNELS) == sorted(OUTSIDE_CHANNELS)
        assert "in_app" not in OUTSIDE_CHANNELS

    async def test_the_check_is_the_list(self, db_session: AsyncSession) -> None:
        """The CHECK of migration 0046, read off the schema."""
        definition = (await db_session.execute(text(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conname = 'ck_channel_opt_outs_channel'"
        ))).scalar_one()
        assert set(definition.split("'")[1::2]) == set(OUTSIDE_CHANNELS)


class TestTheTable:
    async def test_the_inbox_is_refused_by_the_schema(
        self, db_session: AsyncSession,
    ) -> None:
        """The pair: an outside channel is taken."""
        rid = await _recipient(db_session, telegram=True, email=None)
        db_session.add(ChannelOptOut(recipient_id=rid, channel="email"))
        await db_session.commit()
        db_session.add(ChannelOptOut(recipient_id=rid, channel="in_app"))
        with pytest.raises(IntegrityError, match="ck_channel_opt_outs_channel"):
            await db_session.commit()


class TestTheFacade:
    async def test_get_says_every_outside_channel_is_on(
        self, client: AsyncClient, db_session: AsyncSession,
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email=None)
        form = (await client.get(_prefs(rid))).json()
        assert form["channels"] == {"email": True, "telegram": True}

    async def test_patch_switches_off_and_on(
        self, client: AsyncClient, db_session: AsyncSession,
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email=None)
        off = await client.patch(_prefs(rid), json={"channels": {"telegram": False}})
        assert off.status_code == 200, off.text
        assert off.json()["channels"] == {"email": True, "telegram": False}
        assert (await client.get(_prefs(rid))).json()["channels"] == {
            "email": True, "telegram": False,
        }
        assert await _rows(rid) == {"telegram"}
        again = await client.patch(_prefs(rid), json={"channels": {"telegram": False}})
        assert again.status_code == 200 and await _rows(rid) == {"telegram"}
        on = await client.patch(_prefs(rid), json={"channels": {"telegram": True}})
        assert on.json()["channels"] == {"email": True, "telegram": True}
        assert await _rows(rid) == set()

    async def test_an_empty_object_changes_nothing(
        self, client: AsyncClient, db_session: AsyncSession,
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email=None)
        await _switch(rid, "email")
        answer = await client.patch(_prefs(rid), json={"channels": {}})
        assert answer.status_code == 200
        assert await _rows(rid) == {"email"}

    @pytest.mark.parametrize("channels", [
        {"in_app": False}, {"in_app": True}, {"sms": False}, {"llm": False},
    ])
    async def test_what_is_no_outside_channel_is_422_and_writes_nothing(
        self, client: AsyncClient, db_session: AsyncSession,
        channels: dict[str, bool],
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email=None)
        answer = await client.patch(
            _prefs(rid), json={"channels": {"telegram": False, **channels}},
        )
        assert answer.status_code == 422, answer.text
        assert answer.json()["error"]["class"] == "validation"
        assert await _rows(rid) == set()

    @pytest.mark.parametrize("value", ["false", 0, None])
    async def test_a_value_not_a_bool_is_422(
        self, client: AsyncClient, db_session: AsyncSession, value: Any,
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email=None)
        answer = await client.patch(
            _prefs(rid), json={"channels": {"telegram": value}},
        )
        assert answer.status_code == 422
        assert await _rows(rid) == set()

    async def test_one_transaction_with_the_categories(
        self, client: AsyncClient, db_session: AsyncSession,
    ) -> None:
        """A wrong category after the channels: nothing written."""
        rid = await _recipient(db_session, telegram=True, email=None)
        answer = await client.patch(_prefs(rid), json={
            "channels": {"telegram": False},
            "categories": {"no_such_category": True},
        })
        assert answer.status_code == 422
        assert await _rows(rid) == set()

    async def test_a_deleted_recipient_is_409_and_nothing_written(
        self, client: AsyncClient, db_session: AsyncSession,
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email=None)
        async with get_session_factory()() as session:
            await forget_recipient(session, recipient_id=rid, version=2)
            await session.commit()
        answer = await client.patch(_prefs(rid), json={"channels": {"email": False}})
        assert answer.status_code == 409
        assert answer.json()["error"]["class"] == "recipient_deleted"
        assert await _rows(rid) == set()

    async def test_an_unknown_recipient_is_404(self, client: AsyncClient) -> None:
        answer = await client.patch(
            _prefs(uuid4()), json={"channels": {"email": False}},
        )
        assert answer.status_code == 404


class TestForgetting:
    async def test_forgetting_deletes_the_switch_offs(
        self, db_session: AsyncSession,
    ) -> None:
        """The pair: another recipient's stay."""
        gone = await _recipient(db_session, telegram=True, email=None)
        kept = await _recipient(db_session, telegram=True, email=None)
        await _switch(gone, "telegram", "email")
        await _switch(kept, "email")
        async with get_session_factory()() as session:
            await forget_recipient(session, recipient_id=gone, version=2)
            await session.commit()
        assert await _rows(gone) == set()
        assert await _rows(kept) == {"email"}


async def _backend_pid(session: AsyncSession) -> int:
    pid: int = (await session.execute(text("SELECT pg_backend_pid()"))).scalar_one()
    return pid


class _Backend:
    """The pid of a session started in a task, handed over by an event."""

    def __init__(self) -> None:
        self.pid = 0
        self.known = asyncio.Event()

    async def take(self, session: AsyncSession) -> None:
        self.pid = await _backend_pid(session)
        self.known.set()

    async def waiting(self) -> Any:
        await asyncio.wait_for(self.known.wait(), _BOUND)
        return await _until_waiting(self.pid)


async def _until_waiting(pid: int) -> Any:
    for _ in range(int(_BOUND / 0.02)):
        wait = await row_wait(pid)
        if wait is not None:
            return wait
        await asyncio.sleep(0.02)
    raise AssertionError("the session never waited on a row lock")


class TestTheRaces:
    """On real sessions: the switch-off and forgetting queue on the
    recipient's row (app/audience/prefs.py THE ORDER OF ROW LOCKS)."""

    async def test_forgetting_first_the_write_waits_and_is_refused(
        self, db_session: AsyncSession,
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email=None)
        async with get_session_factory()() as forgetting:
            await forget_recipient(forgetting, recipient_id=rid, version=2)

            backend = _Backend()

            async def write() -> Exception | None:
                async with get_session_factory()() as session:
                    await backend.take(session)
                    try:
                        await set_channel_switched(session, rid, "email", on=False)
                    except Exception as refused:
                        await session.rollback()
                        return refused
                    await session.commit()
                    return None

            writing = asyncio.create_task(write())
            waiting = await backend.waiting()
            assert (waiting.relation, waiting.row_lock) == (
                "recipients", "FOR NO KEY UPDATE",
            )
            assert not writing.done()
            await forgetting.commit()
        refused = await asyncio.wait_for(writing, _BOUND)
        assert type(refused).__name__ == "RecipientDeletedError"
        assert await _rows(rid) == set()

    async def test_the_write_first_forgetting_waits_and_deletes_it(
        self, db_session: AsyncSession,
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email=None)
        async with get_session_factory()() as writer:
            await set_channel_switched(writer, rid, "email", on=False)

            backend = _Backend()

            async def forget() -> None:
                async with get_session_factory()() as session:
                    await backend.take(session)
                    await forget_recipient(session, recipient_id=rid, version=2)
                    await session.commit()

            forgetting = asyncio.create_task(forget())
            waiting = await backend.waiting()
            assert (waiting.relation, waiting.row_lock) == ("recipients", "FOR UPDATE")
            assert not forgetting.done()
            await writer.commit()
        await asyncio.wait_for(forgetting, _BOUND)
        assert await _rows(rid) == set()


# -----------------------------------------------------------------------------
# item 2 -- resolve, through the pipeline
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("both_on")
class TestEvery:
    @pytest.mark.parametrize("off,expected", [
        ((), {"in_app": _SENT, "telegram": _SENT, "email": _SENT}),
        (("telegram",), {"in_app": _SENT, "email": _SENT}),
        (("email",), {"in_app": _SENT, "telegram": _SENT}),
        (("telegram", "email"), _INBOX),
    ])
    async def test_a_switched_off_channel_gets_no_delivery(
        self, db_session: AsyncSession,
        off: tuple[str, ...], expected: dict[str, Any],
    ) -> None:
        status, found, gates = await _run(
            db_session, _THREE, "every",
            telegram=True, email="a@example.test", off=off,
        )
        assert found == expected
        assert gates == []
        assert status == NotificationStatus.SENT

    async def test_the_type_without_the_field_alike(
        self, db_session: AsyncSession,
    ) -> None:
        _, found, _ = await _run(
            db_session, _THREE, None,
            telegram=True, email="a@example.test", off=("telegram",),
        )
        assert found == {"in_app": _SENT, "email": _SENT}


@pytest.mark.usefixtures("both_on")
class TestFirstWithAddress:
    @pytest.mark.parametrize("telegram,email,off,expected", [
        (True, "a@example.test", (), {"in_app": _SENT, "telegram": _SENT}),
        (True, "a@example.test", ("telegram",), {"in_app": _SENT, "email": _SENT}),
        (True, None, ("telegram",), {"in_app": _SENT, "email": _NO_ADDRESS}),
        (False, "a@example.test", ("email",),
         {"in_app": _SENT, "telegram": _NO_ADDRESS}),
        (True, "a@example.test", ("telegram", "email"), _INBOX),
        (False, None, ("telegram", "email"), _INBOX),
    ])
    async def test_a_switched_off_channel_is_passed_over(
        self, db_session: AsyncSession, telegram: bool, email: str | None,
        off: tuple[str, ...], expected: dict[str, Any],
    ) -> None:
        """Like a channel without the address; every external switched
        off is the inbox alone -- no no_address."""
        _, found, gates = await _run(
            db_session, _THREE, "first_with_address",
            telegram=telegram, email=email, off=off,
        )
        assert found == expected
        assert gates == []

    async def test_with_the_instance_s_switch(
        self, db_session: AsyncSession, both_on: pytest.MonkeyPatch,
    ) -> None:
        """Telegram off on the instance, e-mail off by the person: the
        one candidate is Telegram, which is unavailable."""
        _off(both_on, "telegram")
        _, found, _ = await _run(
            db_session, _THREE, "first_with_address",
            telegram=True, email="a@example.test", off=("email",),
        )
        assert found == {"in_app": _SENT, "telegram": _UNAVAILABLE}

    async def test_one_switched_off_the_other_without_an_address(
        self, db_session: AsyncSession,
    ) -> None:
        """One job, two recipients: each gets their own choice."""
        _declare(_THREE, "first_with_address")
        group = f"g1-{uuid4()}"
        switched = await _recipient(db_session, telegram=True, email="a@example.test")
        bare = await _recipient(db_session, telegram=False, email=None)
        for rid in (switched, bare):
            await add_to_group(db_session, group, rid)
        await db_session.commit()
        await _switch(switched, "telegram")
        nid = await _intake(db_session, TargetType.GROUP, group)
        with _channels():
            await process_pending_notifications()
        _, found, _ = await _job_state(nid)
        assert found == {
            (switched, "in_app"): _SENT, (switched, "email"): _SENT,
            (bare, "in_app"): _SENT, (bare, "telegram"): _NO_ADDRESS,
        }


@pytest.mark.usefixtures("both_on")
class TestTheGate:
    @pytest.mark.parametrize("delivery", ["every", "first_with_address"])
    async def test_nothing_left_is_a_gate_row_and_suppressed(
        self, db_session: AsyncSession, delivery: str,
    ) -> None:
        """A type without in_app, every external switched off: no
        delivery, a gate row without a category, the job SUPPRESSED."""
        _declare(["telegram", "email"], delivery)
        rid = await _recipient(db_session, telegram=True, email="a@example.test")
        await _switch(rid, "telegram", "email")
        nid = await _intake(db_session, TargetType.USER, str(rid))
        with _channels():
            await process_pending_notifications()
        assert await _job_state(nid) == (
            NotificationStatus.SUPPRESSED, {},
            [(rid, None, DeliveryStatus.SUPPRESSED)],
        )

    async def test_one_left_out_the_other_delivered(
        self, db_session: AsyncSession,
    ) -> None:
        """The pair: the job goes on for the other, and only the one
        left out has the gate row."""
        _declare(["telegram", "email"], "every")
        group = f"g1-{uuid4()}"
        left = await _recipient(db_session, telegram=True, email="a@example.test")
        kept = await _recipient(db_session, telegram=True, email="b@example.test")
        for rid in (left, kept):
            await add_to_group(db_session, group, rid)
        await db_session.commit()
        await _switch(left, "telegram", "email")
        nid = await _intake(db_session, TargetType.GROUP, group)
        with _channels():
            await process_pending_notifications()
        status, found, gates = await _job_state(nid)
        assert status == NotificationStatus.SENT
        assert set(found) == {(kept, "telegram"), (kept, "email")}
        assert gates == [(left, None, DeliveryStatus.SUPPRESSED)]

    async def test_a_muted_recipient_has_the_mute_s_gate_only(
        self, db_session: AsyncSession,
    ) -> None:
        _declare(["telegram", "email"], "every")
        rid = await _recipient(db_session, telegram=True, email="a@example.test")
        await _switch(rid, "telegram", "email")
        db_session.add(CategoryMute(recipient_id=rid, category="unit_updates"))
        await db_session.commit()
        nid = await _intake(db_session, TargetType.USER, str(rid))
        with _channels():
            await process_pending_notifications()
        _, _, gates = await _job_state(nid)
        assert gates == [(rid, "unit_updates", DeliveryStatus.SUPPRESSED)]


@pytest.mark.usefixtures("both_on")
class TestOneRead:
    async def test_a_group_of_five_is_one_read_at_resolve_and_one_at_the_send(
        self, db_session: AsyncSession,
    ) -> None:
        _declare(_THREE, "every")
        group = f"g1-{uuid4()}"
        offs: dict[UUID, tuple[str, ...]] = {}
        for off in [(), ("telegram",), ("email",), ("telegram", "email"), ()]:
            rid = await _recipient(db_session, telegram=True, email="a@example.test")
            await add_to_group(db_session, group, rid)
            offs[rid] = off
        await db_session.commit()
        for rid, off in offs.items():
            await _switch(rid, *off)
        nid = await _intake(db_session, TargetType.GROUP, group)
        seen: list[tuple[str, Any]] = []

        def record(conn: Any, cursor: Any, statement: str, parameters: Any,
                   context: Any, executemany: bool) -> None:
            seen.append((statement, parameters))

        engine = get_engine().sync_engine
        event.listen(engine, "before_cursor_execute", record)
        try:
            with _channels():
                await process_pending_notifications()
        finally:
            event.remove(engine, "before_cursor_execute", record)
        _, found, _ = await _job_state(nid)
        assert set(found) == {
            (rid, channel) for rid, off in offs.items()
            for channel in _THREE if channel not in off
        }
        reads = [
            parameters for statement, parameters in seen
            if sql_shape(statement).table == "channel_opt_outs"
            and sql_shape(statement).verb == "SELECT"
        ]
        assert len(reads) == 2  # resolve, and the late gate of the send
        for parameters in reads:
            (ids,) = parameters
            assert sorted(ids) == sorted(offs)


@pytest.mark.usefixtures("both_on")
class TestTheLateGate:
    @pytest.mark.parametrize("switched", [True, False])
    async def test_a_switch_off_after_resolve_silences_the_delivery(
        self, db_session: AsyncSession, switched: bool,
    ) -> None:
        """Resolved while telegram was on, held by the schedule; switched
        off meanwhile -> SUPPRESSED at the send, its row in the journal,
        the channel not changed. The pair: not switched -> sent."""
        _declare(["in_app", "telegram"], "every")
        rid = await _recipient(db_session, telegram=True, email=None)
        day = (datetime.now(UTC).isoweekday() + 1) % 7 + 1
        await db_session.execute(
            update(Recipient).where(Recipient.id == rid).values(
                allowed_windows=[{"day": day, "from": 0, "to": 1}],
                timezone="UTC",
            )
        )
        await db_session.commit()
        nid = await _intake(db_session, TargetType.USER, str(rid))
        with _channels():
            await process_pending_notifications()
        _, held, _ = await _job_state(nid)
        assert {status for status, _ in held.values()} == {DeliveryStatus.PENDING}
        if switched:
            await _switch(rid, "telegram")
        await db_session.execute(
            update(Recipient).where(Recipient.id == rid).values(allowed_windows=None)
        )
        await db_session.execute(
            update(NotificationDelivery)
            .where(NotificationDelivery.notification_id == nid)
            .values(next_retry_at=datetime.now(UTC) - timedelta(seconds=1))
        )
        await db_session.commit()
        with _channels() as on:
            await process_pending_notifications()
        status, found, _ = await _job_state(nid)
        telegram = (DeliveryStatus.SUPPRESSED, None) if switched else _SENT
        assert found == {(rid, "in_app"): _SENT, (rid, "telegram"): telegram}
        assert on["telegram"].sent.calls == (0 if switched else 1)
        assert status == NotificationStatus.SENT
        async with get_session_factory()() as session:
            last = (await session.execute(
                select(NotificationTransition).where(
                    NotificationTransition.notification_id == nid,
                    NotificationTransition.channel == "telegram",
                    NotificationTransition.subject == JournalSubject.DELIVERY,
                ).order_by(NotificationTransition.id.desc()).limit(1)
            )).scalar_one()
        assert last.outcome == telegram[0]


# -----------------------------------------------------------------------------
# item 3 -- the sign-in's letter goes
# -----------------------------------------------------------------------------


@pytest.fixture
def letter_deploy(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> Any:
    monkeypatch.setattr(settings, "login_code_pepper", _PEPPER)
    monkeypatch.setattr(settings, "default_language", "en")
    monkeypatch.setattr(settings, "languages", "en,ru")
    registry.reset()
    install_profile(load_profile(FileProfileSource(_profile_dir(tmp_path))))
    yield
    registry.reset()


@pytest.mark.usefixtures("letter_deploy")
class TestTheSignInLetter:
    async def test_it_goes_to_an_address_whose_person_switched_email_off(
        self, db_session: AsyncSession,
    ) -> None:
        """The person whose address it is switched e-mail off: the letter
        of a sign-in to that address still goes. The pair: a job of a
        type for people to the same person goes nowhere."""
        person_id = await _recipient(db_session, telegram=False, email=_ADDRESS)
        await _switch(person_id, "email")
        await _start()
        provider = _Provider()
        await _send(provider)
        (delivery,) = await _deliveries((await _one_job()).id)
        assert delivery.status == DeliveryStatus.SENT
        assert delivery.recipient_id is None
        assert len(provider.requests) == 1
        nid = await _intake_for(db_session, person_id)
        await _send(provider)
        status, found, gates = await _job_state(nid)
        assert (status, found) == (NotificationStatus.SUPPRESSED, {})
        assert gates == [(person_id, None, DeliveryStatus.SUPPRESSED)]
        assert len(provider.requests) == 1


async def _intake_for(session: AsyncSession, recipient_id: UUID) -> UUID:
    from app.engine.service import create_notification
    from tests.helpers import intake_fields

    job = await create_notification(
        session, **intake_fields(), type="unit_event_email", title="T",
        body="B", target_type=TargetType.USER, target_value=str(recipient_id),
    )
    await session.commit()
    return job.id
