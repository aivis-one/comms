# =============================================================================
# B -- a type delivered to the first external channel with an address
# =============================================================================
#
# The profile field `delivery` (every | first_with_address), its snapshot
# on the job (first_with_address_jobs, migration 0044), and the choice in
# app/engine/service.py resolve_notification -- through the real
# pipeline: intake, the processor, the formatters' address gates.
#
# MUTATIONS these tests were written against (each turns one red):
#   M1  the loader takes any value of `delivery`    -> TestTheField
#   M2  the default is first_with_address           -> TestTheField,
#                                                      TestAsToday
#   M3  `delivery` taken on an llm type             -> TestTheField
#   M4  first_with_address with in_app alone taken  -> TestTheField
#   M5  the choice takes the LAST external channel  -> TestTheChoice
#   M6  in_app dropped under first_with_address     -> TestTheChoice
#   M7  no address: no delivery / one per channel   -> TestTheChoice
#   M8  the e-mail gate is `email is not None`      -> TestTheChoice
#   M9  the addresses read one recipient at a time  -> TestOneRead
#   M10 the choice applied to `every` too           -> TestAsToday
#   M11 the rule read from the registry at resolve  -> TestTheSnapshot
#   M12 intake writes no snapshot row               -> TestTheSnapshot
#   M13 the snapshot's foreign key without CASCADE  -> TestTheSnapshot
#   M14 the addresses read FOR UPDATE               -> TestForgetting
#   M15 a channel switched off on the instance kept -> TestTheInstance
# =============================================================================

import asyncio
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
import yaml
from sqlalchemy import delete, event, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience.models import CategoryMute, Recipient
from app.audience.sync import snapshot_fingerprint
from app.cli import validate_profile_at
from app.core.channels import switched_off_reason
from app.core.config import settings
from app.core.constants import MSG_TYPE_KEYS
from app.core.database import get_engine, get_session_factory
from app.core.exceptions import ProfileError
from app.engine import processor
from app.engine import service as service_module
from app.engine.constants import (
    DeliveryStatus,
    FailureClass,
    NotificationStatus,
    TargetType,
)
from app.engine.formatters import (
    EXTERNAL_CHANNELS,
    EmailFormatter,
    TelegramFormatter,
    UnavailableChannelFormatter,
    has_address,
)
from app.engine.models import FirstWithAddressJob, Notification, NotificationDelivery
from app.engine.processor import process_pending_notifications
from app.engine.service import create_notification
from app.forgetting import forget_recipient
from app.profile.loader import (
    CHANNEL_NAMES,
    DELIVERY,
    SCHEMA_VERSION,
    RawProfile,
    parse_profile,
)
from app.profile.registry import Decided, Layer, TypeRecord, registry
from tests.helpers import (
    add_to_group,
    configure_every_channel,
    intake_fields,
    next_telegram_id,
    row_wait,
    sql_shape,
)

_REPO = Path(__file__).resolve().parents[1]
_FIXTURE = _REPO / "tests" / "fixtures" / "profile"
_TYPE = "unit_event_in_app"     # category unit_updates, channels re-declared
_CATEGORY = "unit_updates"
_THREE = ["in_app", "telegram", "email"]
_BOUND = 10.0

# An address the book takes and comms cannot send to (formatters.py
# _usable_email_address): no `@`; two addresses in one value.
_NO_AT = "anna"
_TWO = "a@example.test;b@example.test"


# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------


def _declare(channels: list[str], delivery: str | None) -> None:
    """The test type routed to `channels`, with `delivery` declared (or
    left to the default when None)."""
    record = registry.record_of(_TYPE)
    assert record is not None
    fields = dict(record.fields)
    fields["channels"] = Decided(tuple(channels), Layer.PROFILE, "test")
    if delivery is not None:
        fields["delivery"] = Decided(delivery, Layer.PROFILE, "test")
    registry.register_type(
        _TYPE, category=registry.category_of(_TYPE),
        record=TypeRecord(fields=fields),
    )


async def _recipient(
    session: AsyncSession, *, telegram: bool, email: str | None,
) -> UUID:
    """A recipient with or without a Telegram id, and this e-mail value.
    Built here, not by create_recipient, which always gives a chat."""
    telegram_id = next_telegram_id() if telegram else None
    recipient = Recipient(
        id=uuid4(), version=1,
        snapshot_fingerprint=snapshot_fingerprint(
            telegram_id=telegram_id, email=email, locale="en",
            timezone=None, active=True,
        ),
        telegram_id=telegram_id, email=email, locale="en", active=True,
    )
    session.add(recipient)
    await session.commit()
    return recipient.id


async def _intake(
    session: AsyncSession, target_type: str, target_value: str,
) -> UUID:
    job = await create_notification(
        session, **intake_fields(), type=_TYPE, title="T", body="B",
        target_type=target_type, target_value=target_value,
    )
    await session.commit()
    return job.id


async def _deliveries(nid: UUID) -> tuple[str, dict[tuple[UUID, str], Any]]:
    """The job's status; its deliveries by (recipient, channel)."""
    async with get_session_factory()() as session:
        job = await session.get(Notification, nid)
        assert job is not None
        rows = (await session.execute(
            select(NotificationDelivery)
            .where(NotificationDelivery.notification_id == nid)
        )).scalars().all()
        found = {}
        for row in rows:
            assert row.recipient_id is not None
            key = (row.recipient_id, row.channel)
            assert key not in found
            found[key] = (row.status, row.failure_class)
        return job.status, found


class _Sent:
    """A channel that takes every letter."""

    def __init__(self) -> None:
        self.calls = 0

    async def deliver(self, *args: Any) -> bool:
        self.calls += 1
        return True


class _External:
    """An external channel with the real formatter's address gate: a
    recipient its gate refuses goes to the REAL formatter, which ends the
    delivery failed no_address before any network; one it takes is sent."""

    def __init__(self, real: Any, channel: str) -> None:
        self._real = real
        self._channel = channel
        self.sent = _Sent()

    async def deliver(
        self, notification: Any, delivery: Any, recipient: Recipient,
    ) -> bool:
        if has_address(
            self._channel,
            telegram_id=recipient.telegram_id, email=recipient.email,
        ):
            return await self.sent.deliver()
        result: bool = await self._real.deliver(notification, delivery, recipient)
        return result


@contextmanager
def _channels() -> Iterator[dict[str, Any]]:
    """Every channel the instance has ON (settings) answers as described
    above; a channel switched off answers as the real deploy does --
    UnavailableChannelFormatter, the outcome "channel unavailable"."""
    states = settings.channel_states
    on = {
        "in_app": _Sent(),
        "telegram": _External(
            TelegramFormatter(bot=object(), bot_url="https://t.me/unit_test_bot"),
            "telegram",
        ),
        "email": _External(
            EmailFormatter(
                client=object(), api_base_url="https://unit-test.invalid",
                api_key="k", domain="mg.unit-test.invalid",
                from_address="comms@unit-test.invalid",
            ),
            "email",
        ),
    }

    def pick(channel: str) -> Any:
        if channel == "in_app" or states[channel] == "live":
            return on[channel]
        return UnavailableChannelFormatter(channel, switched_off_reason(channel))

    with patch.object(service_module, "get_formatter", side_effect=pick):
        yield on


def _off(monkeypatch: pytest.MonkeyPatch, channel: str) -> None:
    monkeypatch.setattr(settings, f"{channel}_enabled", "false")


@pytest.fixture
def both_on(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    configure_every_channel(monkeypatch)
    return monkeypatch


_SENT = (DeliveryStatus.SENT, None)
_NO_ADDRESS = (DeliveryStatus.FAILED, FailureClass.NO_ADDRESS)
_UNAVAILABLE = (DeliveryStatus.FAILED, FailureClass.CONFIGURATION)


async def _one(
    session: AsyncSession, channels: list[str], delivery: str | None,
    *, telegram: bool, email: str | None,
) -> tuple[str, dict[str, Any]]:
    """One recipient, one job of the type, the pipeline run: the job's
    status and the recipient's deliveries by channel."""
    _declare(channels, delivery)
    rid = await _recipient(session, telegram=telegram, email=email)
    nid = await _intake(session, TargetType.USER, str(rid))
    with _channels():
        await process_pending_notifications()
    status, found = await _deliveries(nid)
    assert {r for r, _ in found} == {rid}
    return status, {channel: outcome for (_, channel), outcome in found.items()}


# -----------------------------------------------------------------------------
# item 1 -- the field
# -----------------------------------------------------------------------------


def _parse(record: dict[str, Any]) -> Any:
    types: dict[str, Any] = {key: {"category": "msg_cat"} for key in MSG_TYPE_KEYS}
    types["t"] = record
    raw = RawProfile(types={"version": SCHEMA_VERSION, "types": types})
    return parse_profile(raw, llm_set_names=("llm.text",)).types["t"]


def _refusal(record: dict[str, Any]) -> str:
    with pytest.raises(ProfileError) as refused:
        _parse(record)
    return str(refused.value)


class TestTheField:
    def test_the_values_are_the_two(self) -> None:
        assert DELIVERY == ("every", "first_with_address")

    @pytest.mark.parametrize("value", ["every", "first_with_address"])
    def test_each_value_is_taken_and_decided_by_the_profile(
        self, value: str,
    ) -> None:
        record = _parse({"channels": _THREE, "delivery": value})
        assert record.value("delivery") == value
        assert record.fields["delivery"].layer is Layer.PROFILE

    def test_not_declared_is_every_by_default(self) -> None:
        record = _parse({"channels": _THREE})
        decided = record.fields["delivery"]
        assert (decided.value, decided.layer) == ("every", Layer.DEFAULT)
        assert decided.source == "comms default: delivery not declared"

    @pytest.mark.parametrize("value", [
        "first", "First_With_Address", "", None, True, ["every"],
    ])
    def test_any_other_value_refuses_naming_the_type_and_the_field(
        self, value: Any,
    ) -> None:
        message = _refusal({"channels": _THREE, "delivery": value})
        assert "'t'" in message and "delivery" in message
        assert "every, first_with_address" in message

    def test_in_app_alone_refuses_first_with_address(self) -> None:
        """Nothing to choose from. The pair: one external channel beside
        it is a type the rule takes."""
        message = _refusal({
            "channels": ["in_app"], "delivery": "first_with_address",
        })
        assert "type 't' declares `delivery: first_with_address`" in message
        assert "routes to 'in_app' alone" in message
        record = _parse({
            "channels": ["in_app", "email"], "delivery": "first_with_address",
        })
        assert record.value("delivery") == "first_with_address"

    def test_in_app_alone_takes_every(self) -> None:
        """Only first_with_address needs an external channel."""
        assert _parse({"channels": ["in_app"], "delivery": "every"}).value(
            "delivery",
        ) == "every"

    def test_an_llm_type_refuses_the_field(self) -> None:
        """A model has no addresses. The pair: the same type without the
        field is taken."""
        model = {"channels": ["llm"], "llm_sets": ["llm.text"]}
        assert _parse(model).value("delivery") == "every"
        message = _refusal({**model, "delivery": "every"})
        assert "declares `delivery`, which concerns a person" in message

    def test_validate_knows_the_field(self, tmp_path: Path) -> None:
        """`comms validate --profile`: the field taken, a wrong value named."""
        root = tmp_path / "profile"
        shutil.copytree(_FIXTURE, root)
        path = root / "types.yaml"
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        doc["types"]["b_fallback"] = {
            "channels": _THREE, "delivery": "first_with_address",
        }
        path.write_text(yaml.safe_dump(doc), encoding="utf-8")
        assert validate_profile_at(str(root)) == ()
        doc["types"]["b_fallback"]["delivery"] = "fallback"
        path.write_text(yaml.safe_dump(doc), encoding="utf-8")
        (finding,) = validate_profile_at(str(root))
        assert "b_fallback" in finding and "delivery" in finding


class TestTheGates:
    def test_the_gates_are_every_external_channel(self) -> None:
        """Both ways: every channel of the service but in_app and llm has
        an address gate, and nothing else has one."""
        external = set(CHANNEL_NAMES) - {"in_app", "llm"}
        assert external
        assert set(EXTERNAL_CHANNELS) == external

    @pytest.mark.parametrize("telegram_id,email,telegram,mail", [
        (7, "a@example.test", True, True),
        (None, None, False, False),
        (None, _NO_AT, False, False),
        (None, _TWO, False, False),
        (None, " a@example.test ", False, True),
    ])
    def test_a_gate_answers_by_its_own_field(
        self, telegram_id: int | None, email: str | None,
        telegram: bool, mail: bool,
    ) -> None:
        assert has_address("telegram", telegram_id=telegram_id, email=email) is telegram
        assert has_address("email", telegram_id=telegram_id, email=email) is mail


# -----------------------------------------------------------------------------
# item 2 -- the choice, through the pipeline
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("both_on")
class TestTheChoice:
    @pytest.mark.parametrize("telegram,email,expected", [
        (True, "a@example.test", {"in_app": _SENT, "telegram": _SENT}),
        (True, None, {"in_app": _SENT, "telegram": _SENT}),
        (False, "a@example.test", {"in_app": _SENT, "email": _SENT}),
        (False, None, {"in_app": _SENT, "telegram": _NO_ADDRESS}),
        (False, _NO_AT, {"in_app": _SENT, "telegram": _NO_ADDRESS}),
        (False, _TWO, {"in_app": _SENT, "telegram": _NO_ADDRESS}),
    ])
    async def test_in_app_and_the_first_external_with_an_address(
        self, db_session: AsyncSession,
        telegram: bool, email: str | None, expected: dict[str, Any],
    ) -> None:
        """[in_app, telegram, email]: the inbox always, plus Telegram
        when there is a chat, else e-mail when there is a usable address,
        else ONE delivery in Telegram that ends no_address."""
        _, found = await _one(
            db_session, _THREE, "first_with_address",
            telegram=telegram, email=email,
        )
        assert found == expected

    async def test_the_order_of_the_list_decides(
        self, db_session: AsyncSession,
    ) -> None:
        """Both addresses, e-mail listed first: e-mail."""
        _, found = await _one(
            db_session, ["in_app", "email", "telegram"], "first_with_address",
            telegram=True, email="a@example.test",
        )
        assert found == {"in_app": _SENT, "email": _SENT}

    async def test_without_in_app_and_without_an_address(
        self, db_session: AsyncSession,
    ) -> None:
        """No inbox listed and no address: the one delivery, no_address,
        and the job failed -- the product's data, seen in the journal."""
        status, found = await _one(
            db_session, ["telegram", "email"], "first_with_address",
            telegram=False, email=None,
        )
        assert found == {"telegram": _NO_ADDRESS}
        assert status == NotificationStatus.FAILED

    async def test_a_muted_category_is_no_reason_for_another_channel(
        self, db_session: AsyncSession,
    ) -> None:
        """A recipient who muted the type's category gets nothing -- the
        choice never meets them. The pair: the same recipient unmuted
        gets the inbox and Telegram."""
        _declare(_THREE, "first_with_address")
        muted = await _recipient(db_session, telegram=True, email="a@example.test")
        db_session.add(CategoryMute(recipient_id=muted, category=_CATEGORY))
        await db_session.commit()
        nid = await _intake(db_session, TargetType.USER, str(muted))
        with _channels():
            await process_pending_notifications()
        assert await _deliveries(nid) == (NotificationStatus.SUPPRESSED, {})
        await db_session.execute(delete(CategoryMute))
        await db_session.commit()
        nid = await _intake(db_session, TargetType.USER, str(muted))
        with _channels():
            await process_pending_notifications()
        _, found = await _deliveries(nid)
        assert set(found) == {(muted, "in_app"), (muted, "telegram")}


@pytest.mark.usefixtures("both_on")
class TestOneRead:
    async def test_a_group_of_five_is_one_read_of_their_addresses(
        self, db_session: AsyncSession,
    ) -> None:
        """Five recipients, each with other addresses, one job for their
        group: each gets their own choice, and the addresses come in ONE
        statement whose ids travel as ONE array parameter."""
        shapes = [
            (True, "a@example.test", "telegram"),
            (True, None, "telegram"),
            (False, "b@example.test", "email"),
            (False, None, "telegram"),
            (False, _NO_AT, "telegram"),
        ]
        group = f"b-{uuid4()}"
        chosen: dict[UUID, str] = {}
        for telegram, email, channel in shapes:
            rid = await _recipient(db_session, telegram=telegram, email=email)
            await add_to_group(db_session, group, rid)
            chosen[rid] = channel
        await db_session.commit()
        _declare(_THREE, "first_with_address")
        nid = await _intake(db_session, TargetType.GROUP, group)

        seen: list[tuple[str, Any]] = []

        def record(conn: Any, cursor: Any, statement: str, parameters: Any,
                   context: Any, executemany: bool) -> None:
            seen.append((statement, parameters))

        sync_engine = get_engine().sync_engine
        event.listen(sync_engine, "before_cursor_execute", record)
        try:
            with _channels():
                await process_pending_notifications()
        finally:
            event.remove(sync_engine, "before_cursor_execute", record)

        _, found = await _deliveries(nid)
        assert set(found) == {
            pair for rid, channel in chosen.items()
            for pair in ((rid, "in_app"), (rid, channel))
        }
        reads = [
            (statement, parameters) for statement, parameters in seen
            if sql_shape(statement).table == "recipients"
            and sql_shape(statement).columns
            == "recipients.id, recipients.telegram_id, recipients.email"
        ]
        assert len(reads) == 1
        ((_, parameters),) = reads
        (ids,) = parameters
        assert sorted(ids) == sorted(chosen)


# -----------------------------------------------------------------------------
# item 2 -- a channel switched off on the instance (the owner's answer to
# the gate: passed over like one without an address)
# -----------------------------------------------------------------------------


class TestTheInstance:
    async def test_telegram_off_goes_to_e_mail(
        self, db_session: AsyncSession, both_on: pytest.MonkeyPatch,
    ) -> None:
        """A chat, an address, Telegram off on the instance: the inbox
        and e-mail -- not "channel unavailable" in Telegram."""
        _off(both_on, "telegram")
        _, found = await _one(
            db_session, _THREE, "first_with_address",
            telegram=True, email="a@example.test",
        )
        assert found == {"in_app": _SENT, "email": _SENT}

    async def test_telegram_off_and_no_address_is_no_address_in_e_mail(
        self, db_session: AsyncSession, both_on: pytest.MonkeyPatch,
    ) -> None:
        """A chat, no usable address, Telegram off: the one delivery is in
        the first channel that is ON, and ends no_address."""
        _off(both_on, "telegram")
        _, found = await _one(
            db_session, _THREE, "first_with_address",
            telegram=True, email=None,
        )
        assert found == {"in_app": _SENT, "email": _NO_ADDRESS}

    async def test_every_external_off_is_one_unavailable_in_the_first(
        self, db_session: AsyncSession, both_on: pytest.MonkeyPatch,
    ) -> None:
        """Both off: the one delivery in the first external of the list,
        "channel unavailable", as every delivery into a switched-off
        channel."""
        _off(both_on, "telegram")
        _off(both_on, "email")
        _, found = await _one(
            db_session, _THREE, "first_with_address",
            telegram=True, email="a@example.test",
        )
        assert found == {"in_app": _SENT, "telegram": _UNAVAILABLE}

    async def test_every_keeps_the_switched_off_channel(
        self, db_session: AsyncSession, both_on: pytest.MonkeyPatch,
    ) -> None:
        """The pair: `every` goes on delivering into it, as before B."""
        _off(both_on, "telegram")
        _, found = await _one(
            db_session, _THREE, "every", telegram=True, email="a@example.test",
        )
        assert found == {"in_app": _SENT, "telegram": _UNAVAILABLE, "email": _SENT}


# -----------------------------------------------------------------------------
# item 3 -- `every` and no field: as before B
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("both_on")
class TestAsToday:
    @pytest.mark.parametrize("delivery", ["every", None])
    @pytest.mark.parametrize("telegram,email,expected", [
        (True, "a@example.test",
         {"in_app": _SENT, "telegram": _SENT, "email": _SENT}),
        (False, None,
         {"in_app": _SENT, "telegram": _NO_ADDRESS, "email": _NO_ADDRESS}),
    ])
    async def test_a_delivery_in_each_channel(
        self, db_session: AsyncSession, delivery: str | None,
        telegram: bool, email: str | None, expected: dict[str, Any],
    ) -> None:
        _, found = await _one(
            db_session, _THREE, delivery, telegram=telegram, email=email,
        )
        assert found == expected


# -----------------------------------------------------------------------------
# item 4 -- the snapshot
# -----------------------------------------------------------------------------


async def _snapshot_rows(nid: UUID) -> int:
    async with get_session_factory()() as session:
        return len((await session.execute(
            select(FirstWithAddressJob)
            .where(FirstWithAddressJob.notification_id == nid)
        )).all())


@pytest.mark.usefixtures("both_on")
class TestTheSnapshot:
    async def test_intake_writes_the_row_for_first_with_address_only(
        self, db_session: AsyncSession,
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email="a@example.test")
        _declare(_THREE, "first_with_address")
        first = await _intake(db_session, TargetType.USER, str(rid))
        _declare(_THREE, "every")
        every = await _intake(db_session, TargetType.USER, str(rid))
        assert (await _snapshot_rows(first), await _snapshot_rows(every)) == (1, 0)

    @pytest.mark.parametrize("at_intake,at_resolve,expected", [
        ("first_with_address", "every", {"in_app", "telegram"}),
        ("every", "first_with_address", {"in_app", "telegram", "email"}),
    ])
    async def test_a_profile_changed_after_intake_changes_nothing(
        self, db_session: AsyncSession,
        at_intake: str, at_resolve: str, expected: set[str],
    ) -> None:
        rid = await _recipient(db_session, telegram=True, email="a@example.test")
        _declare(_THREE, at_intake)
        nid = await _intake(db_session, TargetType.USER, str(rid))
        _declare(_THREE, at_resolve)
        with _channels():
            await process_pending_notifications()
        _, found = await _deliveries(nid)
        assert {channel for _, channel in found} == expected

    async def test_the_row_goes_with_its_job(
        self, db_session: AsyncSession,
    ) -> None:
        """Deleting the job (retention's statement) takes the row."""
        rid = await _recipient(db_session, telegram=True, email="a@example.test")
        _declare(_THREE, "first_with_address")
        nid = await _intake(db_session, TargetType.USER, str(rid))
        assert await _snapshot_rows(nid) == 1
        await db_session.execute(delete(Notification).where(Notification.id == nid))
        await db_session.commit()
        assert await _snapshot_rows(nid) == 0


# -----------------------------------------------------------------------------
# item 2 -- forgetting against the choice, on real sessions
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("both_on")
class TestForgetting:
    async def test_the_tombstone_holds_the_insert_not_the_read(
        self, db_session: AsyncSession,
    ) -> None:
        """Forgetting holds the recipient row FOR UPDATE, uncommitted.
        The attempt reads the addresses past it (a plain read takes no
        row lock) and waits in the insert of its deliveries, on the
        foreign key's KEY SHARE -- the wait every attempt has today.
        After the tombstone commits, the deliveries are closed
        recipient_inactive by the late activity gate: nothing is sent,
        and no no_address is made of the cleared addresses."""
        _declare(_THREE, "first_with_address")
        rid = await _recipient(db_session, telegram=True, email="a@example.test")
        nid = await _intake(db_session, TargetType.USER, str(rid))

        async with get_session_factory()() as forgetting:
            await forget_recipient(forgetting, recipient_id=rid, version=2)
            with _channels() as on:
                attempt = asyncio.create_task(
                    processor._attempt_job(nid, asyncio.Semaphore(4)),
                )
                waiting = None
                for _ in range(int(_BOUND / 0.02)):
                    pids = (await forgetting.execute(text(
                        "SELECT pid FROM pg_stat_activity "
                        "WHERE wait_event_type = 'Lock' "
                        "AND datname = current_database() "
                        "AND pid <> pg_backend_pid()"
                    ))).scalars().all()
                    waits = [w for w in [await row_wait(p) for p in pids] if w]
                    if waits:
                        (waiting,) = waits
                        break
                    await asyncio.sleep(0.02)
                assert waiting is not None, "the attempt never waited"
                assert (waiting.relation, waiting.row_lock) == (
                    "recipients", "FOR KEY SHARE",
                )
                assert not attempt.done()
                await forgetting.commit()
                await asyncio.wait_for(attempt, _BOUND)
            sends = sum(channel.calls for channel in (
                on["in_app"], on["telegram"].sent, on["email"].sent,
            ))
        _, found = await _deliveries(nid)
        assert sends == 0
        inactive = (DeliveryStatus.RECIPIENT_INACTIVE, None)
        assert found == {
            (rid, "in_app"): inactive, (rid, "telegram"): inactive,
        }

