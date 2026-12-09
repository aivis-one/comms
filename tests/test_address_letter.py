# =============================================================================
# G2 -- a product's letter to an address outside the address book
# =============================================================================
#
# The type field `address_target`, the target `address` of a request
# (the stream, app/transport/events.py; the service, create_notification),
# the letter's row (address_letters, migration 0048) cleared at the
# outcome, the delivery without a recipient, and the format spec of
# comms' own `{x:mask_email}` (app/profile/template_fields.py).
#
# MUTATIONS these tests were written against (each turns one red):
#   G2-1  address_target takes a value not a bool   -> TestTheField
#   G2-2  true taken beside another channel         -> TestTheField
#   G2-3  the default is true                       -> TestTheField
#   G2-4  intake does not ask the type's field      -> TestIntake
#   G2-5  the address's form goes unchecked         -> TestIntake
#   G2-6  a refusal echoes the address              -> TestIntake
#   G2-7  the address kept in target_value          -> TestIntake
#   G2-8  the address not cleared at the outcome    -> TestTheLetter
#   G2-9  the intake's line logs the address        -> TestIntake
#   G2-10 the letter to the address lowercased      -> TestTheLetter
#   G2-11 a recipient row made for the address      -> TestTheLetter
#   G2-12 the mask without the domain's last label  -> TestTheMask
#   G2-13 a value that is no address not `***`      -> TestTheMask
#   G2-14 the loader's dry run refuses mask_email   -> TestTheMask
#   G2-15 reminder_cancel takes the target address  -> TestIntake
#   G2-16 an email block taken with the address     -> TestIntake
#   G2-17 the language of the request ignored       -> TestTheLetter
# =============================================================================

import json
import shutil
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs
from uuid import uuid4

import pytest
import yaml
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from app.audience.models import Recipient
from app.core.config import settings
from app.core.constants import MSG_TYPE_KEYS
from app.core.exceptions import ProfileError, ValidationError
from app.engine.constants import DeliveryStatus, NotificationStatus
from app.engine.models import (
    Notification,
    NotificationDelivery,
    ProductAddressLetter,
)
from app.engine.service import intake_outcomes_for
from app.engine.template_engine import render_field
from app.profile.loader import (
    SCHEMA_VERSION,
    FileProfileSource,
    RawProfile,
    install_profile,
    load_profile,
    parse_profile,
)
from app.profile.registry import registry
from app.profile.template_fields import mask_email
from app.transport.events import parse_event
from app.transport.handlers import HandleResult, handle_event
from tests.conftest import FIXTURE_PROFILE_DIR
from tests.test_email_channel import _Provider
from tests.test_login_letter import _send

_TYPE = "g2_changed"
_ADDRESS = "Anna.K@Example.COM"
_SHEETS = {
    "en": {_TYPE: {"email": {
        "subject": "Your address changed to {new_address:mask_email}",
        "body": "en: {old_address} -> {new_address:mask_email}",
    }}},
    "ru": {_TYPE: {"email": {
        "subject": "Адрес изменён на {new_address:mask_email}",
        "body": "ru: {old_address} -> {new_address:mask_email}",
    }}},
}


def _profile(tmp_path: Path) -> Path:
    root = tmp_path / "profile"
    shutil.copytree(FIXTURE_PROFILE_DIR, root)
    types = root / "types.yaml"
    doc = yaml.safe_load(types.read_text(encoding="utf-8"))
    doc["types"][_TYPE] = {"channels": ["email"], "address_target": True}
    types.write_text(yaml.safe_dump(doc), encoding="utf-8")
    for locale, extra in _SHEETS.items():
        with (root / "templates" / f"{locale}.yaml").open(
            "a", encoding="utf-8",
        ) as out:
            out.write("\n" + yaml.safe_dump(extra, allow_unicode=True))
    return root


@pytest.fixture
def g2_profile(tmp_path: Path) -> Any:
    registry.reset()
    install_profile(load_profile(FileProfileSource(_profile(tmp_path))))
    yield
    registry.reset()


def _request(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "v": 1,
        "idempotency_key": f"g2-{uuid4().hex}",
        "type": _TYPE,
        "target_type": "address",
        "target_value": _ADDRESS,
        "title": "T",
        "body": "B",
        "action_data": {
            "old_address": _ADDRESS, "new_address": "new.mail@domain.org",
        },
    }
    data.update(overrides)
    return {k: v for k, v in data.items() if v is not None}


async def _handle(session: AsyncSession, data: dict[str, Any]) -> HandleResult:
    entry = {"event": "notification_request", "data": json.dumps(data)}
    return await handle_event(session, parse_event(entry))


async def _reason(session: AsyncSession, key: str) -> str:
    (outcome,) = await intake_outcomes_for(session, key)
    return str(outcome.reason)


async def _job(session: AsyncSession, key: str) -> Notification:
    return (await session.execute(
        select(Notification).where(Notification.idempotency_key == key)
    )).scalar_one()


async def _row(session: AsyncSession, job_id: Any) -> ProductAddressLetter:
    row = await session.get(ProductAddressLetter, job_id)
    assert row is not None
    await session.refresh(row)
    return row


# -----------------------------------------------------------------------------
# item 1 -- the field
# -----------------------------------------------------------------------------


def _parse(record: dict[str, Any]) -> Any:
    types: dict[str, Any] = {key: {"category": "msg_cat"} for key in MSG_TYPE_KEYS}
    types["t"] = record
    raw = RawProfile(types={"version": SCHEMA_VERSION, "types": types})
    return parse_profile(raw, llm_set_names=("llm.text",)).types["t"]


class TestTheField:
    def test_true_with_the_email_alone(self) -> None:
        record = _parse({"channels": ["email"], "address_target": True})
        assert record.value("address_target") is True

    def test_not_declared_is_false(self) -> None:
        record = _parse({"channels": ["email"]})
        assert record.value("address_target") is False

    @pytest.mark.parametrize("channels", [["in_app", "email"], ["telegram"]])
    def test_true_beside_another_channel_is_refused(
        self, channels: list[str],
    ) -> None:
        with pytest.raises(ProfileError) as caught:
            _parse({"channels": channels, "address_target": True})
        assert "type 't' declares `address_target: true`" in str(caught.value)

    @pytest.mark.parametrize("value", ["true", 1, None])
    def test_a_value_not_a_bool_is_refused(self, value: Any) -> None:
        with pytest.raises(ProfileError) as caught:
            _parse({"channels": ["email"], "address_target": value})
        assert "address_target" in str(caught.value)
        assert "expected true or false" in str(caught.value)

    def test_an_llm_type_refuses_it(self) -> None:
        with pytest.raises(ProfileError) as caught:
            _parse({
                "channels": ["llm"], "llm_sets": ["llm.text"],
                "address_target": False,
            })
        assert "declares `address_target`, which concerns a person" in str(
            caught.value,
        )


# -----------------------------------------------------------------------------
# item 4 -- the mask
# -----------------------------------------------------------------------------


class TestTheMask:
    @pytest.mark.parametrize("value,masked", [
        ("anna.k@example.com", "a***@e***.com"),
        ("x@mail.example.co.uk", "x***@m***.uk"),
        ("anna", "***"),
        ("a@b", "a***@b***"),
        ("@x.com", "***"),
        ("a@.com", "***"),
        ("a@b.", "***"),
        ("a@b@c.com", "***"),
        (5, "***"),
        ("", "***"),
    ])
    def test_the_rule(self, value: Any, masked: str) -> None:
        assert mask_email(value) == masked

    @pytest.mark.usefixtures("g2_profile")
    def test_rendered_in_a_template(self) -> None:
        rendered = render_field(
            notification_type=_TYPE, channel="email", field="subject",
            locale="en", variables={"new_address": "anna.k@example.com"},
        )
        assert rendered is not None
        assert rendered.text == "Your address changed to a***@e***.com"
        missing = render_field(
            notification_type=_TYPE, channel="email", field="subject",
            locale="en", variables={},
        )
        assert missing is not None
        assert missing.text == "Your address changed to {new_address}"
        assert missing.unresolved == ("new_address",)

    def test_the_start_knows_it_and_refuses_it_with_more(
        self, tmp_path: Path,
    ) -> None:
        """The profile with the spec loads; the spec with anything beside
        it is refused as any spec Python does not take."""
        load_profile(FileProfileSource(_profile(tmp_path)))
        broken = tmp_path / "broken"
        shutil.copytree(_profile(tmp_path / "b"), broken)
        en = broken / "templates" / "en.yaml"
        en.write_text(
            en.read_text(encoding="utf-8").replace(
                "{new_address:mask_email}\n", "{new_address:mask_email:>9}\n",
                1,
            ),
            encoding="utf-8",
        )
        with pytest.raises(ProfileError) as caught:
            load_profile(FileProfileSource(broken))
        assert "broken format spec" in str(caught.value)


# -----------------------------------------------------------------------------
# item 2 -- the intake
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("g2_profile")
class TestIntake:
    async def test_taken_and_the_job_keeps_no_address(
        self, db_session: AsyncSession,
    ) -> None:
        data = _request()
        with capture_logs() as logs:
            assert await _handle(db_session, data) is HandleResult.PROCESSED
        job = await _job(db_session, data["idempotency_key"])
        assert (job.target_type, job.target_value) == ("address", "")
        row = await _row(db_session, job.id)
        assert (row.address, row.language) == (_ADDRESS, settings.default_language)
        (line,) = [e for e in logs if e["event"] == "notification_request_materialized"]
        assert line["target"] == "address"
        assert _ADDRESS not in repr(logs)
        assert await _handle(db_session, data) is HandleResult.DUPLICATE

    async def test_a_type_without_the_field_is_refused(
        self, db_session: AsyncSession,
    ) -> None:
        data = _request(type="unit_event_email")
        assert await _handle(db_session, data) is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        assert "does not take the target address" in reason

    @pytest.mark.parametrize("address", [
        "anna", " anna@example.com", "anna@example.com ",
        "a@b.com,c@d.com", "a@b.com;c@d.com", "an na@example.com",
        "a@" + "b" * 316 + ".com",
    ])
    async def test_an_address_of_another_form_is_refused_without_it(
        self, db_session: AsyncSession, address: str,
    ) -> None:
        data = _request(target_value=address)
        assert await _handle(db_session, data) is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        assert "field 'target_value' must be one e-mail address" in reason
        assert address.strip() not in reason

    async def test_the_widest_address_is_taken(
        self, db_session: AsyncSession,
    ) -> None:
        """The pair of the width: 320 characters."""
        address = "a@" + "b" * 314 + ".com"
        assert len(address) == 320
        data = _request(target_value=address)
        assert await _handle(db_session, data) is HandleResult.PROCESSED

    async def test_an_email_block_is_refused(
        self, db_session: AsyncSession,
    ) -> None:
        data = _request(email={"subject": "S", "text": "T"})
        assert await _handle(db_session, data) is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        assert "may not carry 'email' with the target address" in reason

    @pytest.mark.parametrize("language", ["de", "EN"])
    async def test_a_language_not_of_the_instance_is_refused(
        self, db_session: AsyncSession, language: str,
    ) -> None:
        data = _request(language=language)
        assert await _handle(db_session, data) is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        assert "field 'language' must be one of the instance's languages" in reason

    async def test_a_language_with_another_target_is_refused(
        self, db_session: AsyncSession,
    ) -> None:
        """A recipient's language is their own: refused under the key."""
        data = _request(target_type="all", target_value="*", language="ru")
        assert await _handle(db_session, data) is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        assert "field 'language' goes only with target_type address" in reason

    def test_a_cancel_takes_no_address(self) -> None:
        data = {
            "v": 1, "correlation": "c", "types": [_TYPE],
            "target_type": "address", "target_value": _ADDRESS,
        }
        with pytest.raises(ValidationError) as caught:
            parse_event({"event": "reminder_cancel", "data": json.dumps(data)})
        assert "target_type must be one of user/group/all," in str(caught.value)


# -----------------------------------------------------------------------------
# item 3 -- the letter
# -----------------------------------------------------------------------------


@pytest.fixture
def email_on(monkeypatch: pytest.MonkeyPatch) -> None:
    from tests.helpers import configure_every_channel

    configure_every_channel(monkeypatch)


def _sent(provider: _Provider) -> list[dict[str, list[str]]]:
    return [parse_qs(request.content.decode()) for request in provider.requests]


@pytest.mark.usefixtures("g2_profile", "email_on")
class TestTheLetter:
    @pytest.mark.parametrize("language,body", [
        (None, "en: Anna.K@Example.COM -> n***@d***.org"),
        ("ru", "ru: Anna.K@Example.COM -> n***@d***.org"),
    ])
    async def test_it_goes_to_the_address_as_entered(
        self, db_session: AsyncSession, language: str | None, body: str,
    ) -> None:
        people = await db_session.scalar(select(func.count()).select_from(Recipient))
        data = _request(language=language)
        assert await _handle(db_session, data) is HandleResult.PROCESSED
        await db_session.commit()
        provider = _Provider()
        await _send(provider)
        (letter,) = _sent(provider)
        assert letter["to"] == [_ADDRESS]
        assert letter["text"] == [body]
        job = await _job(db_session, data["idempotency_key"])
        await db_session.refresh(job)
        assert job.status == NotificationStatus.SENT
        (delivery,) = (await db_session.execute(
            select(NotificationDelivery)
            .where(NotificationDelivery.notification_id == job.id)
        )).scalars().all()
        assert (delivery.channel, delivery.recipient_id, delivery.status) == (
            "email", None, DeliveryStatus.SENT,
        )
        assert await db_session.scalar(
            select(func.count()).select_from(Recipient),
        ) == people
        row = await _row(db_session, job.id)
        assert row.address is None
        assert row.language == (language or settings.default_language)
