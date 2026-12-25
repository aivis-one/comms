"""A-3: the letter of a sign-in by a code -- a job to an address outside
the address book (app/engine/login_letter.py, app/engine/service.py,
app/engine/formatters.py, app/profile/loader.py, migration 0045).

THROUGH THE REAL PIPELINE, the provider on httpx.MockTransport: a start
makes one job of the type login.email_code -- lane interactive, the
attempt's term, no recipient row -- and one letter goes to the address
as it was entered, its text the profile's with the code, in the language
asked or the instance's default. A locked address makes no job. The
attempt and its job commit together. A letter not sent by its term is
not sent. The code is in no row and no log line after the outcome (and
masked before it); the address is in none but the attempt's. The inbox,
the address book and forgetting never meet the delivery; the channel's
health counts it. The start refuses a profile that cannot carry the
letter when the option is on. The target "address" is no intake's.

Mutations: a job for a locked address (M1), the address normalized (M2),
the code in the clear (M3), the code in action_data (M4), the letter
kept past the outcome (M5), no term (M6), no lane or type check at the
start (M7, M8), the gates of a person on the address's delivery (M9),
the target "address" taken by the intake (M10), the address in the log
(M11), the job in a transaction of its own (M12), the CHECKs (M13), the
language ignored (M16) -- each red here.
"""

import json
import re
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from structlog.testing import capture_logs

from app.audience.models import Recipient
from app.core.config import settings
from app.core.constants import LOGIN_LETTER_TYPE
from app.core.database import get_session_factory
from app.core.exceptions import ProfileError, ValidationError
from app.engine.constants import ADDRESS_TARGET, DeliveryStatus
from app.engine.health import window_counts
from app.engine.login_letter import start_code_with_letter
from app.engine.models import LoginLetter, Notification, NotificationDelivery
from app.engine.processor import process_pending_notifications
from app.engine.service import create_notification, withdraw_recipient
from app.login.codes import (
    CodeStarted,
    LetterOrder,
    Purpose,
    Surface,
    check_code,
    mask_code,
    start_code,
)
from app.login.models import LoginCode
from app.profile.loader import (
    FileProfileSource,
    install_profile,
    install_profile_from_settings,
    load_profile,
    login_letter_problems,
)
from app.profile.registry import registry
from tests.helpers import create_recipient, intake_fields
from tests.test_email_channel import _formatter, _Provider

_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "profile"
_PEPPER = "unit" + "-a3-" + "pepper-mark"
_ADDRESS = "Anna.K@Example.COM"
_LABEL = "Telegram @unit" + "-a3"

_TYPE = """
  login.email_code:
    channels: [email]
    lane: interactive
"""
_SHEETS = {
    "en": (
        "\nlogin.email_code:\n  email:\n"
        '    subject: "Code {code}"\n'
        '    body: "Your code {code} for {purpose}, '
        '{expires_minutes} min.{link_label}"\n'
    ),
    "ru": (
        "\nlogin.email_code:\n  email:\n"
        '    subject: "Kod {code}"\n'
        '    body: "Vash kod {code}.{link_label}"\n'
    ),
}


def _profile_dir(
    root: Path, type_yaml: str = _TYPE, sheets: dict[str, str] | None = None,
) -> Path:
    shutil.copytree(_FIXTURE / "templates", root / "templates")
    types = (_FIXTURE / "types.yaml").read_text(encoding="utf-8")
    (root / "types.yaml").write_text(types + type_yaml, encoding="utf-8")
    for locale, sheet in (_SHEETS if sheets is None else sheets).items():
        path = root / "templates" / f"{locale}.yaml"
        path.write_text(
            path.read_text(encoding="utf-8") + sheet, encoding="utf-8",
        )
    return root


@pytest.fixture(scope="module")
def letter_profile(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return _profile_dir(tmp_path_factory.mktemp("letter_profile"))


@pytest.fixture(autouse=True)
def deploy(monkeypatch: pytest.MonkeyPatch, letter_profile: Path) -> Iterator[None]:
    monkeypatch.setattr(settings, "login_code_pepper", _PEPPER)
    monkeypatch.setattr(settings, "default_language", "en")
    monkeypatch.setattr(settings, "languages", "en,ru")
    registry.reset()
    install_profile(load_profile(FileProfileSource(letter_profile)))
    yield
    registry.reset()


async def _start(**given: Any) -> CodeStarted:
    started = await start_code_with_letter(
        surface=given.pop("surface", Surface.PRODUCT),
        purpose=given.pop("purpose", Purpose.SIGN_IN),
        address=given.pop("address", _ADDRESS),
        **given,
    )
    assert isinstance(started, CodeStarted), started
    return started


async def _send(provider: _Provider) -> None:
    with patch(
        "app.engine.service.get_formatter", return_value=_formatter(provider),
    ):
        await process_pending_notifications()


async def _jobs() -> list[Notification]:
    async with get_session_factory()() as session:
        return list((await session.execute(
            select(Notification).where(Notification.type == LOGIN_LETTER_TYPE)
        )).scalars())


async def _one_job() -> Notification:
    (job,) = await _jobs()
    return job


async def _letter(job_id: Any) -> LoginLetter | None:
    async with get_session_factory()() as session:
        return await session.get(LoginLetter, job_id)


async def _deliveries(job_id: Any) -> list[NotificationDelivery]:
    async with get_session_factory()() as session:
        return list((await session.execute(
            select(NotificationDelivery)
            .where(NotificationDelivery.notification_id == job_id)
        )).scalars())


async def _dump() -> str:
    """Every row of every table a letter touches, as text."""
    async with get_session_factory()() as session:
        parts = []
        for table in (
            "notifications", "notification_deliveries",
            "notification_transitions", "login_letters", "intake_outcomes",
            "login_codes",
        ):
            parts += list((await session.execute(text(
                f"SELECT row_to_json(t)::text FROM {table} t"
            ))).scalars())
    return "\n".join(parts)


async def _age_job(job_id: Any) -> None:
    """The job's term passed."""
    async with get_session_factory()() as session:
        await session.execute(
            text(
                "UPDATE notifications SET scheduled_at = now() - interval "
                "'20 minutes', expiry_at = now() - interval '1 second' "
                "WHERE id = :id"
            ),
            {"id": job_id},
        )
        await session.commit()


def _wrong(code: str | None) -> str:
    return f"{(int(code or '0') + 1) % 10**6:06d}"


# =============================================================================
# item 1 -- the job and its letter
# =============================================================================


class TestTheLetter:
    async def test_one_letter_to_the_address_as_entered(self) -> None:
        started = await _start()
        job = await _one_job()
        assert job.target_type == ADDRESS_TARGET
        assert job.channels == ["email"] and job.lane == "interactive"
        assert job.expiry_at == started.expires_at
        assert job.action_data == {"purpose": "sign_in", "expires_minutes": 10}
        provider = _Provider()
        await _send(provider)
        fields = provider.fields()
        assert fields["to"] == _ADDRESS  # as entered, not in lower case
        assert fields["subject"] == f"Code {started.code}"
        assert fields["text"] == f"Your code {started.code} for sign_in, 10 min."
        (delivery,) = await _deliveries(job.id)
        assert delivery.status == DeliveryStatus.SENT
        assert delivery.recipient_id is None
        async with get_session_factory()() as session:
            assert await session.scalar(select(func.count(Recipient.id))) == 0

    async def test_a_link_letter_carries_its_label(self) -> None:
        started = await _start(
            purpose=Purpose.LINK, link_label=_LABEL, link_key="unit-key",
        )
        provider = _Provider()
        await _send(provider)
        assert provider.fields()["text"] == (
            f"Your code {started.code} for link, 10 min.{_LABEL}"
        )

    @pytest.mark.parametrize(("language", "subject"), [
        ("ru", "Kod"), (None, "Code"),
    ], ids=["asked", "default"])
    async def test_the_language(self, language: str | None, subject: str) -> None:
        started = await _start(language=language)
        provider = _Provider()
        await _send(provider)
        assert provider.fields()["subject"] == f"{subject} {started.code}"
        letter = await _letter((await _one_job()).id)
        assert letter is not None
        assert letter.language == (language or "en")

    async def test_a_locked_address_gets_no_letter(self) -> None:
        for _ in range(3):
            dead = await _start()
            for _ in range(5):
                await check_code(
                    dead.attempt, _wrong(dead.code), surface=Surface.PRODUCT,
                )
        assert len(await _jobs()) == 3
        locked = await _start()
        assert locked.code is None
        assert len(await _jobs()) == 3  # no job for the locked start
        provider = _Provider()
        await _send(provider)
        assert len(provider.requests) == 3  # the three earlier letters only

    async def test_the_attempt_and_its_job_commit_together(self) -> None:
        async def broken(session: Any, order: LetterOrder) -> None:
            raise RuntimeError("down")

        with pytest.raises(RuntimeError):
            await start_code(
                surface=Surface.PRODUCT, purpose=Purpose.SIGN_IN,
                address=_ADDRESS, on_started=broken,
            )
        registry.reset()  # the type gone: the job cannot be made
        with pytest.raises(ValidationError):
            await start_code_with_letter(
                surface=Surface.PRODUCT, purpose=Purpose.SIGN_IN, address=_ADDRESS,
            )
        async with get_session_factory()() as session:
            count = select(func.count()).select_from(LoginCode)
            assert await session.scalar(count) == 0
        assert await _jobs() == []

    async def test_the_intake_takes_no_address_target(self) -> None:
        """A request of a type that does not declare address_target is
        not sent to an address: the intake refuses the target.

        Until G2 the words were "Invalid target_type", and right: the
        target address was comms' own, for the sign-in's letter alone,
        refused for every type. G2 opened it to a type that declares
        `address_target: true` -- this one does not, so it is refused
        still, by the words of the type's field."""
        async with get_session_factory()() as session:
            with pytest.raises(
                ValidationError,
                match=r"type unit_event_email does not take the target address",
            ):
                await create_notification(
                    session, **intake_fields(), type="unit_event_email",
                    title="T", body="B", target_type=ADDRESS_TARGET,
                    target_value="x",
                )

    async def test_the_log_names_no_address(self) -> None:
        with capture_logs() as logs:
            started = await _start()
            await _send(_Provider())
        created = [e for e in logs if e["event"] == "notification_created"]
        assert created and created[0]["target"] == ADDRESS_TARGET
        dump = json.dumps(logs, default=str)
        assert _ADDRESS not in dump and _ADDRESS.lower() not in dump
        assert started.code is not None and started.code not in dump


# =============================================================================
# item 2 -- the term
# =============================================================================


class TestTheTerm:
    async def test_not_sent_before_its_resolve(self) -> None:
        await _start()
        job = await _one_job()
        await _age_job(job.id)
        provider = _Provider()
        await _send(provider)
        assert provider.requests == []
        assert (await _one_job()).status == "expired"
        letter = await _letter(job.id)
        assert letter is not None and (letter.address, letter.code) == (None, None)

    async def test_not_sent_after_a_transient_failure(self) -> None:
        await _start()
        job = await _one_job()
        await _send(_Provider(status=503))
        letter = await _letter(job.id)
        assert letter is not None and letter.code is not None  # still waiting
        await _age_job(job.id)
        provider = _Provider()
        await _send(provider)
        assert provider.requests == []
        (delivery,) = await _deliveries(job.id)
        assert delivery.status == DeliveryStatus.EXPIRED
        letter = await _letter(job.id)
        assert letter is not None and (letter.address, letter.code) == (None, None)


# =============================================================================
# item 3 -- the code in no row
# =============================================================================


class TestTheCode:
    async def test_masked_while_it_waits(self) -> None:
        started = await _start(purpose=Purpose.LINK, link_label=_LABEL,
                               link_key="unit-key")
        job = await _one_job()
        letter = await _letter(job.id)
        assert letter is not None and started.code is not None
        assert letter.code == mask_code(started.code, str(job.id))
        assert letter.code != started.code
        assert (letter.address, letter.link_label) == (_ADDRESS, _LABEL)
        assert started.code not in await _dump()

    @pytest.mark.parametrize("status", [200, 400], ids=["sent", "failed"])
    async def test_gone_after_the_outcome(self, status: int) -> None:
        started = await _start(purpose=Purpose.LINK, link_label=_LABEL,
                               link_key="unit-key")
        await _send(_Provider(status=status, payload={"message": "refused"}))
        job = await _one_job()
        assert job.status in ("sent", "failed")
        letter = await _letter(job.id)
        assert letter is not None
        assert (letter.address, letter.code, letter.link_label) == (None, None, None)
        assert letter.language == "en"  # the pair: the row is still there
        dump = await _dump()
        assert started.code is not None and started.code not in dump
        # The address in the attempt's row only (A-2: until taken or a
        # day) -- the pair: there it is; the job, its letter and its
        # journal have none of it.
        assert _ADDRESS in dump
        async with get_session_factory()() as session:
            rows = list((await session.execute(text(
                "SELECT row_to_json(t)::text FROM notifications t "
                "UNION ALL SELECT row_to_json(t)::text FROM login_letters t "
                "UNION ALL SELECT row_to_json(t)::text "
                "FROM notification_transitions t"
            ))).scalars())
        assert rows and not any(_ADDRESS in row or _LABEL in row for row in rows)


# =============================================================================
# item 4 -- nobody's delivery; the channel's answer
# =============================================================================


class TestNobodysDelivery:
    async def test_the_address_book_and_forgetting_never_meet_it(
        self, db_session: Any,
    ) -> None:
        recipient = await create_recipient(db_session)
        recipient.email = _ADDRESS
        await db_session.commit()
        await _start()
        job = await _one_job()
        async with get_session_factory()() as session:
            assert await withdraw_recipient(session, recipient.id) == 0
            await session.commit()
        provider = _Provider()
        await _send(provider)
        (delivery,) = await _deliveries(job.id)
        assert delivery.recipient_id is None
        assert delivery.status == DeliveryStatus.SENT

    async def test_the_channel_health_counts_it(self) -> None:
        await _start()
        await _send(_Provider())
        now = datetime.now(UTC)
        async with get_session_factory()() as session:
            rows = (await session.execute(
                window_counts(now - timedelta(minutes=5), now),
            )).all()
        assert ("email", "accepted", None, 1) in [tuple(row) for row in rows]


# =============================================================================
# the start: a profile that cannot carry the letter
# =============================================================================


class TestTheStart:
    def test_the_fixture_profile_lacks_the_type(self) -> None:
        problems = login_letter_problems(
            load_profile(FileProfileSource(_FIXTURE)), ["en", "ru"],
        )
        assert len(problems) == 1 and LOGIN_LETTER_TYPE in problems[0]

    @pytest.mark.parametrize(("type_yaml", "sheets", "word"), [
        (_TYPE.replace("[email]", "[email, in_app]"), None, "channels"),
        (_TYPE.replace("interactive", "normal"), None, "lane"),
        (_TYPE, {"en": _SHEETS["en"]}, "in ru"),
        (_TYPE, {"en": _SHEETS["en"], "ru": _SHEETS["ru"].replace(
            '    body: "Vash kod {code}.{link_label}"\n', "")}, "no email body in ru"),
    ], ids=["channels", "lane", "language", "field"])
    def test_each_problem_named(
        self, tmp_path: Path, type_yaml: str, sheets: dict[str, str] | None,
        word: str,
    ) -> None:
        root = _profile_dir(tmp_path, type_yaml, sheets)
        try:
            profile = load_profile(FileProfileSource(root))
        except ProfileError as refused:  # a language the profile lacks
            assert word == "in ru" and "login.email_code" in str(refused)
            return
        problems = login_letter_problems(profile, ["en", "ru"])
        assert len(problems) == 1 and word in problems[0], problems

    def test_the_pair_a_good_profile(self, letter_profile: Path) -> None:
        profile = load_profile(FileProfileSource(letter_profile))
        assert login_letter_problems(profile, ["en", "ru"]) == []

    @pytest.mark.parametrize(("enabled", "refused"), [
        ("true", True), ("false", False),
    ])
    def test_the_start_refuses_only_with_the_option(
        self, monkeypatch: pytest.MonkeyPatch, enabled: str, refused: bool,
    ) -> None:
        monkeypatch.setattr(settings, "templates_dir", str(_FIXTURE))
        monkeypatch.setattr(settings, "login_email_enabled", enabled)
        registry.reset()
        if refused:
            with pytest.raises(ProfileError, match=re.escape(LOGIN_LETTER_TYPE)):
                install_profile_from_settings()
        else:
            assert install_profile_from_settings() is True


# =============================================================================
# the CHECKs of migration 0045, each with its pair
# =============================================================================


async def _people_job() -> Any:
    async with get_session_factory()() as session:
        job = await create_notification(
            session, **intake_fields(), type="unit_event_email", title="T",
            body="B", target_type="all", target_value="*",
        )
        await session.commit()
        return job.id


async def _refused(constraint: str, sql: str, **values: Any) -> None:
    async with get_session_factory()() as session:
        with pytest.raises(IntegrityError) as caught:
            await session.execute(text(sql), values)
    cause: Any = caught.value.orig.__cause__  # type: ignore[union-attr]
    assert cause.constraint_name == constraint


async def _accepted(sql: str, **values: Any) -> None:
    async with get_session_factory()() as session:
        await session.execute(text(sql), values)
        await session.rollback()


_DELIVERY = (
    "INSERT INTO notification_deliveries (id, notification_id, recipient_id, "
    "channel, status, attempts, rate_limit_deferrals) VALUES "
    "(gen_random_uuid(), :id, NULL, :channel, 'pending', 0, 0)"
)
_JOURNAL = (
    "INSERT INTO notification_transitions (notification_id, recipient_id, "
    "channel, subject, step, outcome, attempt) VALUES (:id, NULL, :channel, "
    "'channel', 'deliver', 'accepted', 1)"
)
_LETTER = (
    "INSERT INTO login_letters (notification_id, address, code, link_label, "
    "language) VALUES (:id, :address, :code, :label, 'en')"
)


class TestTheChecks:
    async def test_an_email_may_have_no_recipient_others_may_not(self) -> None:
        job_id = await _people_job()
        await _accepted(_DELIVERY, id=job_id, channel="email")
        await _accepted(_JOURNAL, id=job_id, channel="email")
        for channel in ("telegram", "in_app"):
            await _refused(
                "ck_deliveries_recipient_by_channel", _DELIVERY,
                id=job_id, channel=channel,
            )
            await _refused(
                "ck_transitions_subject_shape", _JOURNAL,
                id=job_id, channel=channel,
            )

    @pytest.mark.parametrize(("values", "check"), [
        ({"address": "a@example.org", "code": None, "label": None}, "cleared"),
        ({"address": None, "code": "123456", "label": None}, "cleared"),
        ({"address": "a@example.org", "code": "12345x", "label": None}, "code"),
        ({"address": None, "code": None, "label": "x"}, "label"),
    ])
    async def test_a_letter_refused(self, values: dict[str, Any], check: str) -> None:
        job_id = await _people_job()
        await _refused(f"ck_login_letters_{check}", _LETTER, id=job_id, **values)

    @pytest.mark.parametrize("values", [
        {"address": "a@example.org", "code": "123456", "label": "x"},
        {"address": "a@example.org", "code": "123456", "label": None},
        {"address": None, "code": None, "label": None},
    ], ids=["link", "open", "cleared"])
    async def test_the_pair_accepted(self, values: dict[str, Any]) -> None:
        job_id = await _people_job()
        await _accepted(_LETTER, id=job_id, **values)
