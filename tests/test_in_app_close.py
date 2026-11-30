# =============================================================================
# R-2 -- the bell's text: a render of nothing tears no attempt; a delivery
# closed SENT from the journal by any path keeps its text
# =============================================================================
#
# app/engine/formatters.py render_in_app answers None when none of the
# sheet's fields rendered (review 2.1: a row of neither field broke
# ck_in_app_texts_some and rolled the whole attempt back, to the ceiling);
# app/engine/service.py close_waiting_deliveries renders the inbox text of
# an accepted in_app delivery it closes SENT -- expiry, cancellation,
# forgetting, the ceiling (review 2.6) -- by _keep_rendered_in_app, the
# helper the next attempt uses too.
#
# MUTATIONS these tests were written against (each turns one red):
#   R2-1 render_in_app answers a letter of neither field -> TestTheEmptyRender
#   R2-2 the rendered field lost beside the failed one   -> TestTheEmptyRender
#   R2-3 close_waiting_deliveries keeps no text          -> TestTheClosingPaths
#   R2-4 the close renders in the default language       -> TestTheClosingPaths
#   R2-5 the next attempt's closing keeps no text        -> tests/test_in_app_sheet.py
#                                                           TestTheTornAttempt
# =============================================================================

import asyncio
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
import yaml
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience.models import Recipient
from app.audience.sync import snapshot_fingerprint
from app.core.database import get_session_factory
from app.engine import journal, processor
from app.engine.constants import DeliveryStatus, NotificationStatus, TargetType
from app.engine.models import InAppText, Notification, NotificationDelivery
from app.engine.processor import process_pending_notifications
from app.engine.service import (
    close_notifications,
    create_notification,
    list_recipient_deliveries,
)
from app.forgetting import forget_recipient
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from tests.conftest import FIXTURE_PROFILE_DIR
from tests.helpers import add_to_group, intake_fields, row_wait
from tests.test_transition_journal import _poisoned_rollup

_BOUND = 10.0
_TYPES = {"r2_body": ["in_app"], "r2_both": ["in_app"], "r2_text": ["in_app"]}
_SHEETS = {
    "en": {
        "r2_body": {"in_app": {"body": "sum {amount:,.2f}"}},
        "r2_both": {"in_app": {"title": "T {who}", "body": "sum {amount:,.2f}"}},
        "r2_text": {"in_app": {"title": "{who} -- en", "body": "en body"}},
    },
    "ru": {
        "r2_body": {"in_app": {"body": "сумма {amount:,.2f}"}},
        "r2_both": {"in_app": {
            "title": "Заголовок {who}", "body": "сумма {amount:,.2f}",
        }},
        "r2_text": {"in_app": {"title": "{who} -- ru", "body": "ru body"}},
    },
}


@pytest.fixture
def r2_profile(tmp_path: Path) -> Any:
    root = tmp_path / "profile"
    shutil.copytree(FIXTURE_PROFILE_DIR, root)
    types = root / "types.yaml"
    doc = yaml.safe_load(types.read_text(encoding="utf-8"))
    for key, channels in _TYPES.items():
        doc["types"][key] = {"category": "unit_updates", "channels": channels}
    types.write_text(yaml.safe_dump(doc), encoding="utf-8")
    for locale, extra in _SHEETS.items():
        with (root / "templates" / f"{locale}.yaml").open(
            "a", encoding="utf-8",
        ) as out:
            out.write("\n" + yaml.safe_dump(extra, allow_unicode=True))
    registry.reset()
    install_profile(load_profile(FileProfileSource(root)))
    yield
    registry.reset()


async def _person(session: AsyncSession, locale: str | None) -> UUID:
    recipient = Recipient(
        id=uuid4(), version=1,
        snapshot_fingerprint=snapshot_fingerprint(
            telegram_id=None, email=None, locale=locale,
            timezone=None, active=True,
        ),
        telegram_id=None, email=None, locale=locale, active=True,
    )
    session.add(recipient)
    await session.commit()
    return recipient.id


async def _job(
    session: AsyncSession, type: str, target_type: str, target_value: str,
    amount: Any,
) -> UUID:
    job = await create_notification(
        session, **intake_fields(), type=type, title="REQ title",
        body="REQ body", target_type=target_type, target_value=target_value,
        action_data={"who": "Anna", "amount": amount},
    )
    await session.commit()
    return job.id


async def _state(nid: UUID) -> tuple[str, list[str], list[tuple[Any, Any]]]:
    """The job's status, its deliveries' statuses, its inbox texts."""
    async with get_session_factory()() as session:
        job = await session.get(Notification, nid)
        assert job is not None
        statuses = sorted((await session.execute(
            select(NotificationDelivery.status)
            .where(NotificationDelivery.notification_id == nid)
        )).scalars().all())
        texts = (await session.execute(
            select(InAppText.title, InAppText.body)
            .join(
                NotificationDelivery,
                NotificationDelivery.id == InAppText.delivery_id,
            )
            .where(NotificationDelivery.notification_id == nid)
        )).all()
        return job.status, statuses, [tuple(row) for row in texts]


async def _inbox(recipient: UUID) -> list[tuple[str, str]]:
    async with get_session_factory()() as session:
        items, _ = await list_recipient_deliveries(
            session, recipient, channel_filter="in_app",
        )
    return [(item["title"], item["body"]) for item in items]


# -----------------------------------------------------------------------------
# item 1 -- a render of nothing
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("r2_profile")
class TestTheEmptyRender:
    async def test_the_review_s_case_tears_no_attempt(
        self, db_session: AsyncSession,
    ) -> None:
        """The review's case: a body of a number's spec, the amount sent
        as a string. Two recipients, one job: the attempt goes through,
        every delivery of it closed SENT, no inbox text, the inbox shows
        the job's own."""
        group = f"r2-{uuid4()}"
        people = []
        for locale in ("en", "ru"):
            rid = await _person(db_session, locale)
            await add_to_group(db_session, group, rid)
            people.append(rid)
        await db_session.commit()
        nid = await _job(db_session, "r2_body", TargetType.GROUP, group, "12")
        await process_pending_notifications()
        assert await _state(nid) == (
            NotificationStatus.SENT, [DeliveryStatus.SENT] * 2, [],
        )
        for rid in people:
            assert await _inbox(rid) == [("REQ title", "REQ body")]

    async def test_one_field_rendered_is_kept_alone(
        self, db_session: AsyncSession,
    ) -> None:
        rid = await _person(db_session, "en")
        nid = await _job(db_session, "r2_both", TargetType.USER, str(rid), "12")
        await process_pending_notifications()
        assert await _state(nid) == (
            NotificationStatus.SENT, [DeliveryStatus.SENT], [("T Anna", None)],
        )
        assert await _inbox(rid) == [("T Anna", "REQ body")]

    async def test_the_pair_a_number_renders_both(
        self, db_session: AsyncSession,
    ) -> None:
        rid = await _person(db_session, "en")
        nid = await _job(db_session, "r2_both", TargetType.USER, str(rid), 12)
        await process_pending_notifications()
        assert (await _state(nid))[2] == [("T Anna", "sum 12.00")]


# -----------------------------------------------------------------------------
# item 2 -- closed SENT from the journal by a closing path
# -----------------------------------------------------------------------------


async def _torn(session: AsyncSession, locale: str | None) -> tuple[UUID, UUID]:
    """A job whose attempt handed its in_app letter to the channel and
    tore before its commit: the channel's answer is journaled, the
    delivery still waits, its inbox text went with the rollback."""
    rid = await _person(session, locale)
    # Resolved in an attempt of its own, held by the schedule: the
    # delivery exists, committed, waiting.
    day = (datetime.now(UTC).isoweekday() + 1) % 7 + 1
    await session.execute(
        update(Recipient).where(Recipient.id == rid).values(
            allowed_windows=[{"day": day, "from": 0, "to": 1}], timezone="UTC",
        )
    )
    await session.commit()
    nid = await _job(session, "r2_text", TargetType.USER, str(rid), 1)
    await process_pending_notifications()
    await session.execute(
        update(Recipient).where(Recipient.id == rid).values(allowed_windows=None)
    )
    await session.execute(
        update(NotificationDelivery)
        .where(NotificationDelivery.notification_id == nid)
        .values(next_retry_at=datetime.now(UTC) - timedelta(seconds=1))
    )
    await session.commit()
    # The attempt that sends it tears after the channel's answer.
    with patch.object(processor, "rollup_notification", _poisoned_rollup):
        await process_pending_notifications()
    _, statuses, texts = await _state(nid)
    assert (statuses, texts) == ([DeliveryStatus.PENDING], [])
    async with get_session_factory()() as check:
        accepted = await journal.accepted_answers(check, [nid])
    assert len(accepted) == 1
    return rid, nid


async def _expire(nid: UUID, rid: UUID) -> None:
    async with get_session_factory()() as session:
        await close_notifications(
            session, Notification.id == nid, NotificationStatus.EXPIRED,
        )
        await session.commit()


async def _cancel(nid: UUID, rid: UUID) -> None:
    async with get_session_factory()() as session:
        await close_notifications(
            session, Notification.id == nid, NotificationStatus.CANCELLED,
        )
        await session.commit()


async def _ceiling(nid: UUID, rid: UUID) -> None:
    async with get_session_factory()() as session:
        job = (await session.execute(
            select(Notification).where(Notification.id == nid).with_for_update()
        )).scalar_one()
        await processor._close_at_ceiling(session, job)
        await session.commit()


async def _forget(nid: UUID, rid: UUID) -> None:
    async with get_session_factory()() as session:
        await forget_recipient(session, recipient_id=rid, version=2)
        await session.commit()


@pytest.mark.usefixtures("r2_profile")
class TestTheClosingPaths:
    @pytest.mark.parametrize("close,text", [
        (_expire, ("Anna -- ru", "ru body")),
        (_cancel, ("Anna -- ru", "ru body")),
        (_ceiling, ("Anna -- ru", "ru body")),
        # A tombstone has no locale: the default language.
        (_forget, ("Anna -- en", "en body")),
    ], ids=["expiry", "cancellation", "ceiling", "forgetting"])
    async def test_the_accepted_delivery_keeps_its_text(
        self, db_session: AsyncSession, close: Any, text: tuple[str, str],
    ) -> None:
        rid, nid = await _torn(db_session, "ru")
        await close(nid, rid)
        _, statuses, texts = await _state(nid)
        assert statuses == [DeliveryStatus.SENT]
        assert texts == [text]
        assert await _inbox(rid) == [text]


# -----------------------------------------------------------------------------
# item 2 -- the close against the attempt, on real sessions
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("r2_profile")
class TestTheRace:
    async def test_the_close_waits_for_the_attempt_and_keeps_one_text(
        self, db_session: AsyncSession,
    ) -> None:
        """An attempt holds the job (FOR NO KEY UPDATE) over a delivery
        the channel already accepted; the cancellation waits on the job's
        row. The attempt tears; the cancellation closes the delivery SENT
        with its inbox text -- one row, whoever came first."""
        _, nid = await _torn(db_session, "ru")
        async with get_session_factory()() as attempt:
            await attempt.execute(
                select(Notification).where(Notification.id == nid)
                .with_for_update(key_share=True)
            )
            started = asyncio.Event()
            pid: list[int] = []

            async def cancel() -> None:
                async with get_session_factory()() as session:
                    pid.append((await session.execute(
                        text("SELECT pg_backend_pid()"),
                    )).scalar_one())
                    started.set()
                    await close_notifications(
                        session, Notification.id == nid,
                        NotificationStatus.CANCELLED,
                    )
                    await session.commit()

            closing = asyncio.create_task(cancel())
            await asyncio.wait_for(started.wait(), _BOUND)
            waiting = None
            for _ in range(int(_BOUND / 0.02)):
                waiting = await row_wait(pid[0])
                if waiting is not None:
                    break
                await asyncio.sleep(0.02)
            assert waiting is not None, "the cancellation never waited"
            assert waiting.relation == "notifications"
            assert not closing.done()
            await attempt.rollback()
        await asyncio.wait_for(closing, _BOUND)
        _, statuses, texts = await _state(nid)
        assert statuses == [DeliveryStatus.SENT]
        assert texts == [("Anna -- ru", "ru body")]
