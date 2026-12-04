# =============================================================================
# R-7 -- the inbox never shows an empty entry
# =============================================================================
#
# app/engine/formatters.py InAppFormatter.deliver: no field of the type's
# in_app sheet rendered (render_in_app answers None, R-2) and the job's
# title and body are both "" -- left out of a request for templates that
# did not render (4.4, "When a request may leave title and body out") --
# is refused, MessageRejectedError: the delivery fails, message_rejected,
# nothing in the inbox, no value in the refusal's text (H8). With a text
# of the job, the inbox shows it, as before (R-2). render_in_app itself
# is unchanged: the closing path of TX-3 calls it too.
#
# MUTATIONS these tests were written against (each turns one red):
#   R1 the refusal off (None with an empty text -> True) -> TestTheEmptyEntry
#   R2 refused with a text of the job too                -> TestTheJobsText
#   R3 empty only for None, "" let through               -> TestTheEmptyEntry
#   R4 empty after strip (spaces as none)                -> TestTheGrid
#   R5 empty when either field is                        -> TestTheGrid
#   R6 the refusal in render_in_app                      -> TestTheClosingPath
#   R7 a value in the refusal's text                     -> TestTheEmptyEntry
#   R8 ConfigurationError for MessageRejectedError       -> TestTheEmptyEntry
# =============================================================================

import shutil
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import yaml
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from app.audience.models import Recipient
from app.core.database import get_session_factory
from app.engine.constants import (
    DeliveryStatus,
    FailureClass,
    JournalSubject,
    NotificationStatus,
    TargetType,
)
from app.engine.formatters import (
    InAppFormatter,
    InAppLetter,
    MessageRejectedError,
    render_in_app,
)
from app.engine.models import (
    InAppText,
    Notification,
    NotificationDelivery,
    NotificationTransition,
)
from app.engine.processor import process_pending_notifications
from app.engine.service import _keep_rendered_in_app, create_notification
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from tests.conftest import FIXTURE_PROFILE_DIR
from tests.helpers import intake_fields
from tests.test_in_app_close import _inbox, _person

# What a value of the letter looks like if it reaches the refusal.
_VALUE = "zq8" + "R7VALUE" + "wk1"
_TYPES = {"r7_both": ["in_app"], "r7_body": ["in_app"]}
_SHEETS = {
    "en": {
        "r7_both": {"in_app": {
            "title": "t {amount:,.2f}", "body": "b {amount:,.2f}",
        }},
        "r7_body": {"in_app": {"body": "b {amount:,.2f}"}},
    },
    "ru": {
        "r7_both": {"in_app": {
            "title": "ru t {amount:,.2f}", "body": "ru b {amount:,.2f}",
        }},
        "r7_body": {"in_app": {"body": "ru b {amount:,.2f}"}},
    },
}


@pytest.fixture
def r7_profile(tmp_path: Path) -> Any:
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


def _letter(
    type: str, title: str, body: str, amount: Any = _VALUE,
) -> tuple[Notification, NotificationDelivery, Recipient]:
    notification = Notification(
        id=uuid4(), type=type, title=title, body=body,
        action_data={"amount": amount},
    )
    delivery = NotificationDelivery(
        id=uuid4(), notification_id=notification.id, recipient_id=uuid4(),
        channel="in_app",
    )
    recipient = Recipient(id=delivery.recipient_id, locale="en", active=True)
    return notification, delivery, recipient


async def _job(
    session: AsyncSession, rid: UUID, amount: Any, **text: str | None,
) -> UUID:
    job = await create_notification(
        session, **intake_fields(), type="r7_both", title=text.get("title"),
        body=text.get("body"), target_type=TargetType.USER,
        target_value=str(rid), action_data={"amount": amount},
    )
    await session.commit()
    return job.id


async def _outcome(nid: UUID) -> dict[str, Any]:
    async with get_session_factory()() as session:
        job = await session.get(Notification, nid)
        assert job is not None
        (delivery,) = (await session.execute(
            select(NotificationDelivery)
            .where(NotificationDelivery.notification_id == nid)
        )).scalars().all()
        texts = (await session.execute(
            select(InAppText).where(InAppText.delivery_id == delivery.id)
        )).scalars().all()
        journal = (await session.execute(
            select(NotificationTransition.provider_text, NotificationTransition.error,
                   NotificationTransition.failure_class)
            .where(
                NotificationTransition.notification_id == nid,
                NotificationTransition.subject == JournalSubject.CHANNEL,
            )
        )).all()
        return {
            "job": job.status, "delivery": delivery.status,
            "class": delivery.failure_class, "message": delivery.error_message,
            "attempts": delivery.attempts, "texts": len(texts),
            "journal": [tuple(row) for row in journal],
        }


# -----------------------------------------------------------------------------
# item 1 -- no field rendered, no text of the job: refused
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("r7_profile")
class TestTheEmptyEntry:
    async def test_the_reviews_case_is_refused(
        self, db_session: AsyncSession,
    ) -> None:
        """Both fields closed by the templates, left out; the amount sent
        as text under a number's spec: the delivery fails, message
        rejected, nothing in the inbox, no value anywhere."""
        rid = await _person(db_session, "en")
        nid = await _job(db_session, rid, _VALUE)
        with capture_logs() as logs:
            await process_pending_notifications()
        outcome = await _outcome(nid)
        assert outcome["job"] == NotificationStatus.FAILED
        assert outcome["delivery"] == DeliveryStatus.FAILED
        assert outcome["class"] == FailureClass.MESSAGE_REJECTED
        assert outcome["texts"] == 0
        assert outcome["message"].startswith("the inbox entry would be empty")
        assert _VALUE not in repr(outcome)
        assert _VALUE not in repr(logs)
        assert await _inbox(rid) == []

    @pytest.mark.parametrize("type", ["r7_both", "r7_body", "unit_event_in_app"])
    async def test_the_send_raises_the_refusal(self, type: str) -> None:
        """Every sheet that renders nothing -- both fields, one field the
        sheet has, no sheet at all (texts changed since the intake) -- and
        a job of "" and "": MessageRejectedError, a literal text."""
        notification, delivery, recipient = _letter(type, "", "")
        with pytest.raises(MessageRejectedError) as caught:
            await InAppFormatter().deliver(notification, delivery, recipient)
        assert str(caught.value) == (
            "the inbox entry would be empty: no field of the type's in_app "
            "sheet rendered and the job carries no title and no body"
        )


# -----------------------------------------------------------------------------
# item 2 -- the pair: a text of the job, shown as before
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("r7_profile")
class TestTheJobsText:
    async def test_the_job_s_text_is_shown(self, db_session: AsyncSession) -> None:
        rid = await _person(db_session, "en")
        nid = await _job(db_session, rid, _VALUE, title="REQ title", body="REQ body")
        await process_pending_notifications()
        outcome = await _outcome(nid)
        assert (outcome["job"], outcome["delivery"], outcome["texts"]) == (
            NotificationStatus.SENT, DeliveryStatus.SENT, 0,
        )
        assert await _inbox(rid) == [("REQ title", "REQ body")]

    async def test_the_pair_a_number_renders(self, db_session: AsyncSession) -> None:
        rid = await _person(db_session, "en")
        nid = await _job(db_session, rid, 12)
        await process_pending_notifications()
        assert (await _outcome(nid))["delivery"] == DeliveryStatus.SENT
        assert await _inbox(rid) == [("t 12.00", "b 12.00")]


@pytest.mark.usefixtures("r7_profile")
class TestTheGrid:
    @pytest.mark.parametrize(("type", "title", "body", "amount", "answer"), [
        # One field rendered: the entry is not empty.
        ("r7_body", "", "", 12, InAppLetter(unresolved=(), title=None, body="b 12.00")),
        # Spaces are text: the product's value.
        ("r7_both", " ", " ", _VALUE, True),
        # One field of the job empty, the other not: not empty.
        ("r7_both", "T", "", _VALUE, True),
        ("r7_both", "", "B", _VALUE, True),
        # No sheet, the job's text.
        ("unit_event_in_app", "T", "B", _VALUE, True),
    ], ids=["one-rendered", "spaces", "title-only", "body-only", "no-sheet"])
    async def test_not_an_empty_entry(
        self, type: str, title: str, body: str, amount: Any, answer: Any,
    ) -> None:
        notification, delivery, recipient = _letter(type, title, body, amount)
        assert await InAppFormatter().deliver(
            notification, delivery, recipient,
        ) == answer


# -----------------------------------------------------------------------------
# render_in_app and the closing path (TX-3) are unchanged
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("r7_profile")
class TestTheClosingPath:
    def test_render_in_app_answers_none(self) -> None:
        notification, _, recipient = _letter("r7_both", "", "")
        assert render_in_app(notification, recipient) is None

    def test_a_closed_delivery_keeps_nothing_and_does_not_raise(self) -> None:
        """A delivery closed SENT from the journal renders again; nothing
        rendered keeps no text -- the closing does not tear."""
        notification, delivery, recipient = _letter("r7_both", "", "")
        _keep_rendered_in_app(None, notification, delivery, recipient)  # type: ignore[arg-type]
