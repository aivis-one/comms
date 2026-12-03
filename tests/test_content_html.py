"""M-3: `content_html` of a request -- the HTML of a letter's content,
taken at the intake, kept with the job, sent in the brand's frame
(app/transport/events.py validate_content_html, app/engine/service.py
create_notification and deliver_notification, app/engine/formatters.py
EmailFormatter.deliver_content; migration 0049, email_contents).

THE INTAKE -- a string with more than whitespace, at most 100 000 bytes
in UTF-8, no <script>, <iframe> or <form> in any case (found without
parsing: where a browser opens one), never with `email`, always with a
`body` that has more than whitespace (its text part); a type with email
among its channels, the frame of a letter in the installed texts, never
the target address. Each refusal names the field, never the value;
`null` is none, and a request without it is as before.
THE KEEPING -- one row of email_contents beside the job, the value byte
for byte; retention takes it with the job.
THE LETTER -- {content} is the value byte for byte (no variable filled
in, nothing escaped), over the sheet's html; the text is the request's
body, never the sheet's; a job without it is M-2's letter; no frame at
the send -- the email as text, the content left out, a warning without
it; the channel off -- refused as deliver; in_app and telegram never
see it.

Mutations, each red here: the frame's refusal off (M1); a tag in
another case let through (M2); the bound >= (M3a), in characters (M3b);
with `email` accepted (M4); the content escaped (M5a), formatted (M5b);
retention leaving it (M6); the email channel's refusal off (M7); the
target address taken (M8); without ASCII (M9a), without the lookahead
(M9b), a closing tag let through (M9c); no frame at the send -- sent
bare (M10a), failed (M10b); not read at the send (M11); the sheet's
html winning (M12), or read beside it (M12b); the value in a refusal
(M13); null refused (M14a), blank taken (M14b); sent to another channel
(M15); the channel off not refused (M16); a request without a body
taken (M17a), with a blank body (M17b); the text the sheet's body (M18).
"""

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qsl
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from app.core.database import get_session_factory
from app.engine.constants import DeliveryStatus
from app.engine.formatters import (
    Sent,
    UnavailableChannelFormatter,
    get_formatter,
)
from app.engine.models import EmailContent, Notification, NotificationDelivery
from app.engine.processor import process_pending_notifications
from app.engine.service import (
    delete_terminal_notifications_batch,
    intake_outcomes_for,
)
from app.profile.email_html import MAX_EMAIL_HTML_BYTES
from app.profile.loader import RawProfile, install_profile, parse_profile
from app.profile.registry import registry
from app.transport.events import (
    NotificationRequest,
    RejectedNotificationRequest,
    parse_event,
)
from app.transport.handlers import HandleResult, handle_event
from tests.helpers import create_recipient
from tests.test_email_channel import (
    _delivery,
    _formatter,
    _notification,
    _Provider,
    _recipient,
)

_S = "SENTINEL-M3"
_CONTENT = f'<p class="x">{_S} {{x}} {{{{y}}}} &amp; <b>a&b</b> {{title}}</p>'
_FRAME = "<html><body><div>{content}</div>{frame_footer}</body></html>"
_FOOTER = "<p>Brand</p>"
_TRACKING = [
    ("o:tracking", "no"), ("o:tracking-clicks", "no"),
    ("o:tracking-opens", "no"),
]


def _request(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "v": 1,
        "idempotency_key": f"m3-{uuid4().hex}",
        "type": "unit_event_email",
        "target_type": "all",
        "target_value": "*",
        "title": "T",
        "body": "B",
        "action_data": {"x": "X"},
        "content_html": _CONTENT,
    }
    data.update(overrides)
    return {k: v for k, v in data.items() if v is not _DROP}


_DROP = object()


def _parse(data: dict[str, Any]) -> NotificationRequest | RejectedNotificationRequest:
    event = parse_event(
        {"event": "notification_request", "data": json.dumps(data)},
    )
    assert isinstance(event, (NotificationRequest, RejectedNotificationRequest))
    return event


def _refused(data: dict[str, Any]) -> str:
    event = _parse(data)
    assert isinstance(event, RejectedNotificationRequest), event
    return event.reason


@pytest.fixture
def frame() -> None:
    registry.register_frame(_FRAME, {"en": {"footer": _FOOTER}})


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


async def _content_of(session: AsyncSession, job_id: UUID) -> str | None:
    row = await session.get(EmailContent, job_id, populate_existing=True)
    return None if row is None else row.html


# =============================================================================
# item 1 -- the intake: the form, at the stream
# =============================================================================


class TestTheForm:
    def test_taken(self) -> None:
        event = _parse(_request())
        assert isinstance(event, NotificationRequest)
        assert event.content_html == _CONTENT

    @pytest.mark.parametrize("absent", ["null", "missing"])
    def test_none_is_as_before(self, absent: str) -> None:
        data = _request(content_html=None if absent == "null" else _DROP)
        event = _parse(data)
        assert isinstance(event, NotificationRequest)
        assert event.content_html is None

    @pytest.mark.parametrize("value", ["", "   ", " \n\t", 1, ["<p>"], {"a": 1}])
    def test_not_a_string_with_words(self, value: Any) -> None:
        reason = _refused(_request(content_html=value))
        assert "'content_html' must be a string with more than whitespace" in reason

    def test_the_bound_in_bytes(self) -> None:
        # 100 000 and 100 001 bytes; the latter within the bound counted
        # in characters.
        at = "x" * (MAX_EMAIL_HTML_BYTES - 2) + "я"
        over = "x" * (MAX_EMAIL_HTML_BYTES - 1) + "я"
        assert len(at.encode()) == MAX_EMAIL_HTML_BYTES
        assert len(over.encode()) == MAX_EMAIL_HTML_BYTES + 1
        assert len(over) == MAX_EMAIL_HTML_BYTES
        assert isinstance(_parse(_request(content_html=at)), NotificationRequest)
        reason = _refused(_request(content_html=over))
        assert f"'content_html' exceeds {MAX_EMAIL_HTML_BYTES} bytes" in reason

    @pytest.mark.parametrize(("html", "tag"), [
        ("<script>x</script>", "script"),
        ("<SCRIPT/>", "script"),
        ("<ScRiPt>", "script"),
        ("<p>a</p><script\n src=x>", "script"),
        ("<script\tsrc=x>", "script"),
        ("<p>a</p><script", "script"),
        ("<p>a</p></script>", "script"),
        ('<iframe src="https://a.test">', "iframe"),
        ("<IFRAME>", "iframe"),
        ("<form>", "form"),
        ("<FORM action=x>", "form"),
        ("<!-- <script> -->", "script"),
        ('<p title="<script>">a</p>', "script"),
        ("<scr<script>ipt>", "script"),
    ])
    def test_a_forbidden_tag(self, html: str, tag: str) -> None:
        reason = _refused(_request(content_html=html))
        assert f"'content_html' holds a <{tag}> tag" in reason

    @pytest.mark.parametrize("html", [
        "< script>a",
        "</ script>",
        "<scripts>",
        "<formula>",
        "<form-x>",
        "<iframes>",
        "<\u017fcript>",
        "<\u0131frame>",
        "<\u0130frame>",
        "&lt;script&gt;",
        "<p>forms and scripts</p>",
    ])
    def test_the_pair_no_tag_of_the_three(self, html: str) -> None:
        event = _parse(_request(content_html=html))
        assert isinstance(event, NotificationRequest), event

    def test_with_email_refused(self) -> None:
        reason = _refused(_request(email={"subject": "s", "text": "t"}))
        assert "fields 'email' and 'content_html' may not come together" in reason

    @pytest.mark.parametrize("body", [_DROP, " ", "\n\t"])
    def test_without_a_body_refused(self, body: Any) -> None:
        reason = _refused(_request(body=body))
        assert "'content_html' needs the field 'body'" in reason

    def test_the_pair_a_body_with_words(self) -> None:
        assert isinstance(_parse(_request(body=" b ")), NotificationRequest)

    @pytest.mark.parametrize("data", [
        _request(content_html=f"<script>{_S}</script>"),
        _request(content_html=f" {_S}" + "x" * MAX_EMAIL_HTML_BYTES),
        _request(content_html=_S, email={"subject": "s", "text": "t"}),
        _request(content_html=_S, body=_DROP),
    ], ids=["tag", "bound", "with-email", "no-body"])
    def test_no_refusal_names_the_value(self, data: dict[str, Any]) -> None:
        assert _S not in _refused(data)


# =============================================================================
# item 1 -- the intake: against the live profile
# =============================================================================


@pytest.mark.usefixtures("frame")
class TestTheIntake:
    async def test_accepted_and_kept(self, db_session: AsyncSession) -> None:
        data = _request()
        with capture_logs() as logs:
            assert await _handle(db_session, data) is HandleResult.PROCESSED
        job = await _job(db_session, data["idempotency_key"])
        assert await _content_of(db_session, job.id) == _CONTENT
        assert job.email is None
        assert _S not in repr(logs)

    async def test_without_it_no_row(self, db_session: AsyncSession) -> None:
        data = _request(content_html=_DROP)
        assert await _handle(db_session, data) is HandleResult.PROCESSED
        job = await _job(db_session, data["idempotency_key"])
        assert await _content_of(db_session, job.id) is None

    async def test_a_type_without_email(self, db_session: AsyncSession) -> None:
        data = _request(type="unit_event_in_app")
        assert await _handle(db_session, data) is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        assert reason == (
            "type unit_event_in_app has no email channel: the request may "
            "not carry 'content_html'"
        )

    async def test_no_frame(self, db_session: AsyncSession) -> None:
        registry.register_frame(None, {})
        data = _request()
        assert await _handle(db_session, data) is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        assert "no frame of a letter" in reason
        assert "'content_html'" in reason
        assert _S not in reason
        # The pair: without the field the same request is taken.
        data = _request(content_html=_DROP)
        assert await _handle(db_session, data) is HandleResult.PROCESSED

    async def test_the_target_address(self, db_session: AsyncSession) -> None:
        install_profile(parse_profile(RawProfile(types={"version": 2, "types": {
            "unit_to_address": {"channels": ["email"], "address_target": True},
            "msg.participant_message": {"category": "m"},
            "msg.support_message": {"category": "m"},
            "msg.thread_closed": {"category": "m"},
        }})), registry)
        # Installing a profile holds its texts' frame -- none here.
        registry.register_frame(_FRAME, {"en": {"footer": _FOOTER}})
        data = _request(
            type="unit_to_address", target_type="address",
            target_value="anna@example.test",
        )
        assert await _handle(db_session, data) is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        assert reason.startswith(
            "the request may not carry 'content_html' with the target address",
        )
        # The pair: the same letter to the address without it is taken.
        data = _request(
            type="unit_to_address", target_type="address",
            target_value="anna@example.test", content_html=_DROP,
        )
        assert await _handle(db_session, data) is HandleResult.PROCESSED

    async def test_another_content_under_the_key_is_a_conflict(
        self, db_session: AsyncSession,
    ) -> None:
        data = _request()
        assert await _handle(db_session, data) is HandleResult.PROCESSED
        await db_session.commit()
        again = dict(data, content_html="<p>other</p>")
        assert await _handle(db_session, again) is not HandleResult.PROCESSED
        job = await _job(db_session, data["idempotency_key"])
        assert await _content_of(db_session, job.id) == _CONTENT


# =============================================================================
# item 2 -- the keeping: retention takes it with the job
# =============================================================================


@pytest.mark.usefixtures("frame")
class TestRetention:
    async def test_it_goes_with_the_job(self, db_session: AsyncSession) -> None:
        old, young = _request(), _request()
        for data in (old, young):
            assert await _handle(db_session, data) is HandleResult.PROCESSED
        await db_session.commit()
        old_id = (await _job(db_session, old["idempotency_key"])).id
        young_id = (await _job(db_session, young["idempotency_key"])).id
        await db_session.execute(text(
            "UPDATE notifications SET status = 'sent', "
            "created_at = now() - interval '200 days', "
            "scheduled_at = now() - interval '200 days' WHERE id = :id"
        ), {"id": old_id})
        await db_session.execute(text(
            "UPDATE notifications SET status = 'sent' WHERE id = :id"
        ), {"id": young_id})
        await db_session.commit()
        deleted = await delete_terminal_notifications_batch(
            db_session, cutoff=datetime.now(UTC) - timedelta(days=90), limit=10,
        )
        await db_session.commit()
        assert deleted == 1
        assert await _content_of(db_session, old_id) is None
        # The pair: the job retention keeps keeps its content.
        assert await _content_of(db_session, young_id) == _CONTENT


# =============================================================================
# item 3 -- the letter
# =============================================================================


async def _person(session: AsyncSession, email: str = "one@example.test") -> UUID:
    rid = uuid4()
    await create_recipient(session, recipient_id=rid, email=email)
    return rid


class _Spy:
    """A channel other than email: records what it was given."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []

    async def deliver(self, *args: Any) -> bool:
        self.calls.append(args)
        return True


async def _send(
    session: AsyncSession, data: dict[str, Any], mailgun: _Provider,
    *, email: Any = None, other: _Spy | None = None,
) -> UUID:
    assert await _handle(session, data) is HandleResult.PROCESSED
    job = await _job(session, data["idempotency_key"])
    await session.commit()
    email_formatter = email if email is not None else _formatter(mailgun)

    def pick(channel: str) -> Any:
        if channel == "email":
            return email_formatter
        return other if other is not None else get_formatter(channel)

    with patch("app.engine.service.get_formatter", side_effect=pick):
        await process_pending_notifications()
    return job.id


def _fields(mailgun: _Provider) -> dict[str, str]:
    (request,) = mailgun.requests
    return dict(parse_qsl(request.content.decode(), keep_blank_values=True))


async def _deliveries(job_id: UUID) -> list[NotificationDelivery]:
    async with get_session_factory()() as session:
        return list((await session.execute(
            select(NotificationDelivery)
            .where(NotificationDelivery.notification_id == job_id)
            .order_by(NotificationDelivery.channel)
        )).scalars().all())


@pytest.mark.usefixtures("frame")
class TestTheLetter:
    async def test_content_byte_for_byte(self, db_session: AsyncSession) -> None:
        await _person(db_session)
        mailgun = _Provider()
        await _send(db_session, _request(), mailgun)
        fields = _fields(mailgun)
        assert fields["html"] == (
            f"<html><body><div>{_CONTENT}</div>{_FOOTER}</body></html>"
        )
        assert fields["text"] == "B"
        assert fields["subject"] == "COMMS: T"

    async def test_over_the_sheets_html_and_body(
        self, db_session: AsyncSession,
    ) -> None:
        registry.register_templates("en", {"unit_event_email": {"email": {
            "body": "SHEET {title}", "html": "<h1>SHEET</h1>",
        }}})
        await _person(db_session)
        mailgun = _Provider()
        await _send(db_session, _request(), mailgun)
        fields = _fields(mailgun)
        assert fields["text"] == "B"  # the request's body, never the sheet's
        assert f"<div>{_CONTENT}</div>" in fields["html"]
        assert "SHEET" not in fields["html"]
        # The pair: without content_html the sheet writes both parts (M-2).
        mailgun = _Provider()
        await _send(db_session, _request(content_html=_DROP), mailgun)
        fields = _fields(mailgun)
        assert fields["text"] == "SHEET T"
        assert "<div><h1>SHEET</h1></div>" in fields["html"]

    async def test_the_sheets_html_is_not_read(self) -> None:
        """Its paths are no paths of this letter: a hole in the sheet's
        html is not the letter's (TPL-1)."""
        registry.register_templates("en", {"unit_event_email": {"email": {
            "html": "<p>{absent}</p>",
        }}})
        provider = _Provider()
        outcome = await _formatter(provider).deliver_content(
            _notification(type="unit_event_email"), _delivery(), _recipient(),
            _CONTENT,
        )
        assert outcome is True
        assert f"<div>{_CONTENT}</div>" in _fields(provider)["html"]
        # The pair: the same sheet, without it, notes the hole.
        provider = _Provider()
        outcome = await _formatter(provider).deliver(
            _notification(type="unit_event_email"), _delivery(), _recipient(),
        )
        assert outcome == Sent(("absent",))

    async def test_without_it_the_letter_of_m2(
        self, db_session: AsyncSession,
    ) -> None:
        await _person(db_session)
        mailgun = _Provider()
        await _send(db_session, _request(content_html=_DROP), mailgun)
        assert _fields(mailgun)["html"] == (
            f"<html><body><div><p>B</p></div>{_FOOTER}</body></html>"
        )

    async def test_no_frame_at_the_send(self, db_session: AsyncSession) -> None:
        await _person(db_session)
        data = _request()
        assert await _handle(db_session, data) is HandleResult.PROCESSED
        await db_session.commit()
        registry.register_frame(None, {})  # the texts changed since
        mailgun = _Provider()
        with capture_logs() as logs, patch(
            "app.engine.service.get_formatter", return_value=_formatter(mailgun),
        ):
            await process_pending_notifications()
        job = await _job(db_session, data["idempotency_key"])
        assert [(k, v) for k, v in parse_qsl(
            mailgun.requests[0].content.decode(), keep_blank_values=True,
        )] == [
            ("from", _formatter(_Provider())._from_address),
            ("to", "one@example.test"),
            ("subject", "COMMS: T"),
            ("text", "B"),
            *_TRACKING,
        ]
        (line,) = [e for e in logs if e["event"] == "email_content_without_frame"]
        assert line["notification_id"] == str(job.id)
        assert _S not in repr(logs)
        (delivery,) = await _deliveries(job.id)
        assert delivery.status == DeliveryStatus.SENT

    async def test_the_channel_off(self, db_session: AsyncSession) -> None:
        await _person(db_session)
        mailgun = _Provider()
        job_id = await _send(
            db_session, _request(), mailgun,
            email=UnavailableChannelFormatter("email", "switched off"),
        )
        (delivery,) = await _deliveries(job_id)
        assert delivery.status == DeliveryStatus.FAILED
        assert mailgun.requests == []

    async def test_the_other_channels_never_see_it(
        self, db_session: AsyncSession,
    ) -> None:
        await _person(db_session)
        mailgun, spy = _Provider(), _Spy()
        job_id = await _send(
            db_session, _request(type="unit_event_in_app_email"), mailgun,
            other=spy,
        )
        (call,) = spy.calls
        assert len(call) == 3  # notification, delivery, recipient
        assert _S not in repr(call)
        assert _S in _fields(mailgun)["html"]
        statuses = {d.channel: d.status for d in await _deliveries(job_id)}
        assert statuses == {
            "email": DeliveryStatus.SENT, "in_app": DeliveryStatus.SENT,
        }
