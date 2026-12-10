# =============================================================================
# R-D -- a refusal names the field, never the value
# =============================================================================
#
# A refusal of a request is recorded under its key (intake_outcomes.reason)
# and said in the log (notification_request_rejected); a refusal of any
# other entry is the text of the parse's ValidationError. Each named the
# value it refused -- `scheduled_at: "Dear Ivan, your test result is
# positive"` went whole into the row and the line. A value of the product's
# is its letter's for all comms knows: a refusal names the field, the type
# of what was sent, the bound -- the rule of the contract
# (deploy/contract/events.schema.json, openapi.json IntakeOutcome.reason).
#
# Every place of the parse and of the intake whose text took the value,
# each with the value as sent: NOT in the text -- and the field IS.
#
# MUTATIONS these tests were written against (each turns one red):
#   M3  the iso8601 refusal quotes the value again
#                       -> TestParse (scheduled_at, expiry_at),
#                          TestUnderTheKey::test_a_parse_refusal
#   M4  the ceiling of scheduled_at quotes the value again
#                       -> TestUnderTheKey::test_an_intake_refusal
# =============================================================================

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from app.core.exceptions import ValidationError
from app.engine.service import create_notification, intake_outcomes_for
from app.transport.events import RejectedNotificationRequest, parse_event
from app.transport.handlers import HandleResult, handle_event
from tests.helpers import intake_fields

LETTER = "Dear Ivan, your test result is positive"


def _entry(event: str, data: dict[str, Any]) -> dict[str, str]:
    return {"event": event, "data": json.dumps(data)}


def _request(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "v": 1,
        "idempotency_key": f"rd:{uuid4()}",
        "type": "unit_event",
        "target_type": "user",
        "target_value": str(uuid4()),
        "title": "T",
        "body": "B",
    }
    data.update(overrides)
    return data


def _rejected(data: dict[str, Any]) -> str:
    event = parse_event(_entry("notification_request", data))
    assert isinstance(event, RejectedNotificationRequest), event
    return event.reason


class TestParse:
    """Every place of the parse that quoted the value: the reason under
    the key, or the text of the ValidationError of a dropped entry."""

    @pytest.mark.parametrize(
        ("overrides", "field"),
        [
            ({"scheduled_at": LETTER}, "'scheduled_at'"),
            ({"expiry_at": LETTER}, "'expiry_at'"),
            ({"target_value": LETTER}, "'target_value'"),
            ({"target_type": LETTER}, "target_type"),
            ({"target_type": "all", "target_value": LETTER}, "target_value"),
            ({"v": LETTER}, "'v'"),
        ],
        ids=[
            "iso8601",
            "iso8601-expiry",
            "uuid",
            "target_type",
            "target_value-all",
            "version",
        ],
    )
    def test_a_request_under_its_key(
        self,
        overrides: dict[str, Any],
        field: str,
    ) -> None:
        reason = _rejected(_request(**overrides))
        assert LETTER not in reason
        assert field in reason

    def test_a_value_of_another_type_is_named_by_its_type(self) -> None:
        """SHORTAGE: not a string -- its type, not its digits."""
        reason = _rejected(_request(v=987654321))
        assert "987654321" not in reason
        assert "'v' holds a value of type int" in reason

    def test_an_empty_value(self) -> None:
        """EMPTINESS: an empty string -- the field still named."""
        reason = _rejected(_request(scheduled_at=""))
        assert "'scheduled_at' is not valid iso8601" in reason

    def test_a_dropped_entry_unknown_event(self) -> None:
        with pytest.raises(ValidationError) as caught:
            parse_event(_entry(LETTER, {"v": 1}))
        assert LETTER not in str(caught.value)
        assert "unknown event" in str(caught.value)
        assert "'event'" in str(caught.value)

    def test_a_dropped_entry_uuid_of_a_sync_event(self) -> None:
        data = {"v": 1, "recipient_id": LETTER, "version": 1}
        with pytest.raises(ValidationError) as caught:
            parse_event(_entry("user_deleted", data))
        assert LETTER not in str(caught.value)
        assert "'recipient_id' is not a valid uuid" in str(caught.value)


def _far(days: int) -> str:
    return (datetime.now(UTC) + timedelta(days=days)).isoformat()


class TestUnderTheKey:
    """What a refusal leaves: the row under the key and the line of the
    log -- the value in neither, the field in both. Through the handler,
    as the consumer applies an entry."""

    async def _refused(
        self,
        db_session: AsyncSession,
        data: dict[str, Any],
        value: str,
    ) -> str:
        event = parse_event(_entry("notification_request", data))
        with capture_logs() as logs:
            assert await handle_event(db_session, event) == HandleResult.REJECTED
        await db_session.commit()
        (outcome,) = await intake_outcomes_for(
            db_session,
            data["idempotency_key"],
        )
        (line,) = [e for e in logs if e["event"] == "notification_request_rejected"]
        assert value not in outcome.reason
        assert value not in json.dumps(line, default=str)
        assert outcome.reason == line["reason"]
        return outcome.reason

    async def test_a_parse_refusal(self, db_session: AsyncSession) -> None:
        reason = await self._refused(
            db_session,
            _request(scheduled_at=LETTER),
            LETTER,
        )
        assert "'scheduled_at'" in reason

    async def test_an_intake_refusal(self, db_session: AsyncSession) -> None:
        """The ceiling of scheduled_at, in the service: the time sent
        is not repeated; the bound is."""
        far = _far(4000)
        reason = await self._refused(
            db_session,
            _request(scheduled_at=far),
            far[:19],
        )
        assert "scheduled_at is more than 3650 days ahead" in reason

    async def test_an_expiry_passed(self, db_session: AsyncSession) -> None:
        past = "2001-02-03T04:05:06+00:00"
        reason = await self._refused(
            db_session,
            _request(expiry_at=past),
            "2001-02-03",
        )
        assert "expiry_at has already passed" in reason

    async def test_an_expiry_not_after_the_schedule(
        self,
        db_session: AsyncSession,
    ) -> None:
        scheduled, expiry = _far(20), _far(10)
        reason = await self._refused(
            db_session,
            _request(scheduled_at=scheduled, expiry_at=expiry),
            scheduled[:19],
        )
        assert expiry[:19] not in reason
        assert "expiry_at is not after scheduled_at" in reason

    async def test_an_undeclared_type(self, db_session: AsyncSession) -> None:
        sent = "rd_sentinel_type_not_declared"
        reason = await self._refused(db_session, _request(type=sent), sent)
        assert "field 'type' names none of them" in reason


class TestIntakeInProcess:
    """create_notification's own refusal of a target_type, reached by an
    in-process caller (the stream's parse refuses it first)."""

    async def test_an_invalid_target_type(
        self,
        db_session: AsyncSession,
    ) -> None:
        sent = "rd_sentinel_kind"
        with pytest.raises(ValidationError) as caught:
            await create_notification(
                db_session,
                **intake_fields(),
                type="unit_event",
                title="T",
                body="B",
                target_type=sent,
                target_value="*",
            )
        assert sent not in str(caught.value)
        assert "field 'target_type'" in str(caught.value)
