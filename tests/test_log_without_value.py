# =============================================================================
# R-L -- the consumer's log and the intake's say no value of the product's
# =============================================================================
#
# A value the product wrote as free text -- the idempotency key, a
# correlation, a group key -- is its data as much as a letter's text is
# (R-D, R-J): the line of comms that met it says the class and the place,
# the job's id, the fingerprint of the bytes -- never the value.
#
#   1  an event retried and dropped (group_changed for a person comms was
#      never told about): the retry lines and the exhausted one said the
#      NotFoundError's text, the group key in it -- now its class and its
#      place (db_error_summary for a database error: SQLSTATE, constraint);
#   2  a refusal of a snapshot (event_refused): its text -- now the class;
#   3  a conflict under a key: the reason and the lines of the intake said
#      the key -- now the field, the job's id, what it means;
#   4  the lines of the intake (materialized, duplicate, rejected,
#      notification_created, reminder_cancel_handled): the key, the group
#      key of the target, the correlation -- now the job's id or the
#      fingerprint, the target's kind.
#
# MUTATIONS these tests were written against (each turns one red):
#   M1  event_retry_scheduled says the exception's text -> TestTheConsumer
#   M2  event_retries_exhausted says it                  -> TestTheConsumer
#   M3  the conflict's reason says the key               -> TestTheIntake
#   M4  notification_request_conflict says the key       -> TestTheIntake
#   M5  event_refused says the conflict's text           -> TestTheConsumer
#   M6  the target's group key in materialized/created   -> TestTheIntake
#   M7  reminder_cancel_handled says the correlation     -> TestTheIntake
#   (M8, intake_key_released says the key: tests/test_intake_holder_gone.py
#    TestTheIntake::test_the_holder_gone_is_a_new_job.)
# =============================================================================

import json
from typing import Any
from uuid import uuid4

import pytest
from fakeredis import aioredis as fakeaioredis
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

import app.transport.consumer as consumer_module
from app.core.config import settings
from app.engine.service import intake_outcomes_for
from app.transport.consumer import StreamConsumer
from app.transport.events import parse_event
from app.transport.handlers import HandleResult, handle_event
from tests.test_transport_consumer import (
    _no_pending,
    _run_until,
    _user_upserted_data,
    _xadd,
)

LETTER = "Ivan Petrov, HIV+"


# The consumer's harness, as tests/test_transport_consumer.py has it.
@pytest.fixture
def redis() -> fakeaioredis.FakeRedis:
    return fakeaioredis.FakeRedis()


@pytest.fixture
def stream(monkeypatch: pytest.MonkeyPatch) -> str:
    name = f"comms:test:rl:{uuid4().hex[:8]}"
    monkeypatch.setattr(settings, "comms_events_stream", name)
    monkeypatch.setattr(settings, "consumer_block_ms", 20)
    return name


@pytest.fixture
def fast_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        consumer_module,
        "_BACKOFF_DELAYS",
        (0.05, 0.1, 0.2, 0.4),
    )


def _said(logs: list[dict[str, Any]]) -> str:
    return json.dumps(logs, default=str)


def _lines(logs: list[dict[str, Any]], event: str) -> list[dict[str, Any]]:
    return [e for e in logs if e["event"] == event]


class TestTheConsumer:
    async def test_an_event_retried_and_dropped(
        self,
        redis: fakeaioredis.FakeRedis,
        stream: str,
        db_session: AsyncSession,
        fast_backoff: None,
    ) -> None:
        """done-when R-L (1): group_changed for a person comms was never
        told about, until its retries are exhausted -- the group key in
        no line; the class and the place in every retry line. M1, M2."""
        await _xadd(
            redis,
            stream,
            "group_changed",
            {
                "v": 1,
                "group_key": LETTER,
                "recipient_id": str(uuid4()),
                "member": True,
            },
        )
        with capture_logs() as logs:

            async def dropped() -> bool:
                return bool(_lines(logs, "event_dropped")) and await _no_pending(
                    redis,
                    stream,
                )

            await _run_until(StreamConsumer(redis), dropped)

        assert LETTER not in _said(logs)
        retries = _lines(logs, "event_retry_scheduled")
        exhausted = _lines(logs, "event_retries_exhausted")
        assert len(retries) == 4
        assert len(exhausted) == 1
        for line in [*retries, *exhausted]:
            assert line["error"].startswith(
                "app.core.exceptions.NotFoundError at app/audience/sync.py:"
            )

    async def test_a_refused_snapshot(
        self,
        redis: fakeaioredis.FakeRedis,
        stream: str,
        db_session: AsyncSession,
    ) -> None:
        """event_refused: the class of the refusal and where it was
        raised -- never the text of the conflict. M5."""
        rid = uuid4()
        await _xadd(redis, stream, "user_upserted", _user_upserted_data(rid, version=5))
        await _xadd(redis, stream, "user_upserted", _user_upserted_data(rid, version=4))
        with capture_logs() as logs:

            async def refused() -> bool:
                return bool(_lines(logs, "event_refused"))

            await _run_until(StreamConsumer(redis), refused)

        (line,) = _lines(logs, "event_refused")
        assert line["refusal_class"] == "stale_snapshot"
        assert line["error"].startswith(
            "app.core.exceptions.StaleSnapshotError at app/audience/sync.py:"
        )
        assert "is older than" not in _said([line])


def _request(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "v": 1,
        "idempotency_key": f"{LETTER} {uuid4().hex}",
        "type": "unit_event",
        "target_type": "all",
        "target_value": "*",
        "title": "T",
        "body": "B",
    }
    data.update(overrides)
    return data


async def _handle(
    session: AsyncSession,
    data: dict[str, Any],
    event: str = "notification_request",
) -> HandleResult:
    result = await handle_event(
        session,
        parse_event({"event": event, "data": json.dumps(data)}),
    )
    await session.commit()
    return result


class TestTheIntake:
    async def test_a_conflict(self, db_session: AsyncSession) -> None:
        """done-when R-L (2): a taken key with other content -- the key
        in neither the reason nor a line; the job's id and what it means
        in both. REPEAT: a second conflict the same. M3, M4."""
        data = _request()
        key = data["idempotency_key"]
        with capture_logs() as logs:
            assert await _handle(db_session, data) is HandleResult.PROCESSED
            assert await _handle(db_session, data) is HandleResult.DUPLICATE
            for body in ("other", "another"):
                assert (
                    await _handle(
                        db_session,
                        {**data, "body": body},
                    )
                    is HandleResult.CONFLICT
                )
        outcomes = await intake_outcomes_for(db_session, key)
        assert len(outcomes) == 2
        job_id = outcomes[0].notification_id
        assert job_id is not None
        for outcome in outcomes:
            assert key not in outcome.reason and LETTER not in outcome.reason
            assert outcome.reason.startswith(
                f"field 'idempotency_key': the key is taken by notification "
                f"{job_id} with different content"
            )
        assert LETTER not in _said(logs)
        conflicts = _lines(logs, "notification_request_conflict")
        assert [c["notification_id"] for c in conflicts] == [str(job_id)] * 2
        (duplicate,) = _lines(logs, "notification_request_duplicate")
        assert duplicate["notification_id"] == str(job_id)
        (made,) = _lines(logs, "notification_request_materialized")
        assert made["notification_id"] == str(job_id)

    async def test_a_rejection(self, db_session: AsyncSession) -> None:
        """The line of a refusal: its fingerprint, the row's too -- never
        the key."""
        data = _request(type="rl_no_such_type")
        with capture_logs() as logs:
            assert await _handle(db_session, data) is HandleResult.REJECTED
        (outcome,) = await intake_outcomes_for(db_session, data["idempotency_key"])
        (line,) = _lines(logs, "notification_request_rejected")
        assert LETTER not in _said(logs)
        assert line["fingerprint"] == outcome.fingerprint
        assert line["reason"] == outcome.reason

    async def test_a_target_group(self, db_session: AsyncSession) -> None:
        """The target of a job in a line: its kind -- the group key is
        the product's. M6."""
        data = _request(target_type="group", target_value=LETTER)
        with capture_logs() as logs:
            assert await _handle(db_session, data) is HandleResult.PROCESSED
        assert LETTER not in _said(logs)
        (made,) = _lines(logs, "notification_request_materialized")
        (created,) = _lines(logs, "notification_created")
        assert made["target"] == "group"
        assert created["target"] == "group"

    async def test_a_reminder_cancel(self, db_session: AsyncSession) -> None:
        """The line of a cancel: how many it cancelled -- never the
        correlation it matched. M7."""
        data = {"v": 1, "types": ["unit_event"], "correlation": LETTER}
        with capture_logs() as logs:
            assert (
                await _handle(
                    db_session,
                    data,
                    "reminder_cancel",
                )
                is HandleResult.PROCESSED
            )
        (line,) = _lines(logs, "reminder_cancel_handled")
        assert line["cancelled_count"] == 0
        assert LETTER not in _said(logs)
