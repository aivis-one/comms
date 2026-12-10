# =============================================================================
# R-D -- an attempt on a resolved job does not load its deliveries
# =============================================================================
#
# Every attempt calls resolve_notification (app/engine/processor.py); on a
# job already resolved it used to load EVERY delivery of the job as ORM
# objects and return a list nobody read -- at 50 000 recipients seconds and
# tens of MiB per attempt, while the attempt held the job's row and a
# connection. Now one EXISTS answers "resolved already?", and the call
# returns the deliveries IT created: none.
#
# Counted on the ORM layer, where the cost lived: every NotificationDelivery
# an attempt loads into its session (loaded_as_persistent), through the real
# pipeline of the bulk lane (a portion of one).
#
# MUTATIONS these tests were written against (each turns one red):
#   M1  the resolved path loads every delivery again
#                       -> TestAttempt, TestResolveOfAResolvedJob
#   M2  no "resolved already?" -- the job resolved again
#                       -> TestResolveOfAResolvedJob
# =============================================================================

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import patch
from uuid import UUID

from sqlalchemy import event, func, select
from sqlalchemy.orm import Session

from app.core.database import get_session_factory
from app.core.lanes import Lane
from app.engine import service
from app.engine.constants import DeliveryStatus, NotificationStatus, TargetType
from app.engine.models import Notification, NotificationDelivery
from app.engine.processor import process_lane
from app.engine.service import create_notification
from app.profile.registry import Decided, Layer, TypeRecord, registry
from tests.helpers import create_recipient, intake_fields

_TYPE = "unit_event_in_app"
_PEOPLE = 5


def _bulk() -> None:
    record = registry.record_of(_TYPE)
    assert record is not None
    fields = dict(record.fields)
    fields["lane"] = Decided(Lane.BULK.value, Layer.PROFILE, "test")
    registry.register_type(
        _TYPE,
        category=registry.category_of(_TYPE),
        record=TypeRecord(fields=fields),
    )


async def _resolved_job(people: int) -> UUID:
    """A bulk job to `people` people, resolved and committed."""
    _bulk()
    async with get_session_factory()() as session:
        for _ in range(people):
            await create_recipient(session)
        job = await create_notification(
            session,
            **intake_fields(),
            type=_TYPE,
            title="T",
            body="B",
            target_type=TargetType.ALL,
            target_value="*",
        )
        created = await service.resolve_notification(session, job)
        assert len(created) == people
        await session.commit()
        return job.id


@contextmanager
def _loaded(nid: UUID) -> Iterator[list[UUID]]:
    """The ids of the job's deliveries loaded into any session meanwhile."""
    loaded: list[UUID] = []

    def count(_session: Session, instance: Any) -> None:
        if (
            isinstance(instance, NotificationDelivery)
            and instance.notification_id == nid
        ):
            loaded.append(instance.id)

    event.listen(Session, "loaded_as_persistent", count)
    try:
        yield loaded
    finally:
        event.remove(Session, "loaded_as_persistent", count)


async def _deliveries(nid: UUID) -> list[str]:
    async with get_session_factory()() as session:
        return list(
            (
                await session.execute(
                    select(NotificationDelivery.status).where(
                        NotificationDelivery.notification_id == nid
                    )
                )
            ).scalars()
        )


class _Channel:
    async def deliver(self, *_args: Any) -> bool:
        return True


class TestAttempt:
    """done-when R-D (1): an attempt on a resolved job loads only its
    portion -- never the job's other deliveries. M1."""

    async def test_an_attempt_loads_its_portion_only(self) -> None:
        assert service.delivery_portion(Lane.BULK) == 1
        nid = await _resolved_job(_PEOPLE)
        with (
            patch("app.engine.service.get_formatter", return_value=_Channel()),
            _loaded(nid) as loaded,
        ):
            assert await process_lane(Lane.BULK) == 1
        # Y IS THERE: the attempt did its portion -- one delivery loaded,
        # one sent; the rest of the job not read.
        assert len(loaded) == 1
        statuses = await _deliveries(nid)
        assert statuses.count(DeliveryStatus.SENT) == 1
        assert statuses.count(DeliveryStatus.PENDING) == _PEOPLE - 1


class TestResolveOfAResolvedJob:
    """The call itself on a resolved job: nothing loaded, nothing
    created, an empty list -- the deliveries THIS call created. M1, M2."""

    async def test_nothing_loaded_nothing_created(self) -> None:
        nid = await _resolved_job(3)
        async with get_session_factory()() as session:
            job = await session.get(Notification, nid)
            assert job is not None
            with _loaded(nid) as loaded:
                again = await service.resolve_notification(session, job)
                twice = await service.resolve_notification(session, job)
            await session.commit()
        assert again == []
        assert twice == []
        assert loaded == []
        async with get_session_factory()() as session:
            count = (
                await session.execute(
                    select(func.count())
                    .select_from(NotificationDelivery)
                    .where(NotificationDelivery.notification_id == nid)
                )
            ).scalar_one()
            job = await session.get(Notification, nid)
        # Y IS THERE: the job keeps its three deliveries and its status.
        assert count == 3
        assert job is not None
        assert job.status == NotificationStatus.PROCESSING
