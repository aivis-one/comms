# =============================================================================
# COMMS Service -- Retention tests (Phase 3a item 5, fixes C/H/I)
# =============================================================================
# Test band: 82000-82999 (comms Phase 3a -- dispatch plan §5).
#
# Layering under test (fix C / fix H):
#   service   -- delete_terminal_notifications_batch: ONE commit-free
#                batch (exercised through the processor loop here);
#   processor -- cleanup_terminal_notifications: the drain loop, one
#                commit per batch; tests call it DIRECTLY, bypassing
#                the worker's cadence gate (by design);
#   app/worker -- run_maintenance_pass: the per-process cadence GATES
#                for BOTH slow passes (retention + auto-close, Phase 4b
#                edit 3 moved scheduling here), tested with the engine
#                maintenance + passes monkeypatched out. Since P4-1 the
#                pass is the maintenance loop's; deliveries are the lane
#                loops' and are no longer in it.
# =============================================================================

import time
from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

import app.engine.processor as processor_module
import app.worker as worker_module
from app.core.config import settings
from app.core.database import get_session_factory
from app.engine.constants import (
    DeliveryStatus,
    NotificationStatus,
    TargetType,
)
from app.engine.models import Notification, NotificationDelivery, PushOutbox
from app.engine.processor import cleanup_terminal_notifications
from app.worker import (
    reset_auto_close_gate,
    reset_retention_gate,
    run_maintenance_pass,
)
from tests.helpers import (
    create_recipient,
    next_phase3a_telegram_id,
    notification_row_fields,
)


async def _make_notification(
    session: AsyncSession,
    *,
    status: NotificationStatus,
    age_days: int,
    **overrides: Any,
) -> Notification:
    """Persist a notification with an explicit age.

    created_at is set explicitly in the constructor -- SQLAlchemy
    sends the value, overriding the column's server_default -- and
    scheduled_at with it, unless given: what intake writes for a job
    sent without one (app/engine/service.py create_notification). Left
    to its server default it was the insert's own now(), a job created
    long ago and due today -- unreachable, and since REV-2 retention
    measures the later of the two.
    """
    created_at = datetime.now(UTC) - timedelta(days=age_days)
    defaults: dict[str, Any] = {
        "type": "unit_event",
        "title": "T",
        "body": "B",
        "target_type": TargetType.USER,
        "target_value": "*",
        "status": status,
        "created_at": created_at,
        "scheduled_at": created_at,
        **notification_row_fields(),
    }
    defaults.update(overrides)
    notification = Notification(**defaults)
    session.add(notification)
    await session.flush()
    return notification


async def _remaining_ids() -> set[UUID]:
    factory = get_session_factory()
    async with factory() as session:
        rows = (await session.execute(select(Notification.id))).scalars()
        return set(rows.all())


class TestRetentionPass:
    """cleanup_terminal_notifications: what gets deleted, what stays."""

    async def test_old_terminal_deleted_fresh_and_active_kept(
        self, db_session: AsyncSession,
    ) -> None:
        """Every terminal status past retention_days go
        (PARTIAL_SENT included since Phase 3a.1); a fresh terminal row
        and an old ACTIVE row stay."""
        old_terminal = [
            await _make_notification(
                db_session, status=status, age_days=100,
            )
            for status in (
                NotificationStatus.SENT,
                NotificationStatus.PARTIAL_SENT,
                NotificationStatus.FAILED,
                # F1.3: SKIPPED split into SUPPRESSED and NO_RECIPIENTS,
                # and CANCELLED is new -- every outcome is retained away.
                NotificationStatus.SUPPRESSED,
                NotificationStatus.NO_RECIPIENTS,
                # TI-5: an edit overtaken by a later one.
                NotificationStatus.SUPERSEDED,
                NotificationStatus.CANCELLED,
                NotificationStatus.EXPIRED,
            )
        ]
        fresh = await _make_notification(
            db_session, status=NotificationStatus.SENT, age_days=10,
        )
        active = await _make_notification(
            db_session, status=NotificationStatus.PENDING, age_days=100,
        )
        await db_session.commit()

        deleted = await cleanup_terminal_notifications()

        assert deleted == len(old_terminal)
        assert await _remaining_ids() == {fresh.id, active.id}

    async def test_boundary_inside_retention_is_kept(
        self, db_session: AsyncSession,
    ) -> None:
        """A terminal row YOUNGER than the cutoff by a margin stays --
        the comparison is strict created_at < cutoff."""
        kept = await _make_notification(
            db_session,
            status=NotificationStatus.SENT,
            age_days=settings.notification_retention_days - 1,
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 0
        assert await _remaining_ids() == {kept.id}

    async def test_partial_sent_is_retained_away(
        self, db_session: AsyncSession,
    ) -> None:
        """Phase 3a.1: PARTIAL_SENT is IN the retention set. The
        original spec list missed it (flagged in the Phase 3a report,
        ruled in by Master-chat) -- without retention these rows would
        be immortal: polling never picks them up, rollup never returns
        to them."""
        await _make_notification(
            db_session,
            status=NotificationStatus.PARTIAL_SENT,
            age_days=365,
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 1
        assert await _remaining_ids() == set()

    async def test_deliveries_cascade(
        self, db_session: AsyncSession,
    ) -> None:
        """Deliveries of a retained-away notification go with it (FK
        ondelete CASCADE) -- no orphan inbox rows."""
        recipient = await create_recipient(
            db_session, telegram_id=next_phase3a_telegram_id(),
        )
        notification = await _make_notification(
            db_session, status=NotificationStatus.SENT, age_days=100,
        )
        db_session.add(
            NotificationDelivery(
                notification_id=notification.id,
                recipient_id=recipient.id,
                channel="telegram",
                status=DeliveryStatus.SENT,
            )
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 1

        factory = get_session_factory()
        async with factory() as session:
            count = (
                await session.execute(
                    select(func.count()).select_from(NotificationDelivery),
                )
            ).scalar_one()
        assert count == 0

    async def test_drains_past_one_batch(
        self,
        db_session: AsyncSession,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Fix C: the processor loop drains until a batch comes back
        short -- 5 rows through batches of 2 all go in one pass."""
        monkeypatch.setattr(processor_module, "_RETENTION_BATCH_SIZE", 2)
        for _ in range(5):
            await _make_notification(
                db_session, status=NotificationStatus.SENT, age_days=100,
            )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 5
        assert await _remaining_ids() == set()

    async def test_retention_days_zero_deletes_nothing(
        self,
        db_session: AsyncSession,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Fix I done-when: RETENTION_DAYS = 0 means DISABLED -- never
        "cutoff = now, delete everything". Nothing is touched."""
        monkeypatch.setattr(settings, "notification_retention_days", 0)
        ancient = await _make_notification(
            db_session, status=NotificationStatus.SENT, age_days=3650,
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 0
        assert await _remaining_ids() == {ancient.id}

    async def test_retention_days_negative_deletes_nothing(
        self,
        db_session: AsyncSession,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Fix I: any <= 0 value is the same OFF switch."""
        monkeypatch.setattr(settings, "notification_retention_days", -5)
        ancient = await _make_notification(
            db_session, status=NotificationStatus.FAILED, age_days=3650,
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 0
        assert await _remaining_ids() == {ancient.id}


class TestRetentionMeasuresFromTheDueTime:
    """REV-2 item 2: the age is the later of created_at and scheduled_at
    (and of expiry_at since A1 -- these jobs carry none:
    tests/test_key_lives_its_deadline.py), and a job whose push is still
    owed is not deleted.

    MUTATIONS these tests were written against (each turns one red):
      T1 the age on created_at alone       -> test_a_late_reminder_...
      T2 the age on scheduled_at alone     -> test_a_past_scheduled_at_...
      T3 the push_outbox anti-join dropped -> test_an_owed_push_keeps_...
    """

    async def test_a_late_reminder_is_not_deleted_on_its_send(
        self, db_session: AsyncSession,
    ) -> None:
        """Created 100 days ago, due -- and sent -- yesterday: it lives its
        retention from yesterday. The pair: created 100 days ago, due 95
        days ago, sent then -- deleted. T1."""
        now = datetime.now(UTC)
        late = await _make_notification(
            db_session, status=NotificationStatus.SENT, age_days=100,
            scheduled_at=now - timedelta(days=1),
        )
        old = await _make_notification(
            db_session, status=NotificationStatus.SENT, age_days=100,
            scheduled_at=now - timedelta(days=95),
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 1
        remaining = await _remaining_ids()
        assert late.id in remaining
        assert old.id not in remaining

    async def test_a_past_scheduled_at_counts_from_creation(
        self, db_session: AsyncSession,
    ) -> None:
        """A product may send a scheduled_at in the past: created
        yesterday, due 100 days ago -- the later is yesterday, kept. T2."""
        now = datetime.now(UTC)
        job = await _make_notification(
            db_session, status=NotificationStatus.SENT, age_days=1,
            scheduled_at=now - timedelta(days=100),
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 0
        assert await _remaining_ids() == {job.id}

    async def test_an_owed_push_keeps_the_job(
        self, db_session: AsyncSession,
    ) -> None:
        """Two jobs past the horizon; one still owes the product a push.
        That one stays, with its push; the other goes. Once the relay
        has published (its row deleted), the next pass deletes it. T3."""
        owing = await _make_notification(
            db_session, status=NotificationStatus.SENT, age_days=100,
        )
        await _make_notification(  # free: owes nothing
            db_session, status=NotificationStatus.SENT, age_days=100,
        )
        db_session.add(PushOutbox(notification_id=owing.id))
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 1
        assert await _remaining_ids() == {owing.id}  # free went
        async with get_session_factory()() as session:
            assert (await session.execute(
                select(func.count()).select_from(PushOutbox)
                .where(PushOutbox.notification_id == owing.id)
            )).scalar_one() == 1
            await session.execute(
                delete(PushOutbox).where(PushOutbox.notification_id == owing.id),
            )
            await session.commit()

        assert await cleanup_terminal_notifications() == 1
        assert await _remaining_ids() == set()


class TestACancelledJobAgesFromCreation:
    """REV-8 item 2: a cancelled job ages from created_at -- the one
    outcome a job can reach before its scheduled_at (a cancel of a job
    still pending; every other outcome comes of an attempt, and only a
    due job is attempted -- app/engine/processor.py ready_now). Every
    other outcome ages from the later of created_at and scheduled_at,
    as REV-2 set (and of expiry_at since A1, which these jobs do not
    carry).

    MUTATIONS these tests were written against (each turns one red):
      A1 greatest() for every status
         -> test_a_cancelled_reminder_goes_by_its_creation
      A2 created_at for every status
         -> test_every_other_outcome_keeps_its_due_time (each status)
    """

    async def test_a_cancelled_reminder_goes_by_its_creation(
        self, db_session: AsyncSession,
    ) -> None:
        """Created 100 days ago, due in two years, cancelled: deleted --
        it does not keep its title and body for two years more. A1."""
        now = datetime.now(UTC)
        job = await _make_notification(
            db_session, status=NotificationStatus.CANCELLED, age_days=100,
            scheduled_at=now + timedelta(days=730),
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 1
        assert job.id not in await _remaining_ids()

    @pytest.mark.parametrize("status", [
        NotificationStatus.SENT,
        NotificationStatus.PARTIAL_SENT,
        NotificationStatus.FAILED,
        NotificationStatus.EXPIRED,
        NotificationStatus.SUPPRESSED,
        NotificationStatus.NO_RECIPIENTS,
        NotificationStatus.SUPERSEDED,
    ])
    async def test_every_other_outcome_keeps_its_due_time(
        self, db_session: AsyncSession, status: NotificationStatus,
    ) -> None:
        """Created 100 days ago, due -- and decided -- yesterday: kept, its
        outcome readable by its key for the period from when it was due.
        The pair in the same pass: a cancelled job of the same dates goes,
        so the pass did run and select. A2."""
        now = datetime.now(UTC)
        kept = await _make_notification(
            db_session, status=status, age_days=100,
            scheduled_at=now - timedelta(days=1),
        )
        gone = await _make_notification(
            db_session, status=NotificationStatus.CANCELLED, age_days=100,
            scheduled_at=now - timedelta(days=1),
        )
        await db_session.commit()

        assert await cleanup_terminal_notifications() == 1
        remaining = await _remaining_ids()
        assert kept.id in remaining
        assert gone.id not in remaining


class TestWorkerMaintenanceCadence:
    """Phase 4b edit 3: app/worker.py runs BOTH maintenance passes on
    their own per-process cadences (retention + auto-close), each with
    its own monotonic gate + reset helper. The engine maintenance and
    both passes are monkeypatched out -- these tests are about
    SCHEDULING, not deletion/closing. P4-1 moved the deliveries out of
    this pass into the lane loops: the stubbed engine unit is now the
    expiry sweep + the purge of the model answers past their term
    (run_engine_maintenance; the expired cleanup it ran too until R-1),
    formerly the delivery batch (run_notification_batch)."""

    @pytest.fixture(autouse=True)
    def _stub_pass(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> Generator[dict[str, int], None, None]:
        """Reset both gates and replace the pass's calls with counters
        (app/worker imports them into its own namespace). The engine
        maintenance is stubbed as one unit."""
        reset_retention_gate()
        reset_auto_close_gate()
        calls = {"engine": 0, "retention": 0, "auto_close": 0, "close_notify": 0}
        order: list[str] = []

        async def _engine() -> int:
            calls["engine"] += 1
            order.append("engine")
            return 0

        async def _retention() -> int:
            calls["retention"] += 1
            order.append("retention")
            return 0

        async def _auto_close() -> int:
            calls["auto_close"] += 1
            order.append("auto_close")
            return 0

        async def _close_notify() -> int:
            calls["close_notify"] += 1
            order.append("close_notify")
            return 0

        monkeypatch.setattr(worker_module, "run_engine_maintenance", _engine)
        monkeypatch.setattr(
            worker_module, "cleanup_terminal_notifications", _retention,
        )
        monkeypatch.setattr(
            worker_module, "auto_close_idle_threads", _auto_close,
        )
        monkeypatch.setattr(
            worker_module, "consume_close_notifications", _close_notify,
        )
        self.calls = calls
        self.order = order
        yield calls
        reset_retention_gate()
        reset_auto_close_gate()

    async def test_first_pass_runs_both_passes_immediately(self) -> None:
        """None-state gates: restart = immediate first pass for each."""
        await run_maintenance_pass()
        assert self.calls["retention"] == 1
        assert self.calls["auto_close"] == 1

    async def test_pass_order_is_engine_then_the_rest(self) -> None:
        """The engine's expiry sweep and purge first; close-notify
        runs every pass right after; the two gated scans last. (Before
        P4-1 this was "deliveries first -- maintenance never delays
        them"; deliveries left this pass for the lane loops, which no
        maintenance pass delays at all -- tests/test_lanes.py.)"""
        await run_maintenance_pass()
        assert self.order == [
            "engine", "close_notify", "retention", "auto_close",
        ]

    async def test_within_interval_gates_both(self) -> None:
        """Second pass inside the intervals: the engine maintenance AND
        the close-notify pass run every pass; both gated scans stay
        gated."""
        await run_maintenance_pass()
        await run_maintenance_pass()
        assert self.calls["engine"] == 2
        assert self.calls["close_notify"] == 2
        assert self.calls["retention"] == 1
        assert self.calls["auto_close"] == 1

    async def test_retention_runs_again_after_its_interval(self) -> None:
        await run_maintenance_pass()
        interval = settings.notification_retention_interval_seconds
        worker_module._last_retention_at = time.monotonic() - interval - 1
        await run_maintenance_pass()
        assert self.calls["retention"] == 2

    async def test_auto_close_runs_again_after_its_interval(self) -> None:
        await run_maintenance_pass()
        interval = settings.thread_auto_close_interval_seconds
        worker_module._last_auto_close_at = time.monotonic() - interval - 1
        await run_maintenance_pass()
        assert self.calls["auto_close"] == 2

    async def test_retention_disabled_never_enters_gate(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Fix I: retention_days <= 0 -> retention never scheduled;
        auto-close is unaffected (its own gate still opens once)."""
        monkeypatch.setattr(settings, "notification_retention_days", 0)
        await run_maintenance_pass()
        await run_maintenance_pass()
        assert self.calls["retention"] == 0
        assert self.calls["auto_close"] == 1

    async def test_auto_close_disabled_never_enters_gate(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Symmetric: auto_close_days <= 0 -> auto-close never
        scheduled; retention is unaffected."""
        monkeypatch.setattr(settings, "thread_auto_close_days", 0)
        await run_maintenance_pass()
        await run_maintenance_pass()
        assert self.calls["auto_close"] == 0
        assert self.calls["retention"] == 1
