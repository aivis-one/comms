# =============================================================================
# H15 -- the badge's index holds no waiting delivery; forgetting keeps one
# =============================================================================
#
# ix_notification_deliveries_unread (migration 0031) is (recipient_id,
# channel) WHERE status = 'sent' AND read_at IS NULL. A waiting delivery
# is not in it, so the path CI H13 caught -- a probe of "does the job
# still wait?" walking the old ix_notification_deliveries_inbox for every
# waiting delivery of every job -- does not exist. Held here on the
# planner's whole set of paths: ix_notification_deliveries_status, the
# one these queries are meant to take, is dropped in a transaction that
# is rolled back, and whatever the planner takes instead is read off the
# plan (the H14 FIX measurement, as a test).
# =============================================================================

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import event, select, text

import tests.test_h9_release as h11
import tests.test_portion_select as h12
from app.core.database import get_engine, get_session_factory
from app.engine.constants import DeliveryChannel, DeliveryStatus
from app.engine.models import Notification
from app.engine.processor import ready_now
from app.engine.service import (
    first_waiting_delivery,
    get_unread_count,
    list_recipient_deliveries,
    mark_all_read,
)
from tests.conftest import analyze_with_nothing_waiting

_STATUS_INDEX = "ix_notification_deliveries_status"
# Indexes no probe of a job's waiting deliveries may walk.
_NOT_A_PATH = {
    "ix_notification_deliveries_unread",
    "ix_notification_deliveries_recipient_id",
}


def _sql(statement: Any) -> str:
    return str(statement.compile(compile_kwargs={"literal_binds": True}))


def _queries(job: Any) -> dict[str, str]:
    """The four queries of the H14 FIX that have the status index as
    their path. The probe and ready_now are the code's own builders;
    the portion select and close_waiting_deliveries are written out as
    app/engine/service.py writes them (deliver_notification,
    close_waiting_deliveries)."""
    pending = DeliveryStatus.PENDING.value
    due = "(next_retry_at IS NULL OR next_retry_at <= now())"
    return {
        "fold probe": _sql(first_waiting_delivery(job)),
        "ready_now": _sql(
            select(Notification.id)
            .where(ready_now(datetime.now(UTC)))
            .order_by(Notification.id)
            .limit(50)
        ),
        "portion select": (
            f"SELECT * FROM notification_deliveries "
            f"WHERE notification_id = '{job}' AND status = '{pending}' "
            f"AND {due} ORDER BY id LIMIT 5"
        ),
        "close_waiting_deliveries": (
            f"SELECT * FROM notification_deliveries "
            f"WHERE notification_id = '{job}' AND status = '{pending}' AND {due}"
        ),
    }


def _indexes(node: dict[str, Any]) -> set[str]:
    found = {node["Index Name"]} if "Index Name" in node else set()
    for child in node.get("Plans", []):
        found |= _indexes(child)
    return found


async def _paths(statement: str, *, without_status_index: bool) -> set[str]:
    async with get_session_factory()() as session:
        if without_status_index:
            await session.execute(text(f"DROP INDEX {_STATUS_INDEX}"))
        plan = (await session.execute(
            text("EXPLAIN (FORMAT JSON) " + statement),
        )).scalar_one()
        await session.rollback()
    root = (json.loads(plan) if isinstance(plan, str) else plan)[0]
    return _indexes(root["Plan"])


def _all_nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
    out = [node]
    for child in node.get("Plans", []):
        out.extend(_all_nodes(child))
    return out


async def _code_plans(recipient: UUID) -> dict[str, dict[str, Any]]:
    """The EXPLAIN plan of each inbox statement the code sends for
    `recipient` -- the badge, read-all's update, a page -- captured on
    the connection and explained with its own parameters, in a
    transaction rolled back. The FIRST statement of each call: since E
    a page of in_app deliveries sends a second one, their inbox texts by
    primary key (in_app_texts), whose plan tests/test_in_app_sheet.py
    holds; until E each call sent one, and the last was the first."""
    captured: list[tuple[str, str, Any]] = []
    calls = {
        "badge": lambda s: get_unread_count(
            s, recipient, channel=DeliveryChannel.IN_APP,
        ),
        "read-all": lambda s: mark_all_read(
            s, recipient, channel=DeliveryChannel.IN_APP,
        ),
        "page": lambda s: list_recipient_deliveries(
            s, recipient, channel_filter=DeliveryChannel.IN_APP,
        ),
    }
    sync_engine = get_engine().sync_engine
    async with get_session_factory()() as session:
        # The h11 seed sends without a sent_at; the page builds its
        # cursor from one (rolled back with the rest).
        await session.execute(text(
            "UPDATE notification_deliveries SET sent_at = created_at "
            "WHERE recipient_id = :r AND status = 'sent' AND sent_at IS NULL"
        ), {"r": recipient})
        for name, call in calls.items():
            def record(conn: Any, cursor: Any, statement: str, parameters: Any,
                       context: Any, executemany: bool, name: str = name) -> None:
                captured.append((name, statement, parameters))

            event.listen(sync_engine, "before_cursor_execute", record)
            try:
                await call(session)
            finally:
                event.remove(sync_engine, "before_cursor_execute", record)
        plans: dict[str, dict[str, Any]] = {}
        raw = await session.connection()
        for name, statement, parameters in captured:
            if name in plans:
                continue
            plan = (await raw.exec_driver_sql(
                "EXPLAIN (FORMAT JSON) " + statement, parameters,
            )).scalar_one()
            plans[name] = (json.loads(plan) if isinstance(plan, str) else plan)[
                0
            ]["Plan"]
        await session.rollback()
    return plans


_STATES = (
    [(f"h11-{a}-{s}", "h11", a, s) for a in h11._AROUND
     for s in ("taken_with_nothing_waiting", "taken_after_the_sends")]
    + [(f"h12-{a}-{s}", "h12", a, s) for a in h12._SHAPES
       for s in ("taken_with_nothing_waiting", "taken_after_the_sends")]
)


@pytest.mark.usefixtures("pristine_tables")
class TestNoProbeWalksTheBadgesIndex:
    @pytest.mark.parametrize(
        ("kind", "form", "statistics"),
        [s[1:] for s in _STATES], ids=[s[0] for s in _STATES],
    )
    async def test_the_paths_left_without_the_status_index(
        self, kind: str, form: str, statistics: str,
    ) -> None:
        if kind == "h11":
            job, other = h11._sends_ids()
            await h11._sends(h11._AROUND[form], statistics, job, other)
        else:
            job, _ = await h12._seed(form, statistics)
        for name, statement in _queries(job).items():
            # The pair: with the status index the query takes it.
            assert _STATUS_INDEX in await _paths(
                statement, without_status_index=False,
            ), name
            paths = await _paths(statement, without_status_index=True)
            assert not paths & _NOT_A_PATH, (name, paths)
            assert "ix_notification_deliveries_inbox" not in paths, name


@pytest.mark.usefixtures("pristine_tables")
class TestTheBadgeAndForgetting:
    async def _seed(self) -> str:
        """A recipient of the other send (one waiting delivery) given a
        long read history of the done sends and three unread."""
        await h11._sends(h11._AROUND["two_percent"], "none", *h11._sends_ids())
        async with get_session_factory()() as session:
            recipient: str = (await session.execute(text(
                "SELECT recipient_id FROM notification_deliveries "
                "WHERE status = 'pending' GROUP BY recipient_id "
                "ORDER BY count(*), recipient_id LIMIT 1"
            ))).scalar_one()
            # Everyone's sent deliveries read (a box's inbox is mostly
            # read), then this recipient's long read history and three
            # unread: the badge's index holds those three, nothing else.
            await session.execute(text(
                "UPDATE notification_deliveries SET read_at = now() "
                "WHERE status = 'sent'"
            ))
            await session.execute(text(
                "UPDATE notification_deliveries SET recipient_id = :r, "
                "channel = 'in_app', read_at = now() WHERE id IN ("
                "SELECT id FROM notification_deliveries WHERE status = 'sent' "
                "ORDER BY id LIMIT 3003)"
            ), {"r": recipient})
            await session.execute(text(
                "UPDATE notification_deliveries SET read_at = NULL WHERE id IN ("
                "SELECT id FROM notification_deliveries WHERE recipient_id = :r "
                "AND status = 'sent' ORDER BY id LIMIT 3)"
            ), {"r": recipient})
            await session.execute(text("ANALYZE notification_deliveries"))
            await session.commit()
        return recipient

    async def test_the_badge_reads_its_index(self) -> None:
        """The badge and read-all read ix_notification_deliveries_unread,
        the page ix_deliveries_inbox_keyset; each reaches notifications
        for its rule of time (R-5, app/engine/service.py
        _job_not_expired) only through notifications_pkey, never by a
        scan of it. The statements are the code's own, captured off the
        connection -- until R-5 they were written out here, and a copy
        would not have carried the rule the code added."""
        recipient = UUID(str(await self._seed()))
        plans = await _code_plans(recipient)
        assert set(plans) == {"badge", "read-all", "page"}
        wanted = {
            "badge": "ix_notification_deliveries_unread",
            "read-all": "ix_notification_deliveries_unread",
            "page": "ix_deliveries_inbox_keyset",
        }
        for name, plan in plans.items():
            assert wanted[name] in _indexes(plan), name
            on_jobs = [
                node for node in _all_nodes(plan)
                if node.get("Relation Name") == "notifications"
            ]
            # The pair: the rule is in the plan -- notifications is read.
            assert on_jobs, name
            assert {n["Node Type"] for n in on_jobs} <= {
                "Index Scan", "Index Only Scan",
            }, (name, on_jobs)
            assert {n["Index Name"] for n in on_jobs} == {
                "notifications_pkey",
            }, name

    async def test_forgetting_has_an_index(self) -> None:
        """withdraw_recipient's reads by recipient -- its jobs, their
        waiting deliveries -- take ix_notification_deliveries_recipient_id
        (the badge's index no longer holds waiting rows); the probes do
        not (TestNoProbeWalksTheBadgesIndex)."""
        recipient = await self._seed()
        for statement in (
            "SELECT notification_id FROM notification_deliveries "
            f"WHERE recipient_id = '{recipient}'",
            "SELECT notification_id FROM notification_deliveries "
            f"WHERE recipient_id = '{recipient}' AND status = 'pending'",
        ):
            assert "ix_notification_deliveries_recipient_id" in await _paths(
                statement, without_status_index=False,
            ), statement


@pytest.mark.usefixtures("pristine_tables")
class TestNothingWaiting:
    async def test_the_seed_leaves_the_planner_as_it_was(self) -> None:
        """The index scans are off only for the seed's transaction
        (SET LOCAL): after its commit, the session plans with the
        defaults -- the queries the tests measure see the real planner."""
        await h11._sends(h11._AROUND["two_percent"], "none", *h11._sends_ids())
        async with get_session_factory()() as session:
            await analyze_with_nothing_waiting(session)
            assert (await session.execute(
                text("SHOW enable_indexscan"),
            )).scalar_one() == "off"  # the pair: it WAS off, in the seed
            await session.commit()
            for setting in ("enable_indexscan", "enable_bitmapscan"):
                assert (await session.execute(
                    text(f"SHOW {setting}"),
                )).scalar_one() == "on", setting

    async def test_the_statistics_say_nothing_waits_and_the_rows_do(self) -> None:
        await h11._sends(h11._AROUND["ten_percent"], "none", *h11._sends_ids())
        async with get_session_factory()() as session:
            await analyze_with_nothing_waiting(session)
            await session.commit()
            waiting = (await session.execute(text(
                "SELECT count(*) FROM notification_deliveries "
                "WHERE status = 'pending'"
            ))).scalar_one()
            in_statistics = (await session.execute(text(
                "SELECT coalesce('pending' = ANY(most_common_vals::text::text[]), "
                "false) FROM pg_stats WHERE tablename = 'notification_deliveries' "
                "AND attname = 'status'"
            ))).scalar_one()
        assert waiting == 5001
        assert in_statistics is False
