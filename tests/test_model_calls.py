"""RS1: a call to a model holds no transaction and no connection, and the job
is held through it by a lease (app/engine/processor.py THE CALL OF A MODEL);
the lane has the places the profile gives it (tests/test_profile_lanes.py).

One test for each line of what the lease has to hold, which the row lock held
before: one attempt at a time, an answer never asked for twice, a late attempt
writes nothing over another's, cancellation waits, expiry passes by, a stop
gives the lease back, a failure of comms' own is counted.

Mutations (one run, each red here):
  M1  the session of the take kept open through the call
  M2  ready_now without the lease
  M3  the answer written with the outcome, not on its own before it
  M5  the settle without its own lease in the condition
  M6  cancellation that does not wait for the lease
  M7  expiry that does not look at the lease
  M8  a stop that leaves the lease
  M9  the record of a failure that leaves the lease
  M10 a pass of fewer jobs than the lane has places
  M11 the lane's liveness by its places
  M12 the turns off: the sessions', the answers'
  M13 the letters of a widened lane by its places
"""

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from structlog.testing import capture_logs

from app import worker
from app.core import liveness
from app.core.config import settings
from app.core.database import get_engine, get_session_factory
from app.core.lanes import LANE_CONCURRENCY, LANE_JOBS, Lane, LanePlaces
from app.engine import journal, processor, service
from app.engine.constants import DeliveryStatus, NotificationStatus, WaitReason
from app.engine.models import Notification
from app.engine.processor import (
    expire_overdue_notifications,
    process_lane,
)
from app.engine.reminders import cancel_reminders
from app.profile.registry import registry
from tests import test_llm_channel as llm
from tests.test_lane_jobs import _declare, _job_to, _recipient
from tests.test_llm_channel import (
    llm_profile_dir,  # noqa: F401 -- the fixture
    provider,  # noqa: F401 -- the fixture
)

_LANE = Lane.CRITICAL
_BOUND = 10.0
_OWN = LANE_JOBS[_LANE] + LANE_CONCURRENCY[_LANE]


class _Model:
    """The provider: every call waits for `release`, then answers. Counts
    what is on at once, and the connections the process has out meanwhile."""

    def __init__(self, provider: llm._Provider) -> None:  # noqa: F811
        self.release = asyncio.Event()
        self.asked = 0
        self.now = 0
        self.most = 0
        self.script: list[Callable[[], httpx.Response]] = []
        provider.handle = self.handle  # type: ignore[method-assign]
        self._provider = provider

    async def handle(self, request: httpx.Request) -> httpx.Response:
        self.asked += 1
        self.now += 1
        self.most = max(self.most, self.now)
        answer = self.script.pop(0) if self.script else None
        try:
            await self.release.wait()
        finally:
            self.now -= 1
        if answer is not None:
            return answer()
        return httpx.Response(200, content=llm._completion_bytes())


@pytest.fixture
def model(
    provider: llm._Provider, monkeypatch: pytest.MonkeyPatch,  # noqa: F811
) -> Iterator[_Model]:
    """The llm types alone in `critical`, asked of a model that waits. The
    provider's transport reads `handle` at every request."""
    for type_key in ("ask.model", "ask.solo"):
        _declare(type_key, _LANE)
    the_model = _Model(provider)
    client: Any = service.get_model_channel()
    monkeypatch.setattr(client, "_client", httpx.AsyncClient(
        transport=httpx.MockTransport(the_model.handle),
    ))
    yield the_model


async def _ask(n: int = 1, type_: str = "ask.solo", **extra: Any) -> list[UUID]:
    ids = []
    for _ in range(n):
        key = llm._key()
        await llm._send(llm._request(key, type_, **extra))
        ids.append((await llm._job(key)).id)
    return ids


async def _read(job_id: UUID) -> Notification:
    async with get_session_factory()() as session:
        return await session.get_one(Notification, job_id)


async def _until(condition: Callable[[], bool | Awaitable[bool]]) -> None:
    over = time.monotonic() + _BOUND
    while True:
        met = condition()
        if not isinstance(met, bool):
            met = await met
        if met:
            return
        assert time.monotonic() < over, "never came"
        await asyncio.sleep(0.01)


def _out() -> int:
    pool: Any = get_engine().pool
    return int(pool.checkedout())


async def _set(job_id: UUID, assignment: str, **values: Any) -> None:
    async with get_session_factory()() as session, session.begin():
        await session.execute(
            text(f"UPDATE notifications SET {assignment} WHERE id = :id"),
            {"id": job_id, **values},
        )


@asynccontextmanager
async def _in_the_call(model: _Model, n: int = 1) -> AsyncIterator[asyncio.Task[int]]:
    """A pass of the lane with its `n` calls on; ended by the caller, or
    cancelled here."""
    running = asyncio.ensure_future(process_lane(_LANE))
    try:
        await _until(lambda: model.now == n)
        yield running
    finally:
        if not running.done():
            running.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await running


# ---------------------------------------------------------------------------
# No connection through the call
# ---------------------------------------------------------------------------


class TestTheConnections:
    async def test_forty_calls_hold_none(
        self, model: _Model, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """M1, M10, M12. Forty places of the profile's: one pass asks forty
        at once, nothing of the pool is out while they write, no transaction
        is open -- and when they all answer at once, no more is out than comms'
        own numbers of the lane, the ones two places have."""
        registry.register_lanes({_LANE: LanePlaces(40, 40)})
        jobs = await _ask(40)
        most = 0

        async def watch() -> None:
            nonlocal most
            while True:
                most = max(most, _out())
                await asyncio.sleep(0)

        watching = asyncio.ensure_future(watch())
        try:
            async with _in_the_call(model, 40) as running:
                await _until(lambda: _out() == 0)
                async with get_session_factory()() as session:
                    assert await session.scalar(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname ="
                        " current_database() AND state LIKE 'idle in transaction%'"
                        " AND pid <> pg_backend_pid()"
                    )) == 0
                model.release.set()
                assert await asyncio.wait_for(running, _BOUND) == 40
        finally:
            watching.cancel()
        assert model.asked == model.most == 40
        # The assertion's own session above is one of them.
        assert 0 < most <= _OWN
        for job_id in jobs:
            job = await _read(job_id)
            assert (job.status, job.attempt_until) == (NotificationStatus.SENT, None)

    async def test_the_pair_a_letter_holds_its_own(self, model: _Model) -> None:
        """Letters of a former profile in a widened lane: beside the models,
        one at a time -- one connection out, whatever waits behind it. M13."""
        registry.register_lanes({_LANE: LanePlaces(40, 40)})
        person = await _recipient()
        letters = [await _job_to(person) for _ in range(3)]
        for job_id in letters:
            await _set(job_id, "lane = 'critical'")
        await _ask(3)
        most = now = out = 0

        class Channel:
            async def deliver(self, *args: Any) -> bool:
                nonlocal most, now, out
                now += 1
                most = max(most, now)
                await _until(lambda: model.now == 3)
                await asyncio.sleep(0.05)
                out = max(out, _out())
                now -= 1
                return True

        in_app = service.get_formatter("in_app")
        in_app.deliver, real = Channel().deliver, in_app.deliver  # type: ignore[method-assign]
        try:
            async with _in_the_call(model, 3) as running:
                async def sent() -> bool:
                    if now:
                        return False  # the look takes a connection itself
                    return all([
                        (await _read(j)).status == NotificationStatus.SENT
                        for j in letters
                    ])

                await _until(sent)
                assert model.now == 3
                model.release.set()
                await asyncio.wait_for(running, _BOUND)
        finally:
            in_app.deliver = real  # type: ignore[method-assign]
        assert (most, out) == (1, 1)

    async def test_a_backlog_fills_every_place_in_one_pass(
        self, model: _Model, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """M10. The deploy's batch is less than the places: a pass takes as
        many as there are places; without a profile's number, the batch."""
        monkeypatch.setattr(settings, "notification_lane_critical_batch_size", 3)
        assert service.lane_batch(_LANE) == 3
        registry.register_lanes({_LANE: LanePlaces(8, 8)})
        assert service.lane_batch(_LANE) == 8
        await _ask(9)
        async with _in_the_call(model, 8) as running:
            model.release.set()
            assert await asyncio.wait_for(running, _BOUND) == 8


    async def test_both_kinds_in_a_lane_of_comms_own_numbers(
        self, model: _Model,
    ) -> None:
        """Mixed, no number of the profile's: a model and a letter side by
        side, each its own way, in the lane's two places."""
        _declare("unit_event_in_app", _LANE)
        (asked,) = await _ask()
        letter = await _job_to(await _recipient())
        async with _in_the_call(model) as running:
            async def sent() -> bool:
                return (await _read(letter)).status == NotificationStatus.SENT

            await _until(sent)
            assert (await _read(asked)).status == NotificationStatus.PROCESSING
            model.release.set()
            assert await asyncio.wait_for(running, _BOUND) == 2
        assert (await _read(asked)).status == NotificationStatus.SENT


# ---------------------------------------------------------------------------
# One attempt at a time
# ---------------------------------------------------------------------------


class TestOneAttempt:
    async def test_another_worker_passes_it_by(self, model: _Model) -> None:
        """M2. In the call the job is `processing` under a lease past the
        call's bound; another pass finds nothing, takes nothing."""
        (job_id,) = await _ask()
        async with _in_the_call(model) as running:
            job = await _read(job_id)
            assert job.status == NotificationStatus.PROCESSING
            assert job.attempt_until is not None
            left = (job.attempt_until - datetime.now(UTC)).total_seconds()
            bound = service.model_call_seconds(1, False)
            assert bound < left <= bound + service.MODEL_LEASE_MARGIN_SECONDS
            assert await asyncio.wait_for(process_lane(_LANE), 2) == 0
            assert model.asked == 1
            model.release.set()
            assert await asyncio.wait_for(running, _BOUND) == 1
        assert await process_lane(_LANE) == 0
        assert model.asked == 1

    async def test_two_workers_at_once(self, model: _Model) -> None:
        """M2. Whichever takes it, one asks -- each job once."""
        jobs = await _ask(6)
        model.release.set()
        done = await asyncio.gather(*(process_lane(_LANE) for _ in range(4)))
        for _ in jobs:
            await process_lane(_LANE)
        assert sum(done) <= 6
        assert model.asked == 6
        for job_id in jobs:
            assert (await _read(job_id)).status == NotificationStatus.SENT

    async def test_a_dead_one_is_asked_again_when_its_lease_ends(
        self, model: _Model,
    ) -> None:
        """A process that died in its call: nobody has the job until the
        lease ends; then it goes as any other."""
        (job_id,) = await _ask()
        async with _in_the_call(model):
            lease = (await _read(job_id)).attempt_until
        await _set(job_id, "attempt_until = :lease", lease=lease)  # as if killed
        model.release.set()
        assert await process_lane(_LANE) == 0
        await _set(job_id, "attempt_until = now() - interval '1 second'")
        assert await process_lane(_LANE) == 1
        job = await _read(job_id)
        assert (job.status, job.attempt_until) == (NotificationStatus.SENT, None)
        assert model.asked == 2

    async def test_a_late_one_writes_nothing(self, model: _Model) -> None:
        """M5. The lease ran out and another attempt has the job: the first
        one's failure, come late, is not written onto it."""
        (job_id,) = await _ask()
        model.script = [lambda: httpx.Response(500)]
        async with _in_the_call(model) as late:
            await _set(job_id, "attempt_until = now() - interval '1 second'")
            async with _in_the_call(model, 2) as second:
                lease = (await _read(job_id)).attempt_until
                model.release.set()
                with capture_logs() as logs:
                    assert await asyncio.wait_for(late, _BOUND) + await (
                        asyncio.wait_for(second, _BOUND)
                    ) == 1
        assert lease is not None
        assert [e["event"] for e in logs].count("model_call_settled_late") == 1
        job, delivery = await _read(job_id), await llm._delivery(job_id)
        assert (job.status, job.attempt_until) == (NotificationStatus.SENT, None)
        assert (delivery.attempts, delivery.error_message) == (1, None)

    async def test_a_refusal_of_the_model_waits_as_ever(self, model: _Model) -> None:
        """The lease goes with the outcome, whatever it is: the job waits by
        its own pause, and is asked again after it."""
        (job_id,) = await _ask()
        await _set(job_id, "retry_backoff_seconds = 60")
        model.script = [lambda: httpx.Response(500)]
        model.release.set()
        assert await process_lane(_LANE) == 1
        job, delivery = await _read(job_id), await llm._delivery(job_id)
        assert (job.status, job.attempt_until) == (
            NotificationStatus.PROCESSING, None,
        )
        assert (delivery.status, delivery.attempts, delivery.wait_reason) == (
            DeliveryStatus.PENDING, 1, WaitReason.TRANSIENT_BACKOFF,
        )
        assert await process_lane(_LANE) == 0
        async with get_session_factory()() as session, session.begin():
            await session.execute(text(
                "UPDATE notification_deliveries SET next_retry_at = now()"
            ))
        assert await process_lane(_LANE) == 1
        assert (await _read(job_id)).status == NotificationStatus.SENT

    async def test_only_a_job_processed_has_a_lease(self, model: _Model) -> None:
        (job_id,) = await _ask()
        with pytest.raises(IntegrityError, match="ck_notifications_attempt_until"):
            await _set(job_id, "attempt_until = now()")
        await _set(job_id, "attempt_until = now(), status = 'processing'")


# ---------------------------------------------------------------------------
# An answer is not lost, and not asked for twice
# ---------------------------------------------------------------------------


class TestTheAnswerStays:
    async def test_a_death_between_the_answer_and_the_outcome(
        self, model: _Model, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """M3. The process dies once the answer is written: the next attempt,
        after the lease, closes the job from the journal and asks nobody."""
        (job_id,) = await _ask()
        model.release.set()

        class DiedError(BaseException):
            pass

        async def dies(*args: Any, **kwargs: Any) -> None:
            raise DiedError

        with monkeypatch.context() as patch:
            patch.setattr(processor, "settle_model_call", dies)
            with pytest.raises(BaseExceptionGroup) as died:
                await process_lane(_LANE)
            assert died.value.subgroup(DiedError) is not None
        assert await llm._answer(job_id) is not None
        assert (await _read(job_id)).status == NotificationStatus.PROCESSING
        await _set(job_id, "attempt_until = now() - interval '1 second'")
        assert await process_lane(_LANE) == 1
        job, delivery = await _read(job_id), await llm._delivery(job_id)
        assert (job.status, job.attempt_until) == (NotificationStatus.SENT, None)
        assert (delivery.attempts, delivery.status) == (1, DeliveryStatus.SENT)
        assert model.asked == 1
        assert (await llm._call(job_id)).letter is None

    async def test_the_answers_wait_for_a_turn_and_none_is_lost_at_a_stop(
        self, model: _Model, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """More answers at once than turns, and a stop while they wait: every
        one is written, every lease given back; after the restart nobody is
        asked again."""
        registry.register_lanes({_LANE: LanePlaces(8, 8)})
        jobs = await _ask(8)
        writing = 0
        write = journal._write_channel_answer

        async def slow(*args: Any) -> bool:
            nonlocal writing
            writing += 1
            await asyncio.sleep(0.05)
            return await write(*args)

        monkeypatch.setattr(journal, "_write_channel_answer", slow)
        async with _in_the_call(model, 8) as running:
            model.release.set()
            await _until(lambda: writing > 0)
            running.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await running
        for job_id in jobs:
            assert await llm._answer(job_id) is not None
            assert (await _read(job_id)).attempt_until is None
        assert await process_lane(_LANE) == 8
        assert model.asked == 8


# ---------------------------------------------------------------------------
# Cancellation, expiry, a stop
# ---------------------------------------------------------------------------


async def _cancel(correlation: str) -> int:
    async with get_session_factory()() as session:
        closed = await cancel_reminders(
            session, types=("ask.solo",), correlation=correlation,
        )
        await session.commit()
        return closed


class TestTheClosers:
    async def test_cancellation_waits_for_the_call(self, model: _Model) -> None:
        """M6. In the call -- the cancellation waits, holding no row, and
        finds the job answered; the one beside it, not begun, is cancelled."""
        (job_id,) = await _ask(correlation="visit:1")
        async with _in_the_call(model) as running:
            (later,) = await _ask(
                correlation="visit:1",
                scheduled_at=(datetime.now(UTC) + timedelta(hours=1)).isoformat(),
            )
            cancelling = asyncio.ensure_future(_cancel("visit:1"))
            await asyncio.sleep(3 * service._CALL_POLL_SECONDS)
            assert not cancelling.done()
            assert (await _read(later)).status == NotificationStatus.PENDING
            model.release.set()
            assert await asyncio.wait_for(running, _BOUND) == 1
            assert await asyncio.wait_for(cancelling, _BOUND) == 1
        assert (await _read(job_id)).status == NotificationStatus.SENT
        assert (await _read(later)).status == NotificationStatus.CANCELLED
        assert await _cancel("visit:1") == 0  # a repeat

    async def test_a_call_begun_before_the_locks_is_waited_for_too(
        self, model: _Model, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """M6. Between the look and the locks another attempt takes the job:
        the locks are given back -- its outcome is written -- and the wait
        goes on."""
        (job_id,) = await _ask(correlation="visit:2")
        looked = service._calls_ended
        begun: list[asyncio.Task[int]] = []

        async def raced(session: Any, condition: Any) -> None:
            await looked(session, condition)
            if not begun:
                begun.append(asyncio.ensure_future(process_lane(_LANE)))
                await _until(lambda: model.now == 1)
                asyncio.get_running_loop().call_later(0.5, model.release.set)

        monkeypatch.setattr(service, "_calls_ended", raced)
        assert await asyncio.wait_for(_cancel("visit:2"), _BOUND) == 0
        assert await asyncio.wait_for(begun[0], _BOUND) == 1
        assert (await _read(job_id)).status == NotificationStatus.SENT

    @pytest.mark.parametrize("answered", [False, True])
    async def test_a_dead_call_is_closed_when_its_lease_ends(
        self, model: _Model, answered: bool,
    ) -> None:
        """Cancelled -- or SENT, where the model had answered."""
        (job_id,) = await _ask(correlation="visit:3")
        async with _in_the_call(model):
            pass
        if answered:
            await journal.record_channel_answer(
                await llm._delivery(job_id), journal.accepted(),
            )
        await _set(job_id, "attempt_until = now() + interval '0.6 seconds'")
        assert await asyncio.wait_for(_cancel("visit:3"), _BOUND) == 1
        job = await _read(job_id)
        assert (job.status, job.attempt_until) == (
            NotificationStatus.SENT if answered else NotificationStatus.CANCELLED,
            None,
        )

    async def test_expiry_passes_the_call_by(self, model: _Model) -> None:
        """M7. Overdue in its call: the sweep does not wait and closes the
        others; one that comes back unanswered goes at the next sweep."""
        (called,) = await _ask()
        async with _in_the_call(model) as running:
            (idle,) = await _ask()
            for job_id in (called, idle):
                await _set(
                    job_id, "scheduled_at = now() - interval '2 hours',"
                    " expiry_at = now() - interval '1 hour',"
                    " expiry_layer = 'envelope', retry_backoff_seconds = 60",
                )
            assert await asyncio.wait_for(
                expire_overdue_notifications([_LANE]), 2,
            ) == 1
            assert (await _read(idle)).status == NotificationStatus.EXPIRED
            assert (await _read(called)).status == NotificationStatus.PROCESSING
            model.script = []
            model.release.set()
            assert await asyncio.wait_for(running, _BOUND) == 1
        assert (await _read(called)).status == NotificationStatus.SENT
        (failed,) = await _ask()
        model.script = [lambda: httpx.Response(500)]
        await _set(failed, "retry_backoff_seconds = 60")
        assert await process_lane(_LANE) == 1
        await _set(
            failed, "expiry_at = now() - interval '1 hour',"
            " expiry_layer = 'envelope'",
        )
        assert await expire_overdue_notifications([_LANE]) == 1
        assert (await _read(failed)).status == NotificationStatus.EXPIRED

    async def test_a_stop_gives_the_lease_back(self, model: _Model) -> None:
        """M8. A stop in the call: the job is ready at once, uncounted."""
        (job_id,) = await _ask()
        async with _in_the_call(model) as running:
            running.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await running
        job = await _read(job_id)
        assert (job.status, job.attempt_until, job.pipeline_attempts) == (
            NotificationStatus.PROCESSING, None, 0,
        )
        model.release.set()
        assert await process_lane(_LANE) == 1
        assert (await _read(job_id)).status == NotificationStatus.SENT

    async def test_a_stop_that_cannot_give_it_back_says_so(
        self, model: _Model, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(processor, "_GIVE_BACK_ON_STOP_SECONDS", 0.2)

        async def never(*args: Any) -> None:
            await asyncio.sleep(_BOUND)

        monkeypatch.setattr(processor, "give_back_model_call", never)
        (job_id,) = await _ask()
        with capture_logs() as logs:
            async with _in_the_call(model):
                pass
        (line,) = [e for e in logs if e["event"] == "model_call_not_given_back"]
        assert line["notification_id"] == str(job_id)
        assert (await _read(job_id)).attempt_until is not None


# ---------------------------------------------------------------------------
# comms' own failures
# ---------------------------------------------------------------------------


class TestAFailureOfComms:
    @pytest.mark.parametrize("step", ["resolve_notification", "rollup_notification"])
    async def test_is_counted_and_gives_the_lease_back(
        self, model: _Model, monkeypatch: pytest.MonkeyPatch, step: str,
    ) -> None:
        """M9. In the take and in the settle alike: one more failure in a
        row, the pipeline's own pause, no lease; the next attempt ends the
        run and asks no model that answered."""
        monkeypatch.setattr(settings, "notification_retry_backoff_base_seconds", 0)
        model.release.set()
        (job_id,) = await _ask()

        async def torn(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("torn")

        with monkeypatch.context() as patch:
            patch.setattr(processor, step, torn)
            assert await process_lane(_LANE) == 0
        job = await _read(job_id)
        assert (job.pipeline_attempts, job.pipeline_step, job.attempt_until) == (
            1, step.partition("_")[0], None,
        )
        assert await process_lane(_LANE) == 1
        job = await _read(job_id)
        assert (job.status, job.pipeline_attempts) == (NotificationStatus.SENT, 0)
        assert model.asked == 1

    async def test_at_the_ceiling_the_answer_is_not_lost(
        self, model: _Model, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Every settle torn: at the ceiling the job is closed SENT, asked
        once, and has no lease."""
        monkeypatch.setattr(settings, "notification_retry_backoff_base_seconds", 0)
        model.release.set()
        (job_id,) = await _ask()
        fold = service.rollup_notification

        async def torn(*args: Any, **kwargs: Any) -> None:
            if len(args) < 3 and "step" not in kwargs:
                raise RuntimeError("torn")
            await fold(*args, **kwargs)

        monkeypatch.setattr(processor, "rollup_notification", torn)
        for _ in range(settings.notification_max_pipeline_attempts):
            assert await process_lane(_LANE) == 0
        job = await _read(job_id)
        assert (job.status, job.attempt_until) == (NotificationStatus.SENT, None)
        assert model.asked == 1

    async def test_the_failure_of_another_attempt_is_not_counted(
        self, model: _Model,
    ) -> None:
        """A failure recorded for a job in ANOTHER attempt's call: nothing
        written, the lease kept."""
        (job_id,) = await _ask()
        async with _in_the_call(model) as running:
            lease = (await _read(job_id)).attempt_until
            await processor._record_pipeline_failure(
                job_id, processor.PipelineStep.COMMIT, RuntimeError("x"),
                datetime.now(UTC),
            )
            job = await _read(job_id)
            assert (job.pipeline_attempts, job.attempt_until) == (0, lease)
            model.release.set()
            assert await asyncio.wait_for(running, _BOUND) == 1


# ---------------------------------------------------------------------------
# What is derived from the places
# ---------------------------------------------------------------------------


class TestTheBounds:
    def test_forty_places_do_not_make_forty_calls_of_a_bound(
        self, model: _Model,
    ) -> None:
        """M11. The lane's loop is late after one call, not forty; who waits
        for a job's row waits for no model of a lane of models alone."""
        call = service.model_call_seconds(1, True)
        letters = LANE_JOBS[_LANE] * settings.lane_deliver_timeout(_LANE)
        # ask.model names two sets: the longest list of the lane.
        two = service.model_call_seconds(2, True)
        assert call < two
        assert worker.lane_step_bound(_LANE) == (
            LANE_JOBS[_LANE] * two + liveness.STEP_MARGIN_SECONDS
        )
        registry.register_lanes({_LANE: LanePlaces(40, 40)})
        assert worker.lane_step_bound(_LANE) == two + liveness.STEP_MARGIN_SECONDS
        assert service.attempt_hold(_LANE) == letters
        assert service.longest_attempt_hold() == max(
            service.attempt_hold(lane) for lane in Lane
        )

    def test_where_a_letter_waits_behind_a_model_nothing_changes(
        self, model: _Model,
    ) -> None:
        """Both kinds in one lane: a letter waits for a slot behind a model,
        its row held -- the hold is what it was."""
        _declare("unit_event_in_app", _LANE)
        two = service.model_call_seconds(2, True)
        assert service.attempt_hold(_LANE) == LANE_JOBS[_LANE] * two
        assert not service.widened(_LANE)
