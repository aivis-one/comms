"""F: an event comms is done with leaves comms:events (app/transport/
consumer.py, WHAT IS DONE WITH LEAVES THE STREAM).

EACH OUTCOME -- processed, a duplicate, refused under the key, dropped --
leaves no entry; a held entry stays until it goes out, then leaves; one
not yet read stays. THE ORDER is commit, XACK, XDEL: an XACK refused to
the end leaves the entry where it was; an XDEL that fails is retried in
place and the next entry waits; one refused to the end leaves the entry
acknowledged, and the next start's sweep deletes it without applying it
again. THE SWEEP deletes the history up to the group's last-delivered-id
that is not pending -- reading that bound first, then the pending list.
A GROUP made again from "0" applies nothing done with. THE PUSH STREAM
comms:events:changes is not touched.

Mutations: no XDEL (M1), XDEL before XACK (M2), the held entry deleted
(M3), the sweep without the pending (M4) or without its bound (M5), its
reads swapped (M6), no sweep (M7), the push stream touched (M8), a failed
XDEL let go (M9), a group from "0" applying again (M10) -- each red here.
"""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import uuid4

import fakeredis.aioredis as fakeaioredis
import pytest
from redis.exceptions import ReadOnlyError
from structlog.testing import capture_logs

from app.core.config import settings
from app.transport import consumer as consumer_module
from app.transport.consumer import RedisRefusedError, StreamConsumer
from tests.test_consumer_refusal_ends_the_process import (
    _N,
    _ended,
    _Failing,
    _recipient,
    _the_entry,
    _xadd,
)
from tests.test_transport_consumer import (
    _no_pending,
    _request_data,
    _user_upserted_data,
)

_BOUND = 5.0
_GROUP = "comms"


@pytest.fixture
def redis() -> fakeaioredis.FakeRedis:
    return fakeaioredis.FakeRedis()


@pytest.fixture
def stream(monkeypatch: pytest.MonkeyPatch) -> str:
    name = f"comms:test:{uuid4().hex[:8]}"
    monkeypatch.setattr(settings, "comms_events_stream", name)
    monkeypatch.setattr(settings, "consumer_block_ms", 20)
    monkeypatch.setattr(consumer_module, "_BACKOFF_DELAYS", (0.001, 0.001, 0.001))
    monkeypatch.setattr(consumer_module, "_WAIT_CEILING", 0.002)
    monkeypatch.setattr(consumer_module, "_PENDING_REDRAIN_SECONDS", 0.1)
    return name


def _lines(logs: list[dict[str, Any]], event: str) -> list[dict[str, Any]]:
    return [e for e in logs if e["event"] == event]


async def _ids(redis: fakeaioredis.FakeRedis, stream: str) -> list[bytes]:
    return [entry_id for entry_id, _ in await redis.xrange(stream)]


async def _until(
    condition: Callable[[], Awaitable[bool]], task: "asyncio.Future[None]",
) -> None:
    deadline = asyncio.get_event_loop().time() + _BOUND
    while not await condition():
        assert asyncio.get_event_loop().time() < deadline, "not within the bound"
        assert not task.done(), f"the consumer went down: {task.exception()!r}"
        await asyncio.sleep(0.02)


async def _run(
    redis: fakeaioredis.FakeRedis, condition: Callable[[], Awaitable[bool]],
) -> None:
    task = asyncio.ensure_future(StreamConsumer(redis).run())
    try:
        await _until(condition, task)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


def _empty_and_settled(
    redis: fakeaioredis.FakeRedis, stream: str,
) -> Callable[[], Awaitable[bool]]:
    async def check() -> bool:
        return await _no_pending(redis, stream) and await redis.xlen(stream) == 0
    return check


# =============================================================================
# item 1 -- every outcome leaves the stream; held and unread stay
# =============================================================================


class TestEveryOutcome:
    async def test_processed_duplicate_refused_dropped(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        person = uuid4()
        twice = _request_data()
        await _xadd(redis, stream, "user_upserted", _user_upserted_data(person))
        await _xadd(redis, stream, "notification_request", twice)
        await _xadd(redis, stream, "notification_request", twice)
        await _xadd(redis, stream, "notification_request",
                    _request_data(type="unit_no_such_type"))
        await redis.xadd(stream, {"event": "user_deleted", "data": '{"v": 1}'})
        with capture_logs() as logs:
            await _run(redis, _empty_and_settled(redis, stream))
        # The pair: every outcome happened -- in the log and the database.
        assert await _recipient(person)
        assert len(_lines(logs, "event_duplicate_acked")) == 1
        assert len(_lines(logs, "event_not_accepted_recorded")) == 1
        assert len(_lines(logs, "event_dropped")) == 1
        assert await redis.keys("*") == [stream.encode()]  # the key stays

    async def test_a_held_entry_stays_until_it_goes_out(
        self, redis: fakeaioredis.FakeRedis, stream: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        broken = [True]
        real = consumer_module.handle_event
        person = uuid4()

        async def handle(*args: Any, **kwargs: Any) -> Any:
            # The defect is the held entry's alone: another person's entry
            # after it goes through (R-4, the pass proven below).
            if broken[0] and getattr(args[1], "recipient_id", None) == person:
                raise RuntimeError("a defect of comms")
            return await real(*args, **kwargs)

        monkeypatch.setattr(consumer_module, "handle_event", handle)
        held = await _xadd(redis, stream, "user_upserted", _user_upserted_data(person))
        task = asyncio.ensure_future(StreamConsumer(redis).run())
        try:
            async def is_held() -> bool:
                try:
                    rows = await redis.xpending_range(
                        stream, _GROUP, min="-", max="+", count=10,
                    )
                except Exception:
                    return False  # the group is not there yet
                return len(rows) == 1

            await _until(is_held, task)
            # A pass goes by, proven, not slept for (R-4): an entry after
            # the held one is handled and leaves the stream -- the held
            # one stays. Until R-4 a sleep of 0.25 s stood here, right
            # while a pass came within it; a pass that never came passed
            # it as well.
            other = uuid4()
            later = await _xadd(
                redis, stream, "user_upserted", _user_upserted_data(other),
            )

            async def later_gone() -> bool:
                return later not in await _ids(redis, stream)

            await _until(later_gone, task)
            assert await _recipient(other)
            assert await _ids(redis, stream) == [held]
            broken[0] = False
            await _until(_empty_and_settled(redis, stream), task)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert await _recipient(person)


# =============================================================================
# item 1 -- the order, and a deletion that fails
# =============================================================================


class TestTheOrder:
    async def test_an_xack_refused_to_the_end_leaves_the_entry(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        entry = await _xadd(redis, stream, "user_upserted",
                            _user_upserted_data(uuid4()))
        _Failing(redis, "xack", _the_entry(entry), [ReadOnlyError("ro")] * _N)
        task = asyncio.ensure_future(StreamConsumer(redis).run())
        assert isinstance(await _ended(task), RedisRefusedError)
        assert await _ids(redis, stream) == [entry]  # XDEL never before XACK

    async def test_an_xdel_that_fails_is_retried_in_place(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        first = await _xadd(redis, stream, "user_upserted",
                            _user_upserted_data(uuid4()))
        second_person = uuid4()
        await _xadd(redis, stream, "user_upserted", _user_upserted_data(second_person))
        _Failing(redis, "xdel", lambda _s, *ids: first in ids,
                 [ConnectionError("lost")] * 3)
        with capture_logs() as logs:
            await _run(redis, _empty_and_settled(redis, stream))
        assert len(_lines(logs, "event_deleted_after_retry")) == 1
        assert len(_lines(logs, "event_delete_failed")) == 1
        assert await _recipient(second_person)

    async def test_an_xdel_refused_to_the_end_then_the_sweep(
        self, redis: fakeaioredis.FakeRedis, stream: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Acknowledged, left in the stream; the next start deletes it and
        does not handle it again."""
        person = uuid4()
        entry = await _xadd(redis, stream, "user_upserted", _user_upserted_data(person))
        _Failing(redis, "xdel", lambda _s, *ids: entry in ids,
                 [ReadOnlyError("ro")] * _N)
        task = asyncio.ensure_future(StreamConsumer(redis).run())
        assert isinstance(await _ended(task), RedisRefusedError)
        assert await _ids(redis, stream) == [entry]
        assert await _no_pending(redis, stream)  # acknowledged
        met: list[Any] = []
        real = StreamConsumer._process_entry

        async def counted(self: StreamConsumer, entry_id: Any, fields: Any) -> None:
            met.append(entry_id)
            await real(self, entry_id, fields)

        monkeypatch.setattr(StreamConsumer, "_process_entry", counted)
        with capture_logs() as logs:
            await _run(redis, _empty_and_settled(redis, stream))
        assert met == []
        (swept,) = _lines(logs, "stream_swept")
        assert swept["deleted"] == 1


# =============================================================================
# the sweep
# =============================================================================


async def _history(
    redis: fakeaioredis.FakeRedis, stream: str, entries: int,
) -> list[bytes]:
    ids = [
        await _xadd(redis, stream, "user_upserted", _user_upserted_data(uuid4()))
        for _ in range(entries)
    ]
    await redis.xgroup_create(stream, _GROUP, id="0")
    return ids


class TestTheSweep:
    async def test_the_history_done_with_goes(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        """Read and acknowledged by an earlier comms: gone at the start;
        one read and not acknowledged (pending, of another consumer) and
        one not read stay."""
        ids = await _history(redis, stream, 5)
        await redis.xreadgroup(_GROUP, "earlier", {stream: ">"}, count=4)
        await redis.xack(stream, _GROUP, *ids[:3])
        deleted = await StreamConsumer(redis)._sweep()
        assert deleted == 3
        assert await _ids(redis, stream) == ids[3:]  # pending and unread

    async def test_in_batches(
        self, redis: fakeaioredis.FakeRedis, stream: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(consumer_module, "_SWEEP_BATCH", 2)
        ids = await _history(redis, stream, 7)
        await redis.xreadgroup(_GROUP, "earlier", {stream: ">"}, count=7)
        await redis.xack(stream, _GROUP, *[i for n, i in enumerate(ids) if n != 4])
        assert await StreamConsumer(redis)._sweep() == 6
        assert await _ids(redis, stream) == [ids[4]]

    async def test_nothing_read_nothing_swept(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        ids = await _history(redis, stream, 2)
        assert await StreamConsumer(redis)._sweep() == 0
        assert await _ids(redis, stream) == ids

    async def test_the_bound_is_read_before_the_pending(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        """An entry handed out between the two reads of the sweep is not
        deleted: whichever of the two comes first, the entry is handed
        out right after it."""
        ids = await _history(redis, stream, 2)
        await redis.xreadgroup(_GROUP, "earlier", {stream: ">"}, count=1)
        await redis.xack(stream, _GROUP, ids[0])
        handed = [False]

        def after_first(name: str) -> None:
            real = getattr(redis, name)

            async def call(*args: Any, **kwargs: Any) -> Any:
                answer = await real(*args, **kwargs)
                if not handed[0]:
                    handed[0] = True
                    await redis.xreadgroup(_GROUP, "other", {stream: ">"}, count=1)
                return answer
            setattr(redis, name, call)

        after_first("xinfo_groups")
        after_first("xpending_range")
        assert await StreamConsumer(redis)._sweep() == 1
        assert await _ids(redis, stream) == [ids[1]]  # handed out: kept


# =============================================================================
# item 2 -- a group made again from "0"
# =============================================================================


class TestTheGroupAgain:
    async def test_nothing_done_with_is_applied_again(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        person = uuid4()
        await _xadd(redis, stream, "user_upserted", _user_upserted_data(person))
        await _run(redis, _empty_and_settled(redis, stream))
        await redis.xgroup_destroy(stream, _GROUP)
        with capture_logs() as logs:
            await _run(redis, _empty_and_settled(redis, stream))
        assert _lines(logs, "event_processed") == []
        assert any(e["event"] == "consumer_group_created" for e in logs)  # pair


# =============================================================================
# item 3 -- the push stream
# =============================================================================


class TestThePushStream:
    async def test_untouched(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        for n in range(3):
            await redis.xadd(settings.changes_stream, {"n": json.dumps(n)})
        before = await redis.xrange(settings.changes_stream)
        await _history(redis, stream, 2)
        await redis.xreadgroup(_GROUP, "earlier", {stream: ">"}, count=2)
        await redis.xack(stream, _GROUP, *await _ids(redis, stream))
        await _xadd(redis, stream, "user_upserted", _user_upserted_data(uuid4()))
        await _run(redis, _empty_and_settled(redis, stream))
        assert await redis.xrange(settings.changes_stream) == before
        assert len(before) == 3  # the pair


# =============================================================================
# FIX F #1 -- a failure of the sweep is one line, and the reading begins
# =============================================================================


def _fails(redis: fakeaioredis.FakeRedis, command: str, error: Exception) -> None:
    """`command` of the client raises `error` every time."""
    async def failing(*_args: Any, **_kwargs: Any) -> Any:
        raise error
    setattr(redis, command, failing)


class TestTheSweepIsCleaning:
    @pytest.mark.parametrize(("command", "error"), [
        ("xinfo_groups", TypeError("an answer that does not read")),
        ("xinfo_groups", ReadOnlyError("You can't write against a read only replica.")),
        ("xpending_range", ConnectionError("the connection was lost")),
        ("xdel", ReadOnlyError("You can't write against a read only replica.")),
    ], ids=["unreadable", "refused", "lost", "xdel-of-its-batch"])
    async def test_a_failure_is_one_line_and_the_events_flow(
        self, redis: fakeaioredis.FakeRedis, stream: str,
        command: str, error: Exception,
    ) -> None:
        """History to sweep, then a new event: the sweep fails on its
        `command`, one stream_sweep_skipped (the class and place, not the
        words), and the new event is applied all the same."""
        old = await _history(redis, stream, 2)
        await redis.xreadgroup(_GROUP, "earlier", {stream: ">"}, count=2)
        await redis.xack(stream, _GROUP, *old)
        person = uuid4()
        await _xadd(redis, stream, "user_upserted", _user_upserted_data(person))
        real_xdel = redis.xdel
        _fails(redis, command, error)
        if command == "xdel":
            # The sweep's own batch fails; the XDEL after an XACK works.
            async def xdel(name: Any, *ids: Any) -> Any:
                if len(ids) > 1:
                    raise error
                return await real_xdel(name, *ids)
            redis.xdel = xdel  # type: ignore[method-assign]
        with capture_logs() as logs:
            task = asyncio.ensure_future(StreamConsumer(redis).run())
            try:
                async def applied() -> bool:
                    return await _recipient(person)
                await _until(applied, task)
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        (skipped,) = _lines(logs, "stream_sweep_skipped")
        assert type(error).__name__ in skipped["error"]  # class and place
        assert str(error) not in json.dumps(skipped)
        assert _lines(logs, "stream_sweep_failed") == []
        assert _lines(logs, "stream_swept") == []
        assert set(old) <= set(await _ids(redis, stream))  # left for next start

