"""H2: the forgetting of a person while comms-auth's role holds a table of
the door (app/core/auth_role.py, KNOWN CEILING: LOCK TABLE), or the lock of
what the person sent the bot.

The door's steps ran under the wait of an attempt in flight -- its hold and
the margin, 150 s on the stand --, and the consumer stood that long at every
try. Now they wait half a second, and the wait for an attempt is as it was.

G0: the revocation of the connections -- by a snapshot of `active: false` and
by the product's POST /oauth/connections/revoke -- waited the process's own
limit there, 10 s of the consumer at every try, 5 s of the API and a 500. It
waits half a second too.

Mutations (one run, each red here):
  M1  the brief wait before the door's steps not set
  M2  withdraw_recipient does not lift the wait again after the inbound's step
  M5  the statement's limit of the purges (2 s) before the door's steps
  M6  the refusal answered 500
  M10 the brief wait before the inbound's lock not set
  M11 the statement's limit of a wait for an attempt left to the door's steps
  G1  the brief wait before a snapshot's revocation not set
  G2  the revocation for a person who stays active
  G3  the brief wait before the product's revocation not set
"""

import asyncio
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

import pytest
from fakeredis import aioredis as fakeaioredis
from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from structlog.testing import capture_logs

import app.core.database as database
from app.api import oauth as oauth_api
from app.core.auth_role import ROLE
from app.core.config import settings
from app.core.database import (
    ProcessRole,
    get_session_factory,
    refused_by_limit,
)
from app.core.exceptions import LockHeldError
from app.engine.constants import DeliveryStatus
from app.forgetting import forget_recipient
from app.main import app
from app.transport import consumer as consumer_module
from app.transport.consumer import StreamConsumer
from tests.helpers import create_recipient
from tests.test_db_limits import (
    bounded,  # noqa: F401 -- the fixture
    own_idle,
)
from tests.test_recipient_and_first_attempt import (
    _deliveries,
    _target,
    _waiting_on_a_lock,
)
from tests.test_transport_consumer import _run_until, _xadd
from tests.test_worker_keeps_its_work import _job

_DOOR_TABLES = (
    "oauth_authorization_codes", "oauth_sessions", "oauth_connections",
    "oauth_refresh_tokens",
)
# The brief wait is half a second; the wait for an attempt here, _HOLD and
# more.
_HOLD = 6.0
_BRIEF = 3.0
_TELEGRAM_ID = 777_000_777


@asynccontextmanager
async def _the_role() -> AsyncIterator[AsyncConnection]:
    """A transaction of the door's role on a connection of its own."""
    engine = create_async_engine(settings.database_url)
    try:
        async with engine.connect() as connection:
            await connection.execute(text(f"SET LOCAL ROLE {ROLE}"))
            yield connection
            await connection.rollback()
    finally:
        await engine.dispose()


async def _lock(holder: AsyncConnection, what: str) -> None:
    if what == "inbound":
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"inbound:{_TELEGRAM_ID}"},
        )
    else:
        await holder.execute(text(f"LOCK TABLE {what} IN ACCESS EXCLUSIVE MODE"))


async def _person(connections: int = 1) -> UUID:
    """A person with a telegram_id, a code, a session, and connections with a
    token each."""
    async with get_session_factory()() as session:
        rid: UUID = (await create_recipient(session, telegram_id=_TELEGRAM_ID)).id
        for statement in (
            "INSERT INTO oauth_authorization_codes (key_hash, client_id,"
            " redirect_uri, code_challenge, scopes, resource, recipient_id,"
            " created_at, expires_at) VALUES (repeat('a', 64), 'https://c',"
            " 'https://r/', repeat('A', 43), ARRAY['s'], 'https://x/', :rid,"
            " now(), now() + interval '1 minute')",
            "INSERT INTO oauth_sessions (key_hash, recipient_id,"
            " request_key_hash, language, created_at, expires_at) VALUES"
            " (repeat('b', 64), :rid, repeat('c', 64), 'en', now(),"
            " now() + interval '30 minutes')",
        ):
            await session.execute(text(statement), {"rid": rid})
        await session.execute(text(
            "WITH c AS (INSERT INTO oauth_connections (id, recipient_id,"
            " client_id, scopes, created_at) SELECT gen_random_uuid(), :rid,"
            " 'https://c', ARRAY['s'], now() FROM generate_series(1, :n)"
            " RETURNING id) INSERT INTO oauth_refresh_tokens (key_hash,"
            " connection_id, created_at, expires_at) SELECT"
            " encode(sha256(convert_to(id::text, 'UTF8')), 'hex'), id, now(),"
            " now() + interval '30 days' FROM c"
        ), {"rid": rid, "n": connections})
        await session.commit()
    return rid


async def _version(rid: UUID) -> int:
    async with get_session_factory()() as session:
        return int(await session.scalar(
            text("SELECT version FROM recipients WHERE id = :id"), {"id": rid},
        ))


async def _state(rid: UUID) -> tuple[bool, list[int]]:
    """Whether the person is forgotten, and the rows of each of the door's
    tables."""
    async with get_session_factory()() as session:
        gone = await session.scalar(
            text("SELECT deleted_at IS NOT NULL FROM recipients WHERE id = :id"),
            {"id": rid},
        )
        return bool(gone), [
            int(await session.scalar(text(f"SELECT count(*) FROM {table}")))
            for table in _DOOR_TABLES
        ]


async def _as(
    bounded: Callable[..., Awaitable[None]], role: ProcessRole,  # noqa: F811
) -> None:
    """The process `role` with its own limits, and a long wait for an
    attempt."""
    limits = database.LIMITS[role]
    await bounded(role, statement=limits.statement, lock=limits.lock,
                  idle=own_idle(role), hold=_HOLD)


async def _forget(rid: UUID) -> bool:
    async with get_session_factory()() as session:
        forgotten = await forget_recipient(
            session, recipient_id=rid, version=10**6,
        )
        await session.commit()
    return forgotten


@pytest.mark.parametrize("held", [*_DOOR_TABLES, "inbound"])
async def test_the_api_refuses_in_a_moment_and_forgets_when_let_go(
    client: AsyncClient, bounded: Callable[..., Awaitable[None]],  # noqa: F811
    held: str,
) -> None:
    """M1, M6, M10. 503 `unavailable` with Retry-After, twice alike, nothing
    written; let go, the same request forgets."""
    rid = await _person()
    version = await _version(rid) + 1

    async def delete() -> Any:
        return await client.request(
            "DELETE", f"/api/v1/recipients/{rid}", json={"version": version},
        )

    await _as(bounded, ProcessRole.API)
    async with _the_role() as holder:
        await _lock(holder, held)
        for _ in range(2):
            begun = time.monotonic()
            answer = await delete()
            assert time.monotonic() - begun < _BRIEF
            assert answer.status_code == 503, answer.text
            assert answer.json()["error"]["class"] == "unavailable"
            assert answer.headers["retry-after"] == "1"
    assert await _state(rid) == (False, [1, 1, 1, 1])
    answer = await delete()
    assert answer.status_code == 200, answer.text
    assert await _state(rid) == (True, [0, 0, 0, 0])


async def test_a_person_with_nothing_there_is_refused_alike(
    bounded: Callable[..., Awaitable[None]],  # noqa: F811
) -> None:
    """The table is locked, whoever has a row in it."""
    async with get_session_factory()() as session:
        rid = (await create_recipient(session)).id
        await session.commit()
    await _as(bounded, ProcessRole.CONSUMER)
    async with _the_role() as holder:
        await _lock(holder, "oauth_sessions")
        with pytest.raises(LockHeldError):
            await _forget(rid)
    assert await _forget(rid) is True


async def test_the_consumer_holds_the_event_and_forgets_when_let_go(
    monkeypatch: pytest.MonkeyPatch,
    bounded: Callable[..., Awaitable[None]],  # noqa: F811
) -> None:
    """M1. A try is a moment, one try a pass over the pending list; the hold
    said once with its SQLSTATE; let go, the person is forgotten."""
    stream = f"comms:test:{uuid4().hex[:8]}"
    monkeypatch.setattr(settings, "comms_events_stream", stream)
    monkeypatch.setattr(settings, "consumer_block_ms", 20)
    monkeypatch.setattr(consumer_module, "_PENDING_REDRAIN_SECONDS", 0.1)
    tries: list[float] = []
    handle = consumer_module.handle_event

    async def timed(session: Any, event: Any) -> Any:
        begun = time.monotonic()
        try:
            return await handle(session, event)
        finally:
            tries.append(time.monotonic() - begun)

    monkeypatch.setattr(consumer_module, "handle_event", timed)
    rid = await _person()
    version = await _version(rid) + 1
    await _as(bounded, ProcessRole.CONSUMER)
    redis = fakeaioredis.FakeRedis()
    await _xadd(redis, stream, "user_deleted",
                {"v": 1, "recipient_id": str(rid), "version": version})
    consumer = StreamConsumer(redis)
    with capture_logs() as logs:
        async with _the_role() as holder:
            await _lock(holder, "oauth_authorization_codes")

            async def thrice() -> bool:
                return len(tries) >= 3

            await _run_until(consumer, thrice)
        assert all(spent < _BRIEF for spent in tries), tries
        assert await _state(rid) == (False, [1, 1, 1, 1])

        async def processed() -> bool:
            return any(entry["event"] == "event_processed" for entry in logs)

        await _run_until(consumer, processed)
    assert await _state(rid) == (True, [0, 0, 0, 0])
    (line,) = [entry for entry in logs if entry["event"] == "event_held"]
    assert line["attempts"] == 1
    assert "55P03" in json.dumps(line, default=str)


async def test_an_attempt_in_flight_is_still_waited_for(
    bounded: Callable[..., Awaitable[None]],  # noqa: F811
) -> None:
    """M2. A later attempt holds the job's row for more than the brief wait
    -- after the inbound's step, which waits briefly --: the forgetting waits
    for it to the end, then withdraws."""
    job_id = await _job()
    rid = await _target(job_id)
    async with get_session_factory()() as session:
        await session.execute(text(
            "UPDATE recipients SET telegram_id = :t WHERE id = :id"
        ), {"t": _TELEGRAM_ID, "id": rid})
        await session.execute(text(
            "INSERT INTO notification_deliveries (id, notification_id,"
            " recipient_id, channel, status) VALUES (gen_random_uuid(), :job,"
            " :rid, 'in_app', 'pending')"
        ), {"job": job_id, "rid": rid})
        await session.commit()
    await _as(bounded, ProcessRole.CONSUMER)
    engine = create_async_engine(settings.database_url)
    try:
        async with engine.connect() as attempt:
            await attempt.execute(text(
                "SELECT 1 FROM notifications WHERE id = :id FOR NO KEY UPDATE"
            ), {"id": job_id})
            forgetting = asyncio.create_task(_forget(rid))
            deadline = time.monotonic() + 5
            while await _waiting_on_a_lock() == 0:
                assert time.monotonic() < deadline and not forgetting.done()
                await asyncio.sleep(0.02)
            await asyncio.sleep(3 * database.BRIEF_LOCK_WAIT_MS / 1000)
            assert not forgetting.done()
            await attempt.rollback()
        assert await asyncio.wait_for(forgetting, 10) is True
    finally:
        await engine.dispose()
    assert await _deliveries(job_id) == [str(DeliveryStatus.RECIPIENT_INACTIVE)]


async def test_an_erasure_longer_than_a_purge_may_take(
    monkeypatch: pytest.MonkeyPatch,
    bounded: Callable[..., Awaitable[None]],  # noqa: F811
) -> None:
    """M5. A person of many connections: the erasure has the process's own
    limit of a statement, not a purge's -- under it they would never be
    forgotten."""
    monkeypatch.setattr(database, "BRIEF_STATEMENT_MS", 1)
    rid = await _person(connections=5000)
    await _as(bounded, ProcessRole.CONSUMER)
    assert await _forget(rid) is True
    assert await _state(rid) == (True, [0, 0, 0, 0])


async def test_rows_let_go_one_by_one_do_not_hold_it_longer_than_a_statement(
    bounded: Callable[..., Awaitable[None]],  # noqa: F811
) -> None:
    """M11. Each row is let go before the brief wait is over, and the next is
    held: the process's own limit of a statement ends it, 57014."""
    rid = await _person(connections=6)
    engine = create_async_engine(settings.database_url)

    async def hold(which: int, seconds: float, taken: asyncio.Event) -> None:
        async with engine.connect() as holder:
            await holder.execute(text(
                "SELECT 1 FROM oauth_connections WHERE id = (SELECT id FROM"
                " oauth_connections ORDER BY id OFFSET :n LIMIT 1) FOR UPDATE"
            ), {"n": which})
            taken.set()
            await asyncio.sleep(seconds)
            await holder.rollback()

    try:
        await bounded(ProcessRole.CONSUMER, statement=0.8, lock=0.7,
                      idle=own_idle(ProcessRole.CONSUMER), hold=_HOLD)
        # The engine's connection first: the rows' times start together.
        async with get_session_factory()() as session:
            await session.execute(text("SELECT 1"))
        events = [asyncio.Event() for _ in range(6)]
        holders = [
            asyncio.create_task(hold(which, 0.3 * (which + 1), taken))
            for which, taken in enumerate(events)
        ]
        await asyncio.gather(*(taken.wait() for taken in events))
        with pytest.raises(DBAPIError) as refused:
            await _forget(rid)
        await asyncio.gather(*holders)
    finally:
        await engine.dispose()
    assert refused_by_limit(refused.value) == "57014"
    assert (await _state(rid))[0] is False


# ---------------------------------------------------------------------------
# The revocation (G0)
# ---------------------------------------------------------------------------

_REVOKED_FROM = ("oauth_connections", "oauth_refresh_tokens")


def _snapshot(version: int, *, active: bool, locale: str = "en") -> dict[str, Any]:
    return {
        "version": version, "telegram_id": None, "email": None,
        "locale": locale, "timezone": None, "active": active,
    }


async def _connections(rid: UUID) -> tuple[bool, int, int]:
    """Whether the person is active; their live connections; the tokens."""
    async with get_session_factory()() as session:
        return tuple((await session.execute(text(
            "SELECT active, (SELECT count(*) FROM oauth_connections"
            " WHERE recipient_id = r.id AND revoked_at IS NULL),"
            " (SELECT count(*) FROM oauth_refresh_tokens)"
            " FROM recipients r WHERE id = :id"
        ), {"id": rid})).one())


@pytest.mark.parametrize("route", ["snapshot", "revoke"])
@pytest.mark.parametrize("held", _REVOKED_FROM)
async def test_the_api_revokes_nothing_in_a_moment_and_all_when_let_go(
    client: AsyncClient, bounded: Callable[..., Awaitable[None]],  # noqa: F811
    held: str, route: str,
) -> None:
    """G1, G3. 503 `unavailable` with Retry-After, twice alike, nothing
    written -- the snapshot neither; let go, the same request revokes."""
    rid = await _person(connections=2)
    version = await _version(rid) + 1
    routes = app.router.routes
    before = list(routes)
    app.include_router(oauth_api.router)

    async def ask() -> Any:
        if route == "snapshot":
            return await client.put(
                f"/api/v1/recipients/{rid}", json=_snapshot(version, active=False),
            )
        return await client.post(
            "/api/v1/oauth/connections/revoke", json={"recipient_id": str(rid)},
        )

    await _as(bounded, ProcessRole.API)
    try:
        async with _the_role() as holder:
            await _lock(holder, held)
            for _ in range(2):
                begun = time.monotonic()
                answer = await ask()
                assert time.monotonic() - begun < _BRIEF
                assert answer.status_code == 503, answer.text
                assert answer.json()["error"]["class"] == "unavailable"
                assert answer.headers["retry-after"] == "1"
        assert await _connections(rid) == (True, 2, 2)
        assert await _version(rid) == version - 1
        answer = await ask()
        assert answer.status_code == 200, answer.text
        assert await _connections(rid) == (route == "revoke", 0, 0)
    finally:
        routes[:] = before


async def test_a_snapshot_of_an_active_person_asks_the_door_nothing(
    client: AsyncClient, bounded: Callable[..., Awaitable[None]],  # noqa: F811
) -> None:
    """G2. Every table of the revocation held: the snapshot goes at once."""
    rid = await _person()
    version = await _version(rid) + 1
    await _as(bounded, ProcessRole.API)
    async with _the_role() as holder:
        for table in _REVOKED_FROM:
            await _lock(holder, table)
        answer = await client.put(
            f"/api/v1/recipients/{rid}",
            json=_snapshot(version, active=True, locale="ru"),
        )
        assert answer.status_code == 200, answer.text
    assert await _version(rid) == version
    assert await _connections(rid) == (True, 1, 1)


async def test_the_consumer_holds_the_snapshot_and_revokes_when_let_go(
    monkeypatch: pytest.MonkeyPatch,
    bounded: Callable[..., Awaitable[None]],  # noqa: F811
) -> None:
    """G1. A try is a moment, one a pass over the pending list; somebody
    else's event behind it goes; let go, the person's connections are
    revoked."""
    stream = f"comms:test:{uuid4().hex[:8]}"
    monkeypatch.setattr(settings, "comms_events_stream", stream)
    monkeypatch.setattr(settings, "consumer_block_ms", 20)
    monkeypatch.setattr(consumer_module, "_PENDING_REDRAIN_SECONDS", 0.1)
    rid, other = await _person(), uuid4()
    tries: list[float] = []
    handle = consumer_module.handle_event

    async def timed(session: Any, event: Any) -> Any:
        begun = time.monotonic()
        try:
            return await handle(session, event)
        finally:
            if event.recipient_id == rid:
                tries.append(time.monotonic() - begun)

    monkeypatch.setattr(consumer_module, "handle_event", timed)
    version = await _version(rid) + 1
    await _as(bounded, ProcessRole.CONSUMER)
    redis = fakeaioredis.FakeRedis()
    for who, active, number in ((rid, False, version), (other, True, 1)):
        await _xadd(redis, stream, "user_upserted", {
            "v": 1, "recipient_id": str(who), **_snapshot(number, active=active),
        })
    consumer = StreamConsumer(redis)
    with capture_logs() as logs:
        async with _the_role() as holder:
            await _lock(holder, "oauth_connections")

            async def thrice() -> bool:
                return len(tries) >= 3

            await _run_until(consumer, thrice)
            assert await _version(other) == 1, "the other's went"
        assert all(spent < _BRIEF for spent in tries), tries
        assert await _connections(rid) == (True, 1, 1)
        assert await _version(rid) == version - 1

        async def processed() -> bool:
            return sum(entry["event"] == "event_processed" for entry in logs) == 2

        await _run_until(consumer, processed)
    assert await _connections(rid) == (False, 0, 0)
    (line,) = [entry for entry in logs if entry["event"] == "event_held"]
    assert line["attempts"] == 1
    assert "55P03" in json.dumps(line, default=str)
