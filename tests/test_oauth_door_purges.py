"""FIX-E2: the worker's six purges of the door's tables, and comms-auth's
role that holds them (app/core/auth_role.py; app/worker.py _isolated).

A door broken into held a row and three tables in one open transaction: the
purges waited to the worker's lock_timeout, one after another, at every
pass -- 40 s a pass, 60 s with all six --, and the expiry of jobs, the close
notices and retention, which run in the same pass, came that much later.

The holder here is a second session of the role; the purges and the pass run
as the worker does: the owner, with the worker's limits.

FIX-F2: two sessions of the role handing a token over to each other kept
the foreign key's cascade of a deleted connection waiting to
statement_timeout, 30 s a pass; and a purge of `key IN (SELECT ... SKIP
LOCKED)` ran its subquery anew for every row under some statistics.

FIX-G: a tail of more rows than one statement deletes in two seconds was
never deleted; the purges of the sign-in's attempts had no brief limits at
all; the connections whose tokens are held came back in every purge, and
none behind them went.

Mutations (one run, each red here):
  M1  the brief wait not set            M7  the tokens left to the cascade
  M2  the mark not moved at 55P03       M8  the tokens' SKIP LOCKED off
  M3  the mark moved at any failure     M9  a connection deleted with tokens
  M4  SKIP LOCKED off, of each of five M10 the statement's limit not set
  M5  the brief wait not asked for      M11 the mark not moved at 57014
  M6  IN for ANY(ARRAY), of each purge  M12 the line without its SQLSTATE,
  M13 LIMIT off, of each of nine            tables; the count never reset
  M14 no budget; one batch, no loop     M18 the mark moved with rows left
  M15 one transaction for all           M19 no line of a tail; one at every
  M16 the connections not after the         pass; its count wrong
      last id; past a full batch of     M20 the sign-in's purges not
      tokens                                of_the_door
  M17 NOT EXISTS, or `= c.id LIMIT 1`,
      in the deletion; `= ANY(ids)`
  G4  no purge_caught_up                G6  its sum without the last pass
  G5  purge_caught_up at every pass     G7  its sum begun anew by an hour's
      after                                 line; G8 said at a refusal
"""

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from structlog.testing import capture_logs

import app.core.database as database
from app import worker
from app.core.auth_role import ROLE
from app.core.config import settings
from app.core.database import (
    ProcessRole,
    PurgeBehindError,
    get_session_factory,
    refused_by_limit,
    set_process_role,
    wait_briefly_for_locks,
)
from app.login.attempts import purge_login_attempts
from app.login.codes import purge_login_codes
from app.oauth.authorize import purge_authorization_requests
from app.oauth.connections import purge_connections
from app.oauth.consent import purge_codes
from app.oauth.copies import purge_client_documents
from app.oauth.signin import purge_sessions
from app.oauth.tokens import purge_refresh_tokens
from tests.conftest import as_the_owner
from tests.helpers import owner_session_factory, upsert_snapshot

# A purge's own brief wait is half a second; the worker's limit is ten.
_BRIEF = 3.0

# Two rows past their time, of each table; :r a person.
_DEAD = {
    "oauth_client_documents": (
        "INSERT INTO oauth_client_documents (client_id, redirect_uris, fetched_at)"
        " SELECT 'https://c' || i, ARRAY['https://r/'], now() - interval '400 days'"
        " FROM generate_series(1, 2) i"
    ),
    "oauth_authorization_requests": (
        "INSERT INTO oauth_authorization_requests (key_hash, client_id,"
        " redirect_uri, code_challenge, scopes, resource, created_at, expires_at)"
        " SELECT repeat(i::text, 64), 'https://c', 'https://r/', repeat('A', 43),"
        " ARRAY['s'], 'https://x/', now() - interval '1 day',"
        " now() - interval '1 hour' FROM generate_series(1, 2) i"
    ),
    "oauth_sessions": (
        "INSERT INTO oauth_sessions (key_hash, recipient_id, request_key_hash,"
        " language, created_at, expires_at) SELECT repeat(i::text, 64), :r,"
        " repeat('b', 64), 'en', now() - interval '1 day',"
        " now() - interval '1 day' + interval '30 minutes'"
        " FROM generate_series(1, 2) i"
    ),
    "oauth_authorization_codes": (
        "INSERT INTO oauth_authorization_codes (key_hash, client_id,"
        " redirect_uri, code_challenge, scopes, resource, recipient_id,"
        " created_at, expires_at) SELECT repeat(i::text, 64), 'https://c',"
        " 'https://r/', repeat('A', 43), ARRAY['s'], 'https://x/', :r,"
        " now() - interval '1 day', now() - interval '1 day' + interval '1 minute'"
        " FROM generate_series(1, 2) i"
    ),
    "oauth_refresh_tokens": (
        "WITH c AS (INSERT INTO oauth_connections (id, recipient_id, client_id,"
        " scopes, created_at) VALUES (gen_random_uuid(), :r, 'https://c',"
        " ARRAY['s'], now() - interval '40 days') RETURNING id)"
        " INSERT INTO oauth_refresh_tokens (key_hash, connection_id, created_at,"
        " expires_at) SELECT repeat(i::text, 64), c.id,"
        " now() - interval '31 days', now() - interval '1 day'"
        " FROM c, generate_series(1, 2) i"
    ),
}
_PURGES: dict[str, Callable[[], Awaitable[int]]] = {
    "oauth_client_documents": purge_client_documents,
    "oauth_authorization_requests": purge_authorization_requests,
    "oauth_sessions": purge_sessions,
    "oauth_authorization_codes": purge_codes,
    "oauth_refresh_tokens": purge_refresh_tokens,
    "oauth_connections": purge_connections,
}
_LOGIN: dict[str, Callable[[], Awaitable[int]]] = {
    "login_attempts": purge_login_attempts,
    "login_codes": purge_login_codes,
}
_NAMES = {
    "purge_client_documents", "purge_authorization_requests", "purge_sessions",
    "purge_codes", "purge_refresh_tokens", "purge_connections",
}


def _reset_gates() -> None:
    for reset in (
        worker.reset_retention_gate, worker.reset_auto_close_gate,
        worker.reset_document_purge_gate, worker.reset_request_purge_gate,
        worker.reset_session_purge_gate, worker.reset_code_purge_gate,
        worker.reset_token_purge_gate, worker.reset_connection_purge_gate,
        worker.reset_login_purge_gate, worker.reset_login_code_purge_gate,
    ):
        reset()


def _reset() -> None:
    _reset_gates()
    worker._door_refusals.clear()
    worker._behind.clear()


@pytest.fixture(autouse=True)
def gates() -> Iterator[None]:
    _reset()
    yield
    _reset()


@asynccontextmanager
async def _the_worker() -> AsyncIterator[None]:
    """comms-worker: the owner, with the worker's own limits."""
    before = database._role
    async with as_the_owner():
        set_process_role(ProcessRole.WORKER)
        try:
            yield
        finally:
            await database.dispose_engine()
            database._role = before


@asynccontextmanager
async def _the_role() -> AsyncIterator[AsyncConnection]:
    """A session of the role's, its transaction open until it ends."""
    engine = create_async_engine(settings.database_url)
    try:
        async with engine.connect() as holder:
            assert await holder.scalar(text("SELECT current_user")) == ROLE
            yield holder
            await holder.rollback()
    finally:
        await engine.dispose()


async def _own(statement: str, **values: Any) -> Any:
    async with owner_session_factory()() as owner:
        result = await owner.execute(text(statement), values)
        rows = result.all() if result.returns_rows else None
        await owner.commit()
    return rows


async def _person() -> UUID:
    person = uuid4()
    async with owner_session_factory()() as owner:
        await upsert_snapshot(
            owner, recipient_id=person, telegram_id=None, email=None,
            locale="en", timezone=None, active=True,
        )
        await owner.commit()
    return person


async def _dead_rows(*tables: str) -> None:
    person = await _person()
    for table in tables:
        values = {"r": person} if ":r" in _DEAD[table] else {}
        await _own(_DEAD[table], **values)


async def _count(table: str) -> int:
    return int((await _own(f"SELECT count(*) FROM {table}"))[0][0])


@pytest.mark.parametrize("table", list(_PURGES))
async def test_a_table_locked_is_waited_for_briefly(table: str) -> None:
    """55P03 after half a second, not the worker's ten; let go, the purge
    runs."""
    async with _the_role() as holder:
        await holder.execute(text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        async with _the_worker():
            begun = time.monotonic()
            with pytest.raises(DBAPIError) as refused:
                await _PURGES[table]()
            assert time.monotonic() - begun < _BRIEF
            assert refused_by_limit(refused.value) == "55P03"
    async with _the_worker():
        assert await _PURGES[table]() == 0


@pytest.mark.parametrize("table", list(_DEAD))
async def test_a_row_held_is_passed_by(table: str) -> None:
    """A dead row the role is deleting, not committed: the purge takes the
    other at once, and this one when it is let go."""
    await _dead_rows(table)
    async with _the_role() as holder:
        gone = await holder.execute(text(
            f"DELETE FROM {table} WHERE ctid = (SELECT min(ctid) FROM {table})"
        ))
        assert gone.rowcount == 1
        async with _the_worker():
            assert await _PURGES[table]() == 1
            assert await _PURGES[table]() == 0
        assert await _count(table) == 1
    async with _the_worker():
        assert await _PURGES[table]() == 1
    assert await _count(table) == 0


_OVERDUE = (
    "INSERT INTO notifications (id, type, title, body, target_type,"
    " target_value, idempotency_key, fingerprint, channels, push_on,"
    " recipient_schedule, lane, retry_max_attempts, retry_backoff_seconds,"
    " scheduled_at, expiry_at, expiry_layer, status, pipeline_attempts)"
    " VALUES (gen_random_uuid(), 'promo', 't', 'b', 'all', '*', :key, 'f',"
    " '[\"email\"]'::jsonb, 'none', 'respect', 'bulk', 1, 1,"
    " now() - interval '2 hours', now() - interval '1 hour', 'envelope',"
    " 'pending', 0)"
)


_LINE = ("event", "maintenance_pass", "tables", "sqlstate", "in_a_row")
# In the order of the pass.
_TABLES_OF = (
    ("document_purge", ["oauth_client_documents"]),
    ("request_purge", ["oauth_authorization_requests"]),
    ("session_purge", ["oauth_sessions"]),
    ("code_purge", ["oauth_authorization_codes"]),
    ("token_purge", ["oauth_refresh_tokens"]),
    ("connection_purge", ["oauth_connections", "oauth_refresh_tokens"]),
)


async def test_the_pass_keeps_its_pace(monkeypatch: pytest.MonkeyPatch) -> None:
    """The review's scenario, all six tables held: the first pass is the
    six brief waits, each said once; the next ones do not ask the purges
    again, and expire what is overdue and run retention as they did. Let
    go, the purges catch up at their next turn."""
    retained = 0

    async def retention() -> int:
        nonlocal retained
        retained += 1
        return 0

    monkeypatch.setattr(worker, "cleanup_terminal_notifications", retention)
    monkeypatch.setattr(settings, "notification_retention_days", 30)
    monkeypatch.setattr(settings, "notification_retention_interval_seconds", 0)
    await _dead_rows(*_DEAD)

    async def one_pass(key: str) -> tuple[float, list[dict[str, Any]]]:
        await _own(_OVERDUE, key=key)
        begun = time.monotonic()
        with capture_logs() as logs:
            await worker.run_maintenance_pass()
        spent = time.monotonic() - begun
        assert await _own(
            "SELECT status FROM notifications WHERE idempotency_key = :key", key=key,
        ) == [("expired",)]
        return spent, [
            {key: entry.get(key) for key in _LINE} for entry in logs
            if entry["log_level"] == "error"
        ]

    async with _the_role() as holder:
        for table in _PURGES:
            await holder.execute(
                text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"),
            )
        async with _the_worker():
            spent, refused = await one_pass("first")
            assert spent < 6 * 0.5 + _BRIEF
            assert refused == [
                dict(zip(
                    _LINE, ("door_purge_refused", name, tables, "55P03", 1),
                    strict=True,
                )) for name, tables in _TABLES_OF
            ]
            for key in ("second", "third"):
                spent, refused = await one_pass(key)
                assert spent < _BRIEF / 2 and refused == []
    assert retained == 3
    for table in _DEAD:
        assert await _count(table) == 2
    _reset()  # their hour passed
    async with _the_worker():
        _, refused = await one_pass("fourth")
    assert refused == []
    for table in _DEAD:
        assert await _count(table) == 0


@pytest.mark.parametrize("purge", sorted(_NAMES))
async def test_another_failure_runs_again_next_pass(
    monkeypatch: pytest.MonkeyPatch, purge: str,
) -> None:
    """The pair of the mark that moves: a failure that is no lock's is a
    defect, tried and said at every pass, as before."""
    calls = 0

    async def broken() -> int:
        nonlocal calls
        calls += 1
        raise RuntimeError("down")

    monkeypatch.setattr(worker, purge, broken)
    async with _the_worker():
        await worker.run_maintenance_pass()
        await worker.run_maintenance_pass()
    assert calls == 2


async def test_a_refusal_is_counted_in_a_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """A table held for hours: a line at every try, its count growing; the
    purge done once, the count begins anew. 57014 -- the statement itself
    past its limit, here a sleep under the purge's own limits -- moves the
    mark as 55P03 does: the next pass does not try."""
    calls = 0

    async def too_long() -> int:
        nonlocal calls
        calls += 1
        async with get_session_factory()() as session:
            await wait_briefly_for_locks(session)
            await session.execute(text("SELECT pg_sleep(20)"))
        return 0

    async def done() -> int:
        return 0

    async def one_try(run: Callable[[], Awaitable[int]]) -> list[tuple[Any, ...]]:
        monkeypatch.setattr(worker, "purge_sessions", run)
        worker.reset_session_purge_gate()
        with capture_logs() as logs:
            await worker.run_maintenance_pass()
            await worker.run_maintenance_pass()
        return [
            tuple(entry.get(key) for key in _LINE) for entry in logs
            if entry["log_level"] == "error"
        ]

    def line(times: int) -> tuple[Any, ...]:
        return (
            "door_purge_refused", "session_purge", ["oauth_sessions"], "57014",
            times,
        )

    async with _the_worker():
        begun = time.monotonic()
        assert await one_try(too_long) == [line(1)]
        assert time.monotonic() - begun < 5
        assert await one_try(too_long) == [line(2)]
        assert calls == 2
        assert await one_try(done) == []
        assert await one_try(too_long) == [line(1)]


# ---------------------------------------------------------------------------
# a connection and the tokens somebody holds (FIX-F2)
# ---------------------------------------------------------------------------

_HELD, _FREE = UUID(int=1), UUID(int=2)


async def _revoked_connections() -> None:
    """Two connections revoked 31 days ago, of two tokens each; and one
    without any."""
    person = await _person()
    await _own(
        "INSERT INTO oauth_connections (id, recipient_id, client_id, scopes,"
        " created_at, revoked_at) SELECT id, :r, 'https://c', ARRAY['s'],"
        " now() - interval '32 days', now() - interval '31 days'"
        " FROM unnest(CAST(:ids AS uuid[])) id",
        r=person, ids=[_HELD, _FREE, UUID(int=3)],
    )
    await _own(
        "INSERT INTO oauth_refresh_tokens (key_hash, connection_id, created_at,"
        " expires_at) SELECT repeat(k, 64), CAST(c AS uuid),"
        " now() - interval '1 day', now() + interval '29 days'"
        " FROM (VALUES ('a', :held), ('b', :held), ('c', :free), ('d', :free))"
        " v(k, c)", held=str(_HELD), free=str(_FREE),
    )


async def _left() -> tuple[list[Any], list[Any]]:
    connections = await _own("SELECT id FROM oauth_connections ORDER BY id")
    tokens = await _own("SELECT key_hash FROM oauth_refresh_tokens ORDER BY key_hash")
    return [row[0] for row in connections], [row[0][0] for row in tokens]


_TOKEN_A = text(
    "SELECT 1 FROM oauth_refresh_tokens WHERE key_hash = repeat('a', 64)"
    " FOR KEY SHARE"
)


async def test_a_token_handed_over_holds_no_pass() -> None:
    """The review's relay: two sessions of the role hold one token in turn,
    each taking it before the other lets go. Three passes, the purge tried
    in each: no wait. The free connection is gone with its tokens, the held
    one stays with the token held; let go, it goes."""
    await _revoked_connections()
    stop, held = asyncio.Event(), asyncio.Event()

    async def relay(holders: list[AsyncConnection]) -> None:
        await holders[0].execute(_TOKEN_A)
        held.set()
        turn = 0
        while not stop.is_set():
            await asyncio.sleep(0.2)
            await holders[1 - turn].execute(_TOKEN_A)
            await holders[turn].rollback()
            turn = 1 - turn

    async with _the_role() as first, _the_role() as second:
        running = asyncio.create_task(relay([first, second]))
        try:
            await asyncio.wait_for(held.wait(), 5)
            async with _the_worker():
                for _ in range(3):
                    worker.reset_connection_purge_gate()
                    begun = time.monotonic()
                    with capture_logs() as logs:
                        await worker.run_maintenance_pass()
                    assert time.monotonic() - begun < _BRIEF / 2
                    assert [e for e in logs if e["log_level"] == "error"] == []
        finally:
            stop.set()
            await running
    assert await _left() == ([_HELD], ["a"])
    async with _the_worker():
        assert await purge_connections() == 2  # it and its token
    assert await _left() == ([], [])


async def test_a_connection_held_keeps_its_tokens() -> None:
    """The order, connection then tokens: a connection a refresh or a
    revocation holds is passed by whole."""
    await _revoked_connections()
    async with _the_role() as holder:
        await holder.execute(text(
            "SELECT 1 FROM oauth_connections WHERE id = :id FOR NO KEY UPDATE"
        ), {"id": _HELD})
        async with _the_worker():
            assert await purge_connections() == 4  # two, and two tokens
        assert await _left() == ([_HELD], ["a", "b"])


# ---------------------------------------------------------------------------
# the plan of a purge under the statistics of a nearly empty table (FIX-F2)
# ---------------------------------------------------------------------------

_MANY = 20_000
_FLOOD = {
    table: statement.replace(
        "generate_series(1, 2)", f"generate_series(1, {_MANY})",
    ).replace(
        "repeat(i::text, 64)", "encode(sha256(convert_to(i::text, 'UTF8')), 'hex')",
    )
    for table, statement in _DEAD.items()
} | {
    "oauth_connections": (
        "INSERT INTO oauth_connections (id, recipient_id, client_id, scopes,"
        " created_at) SELECT gen_random_uuid(), :r, 'https://c', ARRAY['s'],"
        f" now() - interval '32 days' FROM generate_series(1, {_MANY}) i"
    ),
    "login_codes": (
        "INSERT INTO login_codes (attempt_hash, purpose, address_key, failures,"
        " created_at, expires_at, taken_at) SELECT"
        " encode(sha256(convert_to(i::text, 'UTF8')), 'hex'), 'sign_in',"
        " repeat('a', 64), 0, now() - interval '2 days',"
        " now() - interval '2 days', now() - interval '2 days'"
        f" FROM generate_series(1, {_MANY}) i"
    ),
    "login_attempts": (
        "INSERT INTO login_attempts (state_hash, provider, redirect_uri,"
        " bot_access, created_at, expires_at, taken_at) SELECT"
        " encode(sha256(convert_to(i::text, 'UTF8')), 'hex'), 'telegram',"
        " 'https://p/', false, now() - interval '2 days',"
        " now() - interval '2 days', now() - interval '2 days'"
        f" FROM generate_series(1, {_MANY}) i"
    ),
}


# The longest tail here is some twenty batches, and a call takes one at least.
_CALLS = 40


async def _drained(purge: Callable[[], Awaitable[int]]) -> int:
    """The purge again and again, as the passes run it, to the end of its
    tail; how many rows."""
    rows = 0
    for _ in range(_CALLS):
        try:
            return rows + await purge()
        except PurgeBehindError as tail:
            rows += tail.rows
    pytest.fail(f"the tail is not gone after {_CALLS} calls; {rows} rows said deleted")


@pytest.mark.parametrize("table", list(_FLOOD))
async def test_many_rows_under_the_statistics_of_few(table: str) -> None:
    """The statistics autovacuum leaves when it analyzes the table while a
    big insert is not yet committed: many pages, no row. The purge deletes
    (marks) all of them in a moment; a subquery run anew for every row does
    not end in the statement's limit."""
    values = {"r": await _person()} if ":r" in _FLOOD[table] else {}
    async with owner_session_factory()() as writer:
        await writer.execute(text(_FLOOD[table]), values)
        await _own(f"ANALYZE {table}")
        await writer.commit()
    pages, rows = (await _own(
        "SELECT relpages, reltuples FROM pg_class WHERE relname = :t", t=table,
    ))[0]
    assert pages > 100 and rows == 0
    async with _the_worker():
        begun = time.monotonic()
        assert await _drained({**_PURGES, **_LOGIN}[table]) == _MANY
        assert time.monotonic() - begun < _BRIEF


async def test_the_deletion_under_the_statistics_of_few() -> None:
    """The same statistics, connections revoked long ago with their tokens:
    each looks up its own tokens, not every token there is."""
    person = await _person()
    async with owner_session_factory()() as writer:
        await writer.execute(text(
            "WITH c AS (INSERT INTO oauth_connections (id, recipient_id,"
            " client_id, scopes, created_at, revoked_at) SELECT"
            " gen_random_uuid(), :r, 'https://c', ARRAY['s'],"
            " now() - interval '32 days', now() - interval '31 days'"
            " FROM generate_series(1, 20000) RETURNING id)"
            " INSERT INTO oauth_refresh_tokens (key_hash, connection_id,"
            " created_at, expires_at) SELECT encode(sha256(convert_to("
            "c.id::text || i, 'UTF8')), 'hex'), c.id, now() - interval '1 day',"
            " now() + interval '29 days' FROM c, generate_series(1, 2) i"
        ), {"r": person})
        for table in ("oauth_connections", "oauth_refresh_tokens"):
            await _own(f"ANALYZE {table}")
        await writer.commit()
    async with _the_worker():
        begun = time.monotonic()
        assert await _drained(purge_connections) == 60_000
        assert time.monotonic() - begun < 10
    assert await _left() == ([], [])


async def test_the_deletion_under_the_statistics_of_one_holder() -> None:
    """The statistics of a table whose tokens are all one connection's: each
    of the others, made after, still looks up its own by the index -- in more
    batches than the five after which Postgres plans a prepared statement
    once for all its values."""
    person = await _person()
    await _own(
        "WITH c AS (INSERT INTO oauth_connections (id, recipient_id, client_id,"
        " scopes, created_at) VALUES (:id, :r, 'https://c', ARRAY['s'],"
        " now() - interval '1 day') RETURNING id)"
        " INSERT INTO oauth_refresh_tokens (key_hash, connection_id, created_at,"
        " expires_at) SELECT encode(sha256(convert_to(i::text, 'UTF8')), 'hex'),"
        " c.id, now() - interval '1 day', now() + interval '29 days'"
        " FROM c, generate_series(1, 100000) i", id=_HELD, r=person,
    )
    await _own("ANALYZE oauth_refresh_tokens")
    await _own(
        "WITH c AS (INSERT INTO oauth_connections (id, recipient_id, client_id,"
        " scopes, created_at, revoked_at) SELECT gen_random_uuid(), :r,"
        " 'https://c', ARRAY['s'], now() - interval '32 days',"
        " now() - interval '31 days' FROM generate_series(1, 100000) RETURNING id)"
        " INSERT INTO oauth_refresh_tokens (key_hash, connection_id, created_at,"
        " expires_at) SELECT encode(sha256(convert_to(id::text, 'UTF8')), 'hex'),"
        " id, now() - interval '1 day', now() + interval '29 days' FROM c",
        r=person,
    )
    async with _the_worker():
        assert await _drained(purge_connections) == 200_000
    assert (await _left())[0] == [_HELD]


# ---------------------------------------------------------------------------
# a tail longer than a batch, and than the time of a purge (FIX-G)
# ---------------------------------------------------------------------------

_EIGHT = {**_PURGES, **_LOGIN}
_BATCH = 2
# Seconds for all the batches of these tests.
_ENOUGH = 5


def _batches(monkeypatch: pytest.MonkeyPatch, budget: float) -> None:
    monkeypatch.setattr(database, "PURGE_BATCH", _BATCH)
    monkeypatch.setattr(database, "PURGE_BUDGET_SECONDS", budget)


async def _rows_past(table: str, count: int) -> None:
    statement = _FLOOD[table].replace(str(_MANY), str(count))
    await _own(statement, **({"r": await _person()} if ":r" in statement else {}))


@pytest.mark.parametrize("table", list(_EIGHT))
async def test_a_tail_goes_batch_by_batch(
    monkeypatch: pytest.MonkeyPatch, table: str,
) -> None:
    """Out of time after every batch: each purge takes one, committed, says
    that more are left, and the last ends the tail."""
    _batches(monkeypatch, 0)
    await _rows_past(table, 5)
    past = "revoked_at IS NULL" if table == "oauth_connections" else "true"

    async def left() -> int:
        return int((await _own(f"SELECT count(*) FROM {table} WHERE {past}"))[0][0])

    async with _the_worker():
        for remain in (3, 1):
            with pytest.raises(PurgeBehindError) as tail:
                await _EIGHT[table]()
            assert tail.value.rows == _BATCH
            assert await left() == remain
        assert await _EIGHT[table]() == 1
        assert await left() == 0


@pytest.mark.parametrize("table", list(_EIGHT))
@pytest.mark.parametrize("count", [4, 5])
async def test_a_tail_within_the_time_goes_at_once(
    monkeypatch: pytest.MonkeyPatch, table: str, count: int,
) -> None:
    """Batches to the end -- full ones, too, whose end only an empty one
    tells."""
    _batches(monkeypatch, _ENOUGH)
    await _rows_past(table, count)
    async with _the_worker():
        assert await _EIGHT[table]() == count
        assert await _EIGHT[table]() == 0


@pytest.mark.parametrize("table", list(_LOGIN))
async def test_a_sign_in_table_locked_is_waited_for_briefly(table: str) -> None:
    """The role may not lock these as a whole; the owner here does."""
    async with owner_session_factory()() as holder:
        await holder.execute(text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        async with _the_worker():
            begun = time.monotonic()
            with capture_logs() as logs:
                await worker.run_maintenance_pass()
                await worker.run_maintenance_pass()
            assert time.monotonic() - begun < _BRIEF
    name = {"login_attempts": "login_purge", "login_codes": "login_code_purge"}[table]
    assert [
        tuple(entry.get(key) for key in _LINE) for entry in logs
        if entry["log_level"] == "error"
    ] == [("door_purge_refused", name, [table], "55P03", 1)]


async def _connections(*ids: int) -> None:
    """Connections revoked 31 days ago, without tokens."""
    await _own(
        "INSERT INTO oauth_connections (id, recipient_id, client_id, scopes,"
        " created_at, revoked_at) SELECT id, :r, 'https://c', ARRAY['s'],"
        " now() - interval '32 days', now() - interval '31 days'"
        " FROM unnest(CAST(:ids AS uuid[])) id",
        r=await _person(), ids=[UUID(int=i) for i in ids],
    )


async def _tokens(connection: int, keys: str) -> None:
    await _own(
        "INSERT INTO oauth_refresh_tokens (key_hash, connection_id, created_at,"
        " expires_at) SELECT repeat(k, 64), :c, now() - interval '1 day',"
        " now() + interval '29 days' FROM unnest(string_to_array(:keys, NULL)) k",
        c=UUID(int=connection), keys=keys,
    )


async def test_the_held_do_not_hide_the_ones_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A batch and more of connections whose tokens the role holds, first by
    id: the ones behind them go in the same purge."""
    _batches(monkeypatch, _ENOUGH)
    await _connections(5, 4, 3, 2, 1)
    for connection, key in ((1, "a"), (2, "b"), (3, "c")):
        await _tokens(connection, key)
    async with _the_role() as holder:
        await holder.execute(text("SELECT 1 FROM oauth_refresh_tokens FOR KEY SHARE"))
        async with _the_worker():
            assert await asyncio.wait_for(purge_connections(), 5) == 2
        assert await _left() == ([UUID(int=i) for i in (1, 2, 3)], ["a", "b", "c"])


@pytest.mark.parametrize("budget", [0, _ENOUGH])
async def test_a_connection_of_many_tokens(
    monkeypatch: pytest.MonkeyPatch, budget: float,
) -> None:
    """More tokens than a batch, and one behind it: a batch of tokens a
    transaction, no more, the connection with the last of them."""
    _batches(monkeypatch, budget)
    await _connections(1, 2, 3)
    await _tokens(1, "abcde")
    async with _the_worker():
        if budget:
            assert await purge_connections() == 8
        else:
            seen = []
            for _ in range(2):
                with pytest.raises(PurgeBehindError):
                    await purge_connections()
                connections, tokens = await _left()
                seen.append((len(connections), len(tokens)))
            # The one taken beside it has no token, and goes at once.
            assert seen == [(2, 3), (1, 1)]
            assert await _drained(purge_connections) == 2
    assert await _left() == ([], [])


async def test_a_tail_of_the_mark_stops_no_deletion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both behind, both go on: a batch each, one PurgeBehindError."""
    _batches(monkeypatch, 0)
    await _rows_past("oauth_connections", 5)
    await _connections(1, 2, 3)
    async with _the_worker():
        with pytest.raises(PurgeBehindError) as tail:
            await purge_connections()
        assert tail.value.rows == 2 * _BATCH
        assert await _drained(purge_connections) == 4
    assert await _count("oauth_connections") == 5
    assert await _own("SELECT 1 FROM oauth_connections WHERE revoked_at IS NULL") == []


@pytest.mark.parametrize("table", ["oauth_sessions", "login_codes"])
async def test_a_tail_goes_on_at_the_next_pass(
    monkeypatch: pytest.MonkeyPatch, table: str,
) -> None:
    """The mark stays while rows are left: the next pass goes on, and what is
    overdue expires in each. One line an hour, with what was deleted since the
    one before; the tail gone, the purge says so once, with all it deleted
    since the tail was seen (G0: until then it said nothing), and waits for
    its hour."""
    _batches(monkeypatch, 0)
    await _rows_past(table, 11)
    name = {"oauth_sessions": "session_purge", "login_codes": "login_code_purge"}[table]

    async def one_pass(key: str) -> list[dict[str, Any]]:
        await _own(_OVERDUE, key=key)
        with capture_logs() as logs:
            await worker.run_maintenance_pass()
        assert await _own(
            "SELECT status FROM notifications WHERE idempotency_key = :key", key=key,
        ) == [("expired",)]
        return [
            entry for entry in logs
            if entry["log_level"] in ("warning", "error")
            or entry["event"] == "purge_caught_up"
        ]

    line = {
        "event": "door_purge_behind", "log_level": "warning",
        "maintenance_pass": name, "tables": [table],
    }
    async with _the_worker():
        assert await one_pass("1") == [{**line, "deleted": 2}]
        assert await one_pass("2") == []
        assert await one_pass("3") == []
        lag = worker._behind[name]
        worker._behind[name] = lag._replace(said_at=lag.said_at - 3601)  # an hour
        assert await one_pass("4") == [{**line, "deleted": 6}]
        assert await _count(table) == 3
        assert await one_pass("5") == []
        assert await _count(table) == 1
        assert await one_pass("6") == [{
            "event": "purge_caught_up", "log_level": "info",
            "maintenance_pass": name, "tables": [table], "deleted": 11,
        }]
        assert await _count(table) == 0
        await _rows_past(table, 1)
        assert await one_pass("7") == []
        assert await _count(table) == 1
        _reset_gates()  # the hour passed
        assert await one_pass("8") == [], "nothing was behind"
        assert await _count(table) == 0


async def test_a_refusal_in_a_tail_is_not_its_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pass the brief limits ended counts as one of nothing, but the tail is
    there: caught up is said when it is gone, with the rows before the
    refusal; a tail that ends with no row left says it too."""
    _batches(monkeypatch, 0)
    await _rows_past("oauth_sessions", 4)

    async def one_pass() -> list[tuple[str, int | None]]:
        with capture_logs() as logs:
            await worker.run_maintenance_pass()
        return [
            (entry["event"], entry.get("deleted")) for entry in logs
            if "purge" in entry["event"]
        ]

    async with _the_worker():
        assert await one_pass() == [("door_purge_behind", 2)]
    async with _the_role() as holder:
        await holder.execute(
            text("LOCK TABLE oauth_sessions IN ACCESS EXCLUSIVE MODE"),
        )
        async with _the_worker():
            assert await one_pass() == [("door_purge_refused", None)]
    _reset_gates()  # the hour passed
    async with _the_worker():
        assert await one_pass() == []
        assert await _count("oauth_sessions") == 0
        assert await one_pass() == [("purge_caught_up", 4)]
        assert await one_pass() == []
