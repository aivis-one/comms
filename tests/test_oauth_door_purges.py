"""FIX-E2: the worker's six purges of the door's tables, and comms-auth's
role that holds them (app/core/auth_role.py; app/worker.py _isolated).

A door broken into held a row and three tables in one open transaction: the
purges waited to the worker's lock_timeout, one after another, at every
pass -- 40 s a pass, 60 s with all six --, and the expiry of jobs, the close
notices and retention, which run in the same pass, came that much later.

The holder here is a second session of the role; the purges and the pass run
as the worker does: the owner, with the worker's limits.

Mutations (one run, each red here):
  M1  the brief wait not set            M4  SKIP LOCKED off, of each of four
  M2  the mark not moved at 55P03       M5  the brief wait not asked for, by
  M3  the mark moved at any failure         each of six
"""

import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from structlog.testing import capture_logs

import app.core.database as database
from app import worker
from app.core.auth_role import ROLE
from app.core.config import settings
from app.core.database import ProcessRole, is_lock_timeout, set_process_role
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
}
_PURGES: dict[str, Callable[[], Awaitable[int]]] = {
    "oauth_client_documents": purge_client_documents,
    "oauth_authorization_requests": purge_authorization_requests,
    "oauth_sessions": purge_sessions,
    "oauth_authorization_codes": purge_codes,
    "oauth_refresh_tokens": purge_refresh_tokens,
    "oauth_connections": purge_connections,
}
_NAMES = {
    "purge_client_documents", "purge_authorization_requests", "purge_sessions",
    "purge_codes", "purge_refresh_tokens", "purge_connections",
}


def _reset() -> None:
    for reset in (
        worker.reset_retention_gate, worker.reset_auto_close_gate,
        worker.reset_document_purge_gate, worker.reset_request_purge_gate,
        worker.reset_session_purge_gate, worker.reset_code_purge_gate,
        worker.reset_token_purge_gate, worker.reset_connection_purge_gate,
    ):
        reset()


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


async def _dead_rows(*tables: str) -> None:
    person = uuid4()
    async with owner_session_factory()() as owner:
        await upsert_snapshot(
            owner, recipient_id=person, telegram_id=None, email=None,
            locale="en", timezone=None, active=True,
        )
        await owner.commit()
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
            assert is_lock_timeout(refused.value)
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

    async def one_pass(key: str) -> tuple[float, list[str]]:
        await _own(_OVERDUE, key=key)
        begun = time.monotonic()
        with capture_logs() as logs:
            await worker.run_maintenance_pass()
        spent = time.monotonic() - begun
        assert await _own(
            "SELECT status FROM notifications WHERE idempotency_key = :key", key=key,
        ) == [("expired",)]
        return spent, [
            entry["maintenance_pass"] for entry in logs
            if entry["event"] == "maintenance_pass_error"
        ]

    async with _the_role() as holder:
        for table in _PURGES:
            await holder.execute(
                text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"),
            )
        async with _the_worker():
            spent, refused = await one_pass("first")
            assert spent < 6 * 0.5 + _BRIEF
            assert sorted(refused) == [
                "code_purge", "connection_purge", "document_purge",
                "request_purge", "session_purge", "token_purge",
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
