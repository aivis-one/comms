"""H2: the worker's purge of what people sent the bot (app/inbound/feed.py
purge_inbound) goes in batches.

Three statements in one transaction were: past the worker's limit of a
statement all of it was rolled back, and a tail grown so long was never
deleted.

Mutations (one run, each red here):
  M7  one statement for a whole table
  M8  SKIP LOCKED off
  M9  a tail of the first table ends the purge of the others
  M12 the line of a tail the door's, or without its tables
  G4  no purge_caught_up when the tail is gone (G0)
"""

import time
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from sqlalchemy import text
from structlog.testing import capture_logs

import app.core.database as database
from app import worker
from app.core.database import PurgeBehindError, get_session_factory
from app.inbound.feed import purge_inbound

_BATCH = 2
_ENOUGH = 60.0
_TABLES = ("inbound_events", "inbound_files", "inbound_copies")

# :n rows of each table, :age old.
_ROWS = {
    "inbound_events": (
        "WITH e AS (INSERT INTO inbound_events (event_id, kind, at, telegram_id,"
        " received_at, payload) SELECT gen_random_uuid(), 'text', now(), 1,"
        " now() - CAST(:age AS text)::interval, '{\"text\": \"x\"}'::jsonb"
        " FROM generate_series(1, :n) RETURNING id)"
        " INSERT INTO inbound_outbox (event) SELECT id FROM e"
    ),
    "inbound_files": (
        "INSERT INTO inbound_files (ref, telegram_id, file_id, file_unique,"
        " sent_as, received_at) SELECT gen_random_uuid(), 1, 'f', 'u', 'audio',"
        " now() - CAST(:age AS text)::interval FROM generate_series(1, :n)"
    ),
    "inbound_copies": (
        "INSERT INTO inbound_copies (idempotency_key, fingerprint, telegram_id,"
        " file_id, outcome, attempts, due_at, created_at)"
        " SELECT gen_random_uuid()::text, repeat('a', 64), 1, 'f', 'stored', 1,"
        " now(), now() - CAST(:age AS text)::interval FROM generate_series(1, :n)"
    ),
}


async def _sql(statement: str, **values: Any) -> Any:
    async with get_session_factory()() as session, session.begin():
        result = await session.execute(text(statement), values)
        return result.scalar() if result.returns_rows else None


async def _rows(table: str, n: int, age: str = "31 days") -> None:
    await _sql(_ROWS[table], n=n, age=age)


async def _left() -> list[int]:
    return [await _sql(f"SELECT count(*) FROM {table}") for table in _TABLES]


@pytest.fixture(autouse=True)
def gates() -> Iterator[None]:
    """The purge due, no line said before."""
    worker.reset_inbound_purge_gate()
    worker._behind.clear()
    yield
    worker.reset_inbound_purge_gate()
    worker._behind.clear()


@pytest.fixture
async def no_time(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """Batches of two, out of time after each."""
    monkeypatch.setattr(database, "PURGE_BATCH", _BATCH)
    monkeypatch.setattr(database, "PURGE_BUDGET_SECONDS", 0)
    yield


async def test_nothing_past_its_time() -> None:
    """Empty tables; and rows an hour short of it stay."""
    assert await purge_inbound() == 0
    await _rows("inbound_events", 1, "6 days 23 hours")
    await _rows("inbound_files", 1, "29 days 23 hours")
    await _rows("inbound_copies", 1, "29 days 23 hours")
    assert await purge_inbound() == 0
    assert await _left() == [1, 1, 1]


@pytest.mark.usefixtures("no_time")
async def test_every_table_goes_by_batches() -> None:
    """M7, M9. A batch of each table at every purge, committed, whatever is
    left of the others; an event with its entry owed to the stream."""
    for table, n in zip(_TABLES, (5, 3, 1), strict=True):
        await _rows(table, n)
    for left, gone in (([3, 1, 0], 5), ([1, 0, 0], 3)):
        with pytest.raises(PurgeBehindError) as tail:
            await purge_inbound()
        assert (await _left(), tail.value.rows) == (left, gone)
        assert await _sql("SELECT count(*) FROM inbound_outbox") == left[0]
    assert await purge_inbound() == 1
    assert await _left() == [0, 0, 0]


@pytest.mark.parametrize("table", _TABLES)
async def test_a_tail_of_one_table(
    monkeypatch: pytest.MonkeyPatch, table: str,
) -> None:
    """The time enough, the batches go to the end in one purge."""
    monkeypatch.setattr(database, "PURGE_BATCH", _BATCH)
    monkeypatch.setattr(database, "PURGE_BUDGET_SECONDS", _ENOUGH)
    await _rows(table, 5)
    assert await purge_inbound() == 5
    assert await _left() == [0, 0, 0]


@pytest.mark.parametrize("table", _TABLES)
async def test_a_row_held_is_passed_by(table: str) -> None:
    """M8. The rest goes at once; the one held, when it is let go."""
    for each in _TABLES:
        await _rows(each, 2)
    async with get_session_factory()() as holder:
        await holder.execute(text(
            f"SELECT 1 FROM {table} WHERE ctid = (SELECT min(ctid) FROM {table})"
            " FOR UPDATE"
        ))
        begun = time.monotonic()
        assert await purge_inbound() == 5
        assert time.monotonic() - begun < database.BRIEF_LOCK_WAIT_MS / 1000
        assert await _left() == [int(each == table) for each in _TABLES]
        await holder.rollback()
    assert await purge_inbound() == 1


@pytest.mark.usefixtures("no_time")
async def test_a_tail_goes_on_at_the_next_pass() -> None:
    """M12. The worker's pass: the mark stays while rows are left, one line an
    hour with the tables; the tail gone, one line with the whole of it, and
    the purge waits for its hour."""
    await _rows("inbound_files", 5)
    lines = []
    left = []
    for _ in range(3):
        with capture_logs() as logs:
            await worker.run_maintenance_pass()
        lines.append([
            e for e in logs if e["log_level"] in ("warning", "error")
            or e["event"] == "purge_caught_up"
        ])
        left.append((await _left())[1])
    assert left == [3, 1, 0]
    assert lines == [[{
        "event": "purge_behind", "log_level": "warning",
        "maintenance_pass": "inbound_purge", "tables": list(_TABLES),
        "deleted": _BATCH,
    }], [], [{
        "event": "purge_caught_up", "log_level": "info",
        "maintenance_pass": "inbound_purge", "tables": list(_TABLES),
        "deleted": 5,
    }]]
    await _rows("inbound_files", 1)
    await worker.run_maintenance_pass()
    assert (await _left())[1] == 1
