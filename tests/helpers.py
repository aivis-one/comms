# =============================================================================
# COMMS Service -- Test Helpers
# =============================================================================
#
# TEST-BAND RULE (handoff / dispatch plan §5):
#   recipient.id = product user id -- the id-space is SHARED with the
#   product. Every test telegram_id therefore comes from a band of the
#   comms suite, one allocator per band below, each refusing to
#   overflow it: 80xxx (Phase 1), 81xxx (Phase 2), 82xxx (Phase 3a),
#   84xxx (Phase 3b), 85xxx (Phase 3c), 86xxx-88xxx (Phase 4a-4c), and
#   the small bands from 92100 on (seam / task bands). The constants
#   below are the list; this paragraph only names the shape.
#
#   83xxx and 89xxx belong to VELO's own suites -- never use them
#   here.
#
#   ONE COUNTER PER BAND FOR THE WHOLE SUITE, and that is safe (G2): a
#   counter runs on across the tests of one process, but no two tests
#   ever see each other's ids -- the autouse clean_db fixture
#   (tests/conftest.py) deletes every comms row before each test, and
#   recipients.telegram_id has no unique index (ix_recipients_telegram_id
#   is a plain one), so an id handed to an earlier test is gone, not
#   taken. What the shared counter can do is run out: a band's range
#   serves the whole process, and exhausting it raises RuntimeError
#   loudly -- never a silent reuse.
# =============================================================================

import itertools
import json
import re
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.audience.models import GroupMembership, Recipient
from app.audience.sync import apply_snapshot, snapshot_fingerprint
from app.core.config import settings
from app.messaging.models import Section, SectionMember

TELEGRAM_ID_BAND_START = 80000
TELEGRAM_ID_BAND_END = 80999

_telegram_id_counter = itertools.count(TELEGRAM_ID_BAND_START)


def next_telegram_id() -> int:
    """Next telegram_id from the comms Phase 1 band (80000-80999)."""
    tid = next(_telegram_id_counter)
    if tid > TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 80000-80999 exhausted"
        )
    return tid


PHASE2_TELEGRAM_ID_BAND_START = 81000
PHASE2_TELEGRAM_ID_BAND_END = 81999

_phase2_telegram_id_counter = itertools.count(PHASE2_TELEGRAM_ID_BAND_START)


def next_phase2_telegram_id() -> int:
    """Next telegram_id from the comms Phase 2 band (81000-81999)."""
    tid = next(_phase2_telegram_id_counter)
    if tid > PHASE2_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 81000-81999 exhausted"
        )
    return tid


PHASE3A_TELEGRAM_ID_BAND_START = 82000
PHASE3A_TELEGRAM_ID_BAND_END = 82999

_phase3a_telegram_id_counter = itertools.count(PHASE3A_TELEGRAM_ID_BAND_START)


def next_phase3a_telegram_id() -> int:
    """Next telegram_id from the comms Phase 3a band (82000-82999)."""
    tid = next(_phase3a_telegram_id_counter)
    if tid > PHASE3A_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 82000-82999 exhausted"
        )
    return tid


PHASE3C_TELEGRAM_ID_BAND_START = 85000
PHASE3C_TELEGRAM_ID_BAND_END = 85999

_phase3c_telegram_id_counter = itertools.count(PHASE3C_TELEGRAM_ID_BAND_START)


def next_phase3c_telegram_id() -> int:
    """Next telegram_id from the comms Phase 3c band (85000-85999)."""
    tid = next(_phase3c_telegram_id_counter)
    if tid > PHASE3C_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 85000-85999 exhausted"
        )
    return tid


PHASE3B_TELEGRAM_ID_BAND_START = 84000
PHASE3B_TELEGRAM_ID_BAND_END = 84999

_phase3b_telegram_id_counter = itertools.count(PHASE3B_TELEGRAM_ID_BAND_START)


def next_phase3b_telegram_id() -> int:
    """Next telegram_id from the comms Phase 3b band (84000-84999).

    83000-83999 is SKIPPED on purpose: VELO facts live there (see the
    band registry in the dispatch plan; discovered in Phase 1).
    """
    tid = next(_phase3b_telegram_id_counter)
    if tid > PHASE3B_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 84000-84999 exhausted"
        )
    return tid


PHASE4A_TELEGRAM_ID_BAND_START = 86000
PHASE4A_TELEGRAM_ID_BAND_END = 86999

_phase4a_telegram_id_counter = itertools.count(PHASE4A_TELEGRAM_ID_BAND_START)


def next_phase4a_telegram_id() -> int:
    """Next telegram_id from the comms Phase 4a band (86000-86999).

    85000-85999 belongs to Phase 3c; 83xxx / 89xxx are VELO's -- never
    reused here.
    """
    tid = next(_phase4a_telegram_id_counter)
    if tid > PHASE4A_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 86000-86999 exhausted"
        )
    return tid


PHASE4B_TELEGRAM_ID_BAND_START = 87000
PHASE4B_TELEGRAM_ID_BAND_END = 87999

_phase4b_telegram_id_counter = itertools.count(PHASE4B_TELEGRAM_ID_BAND_START)


def next_phase4b_telegram_id() -> int:
    """Next telegram_id from the comms Phase 4b band (87000-87999)."""
    tid = next(_phase4b_telegram_id_counter)
    if tid > PHASE4B_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 87000-87999 exhausted"
        )
    return tid


PHASE4C_TELEGRAM_ID_BAND_START = 88000
PHASE4C_TELEGRAM_ID_BAND_END = 88999

_phase4c_telegram_id_counter = itertools.count(PHASE4C_TELEGRAM_ID_BAND_START)


def next_phase4c_telegram_id() -> int:
    """Next telegram_id from the comms Phase 4c band (88000-88999)."""
    tid = next(_phase4c_telegram_id_counter)
    if tid > PHASE4C_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 88000-88999 exhausted"
        )
    return tid


SEAM_T2_TELEGRAM_ID_BAND_START = 92100
SEAM_T2_TELEGRAM_ID_BAND_END = 92139

_seam_t2_telegram_id_counter = itertools.count(SEAM_T2_TELEGRAM_ID_BAND_START)


def next_seam_t2_telegram_id() -> int:
    """Next telegram_id from the comms seam-T2 band (92100-92139).

    A NARROW band, unlike the per-phase thousands above: the seam adds
    a handful of actors, not a module.
    """
    tid = next(_seam_t2_telegram_id_counter)
    if tid > SEAM_T2_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 92100-92139 exhausted"
        )
    return tid


T51_TELEGRAM_ID_BAND_START = 92140
T51_TELEGRAM_ID_BAND_END = 92179

_t51_telegram_id_counter = itertools.count(T51_TELEGRAM_ID_BAND_START)


def next_t51_telegram_id() -> int:
    """Next telegram_id from the T-51 unread-aggregates band.

    Narrow, like the seam-T2 band above: the unread contracts add a
    handful of actors (a client, a master, an agent, a supervisor),
    not a module.
    """
    tid = next(_t51_telegram_id_counter)
    if tid > T51_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 92140-92179 exhausted"
        )
    return tid


T64_TELEGRAM_ID_BAND_START = 92180
T64_TELEGRAM_ID_BAND_END = 92199

_t64_telegram_id_counter = itertools.count(T64_TELEGRAM_ID_BAND_START)


def next_t64_telegram_id() -> int:
    """Next telegram_id from the T-64 recipient-upsert band.

    NARROWER THAN THE BAND THE HANDOFF ASSIGNED, on purpose. T-64 was
    issued 92140-92199, but 92140-92179 is already held by the T-51
    allocator right above -- the registry double-booked the lower half.
    Rather than hand out ids a sibling suite also hands out, this
    allocator takes only the free remainder. Twenty ids is ample: these
    tests need a handful of recipients, not a module.
    """
    tid = next(_t64_telegram_id_counter)
    if tid > T64_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 92180-92199 exhausted"
        )
    return tid


T67_TELEGRAM_ID_BAND_START = 92200
T67_TELEGRAM_ID_BAND_END = 92259

_t67_telegram_id_counter = itertools.count(T67_TELEGRAM_ID_BAND_START)


def next_t67_telegram_id() -> int:
    """Next telegram_id from the T-67 section-membership band.

    92200-92259, checked against every allocator above before being
    taken: the highest previously held id is 92199 (T-64), so this band
    starts one past the end of the occupied space rather than where a
    document says it should. The registry has double-booked before --
    see the T-64 allocator's own note.
    """
    tid = next(_t67_telegram_id_counter)
    if tid > T67_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 92200-92259 exhausted"
        )
    return tid


TK1_TELEGRAM_ID_BAND_START = 92260
TK1_TELEGRAM_ID_BAND_END = 92659

_tk1_telegram_id_counter = itertools.count(TK1_TELEGRAM_ID_BAND_START)


def next_tk1_telegram_id() -> int:
    """Next telegram_id from the TK-1 band (thread hand-over and reopen).

    92260-92659, one past the highest id held above (92259, T-67); no
    literal in tests/ or app/ sits in it.
    """
    tid = next(_tk1_telegram_id_counter)
    if tid > TK1_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 92260-92659 exhausted"
        )
    return tid


TK2_TELEGRAM_ID_BAND_START = 92660
TK2_TELEGRAM_ID_BAND_END = 93059

_tk2_telegram_id_counter = itertools.count(TK2_TELEGRAM_ID_BAND_START)


def next_tk2_telegram_id() -> int:
    """Next telegram_id from the TK-2 band (deleting a thread).

    92660-93059, one past the highest id held above (92659, TK-1); no
    literal in tests/ or app/ sits in it.
    """
    tid = next(_tk2_telegram_id_counter)
    if tid > TK2_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 92660-93059 exhausted"
        )
    return tid


RV1_TELEGRAM_ID_BAND_START = 93060
RV1_TELEGRAM_ID_BAND_END = 93459

_rv1_telegram_id_counter = itertools.count(RV1_TELEGRAM_ID_BAND_START)


def next_rv1_telegram_id() -> int:
    """Next telegram_id from the RV-1 band (a thread's revision).

    93060-93459, one past the highest id held above (93059, TK-2); no
    literal in tests/ or app/ sits in it.
    """
    tid = next(_rv1_telegram_id_counter)
    if tid > RV1_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 93060-93459 exhausted"
        )
    return tid


EM1_TELEGRAM_ID_BAND_START = 93460
EM1_TELEGRAM_ID_BAND_END = 93859

_em1_telegram_id_counter = itertools.count(EM1_TELEGRAM_ID_BAND_START)


def next_em1_telegram_id() -> int:
    """Next telegram_id from the EM-1 band (the product's own email).

    93460-93859, one past the highest id held above (93459, RV-1); no
    literal in tests/ or app/ sits in it.
    """
    tid = next(_em1_telegram_id_counter)
    if tid > EM1_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 93460-93859 exhausted"
        )
    return tid


TX1_TELEGRAM_ID_BAND_START = 93860
TX1_TELEGRAM_ID_BAND_END = 94259

_tx1_telegram_id_counter = itertools.count(TX1_TELEGRAM_ID_BAND_START)


def next_tx1_telegram_id() -> int:
    """Next telegram_id from the TX-1 band (commit before the answer).

    93860-94259, one past the highest id held above (93859, EM-1); no
    literal in tests/ or app/ sits in it.
    """
    tid = next(_tx1_telegram_id_counter)
    if tid > TX1_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 93860-94259 exhausted"
        )
    return tid


API1_TELEGRAM_ID_BAND_START = 94260
API1_TELEGRAM_ID_BAND_END = 94659

_api1_telegram_id_counter = itertools.count(API1_TELEGRAM_ID_BAND_START)


def next_api1_telegram_id() -> int:
    """Next telegram_id from the API-1 band (operator rights at the write).

    94260-94659, one past the highest id held above (94259, TX-1); no
    literal in tests/ or app/ sits in it.
    """
    tid = next(_api1_telegram_id_counter)
    if tid > API1_TELEGRAM_ID_BAND_END:
        raise RuntimeError(
            "comms test telegram_id band 94260-94659 exhausted"
        )
    return tid


# -----------------------------------------------------------------------------
# REAL transient database failures (TX-1) -- raised by Postgres and the
# driver on real sessions, never built by hand. A test that needs the
# consumer or a route to meet one takes it from here.
# -----------------------------------------------------------------------------


async def _a_section(label: str = "tx1") -> UUID:
    from app.core.database import get_session_factory

    async with get_session_factory()() as s:
        section = await create_section(s, key=f"tx1-{uuid4().hex[:10]}", label=label)
        await s.commit()
        return section.id


async def real_serialization_failure(label: str = "tx1") -> Exception:
    """40001 from Postgres: two SERIALIZABLE transactions read one row and
    both write it; the second write fails. `label` is the second write's
    bound parameter -- SQLAlchemy's text of the error carries it."""
    import asyncio

    from sqlalchemy import text

    from app.core.database import get_session_factory

    section = await _a_section()
    factory = get_session_factory()
    async with factory() as first, factory() as second:
        for s in (first, second):
            await s.connection(execution_options={"isolation_level": "SERIALIZABLE"})
            await s.execute(text("SELECT label FROM sections WHERE id = :id"),
                            {"id": section})
        await first.execute(text("UPDATE sections SET label = 'one' WHERE id = :id"),
                            {"id": section})
        late = asyncio.ensure_future(second.execute(
            text("UPDATE sections SET label = :label WHERE id = :id"),
            {"label": label, "id": section},
        ))
        await asyncio.sleep(0.3)
        await first.commit()
        try:
            await late
        except Exception as exc:
            await second.rollback()
            return exc
    raise AssertionError("no serialization failure")


async def real_deadlock() -> Exception:
    """40P01 from Postgres: two transactions take two rows crosswise."""
    import asyncio

    from sqlalchemy import text

    from app.core.database import get_session_factory

    one, two = await _a_section(), await _a_section()
    factory = get_session_factory()
    update = text("UPDATE sections SET label = label WHERE id = :id")
    async with factory() as a, factory() as b:
        await a.execute(update, {"id": one})
        await b.execute(update, {"id": two})
        cross = asyncio.ensure_future(a.execute(update, {"id": two}))
        await asyncio.sleep(0.3)
        failures: list[Exception] = []
        try:
            await b.execute(update, {"id": one})
        except Exception as exc:
            failures.append(exc)
        try:
            await cross
        except Exception as exc:
            failures.append(exc)
        await a.rollback()
        await b.rollback()
    (failure,) = failures
    return failure


async def real_own_backend_terminated(*, mid_statement: bool) -> Exception:
    """The connection gone: this test's OWN backend is terminated
    (pg_terminate_backend of its own pid -- never another's). Idle, the
    next statement meets a closed connection; mid-statement, the
    statement itself dies (08003)."""
    import asyncio

    from sqlalchemy import text

    from app.core.database import get_engine

    engine = get_engine()
    async with engine.connect() as victim:
        pid = (await victim.execute(text("SELECT pg_backend_pid()"))).scalar_one()

        async def terminate(after: float) -> None:
            await asyncio.sleep(after)
            async with engine.connect() as killer:
                await killer.execute(
                    text("SELECT pg_terminate_backend(:p)"), {"p": pid},
                )
                await killer.commit()

        try:
            if mid_statement:
                killing = asyncio.ensure_future(terminate(0.3))
                try:
                    await victim.execute(text("SELECT pg_sleep(3)"))
                finally:
                    await killing
            else:
                await terminate(0)
                await asyncio.sleep(0.2)
                await victim.execute(text("SELECT 1"))
        except Exception as exc:
            return exc
    raise AssertionError("the terminated connection answered")


async def real_misuse_of_a_connection() -> Exception:
    """The driver's InterfaceError for code that misuses a connection --
    two statements at once on one: a bug of ours, not of the database."""
    import asyncio

    from sqlalchemy.ext.asyncio import create_async_engine

    # SQLAlchemy serializes its own statements on a connection, so the
    # misuse is built under it: a statement started on the DRIVER's
    # connection, still running, when SQLAlchemy sends one -- the
    # driver's "another operation is in progress", wrapped as
    # SQLAlchemy's InterfaceError, exactly as a connection gone idle is.
    # An engine of its own: the connection is left broken.
    engine = create_async_engine(settings.database_url)
    try:
        async with engine.connect() as conn:
            raw = await conn.get_raw_connection()
            driver = raw.driver_connection
            assert driver is not None
            running = asyncio.ensure_future(driver.execute("SELECT pg_sleep(0.3)"))
            await asyncio.sleep(0.05)
            try:
                await conn.exec_driver_sql("SELECT 1")
            except Exception as exc:
                return exc
            finally:
                await running
    finally:
        await engine.dispose()
    raise AssertionError("no misuse error")


async def real_pool_timeout() -> Exception:
    """The pool's own timeout: a pool of one, held, asked again."""
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(
        settings.database_url, pool_size=1, max_overflow=0, pool_timeout=0.2,
    )
    try:
        async with engine.connect() as hold:
            await hold.execute(text("SELECT 1"))
            try:
                async with engine.connect() as again:
                    await again.execute(text("SELECT 1"))
            except Exception as exc:
                return exc
    finally:
        await engine.dispose()
    raise AssertionError("no pool timeout")


async def real_connection_refused() -> Exception:
    """A connection that never opens: nothing listens on port 1."""
    from sqlalchemy import text
    from sqlalchemy.engine.url import make_url
    from sqlalchemy.ext.asyncio import create_async_engine

    url = make_url(settings.database_url).set(port=1)
    engine = create_async_engine(url)
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception as exc:
        return exc
    finally:
        await engine.dispose()
    raise AssertionError("port 1 answered")


async def real_combined_connect_failure() -> Exception:
    """THE COMBINED FAILURE OF SEVERAL ADDRESSES (TX-1 FIX), raised by
    asyncio itself: the database's name resolves to two addresses (a
    patched getaddrinfo -- 127.0.0.1 and 127.0.0.2, both loopback), both
    refuse on port 1 with texts that differ, and BaseEventLoop.
    create_connection raises a new bare OSError('Multiple exceptions:
    ...') with no errno. Through the app's real driver path: SQLAlchemy,
    asyncpg, the loop. On the stand `localhost` resolves to ::1 and
    127.0.0.1 and a refused connection comes as this."""
    import asyncio
    import socket as socket_module

    from sqlalchemy import text
    from sqlalchemy.engine.url import make_url
    from sqlalchemy.ext.asyncio import create_async_engine

    loop = asyncio.get_running_loop()
    name = "comms-two-addresses.invalid"

    async def two_addresses(host: Any, port: Any, *args: Any, **kwargs: Any) -> Any:
        if host != name:
            return await original(host, port, *args, **kwargs)
        return [
            (socket_module.AF_INET, socket_module.SOCK_STREAM, 6, "",
             (address, int(port)))
            for address in ("127.0.0.1", "127.0.0.2")
        ]

    original = loop.getaddrinfo
    loop.getaddrinfo = two_addresses  # type: ignore[method-assign]
    engine = create_async_engine(
        make_url(settings.database_url).set(host=name, port=1),
    )
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception as exc:
        return exc
    finally:
        del loop.getaddrinfo
        await engine.dispose()
    raise AssertionError("two refusing addresses answered")


async def real_constraint_violations() -> dict[str, Exception]:
    """Not transient, by Postgres: a unique violation (23505), a CHECK
    (23514), a foreign key (23503)."""
    from sqlalchemy import text

    from app.core.database import get_session_factory

    key = f"tx1-{uuid4().hex[:10]}"
    found: dict[str, Exception] = {}
    factory = get_session_factory()
    for name, statement, params in (
        ("unique", "INSERT INTO sections (id, key, label, created_at) "
                   "VALUES (gen_random_uuid(), :k, 'x', now())", {"k": key}),
        ("check", "UPDATE recipients SET locale = '' WHERE id = :id",
         {"id": None}),
        ("foreign key", "INSERT INTO thread_read_states (thread_id, participant, "
                        "last_read_at) VALUES (gen_random_uuid(), "
                        "gen_random_uuid(), now())", {}),
    ):
        async with factory() as s:
            if name == "unique":
                await s.execute(text(statement), params)
                await s.commit()
            if name == "check":
                rid = uuid4()
                await create_recipient(s, recipient_id=rid,
                                       telegram_id=next_tx1_telegram_id())
                await s.commit()
                params = {"id": rid}
            try:
                await s.execute(text(statement), params)
                await s.commit()
            except Exception as exc:
                found[name] = exc
                await s.rollback()
    return found


async def create_recipient(
    session: AsyncSession,
    *,
    recipient_id: UUID | None = None,
    telegram_id: int | None = None,
    email: str | None = None,
    locale: str = "en",
    active: bool = True,
) -> Recipient:
    """Create a recipient row (id = simulated product user id)."""
    resolved_tg = telegram_id if telegram_id is not None else next_telegram_id()
    recipient = Recipient(
        id=recipient_id or uuid4(),
        # A row written straight into the table stands for a snapshot
        # the product sent at version 1 (F1.4: every row has one).
        version=1,
        snapshot_fingerprint=snapshot_fingerprint(
            telegram_id=resolved_tg, email=email, locale=locale,
            timezone=None, active=active,
        ),
        telegram_id=resolved_tg,
        email=email,
        locale=locale,
        active=active,
    )
    session.add(recipient)
    await session.flush()
    return recipient


async def add_to_group(
    session: AsyncSession,
    group_key: str,
    recipient_id: UUID,
) -> GroupMembership:
    """Add a recipient to an opaque product group."""
    membership = GroupMembership(
        group_key=group_key,
        recipient_id=recipient_id,
    )
    session.add(membership)
    await session.flush()
    return membership


async def create_section(
    session: AsyncSession,
    *,
    key: str,
    label: str | None = None,
) -> Section:
    """Create a messaging Section row (Phase 4a)."""
    section = Section(key=key, label=label if label is not None else key)
    session.add(section)
    await session.flush()
    return section


async def declare_member(
    session: AsyncSession, section: Section, operator: UUID
) -> None:
    """Put `operator` on the section's roster the way the product's event
    does (membership.set_membership, API-1): the roster becomes DECLARED
    and the member row is added. A bare SectionMember insert would build
    "members, roster undeclared" -- a state no code path produces since
    migration 0039.
    """
    section.roster_declared = True
    session.add(SectionMember(section_id=section.id, operator_id=operator))
    await session.flush()


# -- Intake (F1.2) -------------------------------------------------------------
# Every job carries an idempotency key and a fingerprint. Tests that
# create notifications directly (not through intake) get a FRESH key per
# call -- two direct creates never collide -- and one fixed fingerprint:
# the key alone decides, the fingerprint only matters to intake tests,
# which build their own.
TEST_FINGERPRINT = "f" * 64


def intake_fields() -> dict[str, str]:
    """A fresh idempotency key and the test fingerprint."""
    return {"idempotency_key": f"test:{uuid4()}", "fingerprint": TEST_FINGERPRINT}


def notification_row_fields(channels: list[str] | None = None) -> dict[str, object]:
    """The NOT NULL intake columns for a Notification built DIRECTLY
    (tests that construct rows around intake, F1.2). A fresh key, the
    test fingerprint, the channels the row is for (in_app unless said),
    the default expiry layer, the default push_on, the default
    recipient_schedule, the default lane and the default transport
    retry -- what intake would have written for a type that declares
    none of them (P3-1, H1, H3, P4-1)."""
    return {
        **intake_fields(),
        "channels": channels if channels is not None else ["in_app"],
        "expiry_layer": "default",
        "push_on": "none",
        "recipient_schedule": "respect",
        "lane": "normal",
        "retry_max_attempts": settings.notification_max_delivery_attempts,
        "retry_backoff_seconds": (
            settings.notification_retry_backoff_base_seconds
        ),
    }


def configure_every_channel(monkeypatch: object) -> None:
    """Make telegram and email LIVE on the suite's settings: flag true and
    a full key set.

    The suite runs with every external channel switched off and its
    keys blanked (tests/conftest.py). Until W2-1 the startup path
    refused a route into a channel the deploy did not have, so a test
    that loaded the fixture profile -- it routes types to telegram and
    email (F1.2: the channel is the profile's) -- through the STARTUP
    path had to stand on a deploy that has them. Since W2-1 that route
    is accepted; this keeps such a test on the deploy it was written
    for, both channels live, and the channel map saying so.
    """
    from app.core.config import settings

    for name, value in {
        "telegram_enabled": "true",
        "email_enabled": "true",
        "telegram_bot_token": "123456:unit-test-bot-token",
        "telegram_bot_url": "https://t.me/unit_test_bot",
        "email_mailgun_api_key": "key-unit-test",
        "email_mailgun_domain": "mg.unit-test.invalid",
        "email_from_address": "comms@unit-test.invalid",
    }.items():
        monkeypatch.setattr(settings, name, value)  # type: ignore[attr-defined]



# -- Snapshots (F1.4) ----------------------------------------------------------
# A snapshot carries the product's monotonic version. Tests that apply a
# sequence of snapshots to one recipient -- the way a product changes a
# person over time -- take the next version from one counter, so each
# call supersedes the one before it, as the product's would.
_snapshot_versions = itertools.count(1)


def next_snapshot_version() -> int:
    return next(_snapshot_versions)


async def upsert_snapshot(session: AsyncSession, **fields: Any) -> Recipient:
    """apply_snapshot with the next version (see above) -- and no role
    unless the test names its roles (O-3: a required parameter of
    apply_snapshot, as every field of the snapshot)."""
    return await apply_snapshot(
        session, version=next_snapshot_version(), **{"roles": (), **fields},
    )


# -----------------------------------------------------------------------------
# A statement's SHAPE -- how a test finds the statement it is about (G2)
# -----------------------------------------------------------------------------
#
# Tests that capture SQL (before_cursor_execute, pg_stat_activity) pick
# the statement they are about out of everything the code sent. They
# used to pick it by a substring -- "FROM notifications" in s, "ORDER BY"
# in s, a leading "SELECT notification_deliveries.id" -- and a substring
# cannot tell the top-level FROM from a subquery's, or an ORDER BY of
# the statement from one inside an EXISTS. sql_shape reads the clauses
# AT THE TOP LEVEL (outside parentheses and quotes) once, here, and a
# test matches fields of the shape.
#
# THE FRAGILITY, NAMED: the shape is read from the TEXT SQLAlchemy
# compiles (or Postgres reports in pg_stat_activity.query) -- its
# keyword spelling, `FROM t` / `ORDER BY a, b` layout, upper case. A
# SQLAlchemy release that changes that layout breaks the tests that
# find statements, all at once and here, in one place to change; it
# breaks no test silently, because a test that finds no statement (or
# two) fails on its own unpacking. tests/test_g2_hygiene.py holds that
# no test searches SQL by substring outside this helper.

_TOP_CLAUSES = re.compile(
    r"\b(SELECT|UPDATE|DELETE FROM|INSERT INTO|EXPLAIN|WITH|FROM|WHERE|"
    r"GROUP BY|HAVING|ORDER BY|LIMIT|OFFSET|RETURNING|SET|VALUES|"
    r"FOR NO KEY UPDATE|FOR UPDATE|FOR KEY SHARE|FOR SHARE)\b"
)
_SOURCES = re.compile(
    r"\b(?:FROM|JOIN|UPDATE|DELETE FROM|INSERT INTO)\s+([a-z_][a-z0-9_]*)"
)


@dataclass(frozen=True)
class SqlShape:
    """The top-level clauses of one SQL statement.

    verb    -- the first keyword: SELECT, UPDATE, DELETE FROM,
               INSERT INTO, EXPLAIN or WITH;
    columns -- a SELECT's own select list;
    table   -- the first table of the top-level FROM (the target of an
               UPDATE, DELETE or INSERT), or None;
    where, order_by -- the top-level clause's text, "" when absent;
    limit   -- whether the statement itself has a LIMIT;
    lock    -- "FOR UPDATE", "FOR NO KEY UPDATE", ... with " SKIP
               LOCKED" when so, or None;
    sources -- every table named after FROM / JOIN at any depth.
    """

    verb: str
    columns: str
    table: str | None
    where: str
    order_by: str
    limit: bool
    lock: str | None
    sources: frozenset[str]

    def compares(self, column: str) -> bool:
        """Whether the top-level WHERE compares `column` (table.column)
        with =, IN or an ordering operator."""
        return bool(re.search(
            rf"(?<![\w.]){re.escape(column)} (?:=|!=|<>|<=|>=|<|>|IN\b)",
            self.where,
        ))


def _top_level(text: str) -> list[tuple[int, str]]:
    """(position, keyword) of every clause keyword outside parentheses
    and quotes."""
    depth = 0
    quote: str | None = None
    outside: list[bool] = []
    for char in text:
        if quote is not None:
            outside.append(False)
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        outside.append(depth == 0 and quote is None and char not in "()")
    return [
        (m.start(), m.group(1)) for m in _TOP_CLAUSES.finditer(text)
        if outside[m.start()]
    ]


def sql_shape(statement: Any) -> SqlShape:
    """The shape of a statement: SQL text, or a SQLAlchemy statement
    (compiled with its default dialect by str())."""
    text = " ".join(str(statement).split())
    marks = _top_level(text)
    clauses: dict[str, str] = {}
    for index, (start, keyword) in enumerate(marks):
        end = marks[index + 1][0] if index + 1 < len(marks) else len(text)
        clauses.setdefault(keyword, text[start + len(keyword):end].strip())
    verb = marks[0][1] if marks and marks[0][0] == 0 else ""
    if verb in ("UPDATE", "DELETE FROM", "INSERT INTO"):
        target = clauses.get(verb, "")
        table = target.split()[0] if target else None
    else:
        source = clauses.get("FROM", "")
        table = source.split()[0].rstrip(",") if source else None
    lock = next(
        (k for k in ("FOR NO KEY UPDATE", "FOR UPDATE", "FOR KEY SHARE",
                     "FOR SHARE") if k in clauses),
        None,
    )
    if lock is not None and clauses[lock].startswith("SKIP LOCKED"):
        lock = f"{lock} SKIP LOCKED"
    return SqlShape(
        verb=verb,
        columns=clauses.get("SELECT", "") if verb == "SELECT" else "",
        table=table,
        where=clauses.get("WHERE", ""),
        order_by=clauses.get("ORDER BY", ""),
        limit="LIMIT" in clauses,
        lock=lock,
        sources=frozenset(_SOURCES.findall(text)),
    )


# -----------------------------------------------------------------------------
# A row-lock wait, identified by the LOCKS, never by the statement's text
# -----------------------------------------------------------------------------
#
# pg_stat_activity.query is cut at track_activity_query_size (1024 bytes
# by default): a SELECT of a whole job row grew past it in TX-3 (three
# columns) and lost its FOR UPDATE from the text a test parsed. What a
# backend waits FOR is in pg_locks: a backend waiting on a row holds the
# row's TUPLE lock (granted) and waits on the holder's transaction; the
# tuple lock's mode is the row lock asked for, and the relation lock the
# statement took says what kind of statement it is.

TUPLE_LOCK = {
    "AccessShareLock": "FOR KEY SHARE",
    "RowShareLock": "FOR SHARE",
    "ExclusiveLock": "FOR NO KEY UPDATE",
    # FOR UPDATE, and a DELETE (or a key-changing UPDATE) alike: the
    # relation lock tells them apart (RowShareLock / RowExclusiveLock).
    "AccessExclusiveLock": "FOR UPDATE",
}


@dataclass(frozen=True)
class RowWait:
    """What a backend waiting on a row lock waits with."""

    relation: str
    row_lock: str                  # TUPLE_LOCK of its tuple lock's mode
    relation_modes: frozenset[str]  # the locks its transaction holds there

    @property
    def is_delete(self) -> bool:
        return self.row_lock == "FOR UPDATE" and (
            "RowExclusiveLock" in self.relation_modes
        )


async def row_wait(pid: int) -> RowWait | None:
    """The row-lock wait of backend `pid` in this database, or None."""
    from sqlalchemy import text as sql_text

    from app.core.database import get_session_factory

    async with get_session_factory()() as observer:
        rows = (await observer.execute(sql_text(
            "SELECT c.relname, t.mode, "
            "array(SELECT r.mode FROM pg_locks r WHERE r.pid = a.pid "
            "      AND r.locktype = 'relation' AND r.relation = t.relation) "
            "FROM pg_stat_activity a "
            "JOIN pg_locks t ON t.pid = a.pid AND t.locktype = 'tuple' "
            "     AND t.granted "
            "JOIN pg_class c ON c.oid = t.relation "
            "WHERE a.pid = :pid AND a.wait_event_type = 'Lock' "
            "AND a.datname = current_database()"
        ), {"pid": pid})).all()
    if not rows:
        return None
    (relation, mode, modes), = rows
    return RowWait(relation, TUPLE_LOCK[mode], frozenset(modes))


async def row_waiters(relation: str) -> list[tuple[int, RowWait]]:
    """Every backend of this database waiting on a row of `relation`."""
    from sqlalchemy import text as sql_text

    from app.core.database import get_session_factory

    async with get_session_factory()() as observer:
        pids = (await observer.execute(sql_text(
            "SELECT a.pid FROM pg_stat_activity a "
            "JOIN pg_locks t ON t.pid = a.pid AND t.locktype = 'tuple' "
            "     AND t.granted "
            "WHERE a.wait_event_type = 'Lock' "
            "AND a.datname = current_database() "
            "AND t.relation = CAST(:rel AS regclass)"
        ), {"rel": relation})).scalars().all()
    found = []
    for pid in pids:
        wait = await row_wait(pid)
        if wait is not None:
            found.append((pid, wait))
    return found


# ---------------------------------------------------------------------------
# The command a comms service runs (W1-2)
# ---------------------------------------------------------------------------
#
# comms-app has no `command:` in deploy/docker-compose.yml: it runs the
# image's CMD, the one source of the API's command (Dockerfile). The
# worker and the consumer keep theirs in compose. A test that reads "the
# command of a service" reads it here, so a command written back into
# compose is read from compose -- what docker would run.

_DOCKERFILE = Path(__file__).resolve().parents[1] / "Dockerfile"


def image_command(dockerfile: str | None = None) -> list[str]:
    """The exec form of the runtime stage's CMD -- the Dockerfile's last
    CMD, its line continuations joined. A shell-form CMD is refused here:
    it would put a shell between docker and the process."""
    text = dockerfile if dockerfile is not None else _DOCKERFILE.read_text(
        encoding="utf-8",
    )
    joined = text.replace("\\\n", " ")
    found = re.findall(r"^CMD (.*)$", joined, re.M)
    assert found, "the Dockerfile has no CMD"
    command = json.loads(found[-1])
    assert isinstance(command, list) and all(isinstance(a, str) for a in command), (
        f"CMD is not the exec form: {found[-1]!r}"
    )
    return command


def service_command(service: dict[str, Any]) -> list[str]:
    """What a compose service runs: its own `command:`, else the image's
    CMD for a service built from the image."""
    command = service.get("command")
    if command is None:
        assert "build" in service, "a service with no command and no build"
        return image_command()
    if isinstance(command, str):
        return command.split()
    return [str(part) for part in command]


def redis_answering(monkeypatch: Any) -> None:
    """The `redis` check of /health and /ready answers (W3-1): the suite
    runs without a Redis, and a test that asks /ready for something else
    than its checks -- that it is open, that it says why the database
    failed -- needs the other check ok. The check itself is held by
    tests/test_report.py, on a Redis that answers and on one that does
    not."""
    from app import main as main_module

    async def answers() -> bool:
        return True

    monkeypatch.setattr(main_module, "redis_answers", answers)


# -----------------------------------------------------------------------------
# A stand-in of an HTTP service whose answers come as a real transport's
# -----------------------------------------------------------------------------


class _Unread(httpx.AsyncByteStream):
    """A body not yet read: what a real transport hands httpx."""

    def __init__(self, body: bytes) -> None:
        self._body = body

    async def __aiter__(self) -> AsyncIterator[bytes]:
        if self._body:
            yield self._body


def streamed(status: int, body: bytes, headers: dict[str, str]) -> httpx.Response:
    """An answer whose `body` is on the wire as given -- gzip stays gzip,
    nothing is inflated or read before the code under test reads it."""
    return httpx.Response(status, headers=headers, stream=_Unread(body))


class StreamingMockTransport(httpx.MockTransport):
    """httpx.MockTransport, its answers streams as a real transport's are.

    httpx reads -- and inflates -- an answer built in memory (content=,
    json=) the moment it is made, so code that reads the raw stream with
    a bound (app/login/telegram.py, R-6) finds it consumed. An answer
    built in memory is sent on as a stream of its bytes; one made by
    `streamed` passes as it is. An answer built in memory with a
    Content-Encoding is refused: httpx has inflated it already, and the
    test would not send what it means to."""

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await super().handle_async_request(request)
        if not response.is_stream_consumed:
            return response
        assert "content-encoding" not in response.headers, (
            "build an encoded answer with tests.helpers.streamed"
        )
        return streamed(response.status_code, response.content, dict(response.headers))


# ---------------------------------------------------------------------------
# The database's owner, for what a test does itself (R-G)
# ---------------------------------------------------------------------------
#
# The door's tests run their code as comms-auth's role (tests/conftest.py
# door_role): the engine of the code under test logs in as comms_auth.
# What the TEST does -- the rows it builds, the rows it reads to check,
# a holder of a lock, the cleanup -- is the owner's, as the suite's
# DATABASE_URL gives it: a person in the address book is no right of the
# door, and a check of a letter's row is none either. One engine of its
# own, no pool to outlive a test's loop.

OWNER_URL = settings.database_url
_owner: async_sessionmaker[AsyncSession] | None = None


def owner_session_factory() -> async_sessionmaker[AsyncSession]:
    """Sessions as the database's owner (the paragraph above)."""
    global _owner
    if _owner is None:
        _owner = async_sessionmaker(
            create_async_engine(OWNER_URL, poolclass=NullPool, hide_parameters=True),
            expire_on_commit=False,
        )
    return _owner

