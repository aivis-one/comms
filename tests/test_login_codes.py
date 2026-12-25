"""A-2: a sign-in by a code sent by e-mail -- started, checked, limited,
purged (app/login/codes.py, app/worker.py, migration 0043).

THE START: a row of fingerprints and HMACs keyed with the pepper, the
address as entered, a code of six digits, a term of 10 minutes. THE
CHECK: every outcome of the grid -- accepted once (the address and the
label erased in the row, given back once), a wrong code counted with what
remains, the fifth wrong kills, then exhausted; expired, replayed,
unknown; compared in constant time. THE LIMITS, each number on its edge
(N and N+1) and its window's edge: 5 starts of an address an hour,
every purpose in one count, the address in any case; 20 of an IP; 5
distinct addresses of a link's key a day; the honest Retry-After. THE
LOCK: 3 deaths within an hour lock the address an hour from the third,
silently. THE RACES, on real sessions: two checks of one attempt, starts
of one address over its limit, and the order of the start's locks. THE
PURGE, behind its own gate. THE TABLE's CHECKs, each with its pair. THE
SECRETS: no code, pepper, IP, attempt in a row or a repr.

Mutations (one run): the code in the clear (M1), the HMAC without the
pepper (M2), the check without its lock (M3), no count of a wrong code
(M4), six wrong codes to die (M5), `==` for compare_digest (M6), no term
(M7), a count by purpose (M8), the address limit at 6 (M9), the IP limit
without an IP (M10), a link's addresses not distinct (M11), a loud lock
(M12), a sliding lock (M13), a constant Retry-After (M14), no advisory
lock (M15), the IP's lock first (M16), the address kept when taken
(M17), the IP in the clear (M18), no lower case (M19), the address
stored in lower case (M20), the purge by expires_at or not run (M21),
the code in the repr (M22), each CHECK (M24), `remaining` before the
count (M25), the label read after its erasure (M26), a link's key in the
clear (M27) -- each red here.
"""

import ast
import asyncio
import hashlib
import hmac
import re
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from app import worker
from app.core.config import settings
from app.core.database import get_session_factory
from app.login import codes
from app.login.codes import (
    CODE_KEEP,
    CodeAccepted,
    CodeRefused,
    CodeStarted,
    CodeWrong,
    Purpose,
    RateLimited,
    Surface,
    check_code,
    purge_login_codes,
    start_code,
)
from app.login.models import LoginCode

# Values the test looks for, assembled at run time (§0 §10).
_PEPPER = "unit" + "-a2-" + "pepper-mark"
_ADDRESS = "Anna.K@Example.COM"
_IP = "203.0.113.7"
_LABEL = "Telegram @unit" + "-a2-label"
_LINK_KEY = "unit" + "-a2-link-key"


@pytest.fixture(autouse=True)
def pepper(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "login_code_pepper", _PEPPER)


def _hmac(domain: str, value: str, pepper: str = _PEPPER) -> str:
    message = f"{domain}\0{value}".encode()
    return hmac.new(pepper.encode(), message, hashlib.sha256).hexdigest()


def _sha(attempt: str) -> str:
    return hashlib.sha256(attempt.encode()).hexdigest()


async def _start(
    address: str = _ADDRESS, purpose: Purpose = Purpose.SIGN_IN, **given: Any,
) -> CodeStarted | RateLimited:
    given.setdefault("surface", Surface.PRODUCT)
    return await start_code(purpose=purpose, address=address, **given)


async def _started(address: str = _ADDRESS, **given: Any) -> CodeStarted:
    started = await _start(address, **given)
    assert isinstance(started, CodeStarted), started
    return started


async def _link(address: str, key: str = _LINK_KEY) -> CodeStarted | RateLimited:
    return await _start(
        address, Purpose.LINK, link_label=_LABEL, link_key=key,
    )


async def _check(attempt: str, code: str) -> CodeAccepted | CodeWrong | CodeRefused:
    """The product's check, as its starts here."""
    return await check_code(attempt, code, surface=Surface.PRODUCT)


async def _row(attempt: str) -> LoginCode | None:
    async with get_session_factory()() as session:
        return await session.get(LoginCode, _sha(attempt))


async def _rows() -> list[LoginCode]:
    async with get_session_factory()() as session:
        return list((await session.execute(select(LoginCode))).scalars())


async def _age(attempt: str, ago: timedelta) -> None:
    """The attempt as if started `ago` earlier: every time moved."""
    async with get_session_factory()() as session:
        await session.execute(
            text(
                "UPDATE login_codes SET "
                "created_at = created_at - CAST(:ago AS interval), "
                "expires_at = expires_at - CAST(:ago AS interval), "
                "taken_at = taken_at - CAST(:ago AS interval), "
                "exhausted_at = exhausted_at - CAST(:ago AS interval) "
                "WHERE attempt_hash = :h"
            ),
            {"ago": ago, "h": _sha(attempt)},
        )
        await session.commit()


def _wrong(code: str | None) -> str:
    assert code is not None
    return f"{(int(code) + 1) % 10**6:06d}"


async def _dead(address: str = _ADDRESS) -> CodeStarted:
    """An attempt killed by five wrong codes."""
    started = await _started(address)
    for _ in range(5):
        await _check(started.attempt, _wrong(started.code or "000000"))
    row = await _row(started.attempt)
    assert row is not None and row.exhausted_at is not None
    return started


# =============================================================================
# item 1 -- the start and the row
# =============================================================================


class TestTheStart:
    async def test_the_row_is_fingerprints_and_the_address(self) -> None:
        started = await _started(client_ip=_IP)
        assert re.fullmatch(r"[A-Za-z0-9_-]{43}", started.attempt)
        assert started.code is not None and re.fullmatch(r"\d{6}", started.code)
        row = await _row(started.attempt)
        assert row is not None  # committed: another session sees it
        assert row.purpose == "sign_in"
        assert row.address == _ADDRESS  # as entered: the letter goes there
        assert row.address_key == _hmac("address:product", _ADDRESS.lower())
        assert row.code_hash == _hmac(
            "code", f"{_sha(started.attempt)}\0{started.code}",
        )
        assert row.ip_key == _hmac("ip:product", _IP)
        assert (row.link_key_hash, row.link_label) == (None, None)
        assert row.failures == 0
        assert row.expires_at - row.created_at == timedelta(minutes=10)
        assert row.expires_at == started.expires_at
        assert (row.taken_at, row.exhausted_at) == (None, None)

    async def test_nothing_secret_is_in_the_row(self) -> None:
        """The code, the pepper, the IP, the attempt and a link's key are
        in no column -- the pair: the address is, as entered."""
        started = await _started(
            _ADDRESS, purpose=Purpose.LINK, link_label=_LABEL,
            link_key=_LINK_KEY, client_ip=_IP,
        )
        async with get_session_factory()() as session:
            dump = str((await session.execute(text(
                "SELECT row_to_json(c)::text FROM login_codes c"
            ))).scalar_one())
        assert _ADDRESS in dump and _LABEL in dump  # the pair
        for secret in (started.code, _PEPPER, _IP, started.attempt, _LINK_KEY):
            assert secret is not None and secret not in dump

    async def test_a_link_keeps_its_label_and_its_key_keyed(self) -> None:
        started = await _link(_ADDRESS)
        assert isinstance(started, CodeStarted)
        row = await _row(started.attempt)
        assert row is not None
        assert row.link_label == _LABEL
        assert row.link_key_hash == _hmac("link", _LINK_KEY)

    async def test_the_codes_are_random_six_digits(self) -> None:
        found = {
            (await _started(f"u{n}@example.org")).code for n in range(12)
        }
        assert all(c is not None and re.fullmatch(r"\d{6}", c) for c in found)
        assert len(found) > 1

    async def test_an_ip_in_any_spelling_is_one_key(self) -> None:
        """Was keyed by the whole IPv6 address ("2001:db8::1"): right as a
        spelling rule, and since R-1 the key of an IPv6 address is its
        /64 (review 4.2) -- one key for both spellings still, and for the
        neighbour in the same /64 too."""
        one = await _started("a@example.org", client_ip="2001:DB8::1")
        other = await _started("b@example.org", client_ip="2001:db8:0:0::2")
        first, second = await _row(one.attempt), await _row(other.attempt)
        assert first is not None and second is not None
        assert first.ip_key == second.ip_key == _hmac("ip:product", "2001:db8::/64")


# =============================================================================
# item 2 -- the check
# =============================================================================


class TestTheCheck:
    async def test_the_right_code_is_accepted_once(self) -> None:
        started = await _started()
        accepted = await _check(started.attempt, started.code or "")
        assert isinstance(accepted, CodeAccepted)
        assert accepted.purpose is Purpose.SIGN_IN
        assert accepted.address == _ADDRESS
        assert accepted.subject == _ADDRESS.lower()
        assert accepted.link_label is None
        row = await _row(started.attempt)
        assert row is not None
        assert accepted.verified_at == row.taken_at
        # Erased in the row; the attempt stays its day, taken.
        assert (row.address, row.code_hash, row.link_label) == (None, None, None)
        assert await _check(started.attempt, started.code or "") is (
            CodeRefused.REPLAYED
        )

    async def test_a_link_gives_its_label_back(self) -> None:
        started = await _link(_ADDRESS)
        assert isinstance(started, CodeStarted)
        accepted = await _check(started.attempt, started.code or "")
        assert isinstance(accepted, CodeAccepted)
        assert (accepted.purpose, accepted.link_label) == (Purpose.LINK, _LABEL)
        assert accepted.address == _ADDRESS
        row = await _row(started.attempt)
        assert row is not None and row.link_label is None
        assert row.link_key_hash == _hmac("link", _LINK_KEY)  # its day

    async def test_wrong_codes_count_down_and_the_fifth_kills(self) -> None:
        started = await _started()
        wrong = _wrong(started.code)
        outcomes = [await _check(started.attempt, wrong) for _ in range(5)]
        assert outcomes == [
            CodeWrong(4), CodeWrong(3), CodeWrong(2), CodeWrong(1),
            CodeRefused.EXHAUSTED,
        ]
        row = await _row(started.attempt)
        assert row is not None
        assert row.failures == 5 and row.exhausted_at is not None
        assert (row.address, row.code_hash, row.link_label) == (None, None, None)
        # Dead: the right code too, and again.
        assert await _check(started.attempt, started.code or "") is (
            CodeRefused.EXHAUSTED
        )

    async def test_four_wrong_and_the_right_one(self) -> None:
        """SHORTFALL: one short of death, the attempt lives."""
        started = await _started()
        for _ in range(4):
            await _check(started.attempt, _wrong(started.code))
        assert isinstance(
            await _check(started.attempt, started.code or ""), CodeAccepted,
        )

    @pytest.mark.parametrize("ago", [
        timedelta(minutes=10, seconds=1), timedelta(hours=23, minutes=59),
    ], ids=["just-past", "a-day-less-a-minute"])
    async def test_past_its_term_is_expired_and_not_written(
        self, ago: timedelta,
    ) -> None:
        started = await _started()
        await _age(started.attempt, ago)
        assert await _check(started.attempt, started.code or "") is (
            CodeRefused.EXPIRED
        )
        assert await _check(started.attempt, _wrong(started.code)) is (
            CodeRefused.EXPIRED
        )
        row = await _row(started.attempt)
        assert row is not None
        assert (row.failures, row.taken_at, row.address) == (0, None, _ADDRESS)

    async def test_within_its_term(self) -> None:
        started = await _started()
        await _age(started.attempt, timedelta(minutes=9, seconds=59))
        assert isinstance(
            await _check(started.attempt, started.code or ""), CodeAccepted,
        )

    async def test_taken_or_dead_first_then_the_term(self) -> None:
        taken = await _started("a@example.org")
        await _check(taken.attempt, taken.code or "")
        dead = await _dead("b@example.org")
        for started in (taken, dead):
            await _age(started.attempt, timedelta(hours=1))
        assert await _check(taken.attempt, "000000") is CodeRefused.REPLAYED
        assert await _check(dead.attempt, "000000") is CodeRefused.EXHAUSTED

    async def test_unknown(self) -> None:
        """EMPTY: no row at all; never given beside another; older than a
        day, not yet purged."""
        assert await _check("x" * 43, "123456") is CodeRefused.UNKNOWN
        old = await _started()
        assert await _check("y" * 43, "123456") is CodeRefused.UNKNOWN
        await _age(old.attempt, CODE_KEEP + timedelta(minutes=1))
        assert await _row(old.attempt) is not None  # the pair: still there
        assert await _check(old.attempt, old.code or "") is (
            CodeRefused.UNKNOWN
        )

    async def test_another_pepper_does_not_know_the_code(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The code's HMAC is keyed: the right code under another pepper
        is a wrong one."""
        started = await _started()
        monkeypatch.setattr(settings, "login_code_pepper", _PEPPER + "-other")
        assert await _check(started.attempt, started.code or "") == (
            CodeWrong(4)
        )

    async def test_compared_in_constant_time(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The comparison is hmac.compare_digest's, of the two HMACs."""
        seen: list[tuple[str, str]] = []
        real = hmac.compare_digest

        def spy(a: Any, b: Any) -> bool:
            seen.append((a, b))
            return real(a, b)

        monkeypatch.setattr(codes.hmac, "compare_digest", spy)
        started = await _started()
        await _check(started.attempt, _wrong(started.code))
        await _check(started.attempt, started.code or "")
        row_hash = _hmac("code", f"{_sha(started.attempt)}\0{started.code}")
        assert len(seen) == 2
        assert seen[1] == (row_hash, row_hash)
        assert seen[0][1] == row_hash != seen[0][0]


# =============================================================================
# item 2 -- the race of two checks
# =============================================================================

_CHECKS_WAITING = text(
    "SELECT count(*) FROM pg_stat_activity "
    "WHERE datname = current_database() AND pid <> :holder "
    "AND wait_event_type = 'Lock' AND query LIKE '%login_codes%'"
)


async def _until_waiting(
    statement: Any, holder: int, tasks: list[asyncio.Task[Any]],
) -> None:
    """Until every task waits on a lock -- by pg_stat_activity, never by
    a sleep's length; a task that ends first fails the test."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 10.0
    while True:
        async with get_session_factory()() as session:
            waiting = await session.scalar(statement, {"holder": holder})
        if waiting == len(tasks):
            return
        done = [t.result() for t in tasks if t.done()]
        assert not done, f"a task ended without waiting: {done!r}"
        assert loop.time() < deadline, f"{waiting} of {len(tasks)} wait"
        await asyncio.sleep(0.02)


@pytest.fixture
async def holder() -> AsyncIterator[Any]:
    async with get_session_factory()() as session:
        yield session
        await session.rollback()


async def _held_checks(
    holder: Any, started: CodeStarted, given: list[str],
) -> list[Any]:
    pid = await holder.scalar(text("SELECT pg_backend_pid()"))
    await holder.execute(
        text(
            "SELECT 1 FROM login_codes WHERE attempt_hash = :h "
            "FOR NO KEY UPDATE"
        ),
        {"h": _sha(started.attempt)},
    )
    tasks = [
        asyncio.create_task(_check(started.attempt, code)) for code in given
    ]
    await _until_waiting(_CHECKS_WAITING, pid, tasks)
    await holder.rollback()
    return list(await asyncio.gather(*tasks))


class TestTheRaceOfChecks:
    async def test_of_two_right_codes_one_is_accepted(self, holder: Any) -> None:
        started = await _started()
        code = started.code or ""
        results = await _held_checks(holder, started, [code, code])
        assert sorted(type(r).__name__ for r in results) == [
            "CodeAccepted", "CodeRefused",
        ]
        assert CodeRefused.REPLAYED in results

    async def test_no_wrong_code_is_lost(self, holder: Any) -> None:
        """Three wrong before, two at once: both counted -- one leaves
        one, the other kills."""
        started = await _started()
        wrong = _wrong(started.code)
        for _ in range(3):
            await _check(started.attempt, wrong)
        results = await _held_checks(holder, started, [wrong, wrong])
        assert sorted(results, key=str) == sorted(
            [CodeWrong(1), CodeRefused.EXHAUSTED], key=str,
        )
        row = await _row(started.attempt)
        assert row is not None and row.failures == 5

    async def test_a_right_and_a_wrong_at_once(self, holder: Any) -> None:
        """The invariant, whoever wins: one success; the wrong one counted
        when it came first, replayed when it came after."""
        started = await _started()
        results = await _held_checks(
            holder, started, [started.code or "", _wrong(started.code)],
        )
        accepted, other = results
        assert isinstance(accepted, CodeAccepted)
        row = await _row(started.attempt)
        assert row is not None
        if other == CodeWrong(4):
            assert row.failures == 1
        else:
            assert other is CodeRefused.REPLAYED and row.failures == 0


# =============================================================================
# item 3 -- the limits
# =============================================================================


async def _starts_aged(address: str, minutes: list[int], **given: Any) -> None:
    """One start of `address` per entry, each as if `minutes` ago."""
    for ago in minutes:
        started = await _started(address, **given)
        await _age(started.attempt, timedelta(minutes=ago))


class TestTheAddressLimit:
    async def test_five_an_hour_and_the_sixth_waits_honestly(self) -> None:
        await _starts_aged(_ADDRESS, [50, 40, 30, 20, 10])
        refused = await _start()
        # The fifth newest, 50 minutes old, leaves in 600 seconds.
        assert refused == RateLimited(retry_after=600)
        assert len(await _rows()) == 5  # a refused start writes nothing

    async def test_four_then_the_fifth_is_taken(self) -> None:
        await _starts_aged(_ADDRESS, [40, 30, 20, 10])
        assert isinstance(await _start(), CodeStarted)
        assert isinstance(await _start(), RateLimited)

    async def test_an_hour_old_start_is_out_of_the_window(self) -> None:
        await _starts_aged(_ADDRESS, [61, 40, 30, 20, 10])
        assert isinstance(await _start(), CodeStarted)

    async def test_every_purpose_and_case_in_one_count(self) -> None:
        await _started("anna@example.com")
        await _started("ANNA@example.com", purpose=Purpose.VERIFY)
        await _started("Anna@Example.com", purpose=Purpose.RESET)
        await _started("anna@EXAMPLE.COM", purpose=Purpose.SIGN_IN)
        assert isinstance(await _link("anna@example.COM"), CodeStarted)
        assert isinstance(
            await _start("aNNa@example.com", Purpose.VERIFY), RateLimited,
        )
        # The pair: another address is not counted.
        assert isinstance(await _start("bob@example.com"), CodeStarted)

    async def test_a_refused_start_does_not_move_the_wait(self) -> None:
        await _starts_aged(_ADDRESS, [50, 40, 30, 20, 10])
        assert await _start() == RateLimited(retry_after=600)
        assert await _start() == RateLimited(retry_after=600)


class TestTheIpLimit:
    async def test_twenty_an_hour_from_one_ip(self) -> None:
        for n in range(19):
            await _started(f"u{n}@example.org", client_ip=_IP)
        assert isinstance(
            await _start("u19@example.org", client_ip=_IP), CodeStarted,
        )
        refused = await _start("u20@example.org", client_ip=_IP)
        assert isinstance(refused, RateLimited)
        assert 3590 < refused.retry_after <= 3600
        # The pair: another IP, and no IP at all, are not counted.
        assert isinstance(
            await _start("u21@example.org", client_ip="198.51.100.1"),
            CodeStarted,
        )
        assert isinstance(await _start("u22@example.org"), CodeStarted)

    async def test_without_an_ip_no_ip_limit(self) -> None:
        for n in range(25):
            assert isinstance(await _start(f"u{n}@example.org"), CodeStarted)


class TestTheLinkLimit:
    async def test_five_distinct_addresses_a_day(self) -> None:
        for n, ago in enumerate([600, 300, 120, 60, 30]):
            started = await _link(f"u{n}@example.org")
            assert isinstance(started, CodeStarted)
            await _age(started.attempt, timedelta(minutes=ago))
        refused = await _link("u5@example.org")
        # The fifth newest address, 600 minutes old, leaves in 14 hours.
        assert refused == RateLimited(retry_after=14 * 3600)
        # An address the key had is no new one; another key is not counted.
        assert isinstance(await _link("U0@example.org"), CodeStarted)
        assert isinstance(await _link("u5@example.org", "other-key"), CodeStarted)

    async def test_one_address_many_times_is_one(self) -> None:
        for _ in range(3):
            assert isinstance(await _link("same@example.org"), CodeStarted)
        for n in range(4):
            assert isinstance(await _link(f"u{n}@example.org"), CodeStarted)
        assert isinstance(await _link("u4@example.org"), RateLimited)

    async def test_a_day_old_address_is_out_of_the_window(self) -> None:
        for n in range(5):
            started = await _link(f"u{n}@example.org")
            assert isinstance(started, CodeStarted)
            if n == 0:
                await _age(started.attempt, CODE_KEEP + timedelta(minutes=1))
        assert isinstance(await _link("u5@example.org"), CodeStarted)

    async def test_the_longest_wait_of_two_limits(self) -> None:
        """The address over its limit (600 s) and the key over its own (14
        h): the start waits for both."""
        for n, ago in enumerate([600, 300, 120, 60, 30]):
            started = await _link(f"u{n}@example.org")
            assert isinstance(started, CodeStarted)
            await _age(started.attempt, timedelta(minutes=ago))
        await _starts_aged("u5@example.org", [50, 40, 30, 20, 10])
        assert await _link("u5@example.org") == RateLimited(retry_after=14 * 3600)


class TestTheLock:
    async def test_two_deaths_do_not_lock_three_do(self) -> None:
        await _dead()
        await _dead()
        assert (await _started()).code is not None
        await _dead()
        silent = await _started()
        # Answered as any other, the row written; no code to send.
        assert silent.code is None
        row = await _row(silent.attempt)
        assert row is not None and row.code_hash is not None
        # A check of it is a wrong code like any other.
        assert await _check(silent.attempt, "123456") == CodeWrong(4)

    async def test_the_lock_counts_every_purpose_and_case(self) -> None:
        for address in ("anna@example.com", "ANNA@example.com"):
            await _dead(address)
        started = await _started("Anna@Example.com", purpose=Purpose.RESET)
        for _ in range(5):
            await _check(started.attempt, _wrong(started.code))
        assert (await _started("anna@example.com", purpose=Purpose.VERIFY)).code is None

    async def test_the_lock_lasts_an_hour_from_the_third_death(self) -> None:
        """Deaths 110, 80 and 59 minutes ago: three within an hour, the
        third within the hour -- locked, though one death alone is in
        the last hour."""
        for ago in (110, 80, 59):
            dead = await _dead()
            await _age(dead.attempt, timedelta(minutes=ago))
        assert (await _started()).code is None

    async def test_an_hour_after_the_third_it_is_open(self) -> None:
        for ago in (130, 100, 61):
            dead = await _dead()
            await _age(dead.attempt, timedelta(minutes=ago))
        assert (await _started()).code is not None

    async def test_three_deaths_not_within_an_hour(self) -> None:
        for ago in (125, 50, 30):
            dead = await _dead()
            await _age(dead.attempt, timedelta(minutes=ago))
        assert (await _started()).code is not None

    async def test_locked_and_over_the_limit_is_refused_as_any(self) -> None:
        for _ in range(3):
            await _dead()
        await _starts_aged(_ADDRESS, [3, 2])
        assert isinstance(await _start(), RateLimited)


# =============================================================================
# item 3 -- the race of starts, and the order of their locks
# =============================================================================

_STARTS_WAITING = text(
    "SELECT count(*) FROM pg_stat_activity "
    "WHERE datname = current_database() AND pid <> :holder "
    "AND wait_event_type = 'Lock' AND wait_event = 'advisory'"
)


def _lock_id(key: str) -> int:
    return int.from_bytes(bytes.fromhex(key[:16]), "big", signed=True)


class TestTheRaceOfStarts:
    async def test_starts_at_once_never_pass_the_limit(self, holder: Any) -> None:
        await _starts_aged(_ADDRESS, [4, 3, 2, 1])
        pid = await holder.scalar(text("SELECT pg_backend_pid()"))
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(:id)"),
            {"id": _lock_id(_hmac("address:product", _ADDRESS.lower()))},
        )
        tasks = [asyncio.create_task(_start()) for _ in range(3)]
        await _until_waiting(_STARTS_WAITING, pid, tasks)
        await holder.rollback()
        results = await asyncio.gather(*tasks)
        assert sorted(type(r).__name__ for r in results) == [
            "CodeStarted", "RateLimited", "RateLimited",
        ]
        assert len(await _rows()) == 5

    async def test_the_address_is_locked_before_the_ip(self, holder: Any) -> None:
        """A start held on its IP holds its address already: the order of
        the module's header. The pair: a lock nobody holds is free."""
        address_lock = _lock_id(_hmac("address:product", _ADDRESS.lower()))
        pid = await holder.scalar(text("SELECT pg_backend_pid()"))
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(:id)"),
            {"id": _lock_id(_hmac("ip:product", _IP))},
        )
        task = asyncio.create_task(_start(client_ip=_IP))
        await _until_waiting(_STARTS_WAITING, pid, [task])
        async with get_session_factory()() as probe:
            taken = await probe.scalar(
                text("SELECT pg_try_advisory_xact_lock(:id)"),
                {"id": address_lock},
            )
            free = await probe.scalar(
                text("SELECT pg_try_advisory_xact_lock(:id)"),
                {"id": _lock_id(_hmac("address:product", "nobody@example.org"))},
            )
            await probe.rollback()
        await holder.rollback()
        assert isinstance(await task, CodeStarted)
        assert (taken, free) == (False, True)


# =============================================================================
# item 1 -- the purge
# =============================================================================


@pytest.fixture
def gates() -> Iterator[None]:
    worker.reset_login_code_purge_gate()
    worker.reset_login_purge_gate()
    worker.reset_retention_gate()
    worker.reset_auto_close_gate()
    yield
    worker.reset_login_code_purge_gate()


@pytest.mark.usefixtures("gates")
class TestThePurge:
    async def test_older_than_a_day_go_younger_stay(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """With the notification retention off and `login_email` off --
        the pass is its own."""
        monkeypatch.setattr(settings, "notification_retention_days", 0)
        assert settings.login_email_enabled == "false"
        old = await _started("a@example.org")
        day_less = await _started("b@example.org")
        fresh = await _started("c@example.org")
        await _age(old.attempt, CODE_KEEP + timedelta(minutes=1))
        await _age(day_less.attempt, CODE_KEEP - timedelta(minutes=1))
        await worker.run_maintenance_pass()
        assert {row.attempt_hash for row in await _rows()} == {
            _sha(day_less.attempt), _sha(fresh.attempt),
        }

    async def test_an_expired_attempt_is_kept_its_day(self) -> None:
        started = await _started()
        await _age(started.attempt, timedelta(hours=1))
        await worker.run_maintenance_pass()
        assert len(await _rows()) == 1

    async def test_its_own_gate(self) -> None:
        await worker.run_maintenance_pass()
        started = await _started()
        await _age(started.attempt, CODE_KEEP + timedelta(minutes=1))
        await worker.run_maintenance_pass()
        assert len(await _rows()) == 1
        worker.reset_login_code_purge_gate()
        await worker.run_maintenance_pass()
        assert await _rows() == []

    async def test_the_function_counts(self) -> None:
        started = await _started()
        await _age(started.attempt, CODE_KEEP + timedelta(minutes=1))
        assert await purge_login_codes() == 1
        assert await purge_login_codes() == 0


# =============================================================================
# item 4 -- the secrets
# =============================================================================


class TestTheSecrets:
    def test_the_results_keep_them_out_of_their_repr(self) -> None:
        started = CodeStarted(
            attempt="unit-attempt-mark", expires_at=None,  # type: ignore[arg-type]
            code="unit-code-mark",
        )
        accepted = CodeAccepted(
            purpose=Purpose.LINK, subject="unit-subject-mark",
            address="unit-address-mark", link_label="unit-label-mark",
            verified_at=None,  # type: ignore[arg-type]
        )
        assert "mark" not in repr(started)
        assert "mark" not in repr(accepted)
        assert "LINK" in repr(accepted) or "link" in repr(accepted)  # the pair

    def test_the_module_logs_nothing(self) -> None:
        """No logger, no print in app/login/codes.py: nothing it holds can
        reach a log from it. The pair: the walk reads names."""
        tree = ast.parse(Path(codes.__file__).read_text(encoding="utf-8"))
        names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
        assert "settings" in names
        assert not names & {"logger", "logging", "structlog", "print"}


# =============================================================================
# the table's CHECKs (migration 0043), each with its pair
# =============================================================================

_HEX = "a" * 64
_INSERT = text(
    "INSERT INTO login_codes (attempt_hash, purpose, address, address_key, "
    "link_label, link_key_hash, ip_key, code_hash, failures, created_at, "
    "expires_at, taken_at, exhausted_at, surface) VALUES (:attempt_hash, :purpose, "
    ":address, :address_key, :link_label, :link_key_hash, :ip_key, "
    ":code_hash, :failures, now(), now() + interval '10 minutes', "
    "CASE WHEN :taken THEN now() END, CASE WHEN :dead THEN now() END, :surface)"
)
_OPEN = {
    "attempt_hash": _HEX, "purpose": "sign_in", "address": "a@example.org",
    "address_key": _HEX, "link_label": None, "link_key_hash": None,
    "ip_key": None, "code_hash": _HEX, "failures": 0, "taken": False,
    "dead": False, "surface": "product",
}
_CLOSED = {"address": None, "code_hash": None}
_LINK = {"purpose": "link", "link_label": "x", "link_key_hash": _HEX}


class TestTheChecks:
    @pytest.mark.parametrize(("change", "check"), [
        ({"purpose": "other"}, "purpose"),
        ({"surface": "other"}, "surface"),
        ({"surface": ""}, "surface"),
        ({"attempt_hash": "A" * 64}, "attempt_hash"),
        ({"attempt_hash": "unit-attempt-in-the-clear-" + "x" * 17}, "attempt_hash"),
        ({"address_key": "a@example.org"}, "address_key"),
        ({**_LINK, "link_key_hash": "unit-link-key"}, "link_key_hash"),
        ({"ip_key": "203.0.113.7"}, "ip_key"),
        ({"code_hash": "123456"}, "code_hash"),
        ({"purpose": "link", "link_label": "x"}, "link"),
        ({"link_key_hash": _HEX}, "link"),
        ({"purpose": "link", "link_key_hash": _HEX}, "label"),
        ({"link_label": "x"}, "label"),
        ({**_LINK, **_CLOSED, "taken": True}, "label"),
        ({"taken": True}, "open"),
        ({"code_hash": None, "address": None}, "open"),
        ({"address": None}, "address"),
        ({**_CLOSED, "taken": True, "address": "a@example.org"}, "address"),
        ({"failures": 6, **_CLOSED, "dead": True}, "failures"),
        ({"failures": -1}, "failures"),
        ({"failures": 5}, "failures"),
        ({"failures": 3, **_CLOSED, "dead": True}, "failures"),
        ({"failures": 5, **_CLOSED, "dead": True, "taken": True}, "one_end"),
    ])
    async def test_refused(self, change: dict[str, Any], check: str) -> None:
        async with get_session_factory()() as session:
            with pytest.raises(IntegrityError) as caught:
                await session.execute(_INSERT, {**_OPEN, **change})
        cause: Any = caught.value.orig.__cause__  # type: ignore[union-attr]
        assert cause.constraint_name == f"ck_login_codes_{check}"

    async def test_no_row_without_a_surface(self) -> None:
        """The NULL twin of ck_login_codes_surface, which a NULL passes:
        the column takes none."""
        async with get_session_factory()() as session:
            with pytest.raises(IntegrityError) as caught:
                await session.execute(_INSERT, {**_OPEN, "surface": None})
        cause: Any = caught.value.orig.__cause__  # type: ignore[union-attr]
        assert cause.column_name == "surface"

    @pytest.mark.parametrize("change", [
        {},
        {"surface": "door"},
        {"ip_key": _HEX},
        _LINK,
        {**_CLOSED, "taken": True},
        {**_LINK, **_CLOSED, "link_label": None, "taken": True},
        {**_CLOSED, "failures": 5, "dead": True},
        {"failures": 4},
    ], ids=["open", "door", "ip", "link-open", "taken", "link-taken", "dead", "four"])
    async def test_the_pair_accepted(self, change: dict[str, Any]) -> None:
        """The NULL twins among them: no IP, no link's key, no code once
        closed, no label once a link is closed."""
        async with get_session_factory()() as session:
            await session.execute(_INSERT, {**_OPEN, **change})
            await session.rollback()
