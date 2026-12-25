"""R-A: the e-mail sign-in's limits by surface, the lock not fed by its own
attempts, the key of one mailbox whatever its spelling (app/login/codes.py).

The door's own route is driven over HTTP in tests/test_oauth_signin.py
(TestTheDoorDoesNotLockTheProduct) and the product's in
tests/test_api_login_email.py (test_the_product_starts_on_its_surface);
here the functions, as both call them.

Mutations (one run, each red here):
  S1 the address's key without its surface        -> TestTheSurfaces
  S2 an attempt under the lock feeds it (no mark) -> TestTheLockIsNotFed
  S3 a mark left out of the deaths counted (e)    -> TestTheLockIsNotFed
  S4 the key of normalized(), not of the folding  -> TestOneMailbox
  S5 the IP's key without its surface             -> TestTheSurfaces
  S6 every attempt marked, the lock or not        -> TestTheLockIsNotFed
R-I (review 4.6, the second round, N5):
  I3 a domain idna refuses keyed by lower() alone  -> TestOneMailbox
  I4 a trailing dot not cut                        -> TestOneMailbox
  I5 UTS-46's dots not made `.` where idna refuses -> TestOneMailbox
"""

import pytest
from sqlalchemy import func, select, text

from app.core.database import get_session_factory
from app.login import codes
from app.login.codes import (
    ADDRESS_STARTS,
    CodeAccepted,
    CodeRefused,
    CodeStarted,
    Purpose,
    RateLimited,
    Surface,
    check_code,
    normalized,
    purge_login_codes,
    start_code,
)
from app.login.models import LoginCode, LoginCodeLockedStart
from tests.test_login_codes import _PEPPER, _hmac, _sha, pepper  # noqa: F401

_VICTIM = "victim@example.org"


async def _start(
    surface: Surface, address: str = _VICTIM, **given: object,
) -> CodeStarted | RateLimited:
    return await start_code(
        surface=surface, purpose=Purpose.SIGN_IN, address=address,
        **given,  # type: ignore[arg-type]
    )


async def _started(surface: Surface, address: str = _VICTIM) -> CodeStarted:
    started = await _start(surface, address)
    assert isinstance(started, CodeStarted), started
    return started


async def _kill(started: CodeStarted, surface: Surface) -> None:
    for _ in range(5):
        wrong = "000000" if started.code != "000000" else "111111"
        await check_code(started.attempt, wrong, surface=surface)


async def _killed(surface: Surface, address: str = _VICTIM) -> CodeStarted:
    started = await _started(surface, address)
    await _kill(started, surface)
    return started


async def _shift(minutes: int) -> None:
    """Every row of the table as if it happened `minutes` earlier."""
    async with get_session_factory()() as session:
        await session.execute(text(
            "UPDATE login_codes SET"
            " created_at = created_at - make_interval(mins => :m),"
            " expires_at = expires_at - make_interval(mins => :m),"
            " taken_at = taken_at - make_interval(mins => :m),"
            " exhausted_at = exhausted_at - make_interval(mins => :m)"
        ), {"m": minutes})
        await session.commit()


async def _marks() -> int:
    async with get_session_factory()() as session:
        return int(await session.scalar(
            select(func.count()).select_from(LoginCodeLockedStart),
        ) or 0)


# -----------------------------------------------------------------------------
# 1 -- each surface its own
# -----------------------------------------------------------------------------


class TestTheSurfaces:
    async def test_the_door_locks_the_door_only(self) -> None:
        """S1 (review 4.6, 1.1): three attempts killed on the door lock the
        address there; the product's start of it is not silent."""
        for _ in range(3):
            await _killed(Surface.DOOR)
        assert (await _started(Surface.DOOR)).code is None
        assert (await _started(Surface.PRODUCT)).code is not None

    async def test_the_product_locks_the_product_only(self) -> None:
        for _ in range(3):
            await _killed(Surface.PRODUCT)
        assert (await _started(Surface.PRODUCT)).code is None
        assert (await _started(Surface.DOOR)).code is not None

    async def test_the_address_counts_apart(self) -> None:
        """Five starts on the door: the door's sixth waits, the product's
        first does not."""
        for _ in range(ADDRESS_STARTS):
            await _started(Surface.DOOR)
        assert isinstance(await _start(Surface.DOOR), RateLimited)
        assert isinstance(await _start(Surface.PRODUCT), CodeStarted)

    async def test_the_ip_counts_apart(self) -> None:
        """S5: twenty starts from one IP on the door, other addresses --
        the product's start from that IP is taken."""
        for n in range(codes.IP_STARTS):
            assert isinstance(await _start(
                Surface.DOOR, f"u{n}@example.org", client_ip="203.0.113.9",
            ), CodeStarted)
        assert isinstance(await _start(
            Surface.DOOR, "late@example.org", client_ip="203.0.113.9",
        ), RateLimited)
        assert isinstance(await _start(
            Surface.PRODUCT, "late@example.org", client_ip="203.0.113.9",
        ), CodeStarted)

    async def test_the_keys_are_the_surfaces(self) -> None:
        door = await _started(Surface.DOOR)
        product = await _started(Surface.PRODUCT)
        async with get_session_factory()() as session:
            keys = {
                row.attempt_hash: row.address_key
                for row in (await session.execute(select(LoginCode))).scalars()
            }
        assert keys[_sha(door.attempt)] == _hmac("address:door", _VICTIM)
        assert keys[_sha(product.attempt)] == _hmac("address:product", _VICTIM)

    async def test_an_old_key_without_a_surface_locks_nobody(self) -> None:
        """Rows of the key before R-A ("address") at the roll-out: no
        surface sees them -- three of their deaths lock nothing."""
        for _ in range(3):
            dead = await _killed(Surface.PRODUCT)
            async with get_session_factory()() as session:
                await session.execute(text(
                    "UPDATE login_codes SET address_key = :key"
                    " WHERE attempt_hash = :h"
                ), {"key": _hmac("address", _VICTIM), "h": _sha(dead.attempt)})
                await session.commit()
        assert (await _started(Surface.PRODUCT)).code is not None
        assert (await _started(Surface.DOOR)).code is not None


# -----------------------------------------------------------------------------
# 2 -- an attempt under the lock does not feed it
# -----------------------------------------------------------------------------


async def _locked_at(
    minutes_ago: tuple[int, int, int], surface: Surface = Surface.DOOR,
) -> None:
    """Three honest deaths, the last `minutes_ago[2]` minutes ago."""
    for _ in range(3):
        await _killed(surface)
    async with get_session_factory()() as session:
        hashes = [row for row in (await session.execute(
            select(LoginCode.attempt_hash).order_by(LoginCode.created_at),
        )).scalars()]
        for attempt_hash, ago in zip(hashes, minutes_ago, strict=True):
            await session.execute(text(
                "UPDATE login_codes SET"
                " created_at = created_at - make_interval(mins => :m),"
                " expires_at = expires_at - make_interval(mins => :m),"
                " exhausted_at = exhausted_at - make_interval(mins => :m)"
                " WHERE attempt_hash = :h"
            ), {"m": ago, "h": attempt_hash})
        await session.commit()


async def _planted(
    whose: Surface, address_key: str, *, ip_key: str | None = None,
    dead: bool, rows: int,
) -> None:
    """Rows of `whose` under keys of another surface's: what a door broken
    into, holding the pepper, writes."""
    async with get_session_factory()() as session:
        await session.execute(text(
            "INSERT INTO login_codes (attempt_hash, surface, purpose, address,"
            " address_key, ip_key, code_hash, failures, created_at, expires_at,"
            " exhausted_at) SELECT encode(sha256(convert_to('p' || i, 'UTF8')),"
            " 'hex'), :whose, 'sign_in', CASE WHEN :dead THEN NULL ELSE 'x@y' END,"
            " :address_key, :ip_key, CASE WHEN :dead THEN NULL ELSE repeat('a', 64)"
            " END, CASE WHEN :dead THEN 5 ELSE 0 END, now(),"
            " now() + interval '10 minutes', CASE WHEN :dead THEN now() END"
            " FROM generate_series(1, :rows) i"
        ), {
            "whose": whose.value, "dead": dead, "rows": rows,
            "address_key": address_key, "ip_key": ip_key,
        })
        await session.commit()


class TestTheCountsAreByTheColumn:
    """A surface's own rows, whatever key they carry (FIX-C1): until then a
    row counted for the surface its KEY was of, and the door's rows under
    the product's keys shut the product's sign-in. The pair of each: as many
    rows of the surface's own do count."""

    @pytest.mark.parametrize("counted", list(Surface))
    @pytest.mark.parametrize("planted", list(Surface))
    async def test_the_address(self, planted: Surface, counted: Surface) -> None:
        key = _hmac(f"address:{counted}", _VICTIM)
        await _planted(planted, key, dead=False, rows=ADDRESS_STARTS)
        answer = await _start(counted)
        assert isinstance(answer, RateLimited) is (planted is counted), answer

    @pytest.mark.parametrize("counted", list(Surface))
    @pytest.mark.parametrize("planted", list(Surface))
    async def test_the_lock(self, planted: Surface, counted: Surface) -> None:
        key = _hmac(f"address:{counted}", _VICTIM)
        await _planted(planted, key, dead=True, rows=codes.LOCK_DEATHS)
        started = await _started(counted)
        assert (started.code is None) is (planted is counted)

    async def test_the_lock_counts_no_death_of_anothers(self) -> None:
        """Any number of deaths of the door's under the product's key, and
        one honest of the product's after them: no lock -- the deaths
        counted up to one are the surface's own too."""
        await _planted(
            Surface.DOOR, _hmac("address:product", _VICTIM), dead=True, rows=4,
        )
        await _killed(Surface.PRODUCT)
        assert (await _started(Surface.PRODUCT)).code is not None

    @pytest.mark.parametrize("planted", list(Surface))
    async def test_no_death_of_anothers_prolongs_the_lock(
        self, planted: Surface,
    ) -> None:
        """Three deaths of the product's 70 to 62 minutes ago -- their lock
        is over --, and one 50 minutes ago under the key: the door's, no
        lock; the pair, the product's own, a lock of an hour from it."""
        await _locked_at((70, 65, 62), Surface.PRODUCT)
        await _planted(
            planted, _hmac("address:product", _VICTIM), dead=True, rows=1,
        )
        async with get_session_factory()() as session:
            await session.execute(text(
                "UPDATE login_codes SET exhausted_at = now() - interval '50 minutes'"
                " WHERE exhausted_at = created_at"
            ))
            await session.commit()
        started = await _started(Surface.PRODUCT)
        assert (started.code is None) is (planted is Surface.PRODUCT)

    @pytest.mark.parametrize("counted", list(Surface))
    @pytest.mark.parametrize("planted", list(Surface))
    async def test_the_ip(self, planted: Surface, counted: Surface) -> None:
        await _planted(
            planted, "b" * 64, dead=False, rows=codes.IP_STARTS,
            ip_key=_hmac(f"ip:{counted}", "203.0.113.9"),
        )
        answer = await _start(counted, client_ip="203.0.113.9")
        assert isinstance(answer, RateLimited) is (planted is counted), answer


class TestAnAttemptIsItsSurfaces:
    @pytest.mark.parametrize("whose", list(Surface))
    async def test_the_other_surface_does_not_know_it(self, whose: Surface) -> None:
        """FIX-A. The right code of an attempt, asked on the other surface:
        unknown, and nothing of the row is written -- a wrong one is not
        counted either; on its own, taken. Before 0066 either check took
        either's row: a row the door wrote signed in at the product."""
        other = Surface.DOOR if whose is Surface.PRODUCT else Surface.PRODUCT
        started = await _started(whose)
        code = str(started.code)
        for tried in (code, "000000" if code != "000000" else "111111"):
            assert await check_code(started.attempt, tried, surface=other) is (
                CodeRefused.UNKNOWN
            )
        async with get_session_factory()() as session:
            row = await session.get(LoginCode, _sha(started.attempt))
        assert row is not None and row.surface == whose.value
        assert (row.failures, row.taken_at, row.address) == (0, None, _VICTIM)
        taken = await check_code(started.attempt, code, surface=whose)
        assert isinstance(taken, CodeAccepted) and taken.address == _VICTIM


class TestTheLockIsNotFed:
    async def test_deaths_under_the_lock_do_not_extend_it(self) -> None:
        """S2 (review 4.6, 1.1): locked 20 minutes more; two attempts
        started under the lock die now (the address's limit takes no more
        in the hour) -- marked, and an hour after the third honest death
        the lock is over."""
        await _locked_at((50, 45, 40))
        for _ in range(2):
            silent = await _started(Surface.DOOR)
            assert silent.code is None
            await _kill(silent, Surface.DOOR)
        assert await _marks() == 2
        await _shift(25)
        assert (await _started(Surface.DOOR)).code is not None

    async def test_a_marked_death_is_not_counted_after_the_lock(self) -> None:
        """S3: after the lock, one honest death beside two marked deaths
        within the hour makes no new lock."""
        await _locked_at((50, 45, 40))
        for _ in range(2):
            await _kill(await _started(Surface.DOOR), Surface.DOOR)
        await _shift(25)
        await _killed(Surface.DOOR)
        assert (await _started(Surface.DOOR)).code is not None

    async def test_an_honest_attempt_dying_under_the_lock_counts(self) -> None:
        """S6, the pair: an attempt started BEFORE the lock and killed
        under it is no mark -- it counts, and the lock lasts an hour from
        its death."""
        honest = await _started(Surface.DOOR)
        for _ in range(3):
            await _killed(Surface.DOOR)
        await _kill(honest, Surface.DOOR)
        assert await _marks() == 0
        await _shift(59)
        assert (await _started(Surface.DOOR)).code is None

    async def test_the_mark_goes_with_its_attempt(self) -> None:
        for _ in range(3):
            await _killed(Surface.DOOR)
        await _started(Surface.DOOR)
        assert await _marks() == 1
        async with get_session_factory()() as session:
            await session.execute(text(
                "UPDATE login_codes SET created_at = created_at - interval '25 hours'"
            ))
            await session.commit()
        assert await purge_login_codes() == 4
        assert await _marks() == 0


# -----------------------------------------------------------------------------
# 3 -- one mailbox, one count
# -----------------------------------------------------------------------------

def _wide(text: str) -> str:
    """`text` in fullwidth forms (built, so no such character is written
    in this file)."""
    return "".join(chr(ord(c) + 0xFEE0) for c in text)


_SPELLINGS = [
    "user@example.com",
    "USER@Example.COM",
    "user@" + _wide("EXAMPLE") + ".com",    # a fullwidth domain
    "user@example" + chr(0x3002) + "com",   # an ideographic full stop
    "user@example" + _wide(".") + "com",    # a fullwidth full stop
    _wide("u") + "ser@example.com",         # a fullwidth local part
]
_IDNA = [
    "anna@b" + chr(0xFC) + "cher.de",       # a U-label, NFC
    "anna@bu" + chr(0x308) + "cher.de",     # a U-label, NFD
    "anna@xn--bcher-kva.de",                # the A-label
    "ANNA@B" + chr(0xDC) + "CHER.DE",
    "anna@XN--BCHER-KVA.de",
    "Anna@B" + chr(0xFC) + "cher.De",
]


class TestOneMailbox:
    @pytest.mark.parametrize("spellings", [_SPELLINGS, _IDNA], ids=["forms", "idna"])
    async def test_its_spellings_share_one_count(self, spellings: list[str]) -> None:
        """S4: five starts of one mailbox in five spellings -- the sixth,
        in another, waits."""
        assert len(set(spellings[:ADDRESS_STARTS + 1])) >= 4
        for address in spellings[:ADDRESS_STARTS]:
            assert isinstance(await _start(Surface.PRODUCT, address), CodeStarted)
        assert isinstance(
            await _start(Surface.PRODUCT, spellings[ADDRESS_STARTS]), RateLimited,
        )

    async def test_its_spellings_share_one_lock(self) -> None:
        for address in _IDNA[:3]:
            await _killed(Surface.PRODUCT, address)
        assert (await _started(Surface.PRODUCT, _IDNA[3])).code is None

    async def test_the_subject_is_still_lower_case(self) -> None:
        """What the product is answered does not change: the address in
        lower case, not its folding."""
        started = await _started(Surface.PRODUCT, _SPELLINGS[2])
        accepted = await check_code(
            started.attempt, str(started.code), surface=Surface.PRODUCT,
        )
        assert accepted.subject == normalized(_SPELLINGS[2])  # type: ignore[union-attr]
        assert accepted.subject != "user@example.com"  # type: ignore[union-attr]

    @pytest.mark.parametrize(("one", "other"), [
        ("u.ser@gmail.com", "user@gmail.com"),
        ("user+tag@gmail.com", "user@gmail.com"),
    ])
    def test_a_mail_services_rules_are_not_folded(self, one: str, other: str) -> None:
        assert codes._limit_form(one) != codes._limit_form(other)

    def test_sharp_s_is_ss(self) -> None:
        """casefold makes the sharp s `ss` -- one key (the gate's
        decision)."""
        sharp = "stra" + chr(0xDF) + "e@example.com"
        assert codes._limit_form(sharp) == codes._limit_form(
            "strasse@example.com",
        )

    @pytest.mark.parametrize("domain", [
        "exa_mple.com",          # a code point idna refuses
        "b" * 64 + ".com",       # a label past 63
    ])
    def test_a_domain_idna_refuses_is_folded_alike(self, domain: str) -> None:
        """I3, I5 (N5): a domain UTS-46 refuses is folded as every other --
        its case, its fullwidth forms, the dots of UTS-46 -- one key; the
        mailbox's name too. Was "keyed by normalized() -- lower() alone"
        (R-A's gate) until N5 of the review's second round: variants of one
        such address gave keys of their own."""
        import idna

        with pytest.raises((idna.IDNAError, UnicodeError)):
            idna.encode(domain, uts46=True)
        spellings = [
            f"user@{domain}",
            f"USER@{domain.upper()}",
            _wide("User") + "@" + _wide(domain.upper()),
            "user@" + domain.replace(".", chr(0x3002)),
            "user@" + domain.replace(".", _wide(".")),
            "user@" + domain.replace(".", chr(0xFF61)),
        ]
        assert len({codes._limit_form(address) for address in spellings}) == 1
        assert codes._limit_form(spellings[0]) == f"user@{domain}"

    @pytest.mark.parametrize("domain", ["example.com", "exa_mple.com"])
    def test_a_trailing_dot_is_cut(self, domain: str) -> None:
        """I4 (N5): a domain ending in a dot UTS-46 makes `.` -- the strict
        rule lets the ideographic, the fullwidth and the halfwidth one through --
        is the domain without it; idna taking it or refusing it."""
        forms = {
            codes._limit_form("user@" + domain + end)
            for end in ("", chr(0x3002), _wide("."), chr(0xFF61))
        }
        assert len(forms) == 1

    async def test_the_trailing_dot_shares_the_count(self) -> None:
        """I4 through a start: five starts of one mailbox, one of them with
        its trailing dot -- the sixth waits."""
        for n in range(ADDRESS_STARTS):
            end = chr(0x3002) if n % 2 else ""
            assert isinstance(
                await _start(Surface.PRODUCT, "user@example.com" + end), CodeStarted,
            )
        assert isinstance(
            await _start(Surface.PRODUCT, "user@example.com" + chr(0x3002)),
            RateLimited,
        )

    def test_the_folding_stays_coarser_than_the_subject(self) -> None:
        """The pair: what is folded for the limit is not the subject --
        normalized() keeps its lower case (R-A)."""
        wide = "user@" + _wide("EXA") + "_mple.com"
        assert codes._limit_form(wide) != normalized(wide)

    async def test_two_mailboxes_are_two(self) -> None:
        """The pair: other mailboxes keep their own counts."""
        for n in range(ADDRESS_STARTS):
            await _started(Surface.PRODUCT, f"user{n}@example.com")
        assert isinstance(
            await _start(Surface.PRODUCT, "user9@example.com"), CodeStarted,
        )
