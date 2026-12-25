"""R-1: the review of v4.4.0 on the sign-in by e-mail -- 4.1, 4.2, 4.3,
2.5 (app/login/codes.py, app/engine/formatters.py, app/api/login_email.py,
app/transport/events.py, app/profile/loader.py, app/engine/service.py).

THE LOCK (4.1): a locked address's row holds the HMAC of a secret no
code of six digits is -- all 10**6 of them tried, none matches --, and a
check of it is wrong codes to its death; the pair, an open attempt's own
code is found by the same search. THE IP (4.2): an IPv6 address counts
by its /64, an IPv4-mapped one as its IPv4, an IPv4 address by itself.
THE ADDRESS (4.3): one strict rule for the sign-in and for a product's
letter to an address -- each form of the review refused by both, a good
address taken by both; the address book's rule stays (G14). THE TYPE
(2.5): login.email_code with address_target refuses the start, and a
product's request of it is refused.

Mutations: the locked row of six digits again (M1), the IPv6 key by the
whole address (M2), no IPv4-mapped (M3), IPv4 by a network (M4), each
part of the strict rule (M5), the rule on one path only (M6), has_address
made strict (M7), no start check of address_target (M8), the type taken
from a product (M9), the sign-in's own letter refused (M10) -- each red
here.
"""

import hashlib
import hmac
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError as BodyError

from app.api.login_email import EmailStartIn
from app.core.config import settings
from app.core.constants import LOGIN_LETTER_TYPE
from app.core.database import get_session_factory
from app.core.email_address import EmailAddress, EmailFlaw, email_address
from app.core.exceptions import ValidationError
from app.engine.constants import ADDRESS_TARGET, DeliveryChannel
from app.engine.formatters import has_address
from app.engine.login_letter import start_code_with_letter
from app.engine.service import create_notification
from app.login.codes import (
    CodeRefused,
    CodeStarted,
    CodeWrong,
    Purpose,
    Surface,
    _ip_key,
    check_code,
    start_code,
)
from app.login.models import LoginCode
from app.profile.loader import (
    FileProfileSource,
    install_profile,
    load_profile,
    login_letter_problems,
)
from app.profile.registry import registry
from app.transport.events import _validate_target
from tests.helpers import intake_fields
from tests.test_login_letter import _TYPE, _profile_dir

_PEPPER = "unit" + "-r1-" + "pepper-mark"


@pytest.fixture(autouse=True)
def pepper(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "login_code_pepper", _PEPPER)


def _code_hash(attempt_hash: str, code: str) -> str:
    message = f"code\0{attempt_hash}\0{code}".encode()
    return hmac.new(_PEPPER.encode(), message, hashlib.sha256).hexdigest()


def _sha(attempt: str) -> str:
    return hashlib.sha256(attempt.encode()).hexdigest()


async def _row(attempt: str) -> LoginCode:
    async with get_session_factory()() as session:
        row = await session.get(LoginCode, _sha(attempt))
    assert row is not None
    return row


async def _started(address: str = "anna@example.org", **given: Any) -> CodeStarted:
    started = await start_code(
        surface=Surface.PRODUCT, purpose=Purpose.SIGN_IN, address=address,
        **given,
    )
    assert isinstance(started, CodeStarted)
    return started


async def _kill(address: str) -> None:
    started = await _started(address)
    wrong = f"{(int(started.code or '0') + 1) % 10**6:06d}"
    for _ in range(5):
        await check_code(started.attempt, wrong, surface=Surface.PRODUCT)


def _six_digits_matching(attempt_hash: str, code_hash: str) -> list[str]:
    """Every code of six digits whose HMAC is the row's: all 10**6."""
    prefix = hmac.new(_PEPPER.encode(), digestmod=hashlib.sha256)
    head = f"code\0{attempt_hash}\0".encode()
    found = []
    for number in range(10**6):
        candidate = f"{number:06d}"
        mac = prefix.copy()
        mac.update(head + candidate.encode())
        if mac.hexdigest() == code_hash:
            found.append(candidate)
    return found


# =============================================================================
# item 1 -- 4.1, the lock stops the guessing
# =============================================================================


class TestTheLock:
    async def test_no_code_of_six_digits_opens_a_locked_attempt(self) -> None:
        address = "locked@example.org"
        for _ in range(3):
            await _kill(address)
        locked = await _started(address)
        assert locked.code is None  # silent, as before
        row = await _row(locked.attempt)
        assert row.code_hash is not None
        assert _six_digits_matching(_sha(locked.attempt), row.code_hash) == []

    async def test_the_pair_an_open_attempt_is_found_by_the_search(self) -> None:
        opened = await _started("open@example.org")
        row = await _row(opened.attempt)
        assert row.code_hash == _code_hash(_sha(opened.attempt), opened.code or "")
        assert _six_digits_matching(_sha(opened.attempt), row.code_hash) == [
            opened.code,
        ]

    async def test_a_locked_attempt_is_wrong_codes_to_its_death(self) -> None:
        address = "dies@example.org"
        for _ in range(3):
            await _kill(address)
        locked = await _started(address)
        outcomes = [
            await check_code(locked.attempt, f"{n:06d}", surface=Surface.PRODUCT)
            for n in range(5)
        ]
        assert outcomes == [
            CodeWrong(4), CodeWrong(3), CodeWrong(2), CodeWrong(1),
            CodeRefused.EXHAUSTED,
        ]

    async def test_the_answer_is_the_same(self) -> None:
        """Silent, as before: the start's answer has the same shape for a
        locked address -- an attempt of 43 characters, a term."""
        address = "same@example.org"
        opened = await _started("other@example.org")
        for _ in range(3):
            await _kill(address)
        locked = await _started(address)
        assert len(locked.attempt) == len(opened.attempt) == 43
        assert (locked.expires_at - opened.expires_at).total_seconds() < 60


# =============================================================================
# item 2 -- 4.2, IPv6 by its /64
# =============================================================================


class TestTheIp:
    @pytest.mark.parametrize(("one", "other"), [
        ("2001:db8::1", "2001:db8::2"),
        ("2001:db8::1", "2001:db8:0:0:ffff:ffff:ffff:ffff"),
        ("2001:DB8::1", "2001:db8:0::1"),
        ("::ffff:203.0.113.7", "203.0.113.7"),
    ])
    def test_one_key(self, one: str, other: str) -> None:
        assert _ip_key(one, Surface.PRODUCT) == _ip_key(other, Surface.PRODUCT)

    @pytest.mark.parametrize(("one", "other"), [
        ("2001:db8::1", "2001:db8:0:1::1"),
        ("203.0.113.7", "203.0.113.8"),
        ("::ffff:203.0.113.7", "::ffff:203.0.113.8"),
    ])
    def test_two_keys(self, one: str, other: str) -> None:
        assert _ip_key(one, Surface.PRODUCT) != _ip_key(other, Surface.PRODUCT)

    async def test_the_limit_holds_across_a_64(self) -> None:
        for n in range(1, 21):
            await _started(f"u{n}@example.org", client_ip=f"2001:db8::{n:x}")
        refused = await start_code(
            surface=Surface.PRODUCT, purpose=Purpose.SIGN_IN, address="u21@example.org",
            client_ip="2001:db8::ffff",
        )
        assert not isinstance(refused, CodeStarted)
        # The pair: the next /64 is another client.
        assert isinstance(await start_code(
            surface=Surface.PRODUCT, purpose=Purpose.SIGN_IN, address="u22@example.org",
            client_ip="2001:db8:0:1::1",
        ), CodeStarted)


# =============================================================================
# item 3 -- 4.3, the strict rule of an address
# =============================================================================

_REFUSED = [
    '"victim@corp.example"<attacker@evil.example>',
    "<victim@x.example>",
    '"1"<victim@x.example>',
    "a\tb@c.d",
    "a@@b",
    "a@b@c",
    "ab",
    "@b.example",
    "a@",
    " a@b.example",
    "a@b.example\n",
    "a b@c.example",
    "a\u200bb@c.example",
    "a\x00b@c.example",
    "a(b)@c.example",
    "a:b@c.example",
    "a,b@c.example",
    "a;b@c.example",
    "a\\b@c.example",
    "a@[192.0.2.1]",
    '"a b"@c.example',
    "a@" + "b" * 316 + ".com",
]
_TAKEN = [
    "anna.k@example.com",
    "Anna.K+tag@Example.COM",
    "x@mail.example.co.uk",
    "Ä@пример.рф",
    "a@" + "b" * 314 + ".com",
]


class TestTheAddress:
    @pytest.mark.parametrize("address", _REFUSED, ids=repr)
    def test_refused_by_the_sign_in(self, address: str) -> None:
        with pytest.raises(BodyError) as caught:
            EmailStartIn(purpose="sign_in", address=address)
        (error,) = caught.value.errors()
        assert error["loc"] == ("address",)
        assert address not in error["msg"]

    @pytest.mark.parametrize("address", _REFUSED, ids=repr)
    def test_refused_by_the_intake(self, address: str) -> None:
        with pytest.raises(ValidationError) as caught:
            _validate_target(
                ADDRESS_TARGET, address, "notification_request", address=True,
            )
        assert "field 'target_value' must be one e-mail address" in str(
            caught.value,
        )
        assert address not in str(caught.value)

    @pytest.mark.parametrize("address", _TAKEN, ids=repr)
    def test_taken_by_both(self, address: str) -> None:
        assert isinstance(email_address(address), EmailAddress)
        assert EmailStartIn(purpose="sign_in", address=address).address == address
        assert _validate_target(
            ADDRESS_TARGET, address, "notification_request", address=True,
        ) == (ADDRESS_TARGET, address)

    @pytest.mark.parametrize("address", [
        "a:b@c.example", "a(b)@c.example", "<a@c.example>",
    ])
    def test_the_address_book_keeps_its_rule(self, address: str) -> None:
        """G14: the rule of a recipient's address is another and has not
        changed -- it takes what the strict rule refuses."""
        assert isinstance(email_address(address), EmailFlaw)
        assert has_address(DeliveryChannel.EMAIL, telegram_id=None, email=address)


# =============================================================================
# item 4 -- 2.5, the type of the sign-in's letter is comms' own
# =============================================================================


class TestTheType:
    def test_address_target_refuses_the_start(self, tmp_path: Path) -> None:
        typed = _TYPE + "    address_target: true\n"
        profile = load_profile(FileProfileSource(_profile_dir(tmp_path, typed)))
        problems = login_letter_problems(profile, ["en", "ru"])
        assert len(problems) == 1
        assert "address_target" in problems[0]
        assert LOGIN_LETTER_TYPE in problems[0]

    def test_the_pair_without_it(self, tmp_path: Path) -> None:
        profile = load_profile(FileProfileSource(_profile_dir(tmp_path)))
        assert login_letter_problems(profile, ["en", "ru"]) == []

    @pytest.fixture
    def the_type(self, tmp_path: Path) -> Any:
        registry.reset()
        install_profile(load_profile(FileProfileSource(_profile_dir(tmp_path))))
        yield
        registry.reset()

    @pytest.mark.parametrize(("target_type", "target_value"), [
        ("user", None), ("all", "*"), (ADDRESS_TARGET, "anna@example.org"),
    ])
    async def test_a_products_request_of_it_is_refused(
        self, the_type: Any, target_type: str, target_value: str | None,
    ) -> None:
        async with get_session_factory()() as session:
            with pytest.raises(ValidationError, match="written by the sign-in alone"):
                await create_notification(
                    session, **intake_fields(), type=LOGIN_LETTER_TYPE,
                    title="T", body="B", target_type=target_type,
                    target_value=target_value or str(uuid4()),
                )

    async def test_the_sign_ins_own_letter_goes(self, the_type: Any) -> None:
        started = await start_code_with_letter(
            surface=Surface.PRODUCT, purpose=Purpose.SIGN_IN,
            address="anna@example.org",
        )
        assert isinstance(started, CodeStarted) and started.code is not None
