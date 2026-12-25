"""O-6b: the sign-in on the door's page and its session.

comms-auth's routes of the sign-in (app/auth.py), mounted with its one
handler of errors on an application of the test, as the box gives them:
the profile with the letter of a code and the door installed, the option's
values, both sign-ins on. A request of /authorize is kept as /authorize
keeps it; a person is in the address book by a snapshot. Telegram is not
called: its attempt is started for real (the address it sends the browser
to is read), its completion is replaced by the outcome a test names. The
code's letter is the worker's job, written for real; its code is read off
the start.

Mutations (one run, each red here): a form without its token taken (Ms1),
an inactive person signed in (Ms2), a session of 31 minutes (Ms3), a dead
request read (Ms4), a step past the limit (Ms5), the page of an error that
breaks itself (Ms6), the one key of an address not by /64 (Ms7, in
tests/test_oauth_authorize.py and tests/test_login_codes.py too),
Telegram's state not held to the cookie (Ms8), the first of two people
taken (Ms9), the address found without the rule of a code (Ms10), a cookie
without one of its flags (Ms11), a forgotten person signed in (Ms12), a
sign-in finished or past its time told as a client not recognized: without
the cookie (Ms13), with the cookie of a code taken (Ms14), of a request
dead (Ms15), on the first page (Ms16), on Telegram's return (Ms17, Ms17b);
the letter sent by the form's POST (Ms18), the code checked by it (Ms19),
what was entered kept past its step (Ms20), the sign-in's cookie taken
away before the consent (Ms21), the limit told as a client not recognized
(Ms22, Ms22b), a form that is not one or another browser's told so (Ms23),
the code or the address in an address (Ms24).
"""

import asyncio
import hashlib
import re
from collections.abc import AsyncIterator, Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient, Response
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from structlog.testing import capture_logs

import app.auth as auth
from app import worker
from app.core.config import settings
from app.core.constants import LOGIN_LETTER_TYPE, MAX_EMAIL_LEN
from app.engine.login_letter import start_code_with_letter
from app.engine.models import Notification
from app.forgetting import forget_recipient
from app.login.codes import CodeStarted, Purpose, Surface
from app.login.complete import Refusal, SignedIn, SignInRefused
from app.login.identity import TelegramIdentity
from app.oauth.authorize import keep_request
from app.oauth.limits import AddressLimit
from app.oauth.signin import (
    ADDRESS,
    CODE,
    SESSION_COOKIE,
    SIGNIN_COOKIE,
    SignInCookie,
    purge_sessions,
)
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from tests.conftest import as_the_owner
from tests.helpers import owner_session_factory, upsert_snapshot
from tests.test_login_letter import _profile_dir
from tests.test_oauth_authorize import _CHALLENGE, _door

_ISSUER = "https://auth.unit.example/"
_BOT_ID = "123456789"
_PEPPER = "unit" + "-o6b-" + "pepper"
_SECRET = "unit" + "-o6b-" + "client-secret"
_ADDRESS = "Anna.K@Example.COM"
_TELEGRAM_ID = 777000111


@pytest.fixture(scope="module")
def letter_profile(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return _profile_dir(tmp_path_factory.mktemp("o6b_profile"))


@pytest.fixture(autouse=True)
def box(monkeypatch: pytest.MonkeyPatch, letter_profile: Path) -> Iterator[None]:
    """The values the box gives comms-auth with both sign-ins on; the
    profile with the code's letter, the door; fresh limits."""
    for name, value in {
        "oauth_issuer": _ISSUER, "languages": "en,ru", "default_language": "en",
        "login_enabled": "true", "login_email_enabled": "true",
        "telegram_bot_id": _BOT_ID, "telegram_login_client_secret": _SECRET,
        "login_code_pepper": _PEPPER,
    }.items():
        monkeypatch.setattr(settings, name, value)
    monkeypatch.setattr(auth, "LIMIT", AddressLimit())
    monkeypatch.setattr(auth, "SIGNIN_LIMIT", AddressLimit(requests=30))
    registry.reset()
    install_profile(load_profile(FileProfileSource(letter_profile)))
    registry.register_oauth(_door())
    yield
    registry.reset()


def _application() -> FastAPI:
    application = FastAPI()
    application.middleware("http")(auth.one_handler_of_errors)
    for path, route, method in (
        ("/signin", auth.signin_route, "GET"),
        ("/signin/telegram", auth.signin_telegram_route, "POST"),
        ("/signin/telegram/return", auth.signin_telegram_return_route, "GET"),
        ("/signin/email", auth.signin_email_route, "POST"),
        ("/signin/email/code", auth.signin_code_route, "POST"),
        ("/signin/go", auth.signin_go_route, "GET"),
    ):
        application.add_api_route(path, route, methods=[method])
    return application


def _browser(address: str = "203.0.113.7") -> AsyncClient:
    return AsyncClient(
        transport=ASGITransport(app=_application(), client=(address, 50000)),
        base_url="https://auth.unit.example",
    )


@pytest.fixture
async def browser() -> AsyncIterator[AsyncClient]:
    async with _browser() as client:
        yield client


async def _request() -> str:
    """A request of /authorize, kept as /authorize keeps it: its token."""
    token = "R" * 43
    await keep_request(
        key_hash=hashlib.sha256(token.encode()).hexdigest(),
        client_id="https://client.unit.example/c.json",
        redirect_uri="https://client.unit.example/cb",
        code_challenge=_CHALLENGE, scopes=["read"],
        resource="https://api.unit.example/mcp/", state=None,
    )
    return token


async def _person(**fields: Any) -> UUID:
    rid = uuid4()
    async with owner_session_factory()() as session:
        await upsert_snapshot(session, **{
            "recipient_id": rid, "telegram_id": None, "email": None,
            "locale": "ru", "timezone": None, "active": True, **fields,
        })
        await session.commit()
    return rid


def _form(page: Response) -> str:
    """The form token of a page: one, in every form of it."""
    (token,) = set(re.findall(r'name="form" value="([^"]+)"', page.text))
    return token


async def _signin(browser: AsyncClient) -> tuple[str, str]:
    """The first page for a request alive: the request's token, the form's."""
    request = await _request()
    page = await browser.get("/signin", params={"request": request})
    assert page.status_code == 200, page.text
    return request, _form(page)


async def _sessions() -> list[Any]:
    async with owner_session_factory()() as session:
        return list((await session.execute(text(
            "SELECT recipient_id, request_key_hash, language,"
            " expires_at - created_at AS life FROM oauth_sessions",
        ))).all())


# The codes the starts of a test made (their letters are jobs).
_CODES: list[str] = []


@pytest.fixture(autouse=True)
def codes(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    _CODES.clear()

    async def start(**given: Any) -> Any:
        started = await start_code_with_letter(**given)
        if isinstance(started, CodeStarted) and started.code is not None:
            _CODES.append(started.code)
        return started

    monkeypatch.setattr(auth, "start_code_with_letter", start)
    yield
    _CODES.clear()


def _next(page: Response) -> str:
    """Where the page between sends the browser: at once, nothing on it to
    press, under the sign-in's heading."""
    assert page.status_code == 200, page.text
    for pressed in ("<form", "<button", "<a ", "<input"):
        assert pressed not in page.text
    assert "signin_heading" in page.text
    (content,) = re.findall(
        r'<meta http-equiv="refresh" content="([^"]*)">', page.text,
    )
    seconds, _, address = content.partition(";url=")
    assert seconds == "0"
    return str(address)


async def _step(browser: AsyncClient, path: str, data: dict[str, str]) -> Response:
    """A form of the e-mail's sign-in as a browser sends it: the form, then
    the page between followed."""
    return await browser.get(_next(await browser.post(path, data=data)))


async def _by_code(browser: AsyncClient, address: str = _ADDRESS) -> Response:
    """The whole sign-in by a code for `address`."""
    _, form = await _signin(browser)
    page = await _step(browser, "/signin/email", {"form": form, "address": address})
    assert page.status_code == 200, page.text
    code = _CODES[-1]
    return await _step(browser, "/signin/email/code", {"form": form, "code": code})


def _set_cookie(answer: Response, name: str) -> str:
    (line,) = [v for k, v in answer.headers.multi_items()
               if k == "set-cookie" and v.startswith(f"{name}=")]
    return line


def _begin_again(answer: Response, status: int = 410) -> None:
    """The page of a sign-in finished already, past its time or not
    completed: the brand's word to try again, not that the client is not
    recognized; nobody signed in by it."""
    assert answer.status_code == status, answer.text
    assert "en signin_retry" in answer.text
    assert "client_error" not in answer.text
    assert "<form" not in answer.text
    assert "location" not in answer.headers


# ---------------------------------------------------------------------------
# the first page
# ---------------------------------------------------------------------------


class TestTheFirstPage:
    @pytest.mark.parametrize("request_token", [None, "", "R" * 43, "short"])
    async def test_no_request_alive_no_sign_in(
        self, browser: AsyncClient, request_token: str | None,
    ) -> None:
        """Ms4, Ms16: a request never kept, or of another form: the page to
        begin again, no cookie -- it was a 400 that the client is not
        recognized."""
        params = {} if request_token is None else {"request": request_token}
        answer = await browser.get("/signin", params=params)
        _begin_again(answer)
        assert "set-cookie" not in answer.headers

    async def test_a_dead_request_is_not_read(self, browser: AsyncClient) -> None:
        """Ms4, Ms16: the request past its time, not yet purged: the page
        to begin again (was a 400, as above)."""
        request = await _request()
        async with owner_session_factory()() as session:
            await session.execute(text(
                "UPDATE oauth_authorization_requests SET"
                " created_at = now() - interval '31 minutes',"
                " expires_at = now() - interval '1 minute'",
            ))
            await session.commit()
        _begin_again(await browser.get("/signin", params={"request": request}))

    async def test_the_sign_ins_and_the_cookie(self, browser: AsyncClient) -> None:
        """Ms11. Both sign-ins on: their forms, the browser's form token;
        the cookie of auth.<domain> alone, not for a script, back with a
        top-level redirect."""
        request = await _request()
        answer = await browser.get(
            "/signin", params={"request": request},
            headers={"Accept-Language": "ru"},
        )
        assert answer.status_code == 200
        assert '<form method="post" action="/signin/telegram">' in answer.text
        assert '<form method="post" action="/signin/email">' in answer.text
        assert "ru signin_heading" in answer.text
        cookie = _set_cookie(answer, SIGNIN_COOKIE)
        flags = {part.strip().lower() for part in cookie.split(";")[1:]}
        assert flags == {
            "httponly", "max-age=1800", "path=/", "samesite=lax", "secure",
        }
        value = SignInCookie.read(cookie.split(";")[0].split("=", 1)[1])
        assert value is not None and value.request == request
        assert value.form == _form(answer)
        policy = answer.headers["content-security-policy"]
        assert "form-action 'self' https://oauth.telegram.org" in policy
        assert "frame-ancestors 'none'" in policy and "script-src" not in policy

    async def test_one_sign_in_on(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(settings, "login_enabled", "false")
        request = await _request()
        answer = await browser.get("/signin", params={"request": request})
        assert "/signin/telegram" not in answer.text
        assert "/signin/email" in answer.text


# ---------------------------------------------------------------------------
# the forms: the browser's token
# ---------------------------------------------------------------------------


class TestTheFormToken:
    @pytest.mark.parametrize("path", ["/signin/email", "/signin/telegram"])
    @pytest.mark.parametrize("given", ["none", "other", "no-cookie"])
    async def test_refused_without_the_browsers_token(
        self, browser: AsyncClient, path: str, given: str,
    ) -> None:
        """Ms1, Ms13: a form whose token is not the cookie's -- a forged
        request of another site -- is refused, and nothing is started.
        Without the cookie it is told as a sign-in finished: comms cannot
        tell the two apart, and neither starts anything."""
        _, form = await _signin(browser)
        data: dict[str, str] = {"address": _ADDRESS}
        if given == "other":
            data["form"] = "F" * 43
        elif given == "no-cookie":
            data["form"] = form
            browser.cookies.clear()
        answer = await browser.post(path, data=data)
        if given == "no-cookie":
            _begin_again(answer)
        else:
            _begin_again(answer, 400)
        assert _CODES == []
        async with owner_session_factory()() as session:
            started = await session.scalar(text(
                "SELECT count(*) FROM login_attempts",
            ))
        assert started == 0

    async def test_not_a_form(self, browser: AsyncClient) -> None:
        _, form = await _signin(browser)
        answer = await browser.post(
            "/signin/email", json={"form": form, "address": _ADDRESS},
        )
        _begin_again(answer, 400)

    async def test_a_code_with_no_letter_sent(self, browser: AsyncClient) -> None:
        """Ms23. The form of the code before a letter was asked."""
        _, form = await _signin(browser)
        answer = await browser.post(
            "/signin/email/code", data={"form": form, "code": "123456"},
        )
        _begin_again(answer, 400)


# ---------------------------------------------------------------------------
# the sign-in by a code
# ---------------------------------------------------------------------------


class TestTheCode:
    async def test_signed_in(self, browser: AsyncClient) -> None:
        """Ms3, Ms11. The letter is the worker's job; the person found by
        the address the code proved, in another case (Ms10); the session
        for the request, 30 minutes, in the person's language; /consent."""
        rid = await _person(email="ANNA.k@Example.com")
        request, form = await _signin(browser)
        page = await _step(
            browser, "/signin/email", {"form": form, "address": _ADDRESS},
        )
        assert page.status_code == 200
        assert "en signin_code_sent" in page.text
        assert '<form method="post" action="/signin/email/code">' in page.text
        async with owner_session_factory()() as session:
            letters = (await session.scalars(select(Notification).where(
                Notification.type == LOGIN_LETTER_TYPE,
            ))).all()
        assert len(letters) == 1
        answer = await _step(
            browser, "/signin/email/code", {"form": form, "code": _CODES[-1]},
        )
        assert answer.status_code == 302
        assert answer.headers["location"] == "https://auth.unit.example/consent"
        (row,) = await _sessions()
        assert row.recipient_id == rid
        assert row.request_key_hash == hashlib.sha256(request.encode()).hexdigest()
        assert (row.language, row.life) == ("ru", timedelta(minutes=30))
        cookie = _set_cookie(answer, SESSION_COOKIE)
        flags = {part.strip().lower() for part in cookie.split(";")[1:]}
        assert flags == {
            "httponly", "max-age=1800", "path=/", "samesite=lax", "secure",
        }
        token = cookie.split(";")[0].split("=", 1)[1]
        async with owner_session_factory()() as session:
            kept = await session.scalar(text(
                "SELECT key_hash FROM oauth_sessions",
            ))
        assert kept == hashlib.sha256(token.encode()).hexdigest()
        # The sign-in's cookie stays until the consent (TestThePressTwice).
        left = SignInCookie.read(browser.cookies.get(SIGNIN_COOKIE))
        assert left is not None and left.request == request and not left.given

    @pytest.mark.parametrize("address", ["no-at-sign", "a@b@c.example", ""])
    async def test_an_address_refused(
        self, browser: AsyncClient, address: str,
    ) -> None:
        _, form = await _signin(browser)
        answer = await browser.post(
            "/signin/email", data={"form": form, "address": address},
        )
        assert answer.status_code == 400
        assert "en signin_retry" in answer.text
        assert _CODES == []

    @pytest.mark.parametrize("code", ["12345", "abcdef", "1234567", None])
    async def test_a_code_of_another_form(
        self, browser: AsyncClient, code: str | None,
    ) -> None:
        _, form = await _signin(browser)
        await _step(browser, "/signin/email", {"form": form, "address": _ADDRESS})
        data = {"form": form} if code is None else {"form": form, "code": code}
        answer = await browser.post("/signin/email/code", data=data)
        assert answer.status_code == 400
        assert "en signin_retry" in answer.text

    async def test_a_wrong_code_then_the_right_one(self, browser: AsyncClient) -> None:
        await _person(email=_ADDRESS)
        _, form = await _signin(browser)
        await _step(browser, "/signin/email", {"form": form, "address": _ADDRESS})
        right = _CODES[-1]
        wrong = f"{(int(right) + 1) % 10**6:06d}"
        answer = await _step(
            browser, "/signin/email/code", {"form": form, "code": wrong},
        )
        assert answer.status_code == 400 and "en signin_retry" in answer.text
        answer = await _step(
            browser, "/signin/email/code", {"form": form, "code": right},
        )
        assert answer.status_code == 302

    @pytest.mark.parametrize("cookie", ["gone", "kept"])
    async def test_a_code_taken_is_not_taken_again(
        self, browser: AsyncClient, cookie: str,
    ) -> None:
        """Ms13, Ms14. The form of the code sent again after the sign-in --
        with no cookie, as past the consent, and with it: the page to begin
        again, one session."""
        await _person(email=_ADDRESS)
        _, form = await _signin(browser)
        await _step(browser, "/signin/email", {"form": form, "address": _ADDRESS})
        data = {"form": form, "code": _CODES[-1]}
        signed = await _step(browser, "/signin/email/code", data)
        assert signed.status_code == 302
        if cookie == "gone":
            browser.cookies.clear()
            again = await browser.post("/signin/email/code", data=data)
        else:
            again = await _step(browser, "/signin/email/code", data)
        _begin_again(again)
        assert len(await _sessions()) == 1

    @pytest.mark.parametrize("when", ["before-the-form", "before-the-step"])
    async def test_the_request_died_meanwhile(
        self, browser: AsyncClient, when: str,
    ) -> None:
        """Ms4, Ms15: no session for a request that died before the code;
        the page to begin again."""
        await _person(email=_ADDRESS)
        _, form = await _signin(browser)
        await _step(browser, "/signin/email", {"form": form, "address": _ADDRESS})
        data = {"form": form, "code": _CODES[-1]}
        if when == "before-the-step":
            assert _next(
                await browser.post("/signin/email/code", data=data),
            ) == "/signin/go"
        async with owner_session_factory()() as session:
            await session.execute(text(
                "UPDATE oauth_authorization_requests SET"
                " created_at = now() - interval '31 minutes',"
                " expires_at = now() - interval '1 minute'",
            ))
            await session.commit()
        _begin_again(
            await browser.post("/signin/email/code", data=data)
            if when == "before-the-form" else await browser.get("/signin/go"),
        )
        assert await _sessions() == []


# ---------------------------------------------------------------------------
# the cookie is the client's to write (FIX-A)
# ---------------------------------------------------------------------------

# What a form of the address refuses, carried by a cookie nobody's form
# made: a list, a name -- each a key of the limits of its own --, a header,
# too long, what no column takes.
_NO_ADDRESS = {
    "a-list": "a@x.example,b@y.example",
    "a-list-of-semicolons": "a@x.example;b@y.example",
    "a-name": "A <victim@unit.example>",
    "a-header": "a@x.example\r\nBcc: victim@unit.example",
    "too-long-by-one": "a" * (MAX_EMAIL_LEN - 9) + "@x.example",
    "too-long": "a" * 400 + "@x.example",
    "nul": "a\0@x.example",
    "no-name": "@",
}


class TestTheCookieIsTheClients:
    async def _carrying(self, browser: AsyncClient, address: str) -> None:
        request, form = await _signin(browser)
        browser.cookies.clear()
        browser.cookies.set(
            SIGNIN_COOKIE,
            SignInCookie(request, form).entering(ADDRESS, address).value(),
            domain="auth.unit.example",
        )

    @pytest.mark.parametrize(
        "address", list(_NO_ADDRESS.values()), ids=list(_NO_ADDRESS),
    )
    async def test_no_letter_to_what_a_form_refuses(
        self, browser: AsyncClient, address: str,
    ) -> None:
        """400, the form of the address with the word to try again, as the
        POST answers; no attempt, no letter, and the cookie holds it no
        more. Before: 200 and a letter -- 500 past the column's length and
        for a NUL."""
        await self._carrying(browser, address)
        answer = await browser.get("/signin/go")
        assert answer.status_code == 400
        assert "en signin_retry" in answer.text
        assert '<form method="post" action="/signin/email">' in answer.text
        assert _CODES == [] and await _letters() == 0
        left = SignInCookie.read(browser.cookies.get(SIGNIN_COOKIE))
        assert left is not None and left.given == ""
        _begin_again(await browser.get("/signin/go"))
        assert _CODES == [] and await _letters() == 0

    async def test_the_form_goes_on_after_it(self, browser: AsyncClient) -> None:
        """The page of the refusal is a page of the sign-in: its form,
        filled well, sends one letter."""
        await self._carrying(browser, _NO_ADDRESS["a-list"])
        page = await browser.get("/signin/go")
        (form,) = set(re.findall(r'name="form" value="([^"]+)"', page.text))
        sent = await _step(
            browser, "/signin/email", {"form": form, "address": _ADDRESS},
        )
        assert sent.status_code == 200
        assert len(_CODES) == await _letters() == 1

    @pytest.mark.parametrize("address", [
        _ADDRESS, "a" * (MAX_EMAIL_LEN - 10) + "@x.example",
    ], ids=["plain", "as-long-as-may-be"])
    async def test_one_letter_to_an_address(
        self, browser: AsyncClient, address: str,
    ) -> None:
        """The pair: one address in the cookie, one letter."""
        await self._carrying(browser, address)
        assert (await browser.get("/signin/go")).status_code == 200
        assert len(_CODES) == await _letters() == 1

    async def _with_a_code(self, browser: AsyncClient, code: str) -> None:
        """An attempt begun, and `code` put in its cookie by the client."""
        _, form = await _signin(browser)
        await _step(browser, "/signin/email", {"form": form, "address": _ADDRESS})
        cookie = SignInCookie.read(browser.cookies.get(SIGNIN_COOKIE))
        assert cookie is not None and cookie.attempt
        browser.cookies.clear()
        browser.cookies.set(
            SIGNIN_COOKIE, cookie.entering(CODE, code).value(),
            domain="auth.unit.example",
        )

    @pytest.mark.parametrize("code", [
        "1" * 5000, "12\x0034", "\u0661\u0662\u0663\u0664\u0665\u0666",
        "12345", "1234567", "123456\n",
    ], ids=["5000", "nul", "arabic", "five", "seven", "a-line"])
    async def test_no_check_of_what_a_form_refuses(
        self, browser: AsyncClient, code: str,
    ) -> None:
        """400, the form of the code, as the POST answers; no wrong code
        counted, the cookie holds it no more, and the right one is taken
        after it. Before: each was a wrong code of the attempt's five."""
        await _person(email=_ADDRESS)
        await self._with_a_code(browser, code)
        for status in (400, 200):  # opened again: the form, nothing to take
            answer = await browser.get("/signin/go")
            assert answer.status_code == status
            assert '<form method="post" action="/signin/email/code">' in answer.text
            assert await _failures() == 0
        left = SignInCookie.read(browser.cookies.get(SIGNIN_COOKIE))
        assert left is not None and left.given == "" and left.attempt
        signed = await _step(browser, "/signin/email/code", {
            "form": left.form, "code": _CODES[-1],
        })
        assert signed.status_code == 302, signed.text

    async def test_six_digits_are_checked(self, browser: AsyncClient) -> None:
        """The pair: six digits in the cookie, wrong, are counted."""
        await self._with_a_code(browser, "000000")
        if _CODES[-1] == "000000":
            pytest.skip("the one code in a million")
        assert (await browser.get("/signin/go")).status_code == 400
        assert await _failures() == 1

    @pytest.mark.parametrize("code", ["123456", "1" * 5000], ids=["six", "5000"])
    async def test_a_code_of_no_attempt(
        self, browser: AsyncClient, code: str,
    ) -> None:
        """No attempt begun in this browser: the word to begin again,
        whatever the code -- a form of the code would have none to check."""
        request, form = await _signin(browser)
        browser.cookies.clear()
        browser.cookies.set(
            SIGNIN_COOKIE, SignInCookie(request, form).entering(CODE, code).value(),
            domain="auth.unit.example",
        )
        _begin_again(await browser.get("/signin/go"))


# ---------------------------------------------------------------------------
# a button pressed twice, a page opened again
# ---------------------------------------------------------------------------


async def _failures() -> int:
    async with owner_session_factory()() as session:
        failures = (await session.execute(
            text("SELECT failures FROM login_codes"),
        )).scalar_one()
    return int(failures)


async def _letters() -> int:
    async with owner_session_factory()() as session:
        count = await session.scalar(select(func.count()).where(
            Notification.type == LOGIN_LETTER_TYPE,
        ))
    return count or 0


class TestThePressTwice:
    async def test_the_address(self, browser: AsyncClient) -> None:
        """Ms18, Ms20, Ms24. The form of the address posted twice before
        its answer came -- a double click --: no letter yet; the page
        between followed once sends one, and opened again shows the form of
        the code and sends none. The POST sent a letter each, and only the
        code of the second was good."""
        _, form = await _signin(browser)
        data = {"form": form, "address": _ADDRESS}
        first = await browser.post("/signin/email", data=data)
        second = await browser.post("/signin/email", data=data)
        assert _next(first) == _next(second) == "/signin/go"
        assert _ADDRESS not in second.text
        assert await _letters() == 0 and _CODES == []
        for _ in range(2):
            page = await browser.get("/signin/go")
            assert page.status_code == 200
            assert '<form method="post" action="/signin/email/code">' in page.text
            assert await _letters() == len(_CODES) == 1

    async def test_the_code(self, browser: AsyncClient) -> None:
        """Ms19, Ms24. The form of the code posted twice: nobody signed in
        yet; the page between followed once signs in. The first POST took
        the code and the second one, which cancelled its way in the
        browser, was refused: the sign-in was lost."""
        await _person(email=_ADDRESS)
        _, form = await _signin(browser)
        await _step(browser, "/signin/email", {"form": form, "address": _ADDRESS})
        data = {"form": form, "code": _CODES[-1]}
        first = await browser.post("/signin/email/code", data=data)
        second = await browser.post("/signin/email/code", data=data)
        assert _next(first) == _next(second) == "/signin/go"
        assert _CODES[-1] not in second.text
        assert await _sessions() == []
        answer = await browser.get("/signin/go")
        assert answer.status_code == 302
        assert answer.headers["location"] == "https://auth.unit.example/consent"
        assert len(await _sessions()) == 1

    async def test_a_wrong_code_counts_once(self, browser: AsyncClient) -> None:
        """Ms20. A wrong code pressed twice, its page opened again: one
        wrong code of the attempt's, the form shown each time."""
        _, form = await _signin(browser)
        await _step(browser, "/signin/email", {"form": form, "address": _ADDRESS})
        data = {"form": form, "code": f"{(int(_CODES[-1]) + 1) % 10**6:06d}"}
        await browser.post("/signin/email/code", data=data)
        wrong = await _step(browser, "/signin/email/code", data)
        again = await browser.get("/signin/go")
        assert (wrong.status_code, again.status_code) == (400, 200)
        for page in (wrong, again):
            assert '<form method="post" action="/signin/email/code">' in page.text
        async with owner_session_factory()() as session:
            assert await session.scalar(text(
                "SELECT failures FROM login_codes",
            )) == 1

    async def test_the_step_opened_twice_at_once(self, browser: AsyncClient) -> None:
        """Two GETs of the step with one code, at once, on real sessions:
        one signs in, the other begins again; one session."""
        await _person(email=_ADDRESS)
        _, form = await _signin(browser)
        await _step(browser, "/signin/email", {"form": form, "address": _ADDRESS})
        await browser.post(
            "/signin/email/code", data={"form": form, "code": _CODES[-1]},
        )
        async with _browser() as other:
            other.cookies.set(
                SIGNIN_COOKIE, browser.cookies.get(SIGNIN_COOKIE) or "",
                domain="auth.unit.example",
            )
            answers = await asyncio.wait_for(asyncio.gather(
                browser.get("/signin/go"), other.get("/signin/go"),
            ), timeout=10)
        assert sorted(answer.status_code for answer in answers) == [302, 410]
        assert len(await _sessions()) == 1

    @pytest.mark.parametrize("given", ["no-cookie", "nothing-asked", "not-ours"])
    async def test_the_step_with_nothing_entered(
        self, browser: AsyncClient, given: str,
    ) -> None:
        """Opened by hand: no cookie, a sign-in with nothing entered, a
        cookie comms did not make -- the page to begin again."""
        request, form = await _signin(browser)
        if given == "no-cookie":
            browser.cookies.clear()
        elif given == "not-ours":
            browser.cookies.clear()
            browser.cookies.set(
                SIGNIN_COOKIE, f"{request}.{form}..a_w", domain="auth.unit.example",
            )
        _begin_again(await browser.get("/signin/go"))
        assert _CODES == []

    async def test_telegram_after_the_sign_in(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Ms21. Telegram's button pressed again while its first way ends
        in the sign-in: a new attempt, the browser sent to Telegram again.
        The answer of the first took the cookie away, and the second was
        refused."""
        await _person(telegram_id=_TELEGRAM_ID)
        _, form = await _signin(browser)
        sent = await browser.post("/signin/telegram", data={"form": form})
        (state,) = parse_qs(urlsplit(sent.headers["location"]).query)["state"]

        async def complete(*_: Any, **__: Any) -> SignedIn:
            return SignedIn(identity=_identity(), telegram_status=200)

        monkeypatch.setattr(auth, "complete_sign_in", complete)
        signed = await browser.get(
            "/signin/telegram/return", params={"state": state, "code": "c"},
        )
        assert signed.headers["location"] == "https://auth.unit.example/consent"
        again = await browser.post("/signin/telegram", data={"form": form})
        assert again.status_code == 302
        assert again.headers["location"].startswith("https://oauth.telegram.org/")


# ---------------------------------------------------------------------------
# the person
# ---------------------------------------------------------------------------


class TestThePerson:
    @pytest.mark.parametrize("who", ["absent", "inactive", "forgotten"])
    async def test_no_person_no_session(
        self, browser: AsyncClient, who: str,
    ) -> None:
        """Ms2, Ms12. The page that they are not in the product, 403; no
        session."""
        if who == "inactive":
            await _person(email=_ADDRESS, active=False)
        elif who == "forgotten":
            rid = await _person(email=_ADDRESS)
            async with owner_session_factory()() as session:
                assert await forget_recipient(session, recipient_id=rid, version=10**9)
                await session.commit()
        answer = await _by_code(browser)
        assert answer.status_code == 403
        assert "en not_in_product" in answer.text
        assert await _sessions() == []
        assert SESSION_COOKIE not in answer.headers.get("set-cookie", "")

    async def test_two_people_are_no_person(self, browser: AsyncClient) -> None:
        """Ms9. Two active people of one address: none is picked."""
        await _person(email=_ADDRESS)
        await _person(email=_ADDRESS.upper())
        with capture_logs() as logs:
            answer = await _by_code(browser)
        assert answer.status_code == 403
        assert await _sessions() == []
        (line,) = [e for e in logs if e["event"] == "oauth_signin_ambiguous"]
        assert (line["provider"], line["found"]) == ("email", 2)
        assert _ADDRESS.lower() not in str(logs).lower()

    async def test_another_person_of_a_like_address(self, browser: AsyncClient) -> None:
        """Ms10 -- the pair: an address the database's lower() and comms'
        rule both read as another is another person."""
        await _person(email="anna.k@example.org")
        answer = await _by_code(browser)
        assert answer.status_code == 403


# ---------------------------------------------------------------------------
# Telegram's sign-in
# ---------------------------------------------------------------------------


def _identity(telegram_id: int = _TELEGRAM_ID) -> TelegramIdentity:
    return TelegramIdentity(
        telegram_id=telegram_id, first_name=None, last_name=None, username=None,
        photo_url=None, bot_access_granted=False, verified_at=datetime.now(UTC),
    )


class TestTelegram:
    async def _sent_to_telegram(self, browser: AsyncClient) -> str:
        _, form = await _signin(browser)
        answer = await browser.post("/signin/telegram", data={"form": form})
        assert answer.status_code == 302
        parts = urlsplit(answer.headers["location"])
        assert f"{parts.scheme}://{parts.netloc}{parts.path}" == (
            "https://oauth.telegram.org/auth"
        )
        query = parse_qs(parts.query)
        assert query["client_id"] == [_BOT_ID]
        assert query["redirect_uri"] == [
            "https://auth.unit.example/signin/telegram/return",
        ]
        (state,) = query["state"]
        return state

    async def test_signed_in(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rid = await _person(telegram_id=_TELEGRAM_ID, locale="en")
        state = await self._sent_to_telegram(browser)
        asked: list[tuple[str, str, str, str]] = []

        async def complete(state: str, code: str, **keys: str) -> SignedIn:
            asked.append((state, code, keys["client_id"], keys["client_secret"]))
            return SignedIn(identity=_identity(), telegram_status=200)

        monkeypatch.setattr(auth, "complete_sign_in", complete)
        answer = await browser.get(
            "/signin/telegram/return", params={"state": state, "code": "c-1"},
        )
        assert answer.status_code == 302
        assert answer.headers["location"] == "https://auth.unit.example/consent"
        assert asked == [(state, "c-1", _BOT_ID, _SECRET)]
        (row,) = await _sessions()
        assert (row.recipient_id, row.language) == (rid, "en")

    @pytest.mark.parametrize("given", ["other", "none", "no-cookie", "no-code"])
    async def test_the_state_is_the_cookies(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch, given: str,
    ) -> None:
        """Ms8, Ms17: Telegram's return is held to the state of this
        browser. Another state is refused as a forged one; without the
        cookie -- the sign-in finished, the page opened again -- and without
        a code -- the person refused at Telegram -- the page to begin
        again."""
        await _person(telegram_id=_TELEGRAM_ID)
        state = await self._sent_to_telegram(browser)
        called: list[str] = []

        async def complete(state: str, code: str, **_: str) -> SignedIn:
            called.append(state)
            return SignedIn(identity=_identity(), telegram_status=200)

        monkeypatch.setattr(auth, "complete_sign_in", complete)
        params = {"state": state, "code": "c-1"}
        if given == "other":
            params["state"] = "S" * 43
        elif given == "none":
            del params["state"]
        elif given == "no-code":
            del params["code"]
        else:
            browser.cookies.clear()
        answer = await browser.get("/signin/telegram/return", params=params)
        if given in ("no-cookie", "no-code"):
            _begin_again(answer)
        else:
            _begin_again(answer, 400)
        assert called == [] and await _sessions() == []

    @pytest.mark.parametrize(("refusal", "status"), [
        (Refusal.LOGIN_EXPIRED, 410), (Refusal.LOGIN_REPLAYED, 410),
        (Refusal.PROVIDER_UNAVAILABLE, 502),
    ])
    async def test_refused_by_the_sign_in(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
        refusal: Refusal, status: int,
    ) -> None:
        """Ms17b. The page to begin again; the class of the refusal is in
        the log -- the page named it, under a text that the client is not
        recognized."""
        state = await self._sent_to_telegram(browser)

        async def complete(*_: Any, **__: Any) -> SignInRefused:
            return SignInRefused(refusal, "word", 503)

        monkeypatch.setattr(auth, "complete_sign_in", complete)
        with capture_logs() as logs:
            answer = await browser.get(
                "/signin/telegram/return", params={"state": state, "code": "c"},
            )
        _begin_again(answer, status)
        assert [line["reason"] for line in logs if "reason" in line] == [
            refusal.value,
        ]

    async def test_an_inactive_person(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Ms2 on Telegram's side."""
        await _person(telegram_id=_TELEGRAM_ID, active=False)
        state = await self._sent_to_telegram(browser)

        async def complete(*_: Any, **__: Any) -> SignedIn:
            return SignedIn(identity=_identity(), telegram_status=200)

        monkeypatch.setattr(auth, "complete_sign_in", complete)
        answer = await browser.get(
            "/signin/telegram/return", params={"state": state, "code": "c"},
        )
        assert answer.status_code == 403
        assert await _sessions() == []


# ---------------------------------------------------------------------------
# the limit, the one handler of errors
# ---------------------------------------------------------------------------


class TestTheLimit:
    async def test_a_step_too_many(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Ms5, Ms22. Every step counts; another address is another count.
        The page says to try again -- it said that the client is not
        recognized."""
        monkeypatch.setattr(auth, "SIGNIN_LIMIT", AddressLimit(requests=3))
        _, form = await _signin(browser)
        await browser.post("/signin/email", data={"form": "x", "address": _ADDRESS})
        await browser.post("/signin/telegram", data={"form": "x"})
        answer = await browser.post(
            "/signin/email", data={"form": form, "address": _ADDRESS},
        )
        _begin_again(answer, 429)
        assert 1 <= int(answer.headers["retry-after"]) <= 600
        assert _CODES == []
        async with _browser("203.0.113.8") as other:
            assert (await other.get("/signin")).status_code == 410


    async def test_letters_too_many(self, browser: AsyncClient) -> None:
        """Ms22b. The limit of the letters of an address: the page to try
        again, with Retry-After; no letter."""
        for _ in range(20):
            _, form = await _signin(browser)
            answer = await _step(
                browser, "/signin/email", {"form": form, "address": _ADDRESS},
            )
            if answer.status_code != 200:
                break
            async with owner_session_factory()() as session:
                await session.execute(text(
                    "DELETE FROM oauth_authorization_requests",
                ))
                await session.commit()
        assert len(_CODES) > 0
        _begin_again(answer, 429)
        assert int(answer.headers["retry-after"]) >= 1
        assert await _letters() == len(_CODES)


class TestTheOneHandler:
    async def test_a_route_that_raises(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async def broken(*_: Any) -> None:
            raise RuntimeError("pw" + "=leaked")

        monkeypatch.setattr(auth, "live_request", broken)
        with capture_logs() as logs:
            answer = await browser.get("/signin", params={"request": "R" * 43})
        assert answer.status_code == 500
        assert answer.content == auth.FALLBACK_PAGE
        assert "leaked" not in str(logs)
        (line,) = [e for e in logs if e["event"] == "comms_auth_error"]
        assert line["error"].startswith("builtins.RuntimeError at app/")

    async def test_the_page_that_cannot_be_drawn(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Ms6: the drawing of comms' page fails -- the answer is still a
        page of comms."""
        def broken(*_: Any) -> str:
            raise KeyError("signin_heading")

        monkeypatch.setattr(auth, "draw_page", broken)
        answer = await browser.get("/signin")
        assert answer.status_code == 500
        assert answer.content == auth.FALLBACK_PAGE
        assert answer.headers["content-type"].startswith("text/html")
        assert answer.headers["cache-control"] == "no-store"


# ---------------------------------------------------------------------------
# the session's row: its form, its purge, its writers at once
# ---------------------------------------------------------------------------


async def _row(rid: UUID, key: str, minutes: int = 30) -> None:
    async with owner_session_factory()() as session:
        await session.execute(text(
            "INSERT INTO oauth_sessions (key_hash, recipient_id,"
            " request_key_hash, language, created_at, expires_at)"
            " VALUES (:key, :rid, :request, 'en', now(),"
            " now() + make_interval(mins => :minutes))"
        ), {"key": key, "rid": rid, "request": "b" * 64, "minutes": minutes})
        await session.commit()


class TestTheRow:
    async def test_thirty_minutes_held_by_the_database(self) -> None:
        """Ms3. The pair: thirty is taken."""
        rid = await _person()
        with pytest.raises(IntegrityError, match="ck_oauth_sessions_lifetime"):
            await _row(rid, "a" * 64, minutes=31)
        await _row(rid, "c" * 64)

    @pytest.mark.other_process("comms-worker")
    async def test_the_purge(self) -> None:
        rid = await _person()
        await _row(rid, "c" * 64)
        async with owner_session_factory()() as session:
            await session.execute(text(
                "INSERT INTO oauth_sessions VALUES ('" + "d" * 64 + "', :rid,"
                " '" + "b" * 64 + "', 'en', now() - interval '31 minutes',"
                " now() - interval '1 minute')"
            ), {"rid": rid})
            await session.commit()
        worker.reset_session_purge_gate()
        try:
            await worker.run_maintenance_pass()
        finally:
            worker.reset_session_purge_gate()
        async with owner_session_factory()() as session:
            keys = set((await session.scalars(text(
                "SELECT key_hash FROM oauth_sessions",
            ))).all())
        assert keys == {"c" * 64}
        assert await purge_sessions() == 0

    async def test_a_session_kept_while_the_person_is_held(self) -> None:
        """The writers (app/oauth/signin.py header): a snapshot holds the
        person's row FOR NO KEY UPDATE, not committed; a session of the
        person is made at once -- its foreign key's KEY SHARE does not
        wait."""
        rid = await _person()
        factory = owner_session_factory()
        async with factory() as holder:
            await holder.execute(text(
                "SELECT id FROM recipients WHERE id = :rid FOR NO KEY UPDATE",
            ), {"rid": rid})
            await asyncio.wait_for(_row(rid, "e" * 64), timeout=5)
            await holder.rollback()

    @pytest.mark.other_process("comms-worker")
    async def test_a_purge_never_waits_for_a_session_kept(self) -> None:
        rid = await _person()
        async with owner_session_factory()() as purge:
            await purge.execute(text(
                "DELETE FROM oauth_sessions WHERE expires_at <= now()",
            ))
            await asyncio.wait_for(_row(rid, "f" * 64), timeout=5)
            await purge.commit()


# ---------------------------------------------------------------------------
# the door does not lock the product (R-A)
# ---------------------------------------------------------------------------

_VICTIM = "victim@example.org"


async def _attempt_killed(browser: AsyncClient, form: str) -> int:
    """One attempt of the victim's address started on the door and killed
    by five wrong codes: the steps it took."""
    page = await _step(
        browser, "/signin/email", {"form": form, "address": _VICTIM},
    )
    assert page.status_code == 200, page.text
    for _ in range(5):
        await _step(browser, "/signin/email/code", {"form": form, "code": "000000"})
    return 12


class TestTheDoorDoesNotLockTheProduct:
    async def test_an_anonymous_locks_the_door_only(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """R-A (review 4.6, 1.1): an anonymous on the door -- three attempts
        of another's address, five wrong codes each, inside the door's
        limit -- locks the address on the door (its next start there is
        silent); the product's sign-in of that address still sends its
        letter, a reset too. Red before R-A: the product's start was
        silent."""
        monkeypatch.setattr(auth, "SIGNIN_LIMIT", AddressLimit(requests=60))
        _, form = await _signin(browser)
        steps = 1 + sum([await _attempt_killed(browser, form) for _ in range(3)])
        # Two steps a form since the page between: past the limit of one
        # address, which this test sets higher -- it is of the lock.
        assert steps == 37
        assert len(_CODES) == 3
        await _step(browser, "/signin/email", {"form": form, "address": _VICTIM})
        assert len(_CODES) == 3
        for purpose in (Purpose.SIGN_IN, Purpose.RESET):
            async with as_the_owner():  # comms-app's start
                product = await start_code_with_letter(
                    surface=Surface.PRODUCT, purpose=purpose, address=_VICTIM,
                )
            assert isinstance(product, CodeStarted)
            assert product.code is not None


# ---------------------------------------------------------------------------
# TX-1: a set of texts without the letter -- the e-mail's sign-in as off
# ---------------------------------------------------------------------------


def _without_the_letter(letter_profile: Path, *languages: str) -> None:
    """The profile with the letter's sheets taken out of `languages` (a set
    of texts that lacks them, app/profile/loader.py set_at_the_start), the
    door as the box gives it."""
    profile = load_profile(FileProfileSource(letter_profile))
    registry.reset()
    install_profile(replace(profile, templates={
        locale: {
            key: sheet for key, sheet in tree.items()
            if not (locale in languages and key == LOGIN_LETTER_TYPE)
        }
        for locale, tree in profile.templates.items()
    }))
    registry.register_oauth(_door())


class TestNoTextNoLetter:
    async def test_no_form_of_the_email_where_no_letter(
        self, browser: AsyncClient, letter_profile: Path,
    ) -> None:
        """The default without the letter: its page offers Telegram alone;
        ru, with its own letter, both."""
        _without_the_letter(letter_profile, "en")
        request = await _request()
        en = await browser.get(
            "/signin", params={"request": request},
            headers={"Accept-Language": "en"},
        )
        ru = await browser.get(
            "/signin", params={"request": request},
            headers={"Accept-Language": "ru"},
        )
        assert en.status_code == ru.status_code == 200
        assert '<form method="post" action="/signin/telegram">' in en.text
        assert 'action="/signin/email"' not in en.text
        assert '<form method="post" action="/signin/email">' in ru.text

    async def test_the_step_is_the_unknown_path(
        self, browser: AsyncClient, letter_profile: Path,
    ) -> None:
        """The step of a letter in that language -- the browser's changed
        since the form --: the same, no code started."""
        _, form = await _signin(browser)
        await browser.post("/signin/email", data={"form": form, "address": _ADDRESS})
        _without_the_letter(letter_profile, "en")
        assert (await browser.get("/signin/go")).status_code == 404
        assert _CODES == []

    async def test_the_post_is_the_unknown_path(
        self, browser: AsyncClient, letter_profile: Path,
    ) -> None:
        """A post of the e-mail's form in that language: as with the option
        off, the path unknown -- no code started, no letter."""
        _, form = await _signin(browser)
        _without_the_letter(letter_profile, "en")
        data = {"form": form, "address": _ADDRESS}
        unknown = await browser.post("/signin/nowhere", data=data)
        answer = await browser.post(
            "/signin/email", data=data, headers={"Accept-Language": "en"},
        )
        assert answer.status_code == unknown.status_code == 404
        assert answer.content == unknown.content
        async with owner_session_factory()() as session:
            count = await session.scalar(
                select(func.count()).select_from(Notification),
            )
        assert count == 0
