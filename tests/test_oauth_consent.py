"""O-7: the consent and the code of authorization.

comms-auth's routes of the consent (app/auth.py), mounted with its one
handler of errors on an application of the test: the door installed --
two roles of different rights --, the option's values. A person is in the
address book by a snapshot with roles, a request of /authorize kept as
/authorize keeps it, a session opened as the sign-in opens it, the client
known by a copy of its document.

Mutations (one run, each red here): a POST without the session's form
token taken (Mc1), a right outside the person's roles in the code (Mc2), a
right not shown on the page in the code (Mc2b), a code of 61 seconds (Mc3),
a code kept as itself (Mc4), a second POST that gives a second code (Mc5),
an inactive person given a code (Mc6), the state not given back (Mc7), a
denial that gives a code (Mc8), the session kept after the decision (Mc9),
the purge of a code alive (Mc10), the form held to 8 fields whatever the
profile (Mc11), to 4096 bytes whatever the profile (Mc11b), the policy of
the consent's form past comms itself (Mc12), a decided or dead request
told as a client not recognized (Mc15), a form without the cookie told so
(Mc16), a cookie beyond ASCII that breaks the form's check (Mc17), a
request gone under a session alive told as a client not recognized (Mc18),
the code given to the POST (Mc19), the POST answered by a redirect (Mc20),
/consent/go taken without the session's form token (Mc21), the rights shown
lost on the way to it (Mc22), a denial lost on the way (Mc23), a button
that can be pressed as the page comes (Mc24), the sign-in's cookie left
after the page (Mc25) or taken from another sign-in (Mc25b), a client not
reached told as not recognized (Mc26), a form that is not one told so
(Mc27).
"""

import asyncio
import hashlib
import html
import re
from collections.abc import AsyncIterator, Iterator
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient, Response
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

import app.auth as auth
from app import worker
from app.core.config import settings
from app.oauth import copies
from app.oauth.authorize import keep_request
from app.oauth.cimd import Client, NotAClient
from app.oauth.consent import LiveSession, decide, form_token, purge_codes
from app.oauth.copies import store_copy
from app.oauth.limits import AddressLimit
from app.oauth.signin import (
    SESSION_COOKIE,
    SIGNIN_COOKIE,
    SignInCookie,
    open_session,
)
from app.profile.oauth import OAuthDoor, OAuthGrants, OAuthTexts
from app.profile.registry import registry
from tests.helpers import owner_session_factory, upsert_snapshot
from tests.test_oauth_authorize import _CHALLENGE, _texts

_ISSUER = "https://auth.unit.example/"
_CLIENT_ID = "https://client.unit.example/c.json"
_CALLBACK = "https://client.unit.example/cb?keep=1"
_LOGO = "https://client.unit.example/logo.png"
_REQUEST = "R" * 43
# Two roles of different rights: `user` reads and writes the diary, `admin`
# reads and exports. Every right has its text: without one the door shows no
# page (app/profile/oauth.py consent_texts_missing).
_DOOR = OAuthDoor(
    grants=OAuthGrants(
        scopes=("read", "diary:write", "export"),
        roles={"user": ("read", "diary:write"), "admin": ("read", "export")},
    ),
    texts={
        language: OAuthTexts(
            page=_texts(language).page,
            scopes={**_texts(language).scopes, "export": f"{language} may export"},
        )
        for language in ("en", "ru")
    },
    page=None,
)


@pytest.fixture(autouse=True)
def box(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name, value in {
        "oauth_issuer": _ISSUER, "languages": "en,ru", "default_language": "en",
        "oauth_client_hosts": "claude.ai,client.unit.example",
    }.items():
        monkeypatch.setattr(settings, name, value)
    monkeypatch.setattr(auth, "SIGNIN_LIMIT", AddressLimit(requests=30))
    registry.register_oauth(_DOOR)
    yield
    registry.register_oauth(None)


def _application() -> FastAPI:
    application = FastAPI()
    application.middleware("http")(auth.one_handler_of_errors)
    application.add_api_route("/consent", auth.consent_route, methods=["GET"])
    application.add_api_route(
        "/consent", auth.consent_decided_route, methods=["POST"],
    )
    application.add_api_route("/consent/go", auth.consent_go_route, methods=["GET"])
    return application


@pytest.fixture
async def browser() -> AsyncIterator[AsyncClient]:
    async with AsyncClient(
        transport=ASGITransport(app=_application(), client=("203.0.113.7", 1)),
        base_url="https://auth.unit.example",
    ) as client:
        yield client


async def _client(name: str | None = "Unit Client", logo: str | None = _LOGO) -> None:
    async with owner_session_factory()() as session:
        await store_copy(session, Client(_CLIENT_ID, (_CALLBACK,), name, logo))
        await session.commit()


async def _person(roles: tuple[str, ...] = ("user",), **fields: Any) -> UUID:
    rid = uuid4()
    async with owner_session_factory()() as session:
        await upsert_snapshot(session, **{
            "recipient_id": rid, "telegram_id": None, "email": None,
            "locale": "ru", "timezone": None, "active": True, "roles": roles,
            **fields,
        })
        await session.commit()
    return rid


async def _signed_in(
    browser: AsyncClient, *, scopes: tuple[str, ...] = ("read", "diary:write"),
    state: str | None = "s-1", roles: tuple[str, ...] = ("user",),
    language: str = "ru", redirect_uri: str = _CALLBACK, request: str = _REQUEST,
) -> tuple[UUID, str]:
    """A request kept, a person, the session of the sign-in in the
    browser: the person and the session's value."""
    await keep_request(
        key_hash=hashlib.sha256(request.encode()).hexdigest(),
        client_id=_CLIENT_ID, redirect_uri=redirect_uri, code_challenge=_CHALLENGE,
        scopes=sorted(scopes), resource="https://api.unit.example/mcp/",
        state=state,
    )
    rid = await _person(roles)
    token = await open_session(
        recipient_id=rid,
        request_key_hash=hashlib.sha256(request.encode()).hexdigest(),
        language=language,
    )
    assert token is not None
    browser.cookies.set(SESSION_COOKIE, token, domain="auth.unit.example")
    return rid, token


async def _rows(table: str) -> list[Any]:
    async with owner_session_factory()() as session:
        return list((await session.execute(text(f"SELECT * FROM {table}"))).all())


async def _codes() -> list[Any]:
    async with owner_session_factory()() as session:
        return list((await session.execute(text(
            "SELECT key_hash, client_id, redirect_uri, code_challenge, scopes,"
            " resource, recipient_id, expires_at - created_at AS life"
            " FROM oauth_authorization_codes",
        ))).all())


def _back(answer: Response) -> dict[str, list[str]]:
    assert answer.status_code == 302, answer.text
    parts = urlsplit(answer.headers["location"])
    assert f"{parts.scheme}://{parts.netloc}{parts.path}" == (
        "https://client.unit.example/cb"
    )
    query = parse_qs(parts.query, keep_blank_values=True)
    assert query.pop("keep") == ["1"]
    return query


def _form_action(page: Response) -> set[str]:
    """Where the page's policy lets its form end: the sources of the one
    `form-action` of its Content-Security-Policy."""
    (directive,) = [
        words for part in page.headers["content-security-policy"].split(";")
        if (words := part.split()) and words[0] == "form-action"
    ]
    return set(directive[1:])


def _begin_again(answer: Response, language: str) -> None:
    """The page of a request decided or past its time: the brand's word to
    try again, not that the client is not recognized; no code, no way on."""
    assert answer.status_code == 410, answer.text
    assert f"<p>{language} signin_retry </p>" in answer.text
    assert "client_error" not in answer.text
    assert "invalid_request" not in answer.text
    assert "location" not in answer.headers
    assert "code=" not in answer.text


def _go(token: str, decision: str, rights: list[str]) -> str:
    """The address of /consent/go of a decision, as the page between
    gives it."""
    return "/consent/go?" + urlencode([
        ("form", form_token(token)), ("decision", decision),
        *[("right", right) for right in rights],
    ])


def _shown(page: Response) -> list[str]:
    return re.findall(r'name="right" value="([^"]+)"', page.text)


async def _post(
    browser: AsyncClient, token: str, decision: str, rights: list[str],
    form: str | None = None,
) -> Response:
    data: list[tuple[str, str]] = [
        ("form", form_token(token) if form is None else form),
        ("decision", decision), *[("right", right) for right in rights],
    ]
    return await _send(browser, data)


def _next(page: Response) -> str:
    """Where the page between sends the browser: the address of its one
    refresh, at once -- a page with no form and no link, so nothing on it
    can be pressed."""
    assert page.status_code == 200, page.text
    assert "location" not in page.headers
    for pressed in ("<form", "<button", "<a ", "<input"):
        assert pressed not in page.text
    (content,) = re.findall(
        r'<meta http-equiv="refresh" content="([^"]*)">', page.text,
    )
    seconds, _, address = html.unescape(content).partition(";url=")
    assert seconds == "0"
    return address


async def _decide(
    browser: AsyncClient, token: str, decision: str, rights: list[str],
) -> Response:
    """The decision as a browser makes it: the form, then the page between
    followed."""
    return await browser.get(
        _next(await _post(browser, token, decision, rights)),
    )


async def _send(browser: AsyncClient, data: list[tuple[str, str]]) -> Response:
    """A form as a browser posts it: urlencoded, a field more than once."""
    return await browser.post(
        "/consent", content=urlencode(data),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )


# ---------------------------------------------------------------------------
# the page
# ---------------------------------------------------------------------------


class TestThePage:
    async def test_the_client_and_the_rights(self, browser: AsyncClient) -> None:
        """The client by its name and logo, the rights to grant -- the
        request's and the person's roles' -- with their texts, in the
        person's language; Allow and Deny under the session's form token."""
        await _client()
        _, token = await _signed_in(browser, scopes=("read", "diary:write", "export"))
        page = await browser.get("/consent")
        assert page.status_code == 200, page.text
        assert "<h1>ru consent_heading Unit Client</h1>" in page.text
        assert (
            f'<img src="{_LOGO}" alt="" referrerpolicy="no-referrer">' in page.text
        )
        assert "<li>ru may read</li>" in page.text
        assert "<li>ru may diary:write</li>" in page.text
        assert "export" not in page.text
        assert _shown(page) == ["diary:write", "read"]
        assert f'name="form" value="{form_token(token)}"' in page.text
        assert '!important">ru consent_allow Unit Client</button>' in page.text
        assert '!important">ru consent_deny Unit Client</button>' in page.text
        assert "frame-ancestors 'none'" in page.headers["content-security-policy"]

    async def test_no_name_no_logo(self, browser: AsyncClient) -> None:
        await _client(name=None, logo=None)
        await _signed_in(browser)
        page = await browser.get("/consent")
        assert "<h1>ru consent_heading client.unit.example</h1>" in page.text
        assert "<img" not in page.text

    async def test_nothing_to_grant(self, browser: AsyncClient) -> None:
        """No right of the request among the person's: the brand's word,
        Deny alone, no right to post."""
        await _client()
        await _signed_in(browser, scopes=("export",))
        page = await browser.get("/consent")
        assert page.status_code == 403
        assert "ru nothing_to_grant" in page.text
        assert 'value="deny"' in page.text and 'value="allow"' not in page.text
        assert _shown(page) == []
        assert _form_action(page) == {"'self'"}

    @pytest.mark.parametrize("given", ["no-cookie", "unknown", "dead-session"])
    async def test_no_session_no_page(
        self, browser: AsyncClient, given: str,
    ) -> None:
        """Mc15. No session alive: the page to begin again, in the
        browser's language -- it was a 400 that the client is not
        recognized."""
        await _client()
        await _signed_in(browser)
        if given == "no-cookie":
            browser.cookies.clear()
        elif given == "unknown":
            browser.cookies.set(SESSION_COOKIE, "x" * 43, domain="auth.unit.example")
        else:
            async with owner_session_factory()() as session:
                await session.execute(text(
                    "UPDATE oauth_sessions SET created_at = now() - interval"
                    " '31 minutes', expires_at = now() - interval '1 minute'",
                ))
                await session.commit()
        _begin_again(await browser.get("/consent"), "en")

    async def test_a_dead_request(self, browser: AsyncClient) -> None:
        """Mc18. The request past its time under a session alive: the page
        to begin again, in the person's language, on GET and on POST -- it
        was a 400 that the client is not recognized."""
        await _client()
        _, token = await _signed_in(browser)
        async with owner_session_factory()() as session:
            await session.execute(text(
                "UPDATE oauth_authorization_requests SET created_at = now() -"
                " interval '31 minutes', expires_at = now() - interval '1 minute'",
            ))
            await session.commit()
        _begin_again(await browser.get("/consent"), "ru")
        _begin_again(await _post(browser, token, "allow", ["read"]), "ru")
        _begin_again(await browser.get(_go(token, "allow", ["read"])), "ru")
        assert await _codes() == []

    async def test_a_person_no_longer_active(self, browser: AsyncClient) -> None:
        await _client()
        rid, _ = await _signed_in(browser)
        async with owner_session_factory()() as session:
            await upsert_snapshot(session, **{
                "recipient_id": rid, "telegram_id": None, "email": None,
                "locale": "ru", "timezone": None, "active": False,
                "roles": ("user",),
            })
            await session.commit()
        answer = await browser.get("/consent")
        assert answer.status_code == 403
        assert "ru not_in_product" in answer.text

    async def test_a_client_no_longer_known(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Its server answers, and not with a document."""

        async def fetch(url: Any) -> NotAClient:
            return NotAClient.STATUS

        monkeypatch.setattr(copies, "fetch_document", fetch)
        await _signed_in(browser)
        answer = await browser.get("/consent")
        assert answer.status_code == 400
        assert "<code>invalid_client</code>" in answer.text

    @pytest.mark.parametrize("why", [
        NotAClient.UNRESOLVED, NotAClient.UNREACHABLE, NotAClient.TIMEOUT,
    ])
    async def test_a_client_not_reached(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
        why: NotAClient,
    ) -> None:
        """Mc26. The network did not give its document: the page to try
        again, 502, in the person's language -- was a 400 that the client
        is not recognized."""

        async def fetch(url: Any) -> NotAClient:
            return why

        monkeypatch.setattr(copies, "fetch_document", fetch)
        await _signed_in(browser)
        answer = await browser.get("/consent")
        assert answer.status_code == 502
        assert "<p>ru signin_retry </p>" in answer.text
        assert "client_error" not in answer.text


class TestTheFirstSecond:
    @pytest.mark.parametrize("scopes", [("read",), ("export",)])
    async def test_no_button_as_the_page_comes(
        self, browser: AsyncClient, scopes: tuple[str, ...],
    ) -> None:
        """Mc24. Allow and Deny -- or Deny alone -- are hidden for a second
        by the page's own style, each by its own, which a rule of the
        brand's frame does not undo: `visibility`, which neither a pointer
        nor a key reaches, not a colour. That a browser does so is seen in
        a browser alone (the tests' client has no time)."""
        await _client()
        await _signed_in(browser, scopes=scopes)
        page = await browser.get("/consent")
        buttons = re.findall(r"<button[^>]*>", page.text)
        assert len(buttons) == (2 if scopes == ("read",) else 1)
        for button in buttons:
            assert 'style="animation:comms-wait 1s step-end !important"' in button
        assert (
            "<style>@keyframes comms-wait{from{visibility:hidden}}</style>"
            in page.text
        )
        assert "style-src 'unsafe-inline'" in (
            page.headers["content-security-policy"]
        )


class TestTheSignInsCookie:
    @pytest.mark.parametrize("whose", ["this", "another"])
    async def test_taken_by_the_page(
        self, browser: AsyncClient, whose: str,
    ) -> None:
        """Mc25, Mc25b. The page of the consent takes the cookie of the
        sign-in it came of -- its forms are behind -- and leaves that of
        another sign-in begun since in the browser."""
        await _client()
        await _signed_in(browser)
        cookie = SignInCookie(_REQUEST if whose == "this" else "Z" * 43, "F" * 43)
        browser.cookies.set(
            SIGNIN_COOKIE, cookie.value(), domain="auth.unit.example",
        )
        assert (await browser.get("/consent")).status_code == 200
        assert (SIGNIN_COOKIE in browser.cookies) is (whose == "another")


class TestWhereTheFormEnds:
    @pytest.mark.parametrize("uri", [
        "https://client.unit.example/cb", "http://localhost:53682/cb",
        "http://[::1]:53682/cb",
    ])
    async def test_at_comms_itself(self, browser: AsyncClient, uri: str) -> None:
        """Mc12. The page's `form-action` -- read of the answer: the tests'
        client enforces no policy -- lets the form end at comms alone,
        whatever the client: the form is answered by a page, and the client
        is reached from that one. It named any https address and a loopback
        client's origin while the form's own redirects led to the client."""
        await _client()
        _, token = await _signed_in(browser, redirect_uri=uri)
        page = await browser.get("/consent")
        assert page.status_code == 200
        assert _form_action(page) == {"'self'"}
        answer = await _decide(browser, token, "allow", _shown(page))
        assert answer.status_code == 302
        assert answer.headers["location"].startswith(f"{uri}?code=")


# ---------------------------------------------------------------------------
# the decision
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("_known")
class TestTheDecision:
    @pytest.fixture
    async def _known(self) -> None:
        await _client()

    async def test_allowed_a_code(self, browser: AsyncClient) -> None:
        """Mc3, Mc4, Mc7, Mc9. The code to the client's redirect_uri with
        the state; kept as its SHA-256, with what it was given for, for 60
        seconds; the request and the session spent."""
        rid, token = await _signed_in(browser)
        answer = await _decide(browser, token, "allow", ["read", "diary:write"])
        back = _back(answer)
        (code,) = back["code"]
        assert back["state"] == ["s-1"] and set(back) == {"code", "state"}
        (row,) = await _codes()
        assert row.key_hash == hashlib.sha256(code.encode()).hexdigest()
        assert (row.client_id, row.redirect_uri, row.code_challenge) == (
            _CLIENT_ID, _CALLBACK, _CHALLENGE,
        )
        assert (row.scopes, row.recipient_id) == (["diary:write", "read"], rid)
        assert row.resource == "https://api.unit.example/mcp/"
        assert row.life.total_seconds() == 60
        assert await _rows("oauth_authorization_requests") == []
        assert await _rows("oauth_sessions") == []
        assert "max-age=0" in answer.headers["set-cookie"].lower()

    async def test_denied_no_code(self, browser: AsyncClient) -> None:
        """Mc8, Mc9. access_denied and the state; no code; the request and
        the session spent."""
        _, token = await _signed_in(browser)
        back = _back(await _decide(browser, token, "deny", ["read"]))
        assert back["error"] == ["access_denied"] and back["state"] == ["s-1"]
        assert back["error_description"][0].isascii()
        assert await _codes() == []
        assert await _rows("oauth_authorization_requests") == []
        assert await _rows("oauth_sessions") == []

    async def test_no_state_none_given_back(self, browser: AsyncClient) -> None:
        """Mc7, the pair."""
        _, token = await _signed_in(browser, state=None)
        back = _back(await _decide(browser, token, "allow", ["read"]))
        assert set(back) == {"code"}

    async def test_never_more_than_the_roles(self, browser: AsyncClient) -> None:
        """Mc2. A right the form adds beyond the person's roles is not
        granted, though the request asked it."""
        _, token = await _signed_in(browser, scopes=("read", "export"))
        _back(await _decide(browser, token, "allow", ["read", "export"]))
        (row,) = await _codes()
        assert row.scopes == ["read"]

    async def test_never_more_than_shown(self, browser: AsyncClient) -> None:
        """Mc2b, Mc22. A role that gained a right after the page was shown gives
        it not: only what was shown is granted."""
        rid, token = await _signed_in(browser, scopes=("read", "export"))
        page = await browser.get("/consent")
        shown = _shown(page)
        assert shown == ["read"]
        async with owner_session_factory()() as session:
            await upsert_snapshot(session, **{
                "recipient_id": rid, "telegram_id": None, "email": None,
                "locale": "ru", "timezone": None, "active": True,
                "roles": ("user", "admin"),
            })
            await session.commit()
        _back(await _decide(browser, token, "allow", shown))
        (row,) = await _codes()
        assert row.scopes == ["read"]

    async def test_a_right_lost_meanwhile(self, browser: AsyncClient) -> None:
        """A role lost after the form was posted: what is left is granted;
        nothing left -- access_denied, no code."""
        rid, token = await _signed_in(browser, scopes=("diary:write",))
        way = _next(await _post(browser, token, "allow", ["diary:write"]))
        async with owner_session_factory()() as session:
            await upsert_snapshot(session, **{
                "recipient_id": rid, "telegram_id": None, "email": None,
                "locale": "ru", "timezone": None, "active": True,
                "roles": ("admin",),
            })
            await session.commit()
        back = _back(await browser.get(way))
        assert back["error"] == ["access_denied"]
        assert await _codes() == []

    async def test_an_inactive_person_no_code(self, browser: AsyncClient) -> None:
        """Mc6: inactive at the decision -- access_denied to the client,
        no code."""
        rid, token = await _signed_in(browser)
        async with owner_session_factory()() as session:
            await upsert_snapshot(session, **{
                "recipient_id": rid, "telegram_id": None, "email": None,
                "locale": "ru", "timezone": None, "active": False,
                "roles": ("user",),
            })
            await session.commit()
        back = _back(await _decide(browser, token, "allow", ["read"]))
        assert back["error"] == ["access_denied"] and back["state"] == ["s-1"]
        assert await _codes() == []

    @pytest.mark.parametrize("decision", ["allow", "deny"])
    async def test_the_button_pressed_twice(
        self, browser: AsyncClient, decision: str,
    ) -> None:
        """Mc19, Mc20, Mc23. The form posted twice before its answer came
        -- a double click --: both are answered by the page between, and
        nothing is decided yet; the browser follows the last one, once --
        the decision reaches the client. The POST gave the code itself: the
        second one cancelled the way of the first in the browser, was
        refused, and the code was lost."""
        await _client()
        _, token = await _signed_in(browser)
        first = await _post(browser, token, decision, ["read"])
        second = await _post(browser, token, decision, ["read"])
        assert _next(first) == _next(second) == _go(token, decision, ["read"])
        assert "<h1>ru consent_heading Unit Client</h1>" in second.text
        assert "set-cookie" not in second.headers
        assert await _codes() == []
        assert len(await _rows("oauth_authorization_requests")) == 1
        assert len(await _rows("oauth_sessions")) == 1
        back = _back(await browser.get(_next(second)))
        assert ("code" in back) is (decision == "allow")
        assert len(await _codes()) == (1 if decision == "allow" else 0)

    @pytest.mark.parametrize("step", ["form", "go"])
    @pytest.mark.parametrize("cookie", ["gone", "kept"])
    async def test_once(
        self, browser: AsyncClient, step: str, cookie: str,
    ) -> None:
        """Mc5, Mc15, Mc16. After the decision the form posted again, or
        the page of the way opened again: the page to begin again, no
        second code. As a browser sends it -- the answer that decided took
        the cookie away -- and with the cookie, sent before that answer
        came."""
        _, token = await _signed_in(browser)
        _back(await _decide(browser, token, "allow", ["read"]))
        assert len(await _codes()) == 1
        if cookie == "kept":
            browser.cookies.set(SESSION_COOKIE, token, domain="auth.unit.example")
        else:
            assert SESSION_COOKIE not in browser.cookies
        again = (
            await _post(browser, token, "allow", ["read"]) if step == "form"
            else await browser.get(_go(token, "allow", ["read"]))
        )
        _begin_again(again, "en")
        assert len(await _codes()) == 1

    @pytest.mark.parametrize("step", ["form", "go"])
    @pytest.mark.parametrize("given", ["none", "other", "no-cookie", "decision"])
    async def test_the_session_s_form_token(
        self, browser: AsyncClient, step: str, given: str,
    ) -> None:
        """Mc1, Mc16, Mc21: the form of another site -- or none --, and its
        link to the way itself, are refused and nothing is spent. Without
        the cookie, which a form of another site comes without, it is told
        as a request decided: comms cannot tell the two apart, and neither
        decides anything."""
        _, token = await _signed_in(browser)
        data: list[tuple[str, str]] = [
            ("form", form_token(token)), ("decision", "allow"), ("right", "read"),
        ]
        if given == "none":
            data = data[1:]
        elif given == "other":
            data[0] = ("form", form_token("y" * 43))
        elif given == "decision":
            data[1] = ("decision", "maybe")
        else:
            browser.cookies.clear()
        answer = (
            await _send(browser, data) if step == "form"
            else await browser.get(f"/consent/go?{urlencode(data)}")
        )
        if given == "no-cookie":
            _begin_again(answer, "en")
        else:
            assert answer.status_code == 400
            assert "<p>en signin_retry </p>" in answer.text
            assert "client_error" not in answer.text
        assert await _codes() == []
        assert len(await _rows("oauth_authorization_requests")) == 1

    async def test_a_cookie_beyond_ascii(self, browser: AsyncClient) -> None:
        """Mc17. A cookie comms never set: the form is refused as not its
        own, no error of comms' own."""
        await _signed_in(browser)
        browser.cookies.clear()
        answer = await browser.post(
            "/consent",
            content=urlencode([("form", "F" * 43), ("decision", "allow")]),
            headers=[
                (b"content-type", b"application/x-www-form-urlencoded"),
                (b"cookie", SESSION_COOKIE.encode() + b"=\xe9"),
            ],
        )
        assert answer.status_code == 400
        assert len(await _rows("oauth_authorization_requests")) == 1

    async def test_two_decisions_at_once(self) -> None:
        """Mc5 on real sessions: the second decision waits on the request's
        row the first holds, then finds it taken -- one code."""
        rid = await _person()
        request_key = hashlib.sha256(_REQUEST.encode()).hexdigest()
        await keep_request(
            key_hash=request_key, client_id=_CLIENT_ID, redirect_uri=_CALLBACK,
            code_challenge=_CHALLENGE, scopes=["read"],
            resource="https://api.unit.example/mcp/", state=None,
        )
        token = await open_session(
            recipient_id=rid, request_key_hash=request_key, language="en",
        )
        assert token is not None
        live = LiveSession(
            key_hash=hashlib.sha256(token.encode()).hexdigest(),
            recipient_id=rid, request_key_hash=request_key, language="en",
        )
        factory = owner_session_factory()
        async with factory() as holder:
            await holder.execute(text(
                "DELETE FROM oauth_authorization_requests WHERE key_hash = :k",
            ), {"k": request_key})
            pid = await holder.scalar(text("SELECT pg_backend_pid()"))
            second = asyncio.create_task(
                decide(live, allow=True, shown=["read"], door=_DOOR),
            )
            for _ in range(500):
                async with factory() as probe:
                    waiting = await probe.scalar(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE"
                        " CAST(:pid AS integer) = ANY(pg_blocking_pids(pid))",
                    ), {"pid": pid})
                if waiting:
                    break
                assert not second.done()
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("the second decision never waited")
            await holder.commit()
        assert await second is None
        assert await _codes() == []


def _many(count: int) -> OAuthDoor:
    """A door of `count` rights of the longest form -- 64 characters, 61 of
    them `:`, which a form carries as %3A: 193 bytes a field --, all given
    by the role `user`, each with its text."""
    rights = tuple(f"r{index:02d}" + ":" * 61 for index in range(count))
    texts = {
        language: OAuthTexts(
            page=_DOOR.texts[language].page,
            scopes={right: f"right {index}" for index, right in enumerate(rights)},
        )
        for language in ("en", "ru")
    }
    return OAuthDoor(
        grants=OAuthGrants(scopes=rights, roles={"user": rights}),
        texts=texts, page=None,
    )


class TestManyRights:
    @pytest.mark.parametrize("count", [10, 30])
    @pytest.mark.parametrize("decision", ["allow", "deny"])
    async def test_every_right_shown_and_decided(
        self, browser: AsyncClient, count: int, decision: str,
    ) -> None:
        """Mc11, Mc11b. A profile of 10 rights, and of 30 -- the longest
        names, 30 x 193 bytes past 4096: the page shows every one, and its
        form -- a field of each right, the form token, the decision -- is
        taken, allowed or denied. The form was held to 8 fields and 4096
        bytes whatever the profile: from 7 rights on no decision at all,
        not even a denial; the bounds are now the profile's, n + 2 fields
        and 512 + n x 199 bytes."""
        door = _many(count)
        registry.register_oauth(door)
        await _client()
        _, token = await _signed_in(browser, scopes=door.grants.scopes)
        shown = _shown(await browser.get("/consent"))
        assert shown == sorted(door.grants.scopes)
        answer = await _decide(browser, token, decision, shown)
        back = _back(answer)
        if decision == "allow":
            (row,) = await _codes()
            assert sorted(row.scopes) == sorted(door.grants.scopes)
            assert set(back) == {"code", "state"}
        else:
            assert back["error"] == ["access_denied"] and await _codes() == []

    async def test_a_field_more_than_the_page_s(self, browser: AsyncClient) -> None:
        """Mc11. One field more than a page of the profile can hold -- a
        right repeated past n + 2 -- is refused, as a form past its bound."""
        door = _many(10)
        registry.register_oauth(door)
        await _client()
        _, token = await _signed_in(browser, scopes=door.grants.scopes)
        rights = list(door.grants.scopes)
        over = await _post(browser, token, "allow", [*rights, rights[0]])
        assert over.status_code == 400
        assert await _codes() == []
        assert (await _decide(browser, token, "allow", rights)).status_code == 302


# ---------------------------------------------------------------------------
# the code's row: its form, its purge
# ---------------------------------------------------------------------------


class TestTheRow:
    async def _row(self, rid: UUID, key: str, seconds: int) -> None:
        async with owner_session_factory()() as session:
            await session.execute(text(
                "INSERT INTO oauth_authorization_codes (key_hash, client_id,"
                " redirect_uri, code_challenge, scopes, resource, recipient_id,"
                " created_at, expires_at) VALUES (:key, 'c', 'r', :challenge,"
                " ARRAY['read'], 'm', :rid, now() - make_interval(secs => :age),"
                " now() - make_interval(secs => :age)"
                " + make_interval(secs => :seconds))"
            ), {
                "key": key, "challenge": _CHALLENGE, "rid": rid,
                "seconds": seconds, "age": 120 if key.startswith("d") else 0,
            })
            await session.commit()

    async def test_sixty_seconds_held_by_the_database(self) -> None:
        """Mc3. The pair: sixty is taken."""
        rid = await _person()
        refused = "ck_oauth_authorization_codes_lifetime"
        with pytest.raises(IntegrityError, match=refused):
            await self._row(rid, "a" * 64, 61)
        await self._row(rid, "c" * 64, 60)

    @pytest.mark.other_process("comms-worker")
    async def test_the_purge(self) -> None:
        """Mc10. The worker deletes the dead codes, the live one stays."""
        rid = await _person()
        await self._row(rid, "c" * 64, 60)
        await self._row(rid, "d" * 64, 60)
        worker.reset_code_purge_gate()
        try:
            await worker.run_maintenance_pass()
        finally:
            worker.reset_code_purge_gate()
        assert [row.key_hash for row in await _codes()] == ["c" * 64]
        assert await purge_codes() == 0
