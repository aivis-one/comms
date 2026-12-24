"""O-6: the metadata of the authorization server and GET /authorize.

comms-auth's handlers (app/auth.py metadata, authorize_route), mounted on
an application of the test with the option's values the box gives: the
installed door of the profile (rights, texts, frame), comms' public
address with its trailing `/`, the product's MCP, the hosts of the
clients' documents. A client is known by a copy of its document kept
(app/oauth/copies.py store_copy) -- no request leaves the suite. Its own
process, its routes by the option and its start on its keys are
tests/test_comms_auth.py's; the keys of its role are
tests/test_process_keys.py's.

Mutations (one run, each red here): an unknown client redirected (Mq1),
a redirect_uri not the client's redirected (Mq2), `plain` taken (Mq3), a
foreign resource taken (Mq4), a right not of the profile taken (Mq5), the
state lost in a refusal (Mq6), `iss` declared in the metadata (Mq7),
the issuer with its `/` (Mq9), the resource compared as written (Mq10),
the resource kept as the client wrote it (Mq10b), no scope refused
(Mq11), an exception's text in an answer (Mq12), the first language of
the header whatever its weight (Mq13), a brand's text
not escaped (Mq14), the purge of a request not past its time (Mq17), the
CHECK of the times out of the migration (Mq18), the limit of an IPv6
address by the whole address (Mq20).
"""

import asyncio
import hashlib
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import Interval, bindparam, text
from sqlalchemy.exc import IntegrityError
from structlog.testing import capture_logs

import app.auth as auth
from app import worker
from app.core.addresses import client_address_key
from app.core.config import settings
from app.oauth import authorize as authorize_module
from app.oauth import copies
from app.oauth.authorize import (
    MAX_STATE_LEN,
    REQUEST_LIFETIME,
    purge_authorization_requests,
)
from app.oauth.cimd import Client, NotAClient
from app.oauth.copies import store_copy
from app.oauth.limits import REQUESTS, WINDOW_SECONDS, AddressLimit
from app.oauth.page import page_language
from app.profile.oauth import OAuthDoor, OAuthGrants, OAuthTexts
from app.profile.registry import registry
from tests.helpers import owner_session_factory
from tests.test_oauth_profile import VELO_SCOPES, page_texts

_ISSUER = "https://auth.unit.example/"
_RESOURCE = "https://api.unit.example/mcp/"
_HOST = "client.unit.example"
_CLIENT_ID = f"https://{_HOST}/oauth/client.json"
_CALLBACK = f"https://{_HOST}/cb?keep=1"
_NAME = "Unit Client"
# BASE64URL(SHA256(x)): 43 characters.
_CHALLENGE = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"


def _texts(language: str) -> OAuthTexts:
    section = page_texts(language)
    scopes = section.pop("scopes")
    return OAuthTexts(page=section, scopes=scopes)


def _door(page: str | None = None, **page_overrides: str) -> OAuthDoor:
    texts = {language: _texts(language) for language in ("en", "ru")}
    if page_overrides:
        texts["en"] = OAuthTexts(
            page={**texts["en"].page, **page_overrides}, scopes=texts["en"].scopes,
        )
    return OAuthDoor(
        grants=OAuthGrants(
            scopes=tuple(VELO_SCOPES), roles={"user": tuple(VELO_SCOPES)},
        ),
        texts=texts, page=page,
    )


@pytest.fixture
def door(monkeypatch: pytest.MonkeyPatch) -> Iterator[OAuthDoor]:
    """The option's values as a box gives them, the door installed, a
    fresh limit."""
    monkeypatch.setattr(settings, "oauth_issuer", _ISSUER)
    monkeypatch.setattr(settings, "oauth_resource_url", _RESOURCE)
    monkeypatch.setattr(settings, "oauth_client_hosts", f"claude.ai,{_HOST}")
    monkeypatch.setattr(settings, "languages", "en,ru")
    monkeypatch.setattr(settings, "default_language", "en")
    monkeypatch.setattr(auth, "LIMIT", AddressLimit())
    installed = _door()
    registry.register_oauth(installed)
    yield installed
    registry.register_oauth(None)


def _application() -> FastAPI:
    """The routes of the test, with comms-auth's one handler of errors."""
    application = FastAPI()
    application.middleware("http")(auth.one_handler_of_errors)
    application.add_api_route(
        "/.well-known/oauth-authorization-server", auth.metadata, methods=["GET"],
    )
    application.add_api_route("/authorize", auth.authorize_route, methods=["GET"])
    return application


@pytest.fixture
async def browser(door: OAuthDoor) -> AsyncIterator[AsyncClient]:
    async with AsyncClient(
        transport=ASGITransport(app=_application(), client=("203.0.113.7", 50000)),
        base_url="https://auth.unit.example",
    ) as client:
        yield client


@pytest.fixture
async def known() -> Client:
    """The client known: its document's copy, fresh."""
    client = Client(_CLIENT_ID, (_CALLBACK, "http://127.0.0.1/cb"), _NAME, None)
    async with owner_session_factory()() as session:
        await store_copy(session, client)
        await session.commit()
    return client


@pytest.fixture
def no_fetch(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """A document never fetched: every fetch is an outage, counted."""
    fetched: list[str] = []

    async def fetch(url: Any) -> NotAClient:
        fetched.append(str(url))
        return NotAClient.UNREACHABLE

    monkeypatch.setattr(copies, "fetch_document", fetch)
    return fetched


def _query(**overrides: Any) -> list[tuple[str, str]]:
    base: dict[str, Any] = {
        "response_type": "code", "client_id": _CLIENT_ID,
        "redirect_uri": _CALLBACK, "code_challenge": _CHALLENGE,
        "code_challenge_method": "S256", "resource": _RESOURCE,
        "scope": "read diary:write", "state": "s-1",
    }
    base.update(overrides)
    pairs: list[tuple[str, str]] = []
    for key, value in base.items():
        if value is None:
            continue
        for one in value if isinstance(value, list) else [value]:
            pairs.append((key, one))
    return pairs


def _back(location: str) -> dict[str, list[str]]:
    """The query of a redirect to the client's callback."""
    parts = urlsplit(location)
    assert f"{parts.scheme}://{parts.netloc}{parts.path}" == f"https://{_HOST}/cb"
    return parse_qs(parts.query, keep_blank_values=True)


async def _rows() -> list[Any]:
    async with owner_session_factory()() as session:
        return list((await session.execute(text(
            "SELECT key_hash, client_id, redirect_uri, code_challenge, scopes,"
            " resource, state, expires_at - created_at AS life"
            " FROM oauth_authorization_requests",
        ))).all())


# ---------------------------------------------------------------------------
# the metadata
# ---------------------------------------------------------------------------


class TestTheMetadata:
    async def test_the_fields_of_the_form(self, browser: AsyncClient) -> None:
        """Mq7, Mq9. Section 2 of the form, edition 7: no `iss` in the
        answer of /authorize, so no field says it; the issuer without its
        `/`, every address under it; the rights of the profile; the
        revocation, as the token endpoint, without client authentication
        (O-8: without the field RFC 8414 means client_secret_basic -- was
        absent until O-8 made /revoke answer)."""
        answer = await browser.get("/.well-known/oauth-authorization-server")
        assert answer.status_code == 200
        issuer = "https://auth.unit.example"
        assert answer.json() == {
            "issuer": issuer,
            "authorization_endpoint": f"{issuer}/authorize",
            "token_endpoint": f"{issuer}/token",
            "revocation_endpoint": f"{issuer}/revoke",
            "revocation_endpoint_auth_methods_supported": ["none"],
            "jwks_uri": f"{issuer}/.well-known/jwks.json",
            "scopes_supported": VELO_SCOPES,
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["none"],
            "client_id_metadata_document_supported": True,
        }
        assert "authorization_response_iss_parameter_supported" not in answer.text


# ---------------------------------------------------------------------------
# before the client is known: a page of comms
# ---------------------------------------------------------------------------


class TestBeforeTheClient:
    @pytest.mark.usefixtures("known")
    @pytest.mark.parametrize(("change", "error", "named"), [
        ({"client_id": None}, "invalid_request", ""),
        ({"client_id": ""}, "invalid_request", ""),
        ({"client_id": [_CLIENT_ID, _CLIENT_ID]}, "invalid_request", ""),
        ({"client_id": "https://elsewhere.example/c.json"}, "invalid_client", ""),
        ({"client_id": "http://client.unit.example/c.json"}, "invalid_client", ""),
        ({"redirect_uri": None}, "invalid_request", _NAME),
        ({"redirect_uri": [_CALLBACK, _CALLBACK]}, "invalid_request", _NAME),
        ({"redirect_uri": "https://attacker.example/cb"}, "invalid_request", _NAME),
        ({"redirect_uri": f"https://{_HOST}/cb"}, "invalid_request", _NAME),
    ], ids=lambda value: str(value)[:40])
    async def test_a_page_never_a_redirect(
        self, browser: AsyncClient, change: dict[str, Any], error: str, named: str,
    ) -> None:
        """Mq1, Mq2. Nothing vouches for the redirect_uri: comms' page,
        400, the word of OAuth, the client named by its document or not at
        all -- and the browser stays."""
        answer = await browser.get("/authorize", params=_query(**change))
        assert answer.status_code == 400
        assert "location" not in answer.headers
        assert answer.headers["content-type"].startswith("text/html")
        assert f"<code>{error}</code>" in answer.text
        assert f"<p>en client_error {named}</p>" in answer.text
        assert await _rows() == []

    async def test_a_client_on_a_listed_host_not_reached(
        self, browser: AsyncClient, no_fetch: list[str],
    ) -> None:
        """Mq2b. A document the network did not give, no copy: the page to
        try again, 502 -- it said that the client is not recognized, which
        nobody knows."""
        answer = await browser.get("/authorize", params=_query())
        assert answer.status_code == 502
        assert "<p>en signin_retry </p>" in answer.text
        assert "client_error" not in answer.text and "<code>" not in answer.text
        assert no_fetch == [_CLIENT_ID]
        assert await _rows() == []

    async def test_a_client_that_answers_no_document(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The pair: the client's server answered, and not with a document
        (a 404, a redirect): invalid_client, the client named by its host
        -- one of the instance's."""

        async def fetch(url: Any) -> NotAClient:
            return NotAClient.STATUS

        monkeypatch.setattr(copies, "fetch_document", fetch)
        answer = await browser.get("/authorize", params=_query())
        assert answer.status_code == 400
        assert "<code>invalid_client</code>" in answer.text
        assert f"<p>en client_error {_HOST}</p>" in answer.text

    @pytest.mark.parametrize("name", ["Unit\x00Client", "Unit\ud800", "\u202eUnit"])
    async def test_a_name_not_to_show(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch, name: str,
    ) -> None:
        """Mr3, on the route. A document whose name the database cannot
        keep (a NUL, a lone surrogate) was a 500 on every /authorize -- its
        copy failed and the next call fetched it again; one with a mark of
        bidi was kept and shown on the consent and in the product's
        listing. Now each is a client refused: invalid_client, comms' page
        naming the client by its host, nothing kept -- no copy for the
        page or the listing to show, no request."""

        async def fetch(url: Any) -> dict[str, Any]:
            return {
                "client_id": _CLIENT_ID, "client_name": name,
                "redirect_uris": [_CALLBACK],
            }

        monkeypatch.setattr(copies, "fetch_document", fetch)
        answer = await browser.get("/authorize", params=_query())
        assert answer.status_code == 400, answer.text
        assert "<code>invalid_client</code>" in answer.text
        assert f"<p>en client_error {_HOST}</p>" in answer.text
        async with owner_session_factory()() as session:
            kept = await session.scalar(text(
                "SELECT count(*) FROM oauth_client_documents",
            ))
        assert kept == 0
        assert await _rows() == []

    async def test_a_stale_copy_and_a_crooked_document(
        self, browser: AsyncClient, known: Client,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """N1 (R-G). The copy past its day, the document fetched again come
        crooked: the copy goes and the client is refused -- invalid_client,
        not the one handler's 500 (the role had no DELETE on the copies:
        every /authorize of the client was a 500 until the worker's purge).
        As comms-auth's role, as every test of the door."""

        async def fetch(url: Any) -> dict[str, Any]:
            return {"client_id": _CLIENT_ID, "redirect_uris": "not a list"}

        monkeypatch.setattr(copies, "fetch_document", fetch)
        async with owner_session_factory()() as session:
            await session.execute(text(
                "UPDATE oauth_client_documents"
                " SET fetched_at = fetched_at - interval '25 hours'",
            ))
            await session.commit()
        answer = await browser.get("/authorize", params=_query())
        assert answer.status_code == 400, answer.text
        assert "<code>invalid_client</code>" in answer.text
        async with owner_session_factory()() as session:
            kept = await session.scalar(text(
                "SELECT count(*) FROM oauth_client_documents",
            ))
        assert kept == 0
        assert await _rows() == []

    async def test_a_loopback_callback_on_any_port(
        self, browser: AsyncClient, known: Client,
    ) -> None:
        """RFC 8252: a loopback redirect_uri of the document, any port --
        the pair of the refusals above."""
        answer = await browser.get(
            "/authorize", params=_query(redirect_uri="http://127.0.0.1:53219/cb"),
        )
        assert answer.status_code == 302
        assert answer.headers["location"].startswith(
            "https://auth.unit.example/signin?request=",
        )


# ---------------------------------------------------------------------------
# after it: a redirect with the error
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("known")
class TestAfterTheClient:
    @pytest.mark.parametrize(("change", "error"), [
        ({"response_type": None}, "invalid_request"),
        ({"response_type": ["code", "code"]}, "invalid_request"),
        ({"response_type": "token"}, "unsupported_response_type"),
        ({"code_challenge_method": "plain"}, "invalid_request"),
        ({"code_challenge_method": None}, "invalid_request"),
        ({"code_challenge_method": ["S256", "S256"]}, "invalid_request"),
        ({"code_challenge": None}, "invalid_request"),
        ({"code_challenge": _CHALLENGE[:-1]}, "invalid_request"),
        ({"code_challenge": _CHALLENGE[:-1] + "="}, "invalid_request"),
        ({"resource": None}, "invalid_target"),
        ({"resource": "https://api.unit.example/other"}, "invalid_target"),
        ({"resource": "https://api.unit.example/mcp//"}, "invalid_target"),
        ({"resource": [_RESOURCE, _RESOURCE]}, "invalid_target"),
        ({"scope": "read admin"}, "invalid_scope"),
        ({"scope": ["read", "read"]}, "invalid_request"),
    ], ids=lambda value: str(value)[:40])
    async def test_refused_back_to_the_client(
        self, browser: AsyncClient, change: dict[str, Any], error: str,
    ) -> None:
        """Mq3, Mq4, Mq5, Mq6. The client's redirect_uri, its own query
        kept, the word, a sentence of comms with no value of the request,
        the state as it came; nothing kept."""
        answer = await browser.get("/authorize", params=_query(**change))
        assert answer.status_code == 302
        back = _back(answer.headers["location"])
        assert back["keep"] == ["1"]
        assert back["error"] == [error]
        assert back["state"] == ["s-1"]
        (description,) = back["error_description"]
        assert description.isascii()
        for value in ("unit.example", "token", "plain", "admin", _CHALLENGE[:8]):
            assert value not in description
        assert answer.headers["cache-control"] == "no-store"
        assert await _rows() == []

    async def test_the_first_refusal_wins(self, browser: AsyncClient) -> None:
        answer = await browser.get("/authorize", params=_query(
            response_type="token", resource="https://x.example/", scope="nope",
        ))
        assert _back(answer.headers["location"])["error"] == [
            "unsupported_response_type",
        ]

    @pytest.mark.parametrize("state", [
        "x" * (MAX_STATE_LEN + 1), "tab\there", "ünï", ["a", "b"],
    ], ids=["long", "control", "not-ascii", "twice"])
    async def test_a_state_refused_is_not_given_back(
        self, browser: AsyncClient, state: Any,
    ) -> None:
        answer = await browser.get("/authorize", params=_query(state=state))
        back = _back(answer.headers["location"])
        assert back["error"] == ["invalid_request"]
        assert "state" not in back

    async def test_a_state_refused_after_the_rest(self, browser: AsyncClient) -> None:
        """The state is the last check: a refusal before it gives back
        what can be given -- nothing, for a state too long."""
        answer = await browser.get("/authorize", params=_query(
            state="x" * (MAX_STATE_LEN + 1), scope="nope",
        ))
        back = _back(answer.headers["location"])
        assert back["error"] == ["invalid_scope"]
        assert "state" not in back


# ---------------------------------------------------------------------------
# the request kept
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("known")
class TestTheRequestKept:
    async def test_kept_and_sent_to_the_sign_in(self, browser: AsyncClient) -> None:
        """By the SHA-256 of the token in the sign-in's address, never the
        token; for the life of the sign-in's session."""
        answer = await browser.get("/authorize", params=_query())
        assert answer.status_code == 302
        location = urlsplit(answer.headers["location"])
        assert (location.scheme, location.netloc, location.path) == (
            "https", "auth.unit.example", "/signin",
        )
        (token,) = parse_qs(location.query)["request"]
        assert len(token) == 43
        (row,) = await _rows()
        assert row.key_hash == hashlib.sha256(token.encode()).hexdigest()
        assert (row.client_id, row.redirect_uri, row.code_challenge) == (
            _CLIENT_ID, _CALLBACK, _CHALLENGE,
        )
        assert (row.scopes, row.resource, row.state) == (
            ["diary:write", "read"], _RESOURCE, "s-1",
        )
        assert row.life == REQUEST_LIFETIME
        assert answer.headers["referrer-policy"] == "no-referrer"

    @pytest.mark.parametrize("resource", [
        "https://api.unit.example/mcp", "https://api.unit.example/mcp/",
    ])
    async def test_the_resource_with_or_without_its_slash(
        self, browser: AsyncClient, resource: str,
    ) -> None:
        """Mq10, Mq10b. The seam comes with a `/`, a client may send it or
        not: one taken off both. Kept as OAUTH_RESOURCE_URL is, whatever
        the client's form -- the code carries it and the exchange signs it
        as the access token's aud. Until R-B the request kept the client's
        form, and a token for the address without the `/` was given an aud
        the product's MCP, checking OAUTH_RESOURCE_URL exactly, refused."""
        answer = await browser.get("/authorize", params=_query(resource=resource))
        assert answer.status_code == 302
        assert "/signin?" in answer.headers["location"]
        (row,) = await _rows()
        assert row.resource == _RESOURCE

    @pytest.mark.parametrize("scope", [None, "", "  "])
    async def test_no_scope_is_every_right(
        self, browser: AsyncClient, scope: str | None,
    ) -> None:
        """Mq11. A client may ask for no right (the MCP specification's
        scope selection, ChatGPT): every right of the profile -- the
        consent page shows what of them the person may give."""
        answer = await browser.get("/authorize", params=_query(scope=scope))
        assert "/signin?" in answer.headers["location"]
        (row,) = await _rows()
        assert row.scopes == sorted(VELO_SCOPES)

    @pytest.mark.parametrize("state", [None, ""])
    async def test_no_state_is_none(
        self, browser: AsyncClient, state: str | None,
    ) -> None:
        await browser.get("/authorize", params=_query(state=state))
        (row,) = await _rows()
        assert row.state is None

    async def test_two_tabs_two_requests(self, browser: AsyncClient) -> None:
        """The same request twice: two rows, two tokens."""
        first, second = await asyncio.gather(
            browser.get("/authorize", params=_query()),
            browser.get("/authorize", params=_query()),
        )
        assert first.headers["location"] != second.headers["location"]
        assert len(await _rows()) == 2


# ---------------------------------------------------------------------------
# a failure: no text of an exception anywhere
# ---------------------------------------------------------------------------


_SECRET = "pw" + "=s3cr3t-of-the-database"


class TestAFailure:
    @pytest.mark.usefixtures("known")
    async def test_a_request_not_kept(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Mq12. Back to the client with server_error and its state; the
        log names the class and the place."""
        async def broken(**_: Any) -> None:
            raise RuntimeError(_SECRET)

        monkeypatch.setattr(authorize_module, "keep_request", broken)
        with capture_logs() as logs:
            answer = await browser.get("/authorize", params=_query())
        back = _back(answer.headers["location"])
        assert (back["error"], back["state"]) == (["server_error"], ["s-1"])
        assert _SECRET not in unquote(answer.headers["location"])
        (line,) = [e for e in logs if e["event"] == "oauth_authorize_error"]
        assert line["error"].startswith("builtins.RuntimeError at app/")
        assert _SECRET not in str(line)

    async def test_a_failure_before_the_client(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """comms-auth's one handler (O-6b): the fallback page, 500 -- was
        the brand's page with `server_error` until O-6b, whose drawing
        could fail in turn."""
        async def broken(*_: Any) -> None:
            raise RuntimeError(_SECRET)

        monkeypatch.setattr(authorize_module, "client_of", broken)
        answer = await browser.get("/authorize", params=_query())
        assert answer.status_code == 500
        assert answer.content == auth.FALLBACK_PAGE
        assert _SECRET not in answer.text


# ---------------------------------------------------------------------------
# the page: its language and its drawing
# ---------------------------------------------------------------------------


class TestThePage:
    @pytest.mark.parametrize(("header", "language"), [
        ("ru-RU,ru;q=0.9,en;q=0.8", "ru"),
        ("en;q=0.2, ru;q=0.9", "ru"),
        ("fr, ru;q=0.1", "ru"),
        ("fr, de", "en"),
        ("ru;q=0, en;q=0.5", "en"),
        ("*", "en"),
        ("RU", "ru"),
        ("ru;q=2", "en"),
        (";;,,", "en"),
        (None, "en"),
        ("en, ru", "en"),
    ])
    def test_the_browsers_language(self, header: str | None, language: str) -> None:
        """Mq13. The highest weight among LANGUAGES, the first among equal
        ones; else the default."""
        assert page_language(header, ["en", "ru"], "en") == language

    @pytest.mark.usefixtures("door")
    async def test_drawn_in_it(self, browser: AsyncClient) -> None:
        answer = await browser.get(
            "/authorize", params=_query(client_id=None),
            headers={"Accept-Language": "ru"},
        )
        assert '<html lang="ru">' in answer.text
        assert "<title>ru title </title>" in answer.text
        assert "<p>ru client_error </p>" in answer.text

    async def test_the_brands_texts_are_escaped(
        self, door: OAuthDoor, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Mq14. A text is text: its `<` shows, it is no tag."""
        registry.register_oauth(_door(client_error="<b>{client}</b> & co"))
        async with AsyncClient(
            transport=ASGITransport(app=_application()), base_url="https://a.example",
        ) as browser:
            answer = await browser.get("/authorize")
        assert "<p>&lt;b&gt;&lt;/b&gt; &amp; co</p>" in answer.text
        assert "<b>" not in answer.text

    async def test_in_the_brands_frame(self, door: OAuthDoor) -> None:
        frame = (
            '<!DOCTYPE html><html lang="{lang}"><head><title>{title}</title>'
            '</head><body><main class="brand">{content}</main></body></html>'
        )
        registry.register_oauth(_door(page=frame))
        async with AsyncClient(
            transport=ASGITransport(app=_application()), base_url="https://a.example",
        ) as browser:
            answer = await browser.get("/authorize")
        assert answer.text.startswith('<!DOCTYPE html><html lang="en"><head>')
        assert "<title>en title </title>" in answer.text
        assert '<main class="brand"><p>en client_error </p>' in answer.text

    async def test_its_headers(self, browser: AsyncClient) -> None:
        answer = await browser.get("/authorize")
        csp = answer.headers["content-security-policy"]
        assert "frame-ancestors 'none'" in csp
        assert "script-src" not in csp and "default-src 'none'" in csp
        assert answer.headers["x-content-type-options"] == "nosniff"
        assert answer.headers["cache-control"] == "no-store"


# ---------------------------------------------------------------------------
# the limit by the client's address
# ---------------------------------------------------------------------------


class TestTheLimit:
    def test_twenty_in_ten_minutes(self) -> None:
        limit = AddressLimit()
        for n in range(REQUESTS):
            assert limit.call("198.51.100.1", 1000.0 + n) is None
        assert limit.call("198.51.100.1", 1030.0) == 1000 + int(WINDOW_SECONDS) - 1030
        assert limit.call("198.51.100.2", 1030.0) is None
        # The refused call was not counted: the oldest leaves, one more.
        assert limit.call("198.51.100.1", 1000.0 + WINDOW_SECONDS + 0.5) is None
        assert limit.call("198.51.100.1", 1000.0 + WINDOW_SECONDS + 0.6) is not None

    def test_retry_after_at_least_one(self) -> None:
        limit = AddressLimit(requests=1, window=10.0)
        limit.call("198.51.100.1", 0.0)
        assert limit.call("198.51.100.1", 9.99) == 1

    @pytest.mark.parametrize(("one", "other", "same"), [
        ("2001:db8:1:2::1", "2001:db8:1:2:ffff::9", True),
        ("2001:db8:1:2::1", "2001:db8:1:3::1", False),
        ("2001:DB8:1:2::1", "2001:db8:1:2:0::2", True),
        ("::ffff:198.51.100.1", "198.51.100.1", True),
        ("198.51.100.1", "198.51.100.2", False),
        ("not an address", "", True),
    ])
    def test_the_key(self, one: str, other: str, same: bool) -> None:
        """Mq20. An IPv6 address by its /64, an IPv4-mapped one as its
        IPv4."""
        assert (client_address_key(one) == client_address_key(other)) is same

    def test_a_slash_64_shares_one_count(self) -> None:
        """Mq20: a client walking its /64 is one client."""
        limit = AddressLimit(requests=3, window=60.0)
        for n in range(3):
            assert limit.call(f"2001:db8:5:6::{n + 1:x}", float(n)) is None
        assert limit.call("2001:db8:5:6::ffff", 3.0) is not None
        assert limit.call("2001:db8:5:7::1", 3.0) is None

    def test_the_memory_is_bounded(self) -> None:
        limit = AddressLimit(requests=5, window=60.0, max_keys=3)
        for n in range(10):
            limit.call(f"198.51.100.{n}", 1.0)
        assert len(limit) == 3
        # A key whose window is empty goes as the next one comes.
        limit = AddressLimit(requests=5, window=60.0)
        limit.call("198.51.100.1", 0.0)
        limit.call("198.51.100.2", 61.0)
        assert len(limit) == 1

    async def test_429_with_retry_after(
        self, browser: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Every call counts before any check -- here, refused ones. The
        page says to try again: the limit is not of the client."""
        monkeypatch.setattr(auth, "LIMIT", AddressLimit(requests=2, window=600.0))
        for _ in range(2):
            assert (await browser.get("/authorize")).status_code == 400
        answer = await browser.get("/authorize")
        assert answer.status_code == 429
        assert 1 <= int(answer.headers["retry-after"]) <= 600
        assert "<p>en signin_retry </p>" in answer.text
        assert "client_error" not in answer.text and "<code>" not in answer.text
        assert "frame-ancestors 'none'" in answer.headers["content-security-policy"]
        async with AsyncClient(
            transport=ASGITransport(app=_application(), client=("203.0.113.8", 1)),
            base_url="https://auth.unit.example",
        ) as other:
            assert (await other.get("/authorize")).status_code == 400


# ---------------------------------------------------------------------------
# the purge, the database's form, the writers at once
# ---------------------------------------------------------------------------


async def _keep(key: str, age: timedelta = timedelta(0)) -> None:
    async with owner_session_factory()() as session:
        await session.execute(text(
            "INSERT INTO oauth_authorization_requests (key_hash, client_id,"
            " redirect_uri, code_challenge, scopes, resource, state,"
            " created_at, expires_at) VALUES (:key, 'c', 'r', :challenge,"
            " ARRAY['read'], 'm', NULL, now() - :age, now() - :age + :life)"
        ).bindparams(
            bindparam("age", type_=Interval()), bindparam("life", type_=Interval()),
        ), {"key": key, "challenge": _CHALLENGE, "age": age, "life": REQUEST_LIFETIME})
        await session.commit()


async def _keys() -> set[str]:
    async with owner_session_factory()() as session:
        return set((await session.scalars(text(
            "SELECT key_hash FROM oauth_authorization_requests",
        ))).all())


_OLD, _LIVE = "a" * 64, "b" * 64


class TestThePurge:
    @pytest.mark.other_process("comms-worker")
    async def test_past_their_time_go(self) -> None:
        """Mq17."""
        await _keep(_OLD, REQUEST_LIFETIME + timedelta(seconds=1))
        await _keep(_LIVE, REQUEST_LIFETIME - timedelta(minutes=1))
        assert await purge_authorization_requests() == 1
        assert await _keys() == {_LIVE}

    @pytest.mark.other_process("comms-worker")
    async def test_the_worker_runs_it_whatever_the_option(self) -> None:
        worker.reset_request_purge_gate()
        try:
            await _keep(_OLD, REQUEST_LIFETIME + timedelta(seconds=1))
            await worker.run_maintenance_pass()
            assert await _keys() == set()
        finally:
            worker.reset_request_purge_gate()

    @pytest.mark.other_process("comms-worker")
    async def test_a_purge_never_waits_for_a_request_kept(self) -> None:
        """The writers (app/oauth/authorize.py header): a purge that holds
        the row it deletes, not committed, and a request kept at the same
        moment -- neither waits; each does its own."""
        await _keep(_OLD, REQUEST_LIFETIME + timedelta(seconds=1))
        factory = owner_session_factory()
        async with factory() as purge:
            await purge.execute(text(
                "DELETE FROM oauth_authorization_requests WHERE expires_at <= now()",
            ))
            await asyncio.wait_for(_keep(_LIVE), timeout=5)
            await purge.commit()
        assert await _keys() == {_LIVE}


class TestTheDatabaseHoldsTheForm:
    @pytest.mark.parametrize(("column", "value", "check"), [
        ("key_hash", "'A" + "0" * 63 + "'", "key"),
        ("code_challenge", "'short'", "challenge"),
        ("state", "''", "state"),
        ("expires_at", "now() - interval '1 second'", "times"),
    ])
    async def test_refused(self, column: str, value: str, check: str) -> None:
        """Mq18. The pair: the good row of _keep is taken."""
        values = {
            "key_hash": "'" + "c" * 64 + "'", "client_id": "'c'",
            "redirect_uri": "'r'", "code_challenge": f"'{_CHALLENGE}'",
            "scopes": "ARRAY['read']", "resource": "'m'", "state": "NULL",
            "created_at": "now()", "expires_at": "now() + interval '30 minutes'",
            column: value,
        }
        async with owner_session_factory()() as session:
            refused = f"ck_oauth_authorization_requests_{check}"
            with pytest.raises(IntegrityError, match=refused):
                await session.execute(text(
                    f"INSERT INTO oauth_authorization_requests ({', '.join(values)})"
                    f" VALUES ({', '.join(values.values())})"
                ))
        await _keep(_LIVE)
        assert await _keys() == {_LIVE}
