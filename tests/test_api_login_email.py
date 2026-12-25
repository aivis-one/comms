"""A-4: POST /api/v1/login/email/start and /complete (app/api/login_email.py).

The suite's application has the router included for a test (the option
is off in its environment; every route of the option absent then:
tests/test_options_off.py).

START: 202 with the attempt and its term, the same for a locked address;
429 rate_limited with an honest Retry-After; every rule of the body a
422 validation naming its field, each width on its edge, nothing written
of a refused start. COMPLETE: each outcome of the check its status and
class, code_wrong with
attempts_left and no fields, the proven address as entered and its
subject in lower case, a link's label for a link only; a code of
another form refused before the check and not counted. THE LOG: one line
per outcome the product gets, nothing of the code, the address, the IP,
the attempt or the label.

Mutations: the router without its flag or not with it (M1, the guard),
429 without or with a constant Retry-After (M2), a locked start told
apart (M3), each rule of the body (M4), each outcome on another status
(M5), attempts_left missing or in fields (M6), the address normalized or
the subject not (M7), a label for another purpose (M8), a secret in the
log (M9), a class on another status (M10), a malformed code checked
(M11) -- each red here.
"""

import hashlib
import hmac
import json
import re
from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from httpx import AsyncClient
from sqlalchemy import func, select, text
from structlog.testing import capture_logs

from app.api import login_email as login_email_api
from app.core.config import settings
from app.core.constants import LOGIN_LETTER_TYPE
from app.core.database import get_session_factory
from app.login.codes import CodeStarted, Purpose, Surface, check_code, start_code
from app.login.models import LoginCode
from app.main import app
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from tests.test_login_letter import _profile_dir

_START = "/api/v1/login/email/start"
_COMPLETE = "/api/v1/login/email/complete"
_PEPPER = "unit" + "-a4-" + "pepper-mark"
_ADDRESS = "Anna.K@Example.COM"
_IP = "203.0.113.7"
_LABEL = "Telegram @unit" + "-a4"


@pytest.fixture(scope="module")
def letter_profile(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return _profile_dir(tmp_path_factory.mktemp("a4_profile"))


@pytest.fixture(autouse=True)
def login_email_on(
    monkeypatch: pytest.MonkeyPatch, letter_profile: Path,
) -> Iterator[None]:
    """The option on for one test: the router in the application, the
    pepper, the letter's type in the profile; all taken back after."""
    monkeypatch.setattr(settings, "login_code_pepper", _PEPPER)
    monkeypatch.setattr(settings, "languages", "en,ru")
    monkeypatch.setattr(settings, "default_language", "en")
    registry.reset()
    install_profile(load_profile(FileProfileSource(letter_profile)))
    routes = app.router.routes
    before = list(routes)
    app.include_router(login_email_api.router)
    yield
    routes[:] = before
    registry.reset()


async def _start(client: AsyncClient, **body: Any) -> Any:
    return await client.post(
        _START, json={"purpose": "sign_in", "address": _ADDRESS, **body},
    )


async def _complete(client: AsyncClient, attempt: str, code: str) -> Any:
    return await client.post(_COMPLETE, json={"attempt": attempt, "code": code})


async def _attempts() -> int:
    async with get_session_factory()() as session:
        count = select(func.count()).select_from(LoginCode)
        return int(await session.scalar(count) or 0)


async def _started(purpose: Purpose = Purpose.SIGN_IN, **given: Any) -> CodeStarted:
    started = await start_code(
        surface=Surface.PRODUCT, purpose=purpose, address=_ADDRESS, **given,
    )
    assert isinstance(started, CodeStarted) and started.code is not None
    return started


def _wrong(code: str | None) -> str:
    return f"{(int(code or '0') + 1) % 10**6:06d}"


def _error(resp: Any) -> dict[str, Any]:
    error: dict[str, Any] = resp.json()["error"]
    return error


# =============================================================================
# item 1 -- the router
# =============================================================================


class TestTheRouter:
    async def test_it_comes_and_goes(self, client: AsyncClient) -> None:
        assert (await _start(client)).status_code == 202
        routes = app.router.routes
        mine = [
            r for r in routes
            if getattr(r, "original_router", None) is login_email_api.router
            or getattr(r, "path", "").startswith("/api/v1/login/email/")
        ]
        assert mine  # the pair: the router is there
        for route in mine:
            routes.remove(route)
        gone = await _start(client)
        assert (gone.status_code, _error(gone)["class"]) == (404, "not_found")


# =============================================================================
# item 2 -- start
# =============================================================================


class TestTheStart:
    async def test_the_attempt_and_its_term(self, client: AsyncClient) -> None:
        resp = await _start(client, client_ip=_IP, language="ru")
        assert resp.status_code == 202
        body = resp.json()
        assert set(body) == {"attempt", "expires_at"}
        assert re.fullmatch(r"[A-Za-z0-9_-]{43}", body["attempt"])
        assert body["expires_at"].endswith("+00:00")
        assert await _attempts() == 1

    async def test_a_locked_address_is_answered_alike(
        self, client: AsyncClient,
    ) -> None:
        open_answer = await _start(client)
        for _ in range(3):
            dead = await _started()
            for _ in range(5):
                await check_code(
                    dead.attempt, _wrong(dead.code), surface=Surface.PRODUCT,
                )
        locked = await _start(client)
        assert locked.status_code == open_answer.status_code == 202
        assert set(locked.json()) == set(open_answer.json())
        assert {type(v) for v in locked.json().values()} == {str}
        assert locked.headers.get("content-type") == (
            open_answer.headers.get("content-type")
        )

    async def test_over_the_limit_429_with_retry_after(
        self, client: AsyncClient,
    ) -> None:
        for _ in range(5):
            assert (await _start(client)).status_code == 202
        async with get_session_factory()() as session:
            # Ten minutes old: the honest wait is fifty.
            await session.execute(text(
                "UPDATE login_codes SET created_at = created_at - interval "
                "'10 minutes', expires_at = expires_at - interval '10 minutes'"
            ))
            await session.commit()
        with capture_logs() as logs:
            refused = await _start(client)
        assert refused.status_code == 429
        assert _error(refused) == {
            "class": "rate_limited",
            "message": "too many sign-ins started; begin again after Retry-After",
        }
        wait = int(refused.headers["Retry-After"])
        assert 2990 < wait <= 3000
        (line,) = [e for e in logs if e["event"] == "login_refused"]
        assert (line["error_class"], line["retry_after"]) == ("rate_limited", wait)
        assert await _attempts() == 5

    @pytest.mark.parametrize(("change", "field"), [
        ({"purpose": "login"}, "purpose"),
        ({"address": 7}, "address"),
        ({"address": ""}, "address"),
        ({"address": "a" * 309 + "@example.org"}, "address"),
        ({"address": "anna.example.org"}, "address"),
        ({"address": "@example.org"}, "address"),
        ({"address": "anna@"}, "address"),
        ({"address": "anna k@example.org"}, "address"),
        ({"address": "anna@example.org\r\nBcc: x@y"}, "address"),
        ({"address": "anna@example.org,eve@example.org"}, "address"),
        ({"address": "anna@example.org;eve@example.org"}, "address"),
        ({"address": " anna@example.org"}, "address"),
        ({"address": "anna@example.org "}, "address"),
        ({"purpose": "link", "link_key": "k"}, "link_label"),
        ({"purpose": "link", "link_label": "x"}, "link_key"),
        ({"purpose": "link", "link_label": "x" * 201, "link_key": "k"},
         "link_label"),
        ({"purpose": "link", "link_label": "x", "link_key": "k" * 129},
         "link_key"),
        ({"purpose": "link", "link_label": "", "link_key": "k"}, "link_label"),
        ({"link_label": "x"}, "link_label"),
        ({"link_key": "k"}, "link_key"),
        ({"client_ip": "203.0.113"}, "client_ip"),
        ({"client_ip": 7}, "client_ip"),
        ({"language": "de"}, "language"),
        ({"language": 1}, "language"),
        ({"extra": 1}, "extra"),
    ])
    async def test_each_rule_of_the_body(
        self, client: AsyncClient, change: dict[str, Any], field: str,
    ) -> None:
        resp = await client.post(
            _START, json={"purpose": "sign_in", "address": _ADDRESS, **change},
        )
        assert resp.status_code == 422
        error = _error(resp)
        assert error["class"] == "validation"
        assert [f["loc"][-1] for f in error["fields"]] == [field]
        value = change.get(field)
        if isinstance(value, str) and len(value) > 3:
            assert value not in json.dumps(error)  # the rule, never the value
        assert await _attempts() == 0

    @pytest.mark.parametrize("change", [
        {"address": "a" * 308 + "@example.org"},  # 320
        {"purpose": "link", "link_label": "x" * 200, "link_key": "k" * 128},
        {"client_ip": "2001:DB8::1"},
        {"language": "ru"},
        {"purpose": "verify"},
        {"purpose": "reset"},
    ], ids=["address-320", "link-widths", "ipv6", "language", "verify", "reset"])
    async def test_the_pair_each_edge_taken(
        self, client: AsyncClient, change: dict[str, Any],
    ) -> None:
        resp = await client.post(
            _START, json={"purpose": "sign_in", "address": _ADDRESS, **change},
        )
        assert resp.status_code == 202, resp.json()


# =============================================================================
# item 3 -- complete
# =============================================================================


class TestTheComplete:
    async def test_the_proven_address(self, client: AsyncClient) -> None:
        started = await _started()
        with capture_logs() as logs:
            resp = await _complete(client, started.attempt, started.code or "")
        assert resp.status_code == 200
        body = resp.json()
        assert set(body) == {
            "provider", "subject", "verified_at", "email", "purpose",
        }
        assert body["provider"] == "email" and body["purpose"] == "sign_in"
        assert body["subject"] == _ADDRESS.lower()
        assert body["email"] == {"address": _ADDRESS}
        assert body["verified_at"].endswith("+00:00")
        (line,) = [e for e in logs if e["event"] == "login_completed"]
        assert (line["provider"], line["purpose"]) == ("email", "sign_in")

    async def test_a_link_has_its_label(self, client: AsyncClient) -> None:
        started = await _started(
            Purpose.LINK, link_label=_LABEL, link_key="unit-key",
        )
        body = (await _complete(client, started.attempt, started.code or "")).json()
        assert (body["purpose"], body["link_label"]) == ("link", _LABEL)

    async def test_wrong_codes_count_down_then_exhausted(
        self, client: AsyncClient,
    ) -> None:
        started = await _started()
        wrong = _wrong(started.code)
        for left in (4, 3, 2, 1):
            resp = await _complete(client, started.attempt, wrong)
            assert resp.status_code == 422
            assert _error(resp) == {
                "class": "code_wrong", "message": "the code is wrong; try again",
                "attempts_left": left,
            }
        last = await _complete(client, started.attempt, wrong)
        assert (last.status_code, _error(last)["class"]) == (410, "code_exhausted")
        again = await _complete(client, started.attempt, started.code or "")
        assert _error(again)["class"] == "code_exhausted"

    async def test_replayed_unknown_expired(self, client: AsyncClient) -> None:
        taken = await _started()
        await _complete(client, taken.attempt, taken.code or "")
        replayed = await _complete(client, taken.attempt, taken.code or "")
        assert (replayed.status_code, _error(replayed)["class"]) == (
            409, "login_replayed",
        )
        unknown = await _complete(client, "Q" * 43, "123456")
        assert (unknown.status_code, _error(unknown)["class"]) == (
            404, "login_unknown",
        )
        late = await _started()
        async with get_session_factory()() as session:
            await session.execute(
                text(
                    "UPDATE login_codes SET created_at = created_at - "
                    "CAST(:ago AS interval), expires_at = expires_at - "
                    "CAST(:ago AS interval) WHERE expires_at > now() "
                    "AND taken_at IS NULL"
                ),
                {"ago": timedelta(minutes=11)},
            )
            await session.commit()
        expired = await _complete(client, late.attempt, late.code or "")
        assert (expired.status_code, _error(expired)["class"]) == (
            410, "login_expired",
        )

    @pytest.mark.parametrize(("body", "field"), [
        ({"code": "12345"}, "code"),
        ({"code": "1234567"}, "code"),
        ({"code": "12345a"}, "code"),
        ({"code": 123456}, "code"),
        ({"attempt": "short"}, "attempt"),
        ({"extra": 1}, "extra"),
    ])
    async def test_a_body_of_another_form_is_not_checked(
        self, client: AsyncClient, body: dict[str, Any], field: str,
    ) -> None:
        started = await _started()
        resp = await client.post(
            _COMPLETE, json={"attempt": started.attempt, "code": "123456", **body},
        )
        assert resp.status_code == 422
        error = _error(resp)
        assert error["class"] == "validation"
        assert [f["loc"][-1] for f in error["fields"]] == [field]
        async with get_session_factory()() as session:
            failures = await session.scalar(select(LoginCode.failures))
        assert failures == 0  # not counted as a wrong code


# =============================================================================
# item 4 -- the log
# =============================================================================


class TestTheLog:
    async def test_no_secret_in_any_line(self, client: AsyncClient) -> None:
        with capture_logs() as logs:
            resp = await _start(client, purpose="link", link_label=_LABEL,
                                link_key="unit-a4-key", client_ip=_IP)
            attempt = resp.json()["attempt"]
            started = await _started()
            await _complete(client, started.attempt, _wrong(started.code))
            await _complete(client, started.attempt, started.code or "")
            await _complete(client, attempt, "000000")
        events = [e["event"] for e in logs]
        assert "login_completed" in events and "login_refused" in events
        dump = json.dumps(logs, default=str)
        for secret in (
            _ADDRESS, _ADDRESS.lower(), _IP, _LABEL, "unit-a4-key", attempt,
            started.attempt, started.code,
        ):
            assert secret is not None and secret not in dump, secret


async def test_the_product_starts_on_its_surface(client: AsyncClient) -> None:
    """R-A: the product's route starts on the product's surface -- its key
    is the product's, the door's lock does not reach it."""
    answer = await _start(client)
    assert answer.status_code == 202
    async with get_session_factory()() as session:
        (key,) = (await session.execute(select(LoginCode.address_key))).scalars()
    assert key == _keyed("address:product", _ADDRESS.lower())


def _keyed(domain: str, value: str) -> str:
    message = f"{domain}\0{value}".encode()
    return hmac.new(_PEPPER.encode(), message, hashlib.sha256).hexdigest()


# =============================================================================
# TX-1 -- a set of texts without the letter: no start, as with the option off
# =============================================================================


def _without_the_letter(letter_profile: Path, *languages: str) -> None:
    """The profile installed with the letter's sheets taken out of
    `languages` -- what the start installs from a set of texts that lacks
    them (app/profile/loader.py set_at_the_start)."""
    profile = load_profile(FileProfileSource(letter_profile))
    registry.reset()
    install_profile(replace(profile, templates={
        locale: {
            key: sheet for key, sheet in tree.items()
            if not (locale in languages and key == LOGIN_LETTER_TYPE)
        }
        for locale, tree in profile.templates.items()
    }))


class TestNoTextNoLetter:
    async def test_the_start_is_the_unknown_path(
        self, client: AsyncClient, letter_profile: Path,
    ) -> None:
        """No subject and body in the default language: a start in it is
        answered as the path unknown -- the option off --, nothing kept."""
        _without_the_letter(letter_profile, "en")
        unknown = await client.post(
            "/api/v1/login/email/nowhere", json={"purpose": "sign_in"},
        )
        before = await _attempts()
        answer = await _start(client)
        assert (answer.status_code, answer.json()) == (
            unknown.status_code, unknown.json(),
        ) and answer.status_code == 404
        assert await _attempts() == before

    async def test_a_language_with_its_own_letter_starts(
        self, client: AsyncClient, letter_profile: Path,
    ) -> None:
        """The pair: ru has the letter's sheet, the default has none -- a
        start in ru goes; in en, refused."""
        _without_the_letter(letter_profile, "en")
        assert (await _start(client, language="ru")).status_code == 202
        assert (await _start(client, language="en")).status_code == 404
