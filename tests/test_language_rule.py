"""DUP-3: one rule of a language (app/core/languages.py), through the
public entry of each place that holds it.

A CODE OF THE PRODUCT IS EXACT: `ru`, never `ru-RU` or `RU`.
  the sign-in's `language` (POST /api/v1/login/email/start) and a letter
  to an address (`language` of a request) -- one of the instance's
  LANGUAGES, or refused;
  a recipient's `locale` (PUT /api/v1/recipients/{id}, user_upserted) --
  a code by the form of LANGUAGES, or the snapshot is refused, nothing
  kept; a code that is no language of the instance is kept as sent;
  the text a recipient gets -- their language when it is one of
  LANGUAGES, else the default's (the chain: the language, then the
  default);
  DEFAULT_LANGUAGE -- one of LANGUAGES, or the start is refused.
THE PAGE of the AI clients' door reads the browser's Accept-Language by
the primary subtag (`ru-RU` is `ru`), the highest weight first; its
language one of LANGUAGES, else the default.

The instance of the suite: LANGUAGES en,ru, DEFAULT_LANGUAGE en; the
profile has texts in en and ru.

Mutations (one run, each red here): M1 the chain without the default,
M2 the book by the old rule (no form), M3 the page without the primary
subtag, M4 the sign-in taking `ru-RU`, M5 the chain's step without
LANGUAGES, M6 a letter to an address past LANGUAGES, M7 a wider form of
a code, M8 an empty LANGUAGES read as one empty code.
"""

import json
from typing import Any
from uuid import uuid4

import pytest
from httpx import AsyncClient
from pydantic import ValidationError as BodyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.login_email import EmailStartIn
from app.audience.models import Recipient
from app.core.config import Settings, format_startup_error, settings
from app.core.database import get_session_factory
from app.core.exceptions import ValidationError
from app.engine.template_engine import template_locale
from app.oauth.page import page_language
from app.transport.events import parse_event
from app.transport.handlers import HandleResult, handle_event
from tests.helpers import next_snapshot_version
from tests.test_address_letter import _TYPE, _handle, _reason, _request, g2_profile

__all__ = ["g2_profile"]  # the fixture, used by name

# id -> value; the outcomes of each place in its own table below.
_CODES: dict[str, str] = {
    "en": "en",
    "ru": "ru",
    "uk": "uk",
    "region": "ru-RU",
    "upper": "RU",
    "three": "haw",
    "four": "abcd",
    "word": "english",
    "digit": "e1",
    "empty": "",
}
_IDS = list(_CODES)
_INSTANCE = {"en", "ru"}

_NOT_A_CODE = (
    "locale is not a language code: two or three lower-case letters, the "
    "form of LANGUAGES -- `ru`, never a region or another case"
)


# -----------------------------------------------------------------------------
# The sign-in and a letter to an address: one of LANGUAGES
# -----------------------------------------------------------------------------


class TestOneOfTheInstance:
    @pytest.mark.parametrize("row", _IDS)
    def test_the_sign_in(self, row: str) -> None:
        value = _CODES[row]
        body = {"purpose": "sign_in", "address": "a@b.example", "language": value}
        if row in _INSTANCE:
            assert EmailStartIn(**body).language == value
            return
        with pytest.raises(BodyError) as caught:
            EmailStartIn(**body)
        (error,) = caught.value.errors()
        assert error["loc"] == ("language",)
        assert error["msg"] == "Value error, must be one of the instance's languages"

    def test_the_sign_in_without_one(self) -> None:
        assert EmailStartIn(purpose="sign_in", address="a@b.example").language is None

    @pytest.mark.usefixtures("g2_profile")
    @pytest.mark.parametrize("row", _IDS)
    async def test_a_letter_to_an_address(
        self, db_session: AsyncSession, row: str,
    ) -> None:
        data = _request(language=_CODES[row])
        outcome = await _handle(db_session, data)
        if row in _INSTANCE:
            assert outcome is HandleResult.PROCESSED
            return
        assert outcome is HandleResult.REJECTED
        reason = await _reason(db_session, data["idempotency_key"])
        if row == "empty":
            # Held by the intake's form before the instance is asked.
            assert "field 'language' must be a non-empty string" in reason
            return
        assert (
            "field 'language' must be one of the instance's languages: en, ru"
            in reason
        )

    def test_the_list_follows_languages(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """`ru` of an instance in `en` alone is no language of it."""
        monkeypatch.setattr(settings, "languages", "en")
        with pytest.raises(BodyError):
            EmailStartIn(purpose="sign_in", address="a@b.example", language="ru")


# -----------------------------------------------------------------------------
# The book: a code by its form
# -----------------------------------------------------------------------------

_KEPT = {"en", "ru", "uk", "three"}


def _snapshot(locale: Any) -> dict[str, Any]:
    return {
        "version": next_snapshot_version(), "telegram_id": None,
        "email": None, "locale": locale, "timezone": None, "active": True,
    }


async def _stored(recipient_id: Any) -> Recipient | None:
    async with get_session_factory()() as session:
        return await session.get(Recipient, recipient_id)


class TestTheBook:
    @pytest.mark.parametrize("row", _IDS)
    async def test_put(self, client: AsyncClient, row: str) -> None:
        recipient_id = uuid4()
        response = await client.put(
            f"/api/v1/recipients/{recipient_id}", json=_snapshot(_CODES[row]),
        )
        stored = await _stored(recipient_id)
        if row in _KEPT:
            assert response.status_code == 200
            assert stored is not None and stored.locale == _CODES[row]
            return
        assert response.status_code == 422
        assert stored is None
        text = response.text
        assert _CODES[row] == "" or f'"{_CODES[row]}"' not in text
        if row != "empty":
            assert _NOT_A_CODE in text

    @pytest.mark.parametrize("row", _IDS)
    async def test_the_event(self, db_session: AsyncSession, row: str) -> None:
        recipient_id = uuid4()
        entry = {
            "event": "user_upserted",
            "data": json.dumps({
                "v": 1, "recipient_id": str(recipient_id),
                **_snapshot(_CODES[row]),
            }),
        }
        if row in _KEPT:
            await handle_event(db_session, parse_event(entry))
            await db_session.commit()
            stored = await _stored(recipient_id)
            assert stored is not None and stored.locale == _CODES[row]
            return
        with pytest.raises(ValidationError) as caught:
            await handle_event(db_session, parse_event(entry))
        await db_session.rollback()
        assert await _stored(recipient_id) is None
        if row != "empty":
            assert str(caught.value) == _NOT_A_CODE

    async def test_null_is_no_language(self, client: AsyncClient) -> None:
        recipient_id = uuid4()
        response = await client.put(
            f"/api/v1/recipients/{recipient_id}", json=_snapshot(None),
        )
        assert response.status_code == 200
        stored = await _stored(recipient_id)
        assert stored is not None and stored.locale is None

    async def test_a_refusal_twice_keeps_nothing(self, client: AsyncClient) -> None:
        """REPEAT: the same snapshot refused twice, nothing written."""
        recipient_id = uuid4()
        body = _snapshot("ru-RU")
        for _ in range(2):
            response = await client.put(
                f"/api/v1/recipients/{recipient_id}", json=body,
            )
            assert response.status_code == 422
        assert await _stored(recipient_id) is None


# -----------------------------------------------------------------------------
# The text a recipient gets: the chain
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("g2_profile")
class TestTheChain:
    @pytest.mark.parametrize(("locale", "step"), [
        ("en", "en"), ("ru", "ru"), ("uk", "en"), ("ru-RU", "en"),
        ("RU", "en"), (None, "en"),
    ])
    def test_the_language_then_the_default(
        self, locale: str | None, step: str,
    ) -> None:
        assert template_locale(_TYPE, "email", "body", locale) == step

    def test_a_language_not_of_the_instance_is_the_defaults(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The profile has ru; an instance in `en` alone sends en."""
        monkeypatch.setattr(settings, "languages", "en")
        assert template_locale(_TYPE, "email", "body", "ru") == "en"

    def test_the_default_when_the_language_has_no_text(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """uk is of the instance, the profile has no uk: the default."""
        monkeypatch.setattr(settings, "languages", "en,ru,uk")
        assert template_locale(_TYPE, "email", "body", "uk") == "en"


# -----------------------------------------------------------------------------
# The page of the door
# -----------------------------------------------------------------------------


class TestThePage:
    @pytest.mark.parametrize(("header", "language"), [
        ("ru", "ru"),
        ("ru-RU", "ru"),
        ("RU", "ru"),
        ("RU-ru", "ru"),
        ("ru-RU,ru;q=0.9,en;q=0.8", "ru"),
        ("ru;q=0.5, en;q=0.9", "en"),
        ("de, ru;q=0.1", "ru"),
        ("ru;q=0, en;q=0.5", "en"),
        ("uk", "en"),
        ("english", "en"),
        ("*", "en"),
        ("ru;q=2", "en"),
        ("", "en"),
        (None, "en"),
    ])
    def test_the_browsers_language(self, header: str | None, language: str) -> None:
        assert page_language(
            header, settings.language_codes, settings.default_language,
        ) == language

    def test_by_the_instances_list(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings, "languages", "en")
        assert page_language(
            "ru-RU", settings.language_codes, settings.default_language,
        ) == "en"


# -----------------------------------------------------------------------------
# The start: DEFAULT_LANGUAGE among LANGUAGES
# -----------------------------------------------------------------------------

_START: dict[str, Any] = {
    "database_url": "postgresql+asyncpg://u:p@db/comms_unit",
    "comms_service_token": "unit-test-service-token",
    "telegram_enabled": "false",
    "email_enabled": "false",
    "llm_enabled": "false",
    "login_enabled": "false",
    "login_email_enabled": "false",
    "email_open_enabled": "false",
    "oauth_enabled": "false",
    "telegram_inbound_enabled": "false",
}


class TestTheStart:
    @pytest.mark.parametrize("default", ["en", "ru"])
    def test_a_default_of_the_list(self, default: str) -> None:
        started = Settings(**_START, languages="en,ru", default_language=default)
        assert started.language_codes == ("en", "ru")

    @pytest.mark.parametrize(("default", "line"), [
        ("uk", "DEFAULT_LANGUAGE='uk' is not among LANGUAGES='en,ru'."),
        ("ru-RU", "DEFAULT_LANGUAGE='ru-RU' is not a language code"),
        ("RU", "DEFAULT_LANGUAGE='RU' is not a language code"),
    ])
    def test_a_default_not_of_the_list(self, default: str, line: str) -> None:
        with pytest.raises(BodyError) as caught:
            Settings(**_START, languages="en,ru", default_language=default)
        assert line in format_startup_error(caught.value)

    def test_no_languages(self) -> None:
        """EMPTINESS: LANGUAGES not set -- its own line, and no code."""
        with pytest.raises(BodyError) as caught:
            Settings(**_START, languages="", default_language="en")
        text = format_startup_error(caught.value)
        assert "LANGUAGES is not set" in text
        assert "is not among" not in text
