"""DUP-1: one rule of an https address (app/core/addresses.py
https_address), through the public entry of each place that holds it.

R-4 always -- visible ASCII alone, none of \\ " < >, a port of 1-65535,
the address parsed under `try` -- with the scheme https, a host, no user
or password, no fragment; what a place allows beyond that by its
parameters. The places and their entries:

  the start   EMAIL_OPEN_URL, OAUTH_ISSUER, OAUTH_RESOURCE_URL (the
              modules' rule), TELEGRAM_BOT_URL (one path segment, no
              trailing slash) and a set's endpoint of LLM_KEY_SETS (the
              channels' rule) -- and Settings: a refusal names the key
              and the rule, the other refusals of the pass beside it;
  the sign-in redirect_uri of POST /api/v1/login/start (a query lawful):
              the body's model; the person's photo (a query lawful): the
              identity of verified claims, null when not of the rule;
  the door    an AI client's client_id (a path beyond /, port 443, no
              query): its word, and GET /authorize's page for it; the
              document's redirect_uris (a query lawful, http on a
              loopback host) and logo_uri (a query lawful).

Each row of _ROWS is one value; each place answers it by its own column
-- the grid of the plan, every cell. No refusal carries the value.

Mutations (one run, each red here): M1 no space rule, M2 no visible-ASCII
rule, M3 no \\ " < > rule, M4 no port-0 rule, M5 the parse out of `try`,
M6 the value in a refusal's text, M7 the bot's link without its one
segment, M8 the sign-in's return address without a query, M9 a client's
redirect_uris without loopback http, M10 a client_id with the root path,
M11 a seam of whitespace alone judged by the rule, M12 no userinfo rule,
M13 no fragment rule.
"""

import json
from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError

from app.api.login import LoginStartIn
from app.core.channels import evaluate_channels
from app.core.config import Settings, format_startup_error
from app.core.modules import module_problems
from app.login.identity import identity_from_claims
from app.oauth.authorize import INVALID_CLIENT, AuthorizePage, Door, authorize
from app.oauth.cimd import Client, NotAClient, check_client_id, read_document

# Assembled at run time (§0 §10): a literal of a real token's shape blocks
# a push.
_TOKEN = "123456" + ":" + "unit-test-https-address"
_HOST = "client.test"
_HOSTS = [_HOST]
_GOOD = f"https://{_HOST}/p"
_CLIENT_ID = f"https://{_HOST}/oauth/client.json"

# The rules, as the start's refusals word them.
SPACE = "must have no space or line break"
ASCII = "must be of visible ASCII characters alone"
NONE_OF = 'must carry none of \\ " < >'
NOT_AN_ADDRESS = "is not an address"
PORT = "must name a port of 1-65535"
SCHEME = "must use the scheme https"
HOST = "must name a host"
USERINFO = "must carry no user or password"
QUERY = "must carry no query"
FRAGMENT = "must carry no fragment"
ONE_SEGMENT = (
    "must have one path segment, the bot's username, and no trailing slash"
)

# id -> (value, the rule of the seams: None is an address of theirs).
_ROWS: dict[str, tuple[str, str | None]] = {
    "good": (_GOOD, None),
    "space": (f"https://{_HOST}/a b", SPACE),
    "line-break": (f"https://{_HOST}/a\n", SPACE),
    "beyond-ascii": (f"https://{_HOST}/к", ASCII),
    "control": (f"https://{_HOST}/\x7f", ASCII),
    "backslash": (f"https://{_HOST}/a\\b", NONE_OF),
    "quote": (f'https://{_HOST}/x"><b', NONE_OF),
    "angle": (f"https://{_HOST}/<b>", NONE_OF),
    "bracket": ("https://[x/a", NOT_AN_ADDRESS),
    "port-0": (f"https://{_HOST}:0/p", PORT),
    "port-big": (f"https://{_HOST}:99999/p", NOT_AN_ADDRESS),
    "port-word": (f"https://{_HOST}:x/p", NOT_AN_ADDRESS),
    "http": (f"http://{_HOST}/p", SCHEME),
    "no-host": ("https:///p", HOST),
    "user": (f"https://u@{_HOST}/p", USERINFO),
    "user-password": (f"https://u:pw@{_HOST}/p", USERINFO),
    "empty-user": (f"https://@{_HOST}/p", USERINFO),
    "query": (f"{_GOOD}?a=1", QUERY),
    "empty-query": (f"{_GOOD}?", QUERY),
    "fragment": (f"{_GOOD}#f", FRAGMENT),
    "no-path": (f"https://{_HOST}", None),
    "root": (f"https://{_HOST}/", None),
    "two-segments": (f"https://{_HOST}/a/b", None),
    "trailing-slash": (f"{_GOOD}/", None),
    "empty-segment": (f"https://{_HOST}//p", None),
    "port-443": (f"https://{_HOST}:443/p", None),
    "loopback-http": ("http://localhost:8000/cb", SCHEME),
    "loopback-port-0": ("http://localhost:0/cb", PORT),
}
_IDS = list(_ROWS)

# The rows whose path is not one segment: the bot's link refuses them.
_NOT_ONE_SEGMENT = {
    "no-path", "root", "two-segments", "trailing-slash", "empty-segment",
}
# The rows a place with a query lawful takes beyond the seams.
_QUERIES = {"query", "empty-query"}
# The rows a place with a query lawful takes: an address of the sign-in.
_SIGN_IN_TAKES = {
    row for row, (_, rule) in _ROWS.items() if rule is None
} | _QUERIES


def _value(row: str) -> str:
    return _ROWS[row][0]


# -----------------------------------------------------------------------------
# The start: the five keys
# -----------------------------------------------------------------------------

_MODULES_OFF = {
    "LOGIN_ENABLED": "false",
    "LOGIN_EMAIL_ENABLED": "false",
    "EMAIL_OPEN_ENABLED": "false",
    "OAUTH_ENABLED": "false",
    "TELEGRAM_INBOUND_ENABLED": "false",
}


def _seam_values(key: str, value: str) -> dict[str, str]:
    """A deploy whose option holding `key` is on and well formed but for
    `key`, given `value`."""
    values = {
        **_MODULES_OFF,
        "TELEGRAM_ENABLED": "false",
        "EMAIL_ENABLED": "true",
        "LLM_ENABLED": "false",
    }
    if key == "EMAIL_OPEN_URL":
        values.update(EMAIL_OPEN_ENABLED="true", EMAIL_OPEN_URL=value)
    else:
        values.update(
            OAUTH_ENABLED="true",
            LOGIN_EMAIL_ENABLED="true",
            LOGIN_CODE_PEPPER="pepper",
            OAUTH_CLIENT_HOSTS="claude.ai",
            OAUTH_ISSUER=_GOOD,
            OAUTH_RESOURCE_URL=_GOOD,
        )
        values[key] = value
    return values


def _seam_lines(key: str, value: str) -> list[str]:
    """The lines of the modules' refusal about `key` itself."""
    text = "\n".join(module_problems(_seam_values(key, value)))
    return [
        line.strip() for line in text.splitlines()
        if line.strip().startswith(key)
    ]


def _telegram_problems(url: str) -> list[str]:
    _, problems = evaluate_channels({
        "TELEGRAM_ENABLED": "true", "EMAIL_ENABLED": "false",
        "LLM_ENABLED": "false",
        "TELEGRAM_BOT_TOKEN": _TOKEN, "TELEGRAM_BOT_URL": url,
    })
    return problems


def _llm_problems(endpoint: str) -> list[str]:
    sets = json.dumps({"llm.text": {
        "endpoint": endpoint, "key": "k", "model": "m", "gateway": False,
    }})
    _, problems = evaluate_channels({
        "TELEGRAM_ENABLED": "false", "EMAIL_ENABLED": "false",
        "LLM_ENABLED": "true", "LLM_KEY_SETS": sets,
    })
    return problems


class TestTheStart:
    @pytest.mark.parametrize("key", [
        "EMAIL_OPEN_URL", "OAUTH_ISSUER", "OAUTH_RESOURCE_URL",
    ])
    @pytest.mark.parametrize("row", _IDS)
    def test_a_seam(self, key: str, row: str) -> None:
        value, rule = _ROWS[row]
        lines = _seam_lines(key, value)
        if rule is None:
            assert lines == []
        else:
            assert lines == [f"{key}: {rule}"]

    @pytest.mark.parametrize("row", _IDS)
    def test_the_bot_link(self, row: str) -> None:
        value, rule = _ROWS[row]
        if rule is None and row in _NOT_ONE_SEGMENT:
            rule = ONE_SEGMENT
        problems = _telegram_problems(value)
        if rule is None:
            assert problems == []
        else:
            (problem,) = problems
            assert f"TELEGRAM_BOT_URL is malformed: {rule}" in problem

    @pytest.mark.parametrize("row", _IDS)
    def test_a_sets_endpoint(self, row: str) -> None:
        value, rule = _ROWS[row]
        if row in ("space", "line-break"):
            # Held before the address is read: no field of a set has one.
            rule = "endpoint must not contain spaces"
        else:
            rule = rule and f"endpoint: {rule}"
        problems = _llm_problems(value)
        if rule is None:
            assert problems == []
        else:
            (problem,) = problems
            assert f"set 'llm.text': {rule}" in problem

    @pytest.mark.parametrize("key", [
        "EMAIL_OPEN_URL", "OAUTH_ISSUER", "OAUTH_RESOURCE_URL",
    ])
    @pytest.mark.parametrize("value", [" ", "\t", " \n "])
    def test_a_seam_of_whitespace_alone_is_the_keys_rule(
        self, key: str, value: str,
    ) -> None:
        """EMPTINESS: one line, the keys' -- the address's rule is not
        asked of it."""
        assert _seam_lines(key, value) == [f"{key} consists only of whitespace"]

    def test_the_link_derive_writes_is_one(self) -> None:
        """`comms derive bot-url` writes https://<host>/<username>, its host
        of lower-case labels and the username of Telegram's letters, digits
        and underscores (app/cli.py) -- the start takes it."""
        assert _telegram_problems("https://t.me/Unit_Test_Bot_42") == []


_SETTINGS: dict[str, Any] = {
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
    "languages": "en",
    # Broken too: its refusal must stand beside the address's.
    "default_language": "zz",
}
_EMAIL = {
    "email_enabled": "true",
    "email_mailgun_api_key": "key-unit-https-address",
    "email_mailgun_domain": "mail.example.test",
    "email_from_address": "noreply@mail.example.test",
}


def _sets(endpoint: str) -> str:
    return json.dumps({"llm.text": {
        "endpoint": endpoint, "key": "k", "model": "m", "gateway": False,
    }})


def _given(key: str, value: str) -> dict[str, Any]:
    """The settings switching on what reads `key`, `key` given `value`."""
    return {
        "TELEGRAM_BOT_URL": {
            "telegram_enabled": "true", "telegram_bot_token": _TOKEN,
            "telegram_bot_url": value,
        },
        "LLM_KEY_SETS": {"llm_enabled": "true", "llm_key_sets": _sets(value)},
        "EMAIL_OPEN_URL": {
            **_EMAIL, "email_open_enabled": "true", "email_open_url": value,
        },
        "OAUTH_ISSUER": {
            **_EMAIL, "oauth_enabled": "true", "login_email_enabled": "true",
            "login_code_pepper": "pepper", "oauth_client_hosts": "claude.ai",
            "oauth_issuer": value, "oauth_resource_url": _GOOD,
        },
        "OAUTH_RESOURCE_URL": {
            **_EMAIL, "oauth_enabled": "true", "login_email_enabled": "true",
            "login_code_pepper": "pepper", "oauth_client_hosts": "claude.ai",
            "oauth_issuer": _GOOD, "oauth_resource_url": value,
        },
    }[key]


class TestTheStartRefuses:
    @pytest.mark.parametrize("key", [
        "TELEGRAM_BOT_URL", "LLM_KEY_SETS", "EMAIL_OPEN_URL", "OAUTH_ISSUER",
        "OAUTH_RESOURCE_URL",
    ])
    @pytest.mark.parametrize(("value", "rule"), [
        ("https://[x/unit_bot", NOT_AN_ADDRESS),
        ('https://h.example/unit_bot"', NONE_OF),
        ("https://h.example:0/unit_bot", PORT),
    ], ids=["bracket", "quote", "port-0"])
    def test_naming_the_key_and_the_rule(
        self, key: str, value: str, rule: str,
    ) -> None:
        """No traceback, no library's text: the key and the rule -- and the
        other refusal of the same pass beside them."""
        with pytest.raises(ValidationError) as caught:
            Settings(**{**_SETTINGS, **_given(key, value)})
        text = format_startup_error(caught.value)
        assert key in text
        assert rule in text
        assert "DEFAULT_LANGUAGE" in text
        assert "Invalid IPv6" not in text
        assert value not in text


# -----------------------------------------------------------------------------
# The sign-in: the return address and the photo
# -----------------------------------------------------------------------------


class TestTheSignIn:
    @pytest.mark.parametrize("row", _IDS)
    def test_the_return_address(self, row: str) -> None:
        value, rule = _ROWS[row]
        if row in _SIGN_IN_TAKES:
            body = LoginStartIn(provider="telegram", redirect_uri=value)
            assert body.redirect_uri == value
            return
        with pytest.raises(ValidationError) as caught:
            LoginStartIn(provider="telegram", redirect_uri=value)
        (error,) = caught.value.errors()
        assert error["loc"] == ("redirect_uri",)
        assert error["msg"] == f"Value error, {rule}"

    @pytest.mark.parametrize("row", _IDS)
    def test_the_photo(self, row: str) -> None:
        value = _value(row)
        person = identity_from_claims(
            {"id": "123456789", "picture": value},
            verified_at=datetime(2026, 12, 9, tzinfo=UTC),
            bot_access_granted=False,
        )
        assert not isinstance(person, str)
        expected = value if row in _SIGN_IN_TAKES else None
        assert person.photo_url == expected


# -----------------------------------------------------------------------------
# The door of the AI clients
# -----------------------------------------------------------------------------

_CLIENT_ID_WORD: dict[str, NotAClient | None] = {
    "good": None,
    "space": NotAClient.CHARACTERS,
    "line-break": NotAClient.CHARACTERS,
    "beyond-ascii": NotAClient.CHARACTERS,
    "control": NotAClient.CHARACTERS,
    "backslash": NotAClient.CHARACTERS,
    "quote": NotAClient.CHARACTERS,
    "angle": NotAClient.CHARACTERS,
    "bracket": NotAClient.CHARACTERS,
    "port-0": NotAClient.PORT,
    "port-big": NotAClient.CHARACTERS,
    "port-word": NotAClient.CHARACTERS,
    "http": NotAClient.SCHEME,
    "no-host": NotAClient.HOST,
    "user": NotAClient.USERINFO,
    "user-password": NotAClient.USERINFO,
    "empty-user": NotAClient.USERINFO,
    "query": NotAClient.QUERY,
    "empty-query": NotAClient.QUERY,
    "fragment": NotAClient.FRAGMENT,
    "no-path": NotAClient.PATH,
    "root": NotAClient.PATH,
    "two-segments": None,
    "trailing-slash": None,
    "empty-segment": None,
    "port-443": None,
    "loopback-http": NotAClient.SCHEME,
    "loopback-port-0": NotAClient.PORT,
}


def _document(**changes: Any) -> dict[str, Any]:
    return {
        "client_id": _CLIENT_ID,
        "redirect_uris": [f"https://{_HOST}/callback"],
        **changes,
    }


class TestTheDoor:
    def test_every_row_has_its_word(self) -> None:
        assert set(_CLIENT_ID_WORD) == set(_ROWS)

    @pytest.mark.parametrize("row", _IDS)
    def test_the_client_id(self, row: str) -> None:
        found = check_client_id(_value(row), _HOSTS)
        word = _CLIENT_ID_WORD[row]
        if word is None:
            assert not isinstance(found, NotAClient)
            assert found.host == _HOST
        else:
            assert found is word

    @pytest.mark.parametrize("client_id", [
        "https://[x/a", "https://h]/a", f"https://{_HOST}:99999/a",
    ])
    async def test_authorize_answers_an_unreadable_client_id(
        self, client_id: str,
    ) -> None:
        """The page of an unknown client, not a server error: the address
        is read before any copy or fetch."""
        door = Door(issuer=_GOOD, resource=_GOOD, scopes=(), hosts=_HOSTS)
        page = await authorize([("client_id", client_id)], door)
        assert page == AuthorizePage(INVALID_CLIENT, "")

    @pytest.mark.parametrize("row", _IDS)
    def test_a_redirect_uri(self, row: str) -> None:
        value = _value(row)
        takes = row in _SIGN_IN_TAKES or row == "loopback-http"
        found = read_document(_CLIENT_ID, _document(redirect_uris=[value]))
        if takes:
            assert isinstance(found, Client)
            assert found.redirect_uris == (value,)
        else:
            assert found is NotAClient.REDIRECT_URIS

    @pytest.mark.parametrize("row", _IDS)
    def test_the_logo(self, row: str) -> None:
        value = _value(row)
        found = read_document(_CLIENT_ID, _document(logo_uri=value))
        if row in _SIGN_IN_TAKES:
            assert isinstance(found, Client)
            assert found.logo_uri == value
        else:
            assert found is NotAClient.LOGO_URI


# -----------------------------------------------------------------------------
# The value is never in a refusal
# -----------------------------------------------------------------------------

_MARK = "kumquat" + "4471"


@pytest.mark.parametrize("value", [
    f"https://{_MARK}.example/a b", f'https://{_MARK}.example/"',
    f"https://{_MARK}.example:0/p", f"http://{_MARK}.example/p",
    f"https://{_MARK}@h.example/p", f"https://h.example/{_MARK}#f",
    f"https://[{_MARK}/p", f"https://h.example/{_MARK}/x",
])
def test_no_refusal_carries_the_value(value: str) -> None:
    """Every place that refuses `value` -- the seams, the bot's link, a
    set's endpoint, the sign-in's return address -- names its rule alone."""
    refusals = [
        *module_problems(_seam_values("EMAIL_OPEN_URL", value)),
        *_telegram_problems(value),
        *_llm_problems(value),
    ]
    try:
        LoginStartIn(provider="telegram", redirect_uri=value)
    except ValidationError as error:
        refusals.extend(str(item["msg"]) for item in error.errors())
    assert refusals
    for text in refusals:
        assert _MARK not in text
