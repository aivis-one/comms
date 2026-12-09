"""O-1b: each process starts on its own keys -- the role of the process.

COMMS_PROCESS (app/core/config.py): unset, `shared` -- comms-app, the
worker and the consumer, every key of the instance, as before; `auth` --
comms-auth, its own keys alone (PROCESS_KEYS), and a key of another
process given to it refuses its start, named, never its value.

Held here: the table is what comms-auth's start reads and each of its keys
a key of primer.yaml `env`; comms-auth starts on its keys and on nothing
else; without each of its keys it is refused by name; with each foreign
key -- every other setting of `env` and what compose builds -- it is
refused by name. Compose against the table: tests/test_primer_yaml.py
TestTheHandOver and tests/test_comms_auth.py TestTheService.

Mutations (one run, each red here or there): Mb2 COMMS_SERVICE_TOKEN in
its environment, Mb4 a shared process in its role, Mb5 the rule of the
foreign keys removed, Mb6 a value in that refusal, Mb7 its start by the
shared rule, Mb8 OAUTH_ENABLED not required of it, Mb9 an unknown process
taken as shared, Mb11 a key of the table that is no key of `env`.
"""

from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from app.core.config import (
    AUTH_PROCESS,
    PROCESS_KEYS,
    PROCESSES,
    SHARED_PROCESS,
    Settings,
    format_startup_error,
)
from app.core.modules import module_spec

_FIXTURES = Path(__file__).resolve().parent / "fixtures"
_FLAGS = (
    "telegram_enabled", "email_enabled", "llm_enabled", "login_enabled",
    "login_email_enabled", "email_open_enabled", "oauth_enabled",
)
_KEYS = (
    "telegram_bot_token", "telegram_bot_url", "email_mailgun_api_key",
    "email_mailgun_domain", "email_from_address", "llm_key_sets",
    "telegram_login_client_secret", "login_code_pepper", "email_open_url",
    "oauth_client_hosts", "oauth_issuer", "oauth_resource_url",
    "product_storage_address",
)
# A configuration of the shared role that starts: every flag false, every
# key empty -- given whole, so the environment decides nothing.
_SHARED_BASE: dict[str, Any] = {
    "database_url": "postgresql+asyncpg://u:p@db/comms_unit",
    "comms_service_token": "unit-test-service-token",
    "comms_service_token_next": "",
    "languages": "en,ru",
    "default_language": "en",
    **dict.fromkeys(_FLAGS, "false"),
    **dict.fromkeys(_KEYS, ""),
}
# ---------------------------------------------------------------------------
# the role `auth`: comms-auth on its own keys
# ---------------------------------------------------------------------------

_PRIMER: dict[str, Any] = yaml.safe_load(
    (_FIXTURES.parents[1] / "primer.yaml").read_text(encoding="utf-8"),
)
_OWN = PROCESS_KEYS[AUTH_PROCESS]
# What compose builds from a key of `env` and comms-auth reads (O-4): the
# database, from POSTGRES_PASSWORD (tests/test_primer_yaml.py COMPOSED).
_OWN_COMPOSED = {"DATABASE_URL": "POSTGRES_PASSWORD"}
# What the machine itself gives the services of a kind of data (O-6):
# the variable of each kind of primer.yaml `accepts` that names comms-auth
# among its services -- no key of `env`, and set by no compose.
_OWN_ACCEPTED = {
    kind["env"] for kind in _PRIMER["accepts"].values()
    if "comms-auth" in kind["services"]
}
# The languages its pages are drawn in (O-6): the shared processes' keys.
_OWN_LANGUAGES = ("LANGUAGES", "DEFAULT_LANGUAGE")
_PROFILE = "/primer/data/profile"
_DATABASE_URL = "postgresql+asyncpg://u:p@db/comms_unit"
_LITERAL = "primer-switched-off"
# A value the test looks for: assembled at run time (§0 §10).
_MARK = "unit" + "-process-" + "keys-mark"
# comms-auth's keys as a box gives them: the option off, the option on.
_AUTH_OFF: dict[str, Any] = {
    "oauth_enabled": "false",
    "oauth_client_hosts": _LITERAL,
    "oauth_issuer": _LITERAL,
    "oauth_resource_url": _LITERAL,
    "login_enabled": "false",
    "login_email_enabled": "false",
    "database_url": _DATABASE_URL,
    "templates_dir": _PROFILE,
    "templates_texts_dir": "",
    "languages": "en,ru",
    "default_language": "en",
}
_AUTH_ON: dict[str, Any] = {
    "oauth_enabled": "true",
    "oauth_client_hosts": "claude.ai,chatgpt.com",
    "oauth_issuer": "https://auth.unit.example/",
    "oauth_resource_url": "https://api.unit.example/mcp",
    "login_enabled": "true",
    "login_email_enabled": "false",
    "database_url": _DATABASE_URL,
    "templates_dir": _PROFILE,
    "templates_texts_dir": "",
    "languages": "en,ru",
    "default_language": "en",
}
# Every key of another process: each key of primer.yaml `env` that is a
# setting and not comms-auth's, and what compose builds but comms-auth's
# database (REDIS_URL).
_FOREIGN = sorted(
    {
        key for key in _PRIMER["env"]
        if key.lower() in Settings.model_fields and key not in _OWN
    } | ({"DATABASE_URL", "REDIS_URL"} - set(_OWN))
)


@pytest.fixture
def no_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing of the suite's environment reaches Settings: only what the
    test gives -- the suite sets the shared keys for every process."""
    for name in Settings.model_fields:
        monkeypatch.delenv(name.upper(), raising=False)


def _auth(**values: Any) -> Settings:
    return Settings(comms_process=AUTH_PROCESS, **values)


def _auth_refusal(**values: Any) -> str:
    with pytest.raises(ValidationError) as caught:
        _auth(**values)
    return format_startup_error(caught.value)


class TestTheTable:
    def test_the_keys_are_what_its_start_reads(self) -> None:
        """Mb11. comms-auth's keys are the option `oauth` -- its flag and
        its keys --, the flags of the sign-ins it needs -- what
        module_problems_of("oauth") reads -- and the database its keys
        live in (O-4), the profile, its texts and the languages its pages
        are drawn in (O-6), no more, no less; each a setting, and a key of
        primer.yaml `env` the machine gives -- the database by the key
        compose builds it from -- or the variable of a kind of data the
        machine gives comms-auth itself (`accepts`, comms-auth among its
        services). Was "and the database, each a key of `env`" until O-6;
        before it "what module_problems_of reads, each a key of `env`"
        until O-4 gave it the database. The pair: the two kinds are given
        to it, and they are no key of `env`."""
        oauth = module_spec("oauth")
        needed = [module_spec(name).flag for name in oauth.modules_any]
        assert sorted(_OWN) == sorted([
            oauth.flag, *oauth.keys, *needed, *_OWN_COMPOSED, *_OWN_ACCEPTED,
            *_OWN_LANGUAGES,
        ])
        assert len(_OWN) == len(set(_OWN))
        assert {"TEMPLATES_DIR", "TEMPLATES_TEXTS_DIR"} == _OWN_ACCEPTED
        assert _OWN_ACCEPTED.isdisjoint(_PRIMER["env"])
        for key in _OWN:
            assert (
                key in _OWN_ACCEPTED or _OWN_COMPOSED.get(key, key) in _PRIMER["env"]
            ), key
            assert key.lower() in Settings.model_fields, key

    def test_the_foreign_keys_are_the_secrets_of_the_others(self) -> None:
        """The pair of the parametrized refusals below: the keys comms-auth
        must never hold are among the foreign ones. The database left them
        with O-4 (its signing keys live there); the events' password did
        not."""
        assert "DATABASE_URL" in _OWN
        assert {
            "COMMS_SERVICE_TOKEN", "REDIS_URL",
            "EMAIL_MAILGUN_API_KEY", "LLM_KEY_SETS", "TELEGRAM_BOT_TOKEN",
            "PRODUCT_STORAGE_ADDRESS", "LOGIN_CODE_PEPPER",
            "TELEGRAM_LOGIN_CLIENT_SECRET",
        } <= set(_FOREIGN)
        assert set(_FOREIGN).isdisjoint(_OWN)

    def test_the_processes(self) -> None:
        assert PROCESSES == (SHARED_PROCESS, AUTH_PROCESS)
        assert set(PROCESS_KEYS) == {AUTH_PROCESS}
        assert Settings.model_fields["comms_process"].default == SHARED_PROCESS


@pytest.mark.usefixtures("no_environment")
class TestTheStartOfAuth:
    @pytest.mark.parametrize("keys", [_AUTH_OFF, _AUTH_ON], ids=["off", "on"])
    def test_it_starts_on_its_own_keys(self, keys: dict[str, Any]) -> None:
        """Its keys and nothing else: its database (O-4; was "no database"
        until then), no token, no channel."""
        started = _auth(**keys)
        assert started.comms_process == AUTH_PROCESS
        assert started.database_url == _DATABASE_URL
        assert started.comms_service_token == ""
        assert started.redis_url == ""

    @pytest.mark.parametrize("key", _OWN)
    @pytest.mark.parametrize("keys", [_AUTH_OFF, _AUTH_ON], ids=["off", "on"])
    def test_without_its_key(self, keys: dict[str, Any], key: str) -> None:
        """Mb8. LACK: every key of its own, absent. A flag is refused by
        its name; a key of `oauth` -- `missing` with the option on, not
        read with it off; a language alike, by the shared rule (O-6); the
        profile and its texts are not the settings' but the start's (the
        loader, app/auth.py lifespan): the settings take them absent."""
        given = {name: value for name, value in keys.items() if name != key.lower()}
        if key in _OWN_ACCEPTED:
            assert _auth(**given)
        elif key in _OWN_LANGUAGES:
            if keys["oauth_enabled"] == "true":
                assert f"{key} is not set" in _auth_refusal(**given)
            else:
                assert _auth(**given).oauth_enabled == "false"
        elif key.endswith("_ENABLED"):
            assert f"{key} is not set" in _auth_refusal(**given)
        elif key == "DATABASE_URL":
            # O-4: required with the option on, not read with it off.
            if keys["oauth_enabled"] == "true":
                assert "DATABASE_URL is required." in _auth_refusal(**given)
            else:
                assert _auth(**given).database_url == ""
        elif keys["oauth_enabled"] == "true":
            assert f"  missing: {key}\n" in _auth_refusal(**given)
        else:
            assert _auth(**given).oauth_enabled == "false"

    @pytest.mark.parametrize("key", _FOREIGN)
    @pytest.mark.parametrize("keys", [_AUTH_OFF, _AUTH_ON], ids=["off", "on"])
    def test_a_foreign_key_refuses(self, keys: dict[str, Any], key: str) -> None:
        """Mb2, Mb5, Mb6. Any key of another process given to it refuses
        its start -- named, never its value."""
        text = _auth_refusal(**keys, **{key.lower(): _MARK})
        assert (
            f"COMMS_PROCESS=auth: comms-auth starts on its own keys alone "
            f"({', '.join(_OWN)}); it is given keys of other processes too: "
            f"{key}." in text
        )
        assert _MARK not in text

    def test_an_empty_foreign_key_refuses_too(self) -> None:
        """EMPTINESS: an empty value is a key its environment names."""
        text = _auth_refusal(**_AUTH_OFF, comms_service_token="")
        assert "other processes too: COMMS_SERVICE_TOKEN." in text

    def test_the_foreign_keys_once_in_one_line(self) -> None:
        """REPEAT: several foreign keys -- one line, sorted, each once --
        beside a problem of its own, in one refusal."""
        text = _auth_refusal(
            **{**_AUTH_ON, "oauth_issuer": "http://a/"},
            comms_service_token=_MARK, redis_url=_MARK, llm_key_sets=_MARK,
        )
        assert text.count("given keys of other processes") == 1
        assert "too: COMMS_SERVICE_TOKEN, LLM_KEY_SETS, REDIS_URL." in text
        assert "  OAUTH_ISSUER: must use the scheme https" in text
        assert text.count("comms: startup refused") == 1
        assert _MARK not in text

    def test_a_shared_process_in_its_role_is_refused(self) -> None:
        """Mb4. A process of the shared role given COMMS_PROCESS=auth -- its
        whole environment -- is refused by the keys that are not
        comms-auth's, the service token and the channels' flags among them
        (the database was among them until O-4 made it comms-auth's, the
        languages until O-6)."""
        text = _auth_refusal(**{
            key: value for key, value in _SHARED_BASE.items()
            if key != "comms_process"
        })
        foreign = text.split("keys of other processes too: ")[1].split(".")[0]
        named = foreign.split(", ")
        assert "COMMS_SERVICE_TOKEN" in named and "TELEGRAM_ENABLED" in named
        assert "DATABASE_URL" not in named and "LANGUAGES" not in named

    def test_its_rule_is_not_the_shared_one(self) -> None:
        """Mb7. Twins: the same keys in the shared role are refused by the
        shared rule (no token, no channel flags -- the database is among
        comms-auth's keys since O-4, so it is no longer what the shared
        rule names); in its own role they start."""
        assert _auth(**_AUTH_ON)
        with pytest.raises(ValidationError) as caught:
            Settings(**_AUTH_ON)
        text = format_startup_error(caught.value)
        assert "DATABASE_URL is required." not in text
        assert "TELEGRAM_ENABLED is not set" in text

    @pytest.mark.parametrize("value", ["", "AUTH", "api", " auth"], ids=repr)
    def test_an_unknown_process_is_refused_first(self, value: str) -> None:
        """Mb9. Any other value of COMMS_PROCESS refuses the start, before
        anything else -- named with its value, which is no secret."""
        with pytest.raises(ValidationError) as caught:
            Settings(comms_process=value, **_SHARED_BASE)
        text = format_startup_error(caught.value)
        assert text.splitlines()[1] == (
            f"COMMS_PROCESS={value!r} is not a process of comms: leave it "
            f"unset for comms-app, comms-worker and comms-consumer (shared), "
            f"or set it to auth for comms-auth."
        )

    def test_unset_is_shared(self) -> None:
        assert Settings(**_SHARED_BASE).comms_process == SHARED_PROCESS
