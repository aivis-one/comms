"""L-1: with the options `login` and `login_email` off, comms is v4.0.1
(the guard).

A product installs a release of comms with its passport unchanged; with
the sign-ins off nothing of their modules may show. Three things are
held, each against v4.0.1 frozen in a fixture:

  - the application's routes (method, path) are v4.0.1's
    (tests/fixtures/routes_v4.0.1.json, taken by _PROBE below from the
    code of the tag ec2ca8d, the same as primer@6bbc1e8's);
  - primer.yaml is v4.0.1's (tests/fixtures/primer_v4.0.1.json: the tag's
    file parsed -- data, comments do not count) with three changes,
    nothing else: the option (v4.2) -- `login` in `options` and its two
    keys in `env` --, the seam of the product's storage under the option
    that reads it (v4.3, S-1, the machine's DM-122) --
    PRODUCT_STORAGE_ADDRESS with `when: llm`, the rest of the key as it
    was --, and the option `login_email` (A-1) -- in `options`, its flag
    and its pepper in `env` -- and, since, the options `email_open` (H)
    and `oauth` (O-1, its own guard: tests/test_oauth_switched_off.py),
    and the bot's id (O-1c) -- its key in `env`, its name the last of
    `provides` --, and comms-auth among the services of both kinds of
    data (O-6);
  - the environment of a v4.0.1 instance plus both flags false and the
    machine's literal in both secrets (and the later options off alike)
    starts, with v4.0.1's routes; the
    secrets' values change nothing that starts (its routes, the channel
    map of /health, every other setting).

The routes are read in a FRESH process that imports app.main under the
instance's environment, as a process of comms starts: `app` is built
once, at import. The walk goes through the routers the application
includes (FastAPI 0.141 keeps them wrapped, `original_router`).

Mutations: a route that is no v4.0.1 route (3.1), a key of `env` without
`when` (3.2), one more option (3.3), the seam of the storage without
`when: llm`, under another option or under an empty one (3.4) -- each red
here. The twin of 3.1 --
the same route included only with LOGIN_ENABLED true -- green; since
L-2 that twin is the code (app/main.py), and with the option on the
start of the sign-in is in the table (TestTheRoutesWithLoginOn).
A-1: `login_email` out of `options`, its pepper without `when:
login_email` or `asked` (M8-M10) -- red in TestThePrimerYaml; a route
included with LOGIN_EMAIL_ENABLED true (M11) -- red in
TestTheRoutesWithLoginEmailOn: the option has no route yet.
"""

import copy
import json
import subprocess
import sys
from functools import cache
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.core.config import Settings

_REPO = Path(__file__).resolve().parents[1]
_FIXTURES = _REPO / "tests" / "fixtures"
_ROUTES_V401: list[list[str]] = json.loads(
    (_FIXTURES / "routes_v4.0.1.json").read_text(encoding="utf-8"),
)
_PRIMER_V401: dict[str, Any] = json.loads(
    (_FIXTURES / "primer_v4.0.1.json").read_text(encoding="utf-8"),
)
_PRIMER: dict[str, Any] = yaml.safe_load(
    (_REPO / "primer.yaml").read_text(encoding="utf-8"),
)

# The option and what it adds to v4.0.1's primer.yaml (form §8 of the
# contract): one name, two keys.
_LOGIN_ENV = {
    "LOGIN_ENABLED": {"source": "passport", "key": "options.login"},
    "TELEGRAM_LOGIN_CLIENT_SECRET": {"source": "asked", "when": "login"},
}
# The option `login_email` and what it adds (A-1, the contract's form
# 4.4 section 1.1): one name, two keys -- the flag and the pepper of the
# codes, the machine's.
_LOGIN_EMAIL_ENV = {
    "LOGIN_EMAIL_ENABLED": {"source": "passport", "key": "options.login_email"},
    "LOGIN_CODE_PEPPER": {"source": "minted", "when": "login_email"},
}
# The option `email_open` and what it adds (H, the contract's form 4.4
# part H): the link "Open" of a letter -- one name, two keys, the flag
# and the address of the product's app.
_EMAIL_OPEN_ENV = {
    "EMAIL_OPEN_ENABLED": {"source": "passport", "key": "options.email_open"},
    "EMAIL_OPEN_URL": {"source": "param", "when": "email_open"},
}
# The option `oauth` and what it adds (O-1, v4.6, the form of 4.6 section
# 9): one name, four keys -- the flag, the hosts of the AI clients'
# documents and the two seams of the product, both in `requires` -- and
# the process comms-auth stopped for a migration.
_OAUTH_ENV = {
    "OAUTH_ENABLED": {"source": "passport", "key": "options.oauth"},
    "OAUTH_CLIENT_HOSTS": {"source": "param", "when": "oauth"},
    "OAUTH_ISSUER": {"source": "seam", "from": "product", "when": "oauth"},
    "OAUTH_RESOURCE_URL": {"source": "seam", "from": "product", "when": "oauth"},
}
_OAUTH_REQUIRES = ["OAUTH_ISSUER", "OAUTH_RESOURCE_URL"]
_NEW_SETTINGS = {
    key.lower()
    for key in (*_LOGIN_ENV, *_LOGIN_EMAIL_ENV, *_EMAIL_OPEN_ENV, *_OAUTH_ENV)
}
# The bot's id (O-1c, v4.6, the machine 0.1.21): a value comms derives for
# the product, no secret, under `telegram` -- its key in `env` and its name
# the last of `provides`; no setting, no option. One copy: the guard of
# v4.5.0 (tests/test_oauth_switched_off.py) takes it from here.
_BOT_ID_ENV = {
    "TELEGRAM_BOT_ID": {
        "source": "derived", "run": "comms derive bot-id",
        "secret": False, "when": "telegram",
    },
}
_BOT_ID_PROVIDES = ["TELEGRAM_BOT_ID"]
# The door reads the profile and its texts (O-6): comms-auth, the last of
# the services of every kind of data. One copy, as the bot's id's.
_DOOR_READER = "comms-auth"

# The one change to a key of v4.0.1's `env` (v4.3.0, S-1, the machine's
# DM-122): the seam of the product's storage is under the option that
# reads it, `llm`; the rest of the key is v4.0.1's.
_STORAGE_UNDER_LLM = {"PRODUCT_STORAGE_ADDRESS": {"when": "llm"}}
# The set of texts (D): a kind of data of its own -- the fourth change;
# no package, no variable, so an instance without one is v4.0.1.
_TEXTS_ACCEPTED = {
    "texts": {
        "validate": "comms validate --texts <dir>",
        "env": "TEMPLATES_TEXTS_DIR",
        "services": ["comms-app", "comms-worker", "comms-consumer"],
    },
}

# What the machine writes into a key of a switched-off option (the
# machine v0.1.8, pridem/stacks/options.py off() and LITERAL).
_LITERAL = "primer-switched-off"
# The option `oauth` off as the machine renders it: the flag false, its
# literal in the three keys (O-1).
_OAUTH_OFF = {
    "OAUTH_ENABLED": "false",
    **dict.fromkeys(("OAUTH_CLIENT_HOSTS", *_OAUTH_REQUIRES), _LITERAL),
}
# Assembled at run time (§0 §10): a value the test can find.
_TOKEN = "123456" + ":" + "unit-test-login-guard"
_MARK = "unit" + "-guard-" + "secret-mark"
_PEPPER = "unit" + "-guard-" + "pepper-mark"

# The instance's values of v4.0.1's settings that an option does not
# switch, and of the channel keys when the passport switches telegram on.
_VALUES = {
    "COMMS_SERVICE_TOKEN": "unit-test-service-token",
    "LANGUAGES": "en,ru",
    "DEFAULT_LANGUAGE": "en",
    "PRODUCT_STORAGE_ADDRESS": "storage:9000",
    "TELEGRAM_BOT_TOKEN": _TOKEN,
    "TELEGRAM_BOT_URL": "https://t.me/unit_guard_bot",
    "EMAIL_MAILGUN_API_KEY": "key-unit-guard",
    "EMAIL_MAILGUN_DOMAIN": "mail.example.test",
    "EMAIL_FROM_ADDRESS": "noreply@mail.example.test",
    "EMAIL_MAILGUN_REGION": "eu",
}
# What compose builds from keys of `env` (tests/test_primer_yaml.py
# COMPOSED): given as built.
_COMPOSED = {
    "DATABASE_URL": "postgresql+asyncpg://u:p@db/comms_unit",
    "REDIS_URL": "redis://:p@redis:6379/0",
}

# Printed by a fresh process: the routes, the channel map of /health and
# every setting but the two new ones. The fixture of the routes was taken
# by this same text on the code of v4.0.1.
_PROBE = """
import json

from app.core.config import settings
from app.main import app, details


def flat(routes, prefix=""):
    found = []
    for route in routes:
        router = getattr(route, "original_router", None)
        if router is not None:
            context = getattr(route, "include_context", None)
            inner = prefix + (getattr(context, "prefix", "") or "")
            found += flat(router.routes, inner)
            continue
        methods = sorted(getattr(route, "methods", None) or ["-"])
        found += [[method, prefix + route.path] for method in methods]
    return found


print(json.dumps({
    "routes": sorted(flat(app.routes)),
    "details": details(),
    "settings": settings.model_dump(mode="json", exclude=EXCLUDE),
}))
"""

# The passports of a v4.0.1 instance tried here: every option off, and
# the channel each module needs on.
_PASSPORTS = {
    "none": frozenset(),
    "telegram": frozenset({"telegram"}),
    "email": frozenset({"email"}),
    "both": frozenset({"telegram", "email"}),
}


def _instance_env(options: frozenset[str]) -> dict[str, str]:
    """A v4.0.1 instance's environment, as compose gives it a process:
    every key of v4.0.1's `env` that is a setting, the flag of each
    option by the passport, the machine's literal in each key of a
    switched-off option."""
    env = {"PATH": "/usr/bin:/bin", "PYTHONPATH": str(_REPO), **_COMPOSED}
    for key, source in _PRIMER_V401["env"].items():
        if key.lower() not in Settings.model_fields:
            continue
        option = source.get("key", "").removeprefix("options.")
        if source["source"] == "passport" and option != source.get("key"):
            env[key] = "true" if option in options else "false"
        elif source.get("when") is not None and source["when"] not in options:
            env[key] = _LITERAL
        else:
            env[key] = _VALUES[key]
    return env


def _run(code: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code],
        cwd=_REPO, env=env, capture_output=True, text=True, timeout=120,
        check=False,
    )


@cache
def _probe(
    passport: str,
    secret: str,
    login: str = "false",
    login_email: str = "false",
    pepper: str = _LITERAL,
    email_open: str = "false",
    open_url: str = _LITERAL,
) -> dict[str, Any]:
    """What a process of comms starts with: the v4.0.1 instance of
    `passport` plus the flag of each sign-in -- `login` and `login_email`,
    off unless said -- and its secret: `secret` and `pepper`."""
    env = {
        **_instance_env(_PASSPORTS[passport]),
        "LOGIN_ENABLED": login,
        "TELEGRAM_LOGIN_CLIENT_SECRET": secret,
        "LOGIN_EMAIL_ENABLED": login_email,
        "LOGIN_CODE_PEPPER": pepper,
        "EMAIL_OPEN_ENABLED": email_open,
        "EMAIL_OPEN_URL": open_url,
        **_OAUTH_OFF,
    }
    done = _run(_PROBE.replace("EXCLUDE", repr(_NEW_SETTINGS)), env)
    assert done.returncode == 0, done.stderr
    found: dict[str, Any] = json.loads(done.stdout)
    return found


class TestTheRoutes:
    @pytest.mark.parametrize("passport", sorted(_PASSPORTS))
    def test_with_login_off_the_routes_are_v401s(self, passport: str) -> None:
        """The pair: the walk sees the routes -- v4.0.1 has 34, /health
        among them."""
        routes = _probe(passport, _LITERAL)["routes"]
        assert len(_ROUTES_V401) > 30
        assert ["GET", "/health"] in _ROUTES_V401
        assert routes == _ROUTES_V401


class TestTheRoutesWithLoginOn:
    def test_the_twin_with_login_on_the_sign_in_is_there(self) -> None:
        """The twin of the guard: the same instance with the option on
        (the channel it needs on, a secret set) has v4.0.1's routes and
        the sign-in's two -- start (L-2) and complete (L-3b) --, nothing
        else: the guard above sees the flag, not the file."""
        routes = _probe("telegram", _MARK, "true")["routes"]
        assert routes == sorted([
            *_ROUTES_V401,
            ["POST", "/api/v1/login/complete"],
            ["POST", "/api/v1/login/start"],
        ])


# The routes of the sign-in by e-mail (A-4), named apart: each twin
# below is v4.0.1's routes plus these, nothing else.
_LOGIN_EMAIL_ROUTES = [
    ["POST", "/api/v1/login/email/complete"],
    ["POST", "/api/v1/login/email/start"],
]
_LOGIN_ROUTES = [
    ["POST", "/api/v1/login/complete"],
    ["POST", "/api/v1/login/start"],
]


class TestTheRoutesWithLoginEmailOn:
    def test_the_twin_with_login_email_on_has_its_two_routes(self) -> None:
        """The twin of the guard for `login_email`: the same instance with
        the option on -- the channel it needs on, its pepper set -- has
        v4.0.1's routes and the sign-in's two (A-4), nothing else. Was
        test_the_twin_with_login_email_on_has_v401s_routes: right while
        the option had no route (A-1 to A-3). The pair: the option is on
        in that process, so the guard's off is the flag's work."""
        switched_on = _probe("email", _LITERAL, login_email="true", pepper=_PEPPER)
        assert switched_on["routes"] == sorted([
            *_ROUTES_V401, *_LOGIN_EMAIL_ROUTES,
        ])
        assert switched_on["details"]["channels"]["email"] == "live"
        done = _run(
            "from app.core.config import settings; "
            "print(settings.login_email_enabled)",
            {
                **_instance_env(_PASSPORTS["email"]),
                "LOGIN_ENABLED": "false",
                "LOGIN_EMAIL_ENABLED": "true",
                "LOGIN_CODE_PEPPER": _PEPPER,
                "EMAIL_OPEN_ENABLED": "false",
                "EMAIL_OPEN_URL": _LITERAL,
                **_OAUTH_OFF,
            },
        )
        assert (done.returncode, done.stdout.strip()) == (0, "true"), done.stderr

    def test_both_sign_ins_on_have_their_four(self) -> None:
        """REPEAT: both options on -- each flag brings its own two, and
        neither takes the other's."""
        both = _probe(
            "both", _MARK, "true", login_email="true", pepper=_PEPPER,
        )
        assert both["routes"] == sorted([
            *_ROUTES_V401, *_LOGIN_ROUTES, *_LOGIN_EMAIL_ROUTES,
        ])


class TestTheStart:
    @pytest.mark.parametrize("passport", sorted(_PASSPORTS))
    def test_the_secret_changes_nothing(self, passport: str) -> None:
        """With the flags false the secrets are not read: the machine's
        literal and any other value start the same comms. The pair: the
        passport reaches the start -- telegram's and email's states are
        its."""
        switched_off = _probe(passport, _LITERAL)
        assert _probe(passport, _MARK) == switched_off
        assert _probe(passport, _LITERAL, pepper=_PEPPER) == switched_off
        assert _probe(passport, _MARK, pepper="") == switched_off
        for channel in ("telegram", "email"):
            expected = (
                "live" if channel in _PASSPORTS[passport] else "not_configured"
            )
            assert switched_off["details"]["channels"][channel] == expected
        assert _MARK not in json.dumps(switched_off)
        assert _PEPPER not in json.dumps(switched_off)

    def test_a_v401_environment_alone_is_refused(self) -> None:
        """LACK: the flag is required -- a v4.0.1 instance's environment
        without it is refused, naming it. The machine gives it from the
        passport (primer.yaml `env`)."""
        done = _run("import app.core.config", _instance_env(frozenset()))
        assert done.returncode == 1
        assert "LOGIN_ENABLED is not set" in done.stderr
        assert "LOGIN_EMAIL_ENABLED is not set" in done.stderr
        assert "EMAIL_OPEN_ENABLED is not set" in done.stderr
        assert "OAUTH_ENABLED is not set" in done.stderr
        assert "Traceback" not in done.stderr


class TestThePrimerYaml:
    def test_it_is_v401s_four_options_the_seam_the_texts_the_bot_id_and_the_door(
        self,
    ) -> None:
        """Data against data, eight changes and nothing else: the option
        `login` and its two keys (v4.2), the seam of the product's
        storage under `when: llm` (v4.3, S-1, the machine's DM-122), the
        option `login_email` and its two keys (A-1), the kind of data
        `texts` beside `profile` (D), the option `email_open` and its
        two keys (H), and the option `oauth` -- its four keys, its two
        seams in `requires`, comms-auth stopped for a migration (O-1) --
        and the bot's id, its key in `env` and its name the last of
        `provides` (O-1c) -- and comms-auth the last of the services of
        both kinds of data (O-6) -- no other key, no other option, no
        other change to the seam, `provides` but its last name,
        `requires`, the profile's kind but its services, the stack and the
        report as they were. Was
        test_it_is_v401s_four_options_the_seam_the_texts_and_the_bot_id,
        with seven changes, until O-6 added the eighth; before it
        test_it_is_v401s_four_options_the_seam_and_the_texts, with six
        changes, until O-1c added the seventh; before it
        test_it_is_v401s_three_options_the_seam_and_the_texts, with five
        changes, until O-1 added the sixth; before it
        test_it_is_v401s_the_two_options_the_seam_and_the_texts, with four
        changes, until H added the fifth; before it
        test_it_is_v401s_the_two_options_and_the_seam_under_llm, with
        three changes, until D added the fourth; before it
        test_it_is_v401s_the_option_and_the_seam_under_llm, with the first
        two changes, until A-1 added the third; before it
        test_it_is_v401s_and_the_option, with the first alone, until S-1
        put the seam under its option. The pairs: each change is one --
        the keys of both options are new, the bot's id is neither in
        v4.0.1's `env` nor in its `provides`, comms-auth reads none of
        v4.0.1's kinds, and the seam is v4.0.1's, under no option, while
        `llm` is an option of v4.0.1."""
        assert _PRIMER_V401["options"] and _PRIMER_V401["env"]  # the pair
        assert "login" not in _PRIMER_V401["options"]
        assert "login_email" not in _PRIMER_V401["options"]
        assert set(_LOGIN_ENV).isdisjoint(_PRIMER_V401["env"])
        assert set(_LOGIN_EMAIL_ENV).isdisjoint(_PRIMER_V401["env"])
        assert "email_open" not in _PRIMER_V401["options"]
        assert set(_EMAIL_OPEN_ENV).isdisjoint(_PRIMER_V401["env"])
        assert set(_STORAGE_UNDER_LLM) <= set(_PRIMER_V401["env"])
        assert all(
            "when" not in _PRIMER_V401["env"][key] for key in _STORAGE_UNDER_LLM
        )
        assert "llm" in _PRIMER_V401["options"]
        expected = copy.deepcopy(_PRIMER_V401)
        assert "oauth" not in _PRIMER_V401["options"]
        assert set(_OAUTH_ENV).isdisjoint(_PRIMER_V401["env"])
        assert set(_BOT_ID_ENV).isdisjoint(_PRIMER_V401["env"])
        assert set(_BOT_ID_PROVIDES).isdisjoint(_PRIMER_V401["provides"])
        expected["options"] = [
            *expected["options"], "login", "login_email", "email_open", "oauth",
        ]
        expected["env"] = {
            **expected["env"], **_LOGIN_ENV, **_LOGIN_EMAIL_ENV,
            **_EMAIL_OPEN_ENV, **_OAUTH_ENV, **_BOT_ID_ENV,
        }
        expected["requires"] = [*expected["requires"], *_OAUTH_REQUIRES]
        expected["provides"] = [*expected["provides"], *_BOT_ID_PROVIDES]
        stage = expected["stacks"]["comms"]
        stage["stop_for_migrate"] = [*stage["stop_for_migrate"], "comms-auth"]
        for key, change in _STORAGE_UNDER_LLM.items():
            expected["env"][key] = {**expected["env"][key], **change}
        assert set(_TEXTS_ACCEPTED).isdisjoint(_PRIMER_V401["accepts"])
        expected["accepts"] = copy.deepcopy(
            {**expected["accepts"], **_TEXTS_ACCEPTED},
        )
        for kind in expected["accepts"].values():
            assert _DOOR_READER not in kind["services"]
            kind["services"] = [*kind["services"], _DOOR_READER]
        assert expected == _PRIMER
