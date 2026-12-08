"""O-1: with the option `oauth` off, comms v4.6 is v4.5 (the guard).

A product takes a release of comms by its range (velo: ">=4.5,<5") with
its passport unchanged: with `oauth` off nothing of the option may show.
Three things are held, each against v4.5.0 frozen in a fixture:

  - the routes of comms-app (method, path) are v4.5.0's. The fixture is
    tests/fixtures/routes_v4.0.1.json: the same _PROBE of
    tests/test_login_switched_off.py run on the code of the tag v4.5.0
    (primer@e84f37c) with every option off gave exactly it, 34 routes --
    one table, one file. With the option on the API has no route more
    either: the door is comms-auth (tests/test_comms_auth.py);
  - primer.yaml is v4.5.0's (tests/fixtures/primer_v4.5.0.json: the tag's
    file parsed -- data, comments do not count) with the option --
    `oauth` in `options`, its four keys in `env`, its two seams in
    `requires`, comms-auth in `stop_for_migrate` -- the bot's id of
    O-1c, its key in `env` and its name the last of `provides`, and
    comms-auth the last of the services of both kinds of data (O-6);
    nothing else;
  - the environment of a v4.5.0 instance plus OAUTH_ENABLED false and the
    machine's literal in its three keys starts, with v4.5.0's routes; what
    the keys hold changes nothing that starts (the routes, the channel map
    of /health, every other setting).

Mutations (one run, each red here): a route in comms-app (M16), the same
route only with the option on (M16b), a key of `env` without `when`
(M17), one more option (M18).
"""

import copy
import json
from functools import cache
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.core.config import Settings
from tests.test_login_switched_off import (
    _BOT_ID_ENV,
    _BOT_ID_PROVIDES,
    _DOOR_READER,
    _PROBE,
    _VALUES,
    _run,
)

_REPO = Path(__file__).resolve().parents[1]
_FIXTURES = _REPO / "tests" / "fixtures"
# v4.5.0's table with every option off is v4.0.1's (the header).
_ROUTES_V450: list[list[str]] = json.loads(
    (_FIXTURES / "routes_v4.0.1.json").read_text(encoding="utf-8"),
)
_PRIMER_V450: dict[str, Any] = json.loads(
    (_FIXTURES / "primer_v4.5.0.json").read_text(encoding="utf-8"),
)
_PRIMER: dict[str, Any] = yaml.safe_load(
    (_REPO / "primer.yaml").read_text(encoding="utf-8"),
)

# The option and what it adds (the form of 4.6, section 9).
_OAUTH_ENV = {
    "OAUTH_ENABLED": {"source": "passport", "key": "options.oauth"},
    "OAUTH_CLIENT_HOSTS": {"source": "param", "when": "oauth"},
    "OAUTH_ISSUER": {"source": "seam", "from": "product", "when": "oauth"},
    "OAUTH_RESOURCE_URL": {"source": "seam", "from": "product", "when": "oauth"},
}
_OAUTH_REQUIRES = ["OAUTH_ISSUER", "OAUTH_RESOURCE_URL"]
_OAUTH_KEYS = ("OAUTH_CLIENT_HOSTS", *_OAUTH_REQUIRES)
_NEW_SETTINGS = {key.lower() for key in _OAUTH_ENV}

_LITERAL = "primer-switched-off"
# A value the test can find: assembled at run time (§0 §10).
_MARK = "unit" + "-oauth-off-" + "guard-mark"

# The values of v4.5.0's keys an option does not switch: L-1's, and the
# address of the link "Open" (H) when `email_open` is on.
_V450_VALUES = {**_VALUES, "EMAIL_OPEN_URL": "https://app.example.test/"}
_COMPOSED = {
    "DATABASE_URL": "postgresql+asyncpg://u:p@db/comms_unit",
    "REDIS_URL": "redis://:p@redis:6379/0",
}
# The passports of a v4.5.0 instance tried here: every option off; the
# channels; each module of v4.5 on with the channel it needs.
_PASSPORTS = {
    "none": frozenset(),
    "both": frozenset({"telegram", "email"}),
    "modules": frozenset({
        "telegram", "email", "login", "login_email", "email_open",
    }),
}
# What each module of v4.5 brings when on (the table of each, guarded by
# tests/test_login_switched_off.py).
_MODULE_KEYS = {
    "login": {"TELEGRAM_LOGIN_CLIENT_SECRET": "unit-oauth-off-login-secret"},
    "login_email": {"LOGIN_CODE_PEPPER": "unit-oauth-off-pepper"},
    "email_open": {},
}
_MODULE_ROUTES = {
    "login": [["POST", "/api/v1/login/complete"], ["POST", "/api/v1/login/start"]],
    "login_email": [
        ["POST", "/api/v1/login/email/complete"],
        ["POST", "/api/v1/login/email/start"],
    ],
    "email_open": [],
}


def _instance_env(options: frozenset[str]) -> dict[str, str]:
    """A v4.5.0 instance's environment, as compose gives a process: every
    key of v4.5.0's `env` that is a setting, the flag of each option by
    the passport, the machine's literal in each key of an option off."""
    env = {"PATH": "/usr/bin:/bin", "PYTHONPATH": str(_REPO), **_COMPOSED}
    for key, source in _PRIMER_V450["env"].items():
        if key.lower() not in Settings.model_fields:
            continue
        option = source.get("key", "").removeprefix("options.")
        if source["source"] == "passport" and option != source.get("key"):
            env[key] = "true" if option in options else "false"
        elif source.get("when") is not None and source["when"] not in options:
            env[key] = _LITERAL
        elif key in _V450_VALUES:
            env[key] = _V450_VALUES[key]
        else:
            (env[key],) = [
                value for module, keys in _MODULE_KEYS.items()
                for name, value in keys.items() if name == key and module in options
            ]
    return env


@cache
def _probe(passport: str, oauth: str, hosts: str, seams: str) -> dict[str, Any]:
    """What a process of comms starts with: the v4.5.0 instance of
    `passport` plus the flag of `oauth` and its three keys."""
    env = {
        **_instance_env(_PASSPORTS[passport]),
        "OAUTH_ENABLED": oauth,
        "OAUTH_CLIENT_HOSTS": hosts,
        **dict.fromkeys(_OAUTH_REQUIRES, seams),
    }
    done = _run(_PROBE.replace("EXCLUDE", repr(_NEW_SETTINGS)), env)
    assert done.returncode == 0, done.stderr
    found: dict[str, Any] = json.loads(done.stdout)
    return found


def _routes_of(passport: str) -> list[list[str]]:
    """v4.5.0's routes of `passport`: the table, and each module's on."""
    return sorted([
        *_ROUTES_V450,
        *(route for module, routes in _MODULE_ROUTES.items()
          if module in _PASSPORTS[passport] for route in routes),
    ])


class TestTheRoutes:
    @pytest.mark.parametrize("passport", sorted(_PASSPORTS))
    def test_with_oauth_off_the_routes_are_v450s(self, passport: str) -> None:
        """M16. The pair: the walk sees the routes -- 34, /health among
        them -- and the modules' routes with the modules on."""
        assert len(_ROUTES_V450) > 30
        assert ["GET", "/health"] in _ROUTES_V450
        routes = _probe(passport, "false", _LITERAL, _LITERAL)["routes"]
        assert routes == _routes_of(passport)

    def test_with_oauth_on_the_api_has_the_keys_route_more(self) -> None:
        """M16b. The twin: the option on (a sign-in on, its keys of the
        right form) -- comms-app's routes are v4.5.0's and exactly one
        more, the product's signing keys (O-4, GET /api/v1/oauth/keys): the
        door itself is another process. Was "no route more" until O-4 gave
        the product its keys through the API. The pair: the option is on
        in that process."""
        on = _probe(
            "modules", "true", "claude.ai,chatgpt.com", "https://auth.unit.example/",
        )
        assert on["settings"] == _probe(
            "modules", "false", _LITERAL, _LITERAL,
        )["settings"]
        assert on["routes"] == sorted(
            [*_routes_of("modules"), ["GET", "/api/v1/oauth/keys"]],
        )
        done = _run(
            "from app.core.config import settings; print(settings.oauth_enabled)",
            {
                **_instance_env(_PASSPORTS["modules"]),
                "OAUTH_ENABLED": "true", "OAUTH_CLIENT_HOSTS": "claude.ai",
                **dict.fromkeys(_OAUTH_REQUIRES, "https://auth.unit.example/"),
            },
        )
        assert (done.returncode, done.stdout.strip()) == (0, "true"), done.stderr


class TestTheStart:
    @pytest.mark.parametrize("passport", sorted(_PASSPORTS))
    def test_the_keys_change_nothing(self, passport: str) -> None:
        """With the flag false the three keys are not read: the machine's
        literal, a value that is no host or address, and nothing at all
        start the same comms, and none of it shows. The pair: the passport
        reaches the start -- telegram's and email's states are its."""
        switched_off = _probe(passport, "false", _LITERAL, _LITERAL)
        assert _probe(passport, "false", _MARK, _MARK) == switched_off
        assert _probe(passport, "false", "", "") == switched_off
        assert _probe(passport, "false", f"https://{_MARK}", "  ") == switched_off
        for channel in ("telegram", "email"):
            expected = (
                "live" if channel in _PASSPORTS[passport] else "not_configured"
            )
            assert switched_off["details"]["channels"][channel] == expected
        assert _MARK not in json.dumps(_probe(passport, "false", _MARK, _MARK))

    def test_a_v450_environment_alone_is_refused(self) -> None:
        """LACK: the flag is required -- a v4.5.0 instance's environment
        without it is refused, naming it and nothing of v4.5's own."""
        done = _run("import app.core.config", _instance_env(frozenset()))
        assert done.returncode == 1
        assert "OAUTH_ENABLED is not set" in done.stderr
        assert "LOGIN_ENABLED" not in done.stderr
        assert "Traceback" not in done.stderr


class TestThePrimerYaml:
    def test_it_is_v450s_and_the_option(self) -> None:
        """M17, M18. Data against data: v4.5.0's file and the option --
        `oauth` in `options`, its four keys in `env`, its two seams in
        `requires`, comms-auth in `stop_for_migrate` -- and the bot's id
        (O-1c): its key in `env`, its name the last of `provides` -- and
        comms-auth the last of the services of both kinds of data (O-6);
        nothing else: no other key, option, seam or service; `provides`
        but its last name, `accepts` but its services, the stack and the
        report as they were. The pairs: each change is new to v4.5.0 --
        the bot's id neither in its `env` nor in its `provides`, comms-auth
        among the services of none of its kinds -- and v4.5.0's file has
        what it changes."""
        assert _PRIMER_V450["options"] and _PRIMER_V450["env"]
        assert "oauth" not in _PRIMER_V450["options"]
        assert set(_OAUTH_ENV).isdisjoint(_PRIMER_V450["env"])
        assert set(_BOT_ID_ENV).isdisjoint(_PRIMER_V450["env"])
        assert set(_BOT_ID_PROVIDES).isdisjoint(_PRIMER_V450["provides"])
        assert _PRIMER_V450["requires"] == ["PRODUCT_STORAGE_ADDRESS"]
        stop = _PRIMER_V450["stacks"]["comms"]["stop_for_migrate"]
        assert stop and "comms-auth" not in stop
        expected = copy.deepcopy(_PRIMER_V450)
        expected["options"] = [*expected["options"], "oauth"]
        expected["env"] = {**expected["env"], **_OAUTH_ENV, **_BOT_ID_ENV}
        expected["requires"] = [*expected["requires"], *_OAUTH_REQUIRES]
        expected["provides"] = [*expected["provides"], *_BOT_ID_PROVIDES]
        expected["stacks"]["comms"]["stop_for_migrate"] = [*stop, "comms-auth"]
        assert set(expected["accepts"]) == {"profile", "texts"}
        for kind in expected["accepts"].values():
            assert _DOOR_READER not in kind["services"]
            kind["services"] = [*kind["services"], _DOOR_READER]
        assert expected == _PRIMER

    def test_every_key_of_the_option_is_under_it(self) -> None:
        """The keys of the option are read only with it on: each but its
        flag under `when: oauth`."""
        env = _PRIMER["env"]
        assert [key for key in _OAUTH_KEYS if env[key]["when"] != "oauth"] == []
