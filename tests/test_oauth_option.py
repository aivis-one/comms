"""O-1: the option `oauth` at startup (app/core/modules.py, v4.6).

The flag by the channels' rule: exactly `true` or `false`, otherwise
startup is refused naming it. With `false` its three keys are not read,
whatever they hold -- the machine's `primer-switched-off` included. With
`true`: one of the sign-ins (`login`, `login_email`) is on, the hosts of
the AI clients' documents are host names joined by commas, each once, and
both seams of the product -- comms' public address and the address of the
product's MCP -- are https addresses; otherwise startup is refused naming
the option or the key, never a value.

The grid is every cell of flag x sign-in x hosts x seams; the values carry
a mark the test can find: no refusal's text may carry it.

Mutations (one run, each red here): the keys judged with the flag false
(M4), the need of a sign-in dropped (M5), a host with a scheme taken (M6),
a host repeated taken (M7), a seam over http taken (M8), a value in the
refusal (M9).
"""

from typing import Any

import pytest
from pydantic import ValidationError

from app.core.config import Settings, format_startup_error
from app.core.modules import (
    MODULE_SPECS,
    client_hosts_problem,
    email_open_url_problem,
    https_address_problem,
)

# A value the test looks for, not a shape: assembled at run time (§0 §10).
_MARK = "unit" + "-oauth-" + "guard-mark"
# What the machine writes into a key of a switched-off option (the machine
# v0.1.8, pridem/stacks/options.py). Here only as INPUT.
_LITERAL = "primer-switched-off"
_TOKEN = "123456" + ":" + "unit-test-oauth-option"

_BASE: dict[str, Any] = {
    "database_url": "postgresql+asyncpg://u:p@db/comms_unit",
    "comms_service_token": "unit-test-service-token",
    "llm_enabled": "false",
    "email_open_enabled": "false",
    "languages": "en",
    "default_language": "en",
}

# The sign-ins, each with the channel it needs and its keys: none on,
# `login` on, `login_email` on, and `login` by a flag that is no switch.
_SIGN_INS: dict[str, dict[str, Any]] = {
    "none": {
        "telegram_enabled": "false", "email_enabled": "false",
        "login_enabled": "false", "login_email_enabled": "false",
    },
    "login": {
        "telegram_enabled": "true", "email_enabled": "false",
        "telegram_bot_token": _TOKEN,
        "telegram_bot_url": "https://t.me/unit_oauth_bot",
        "login_enabled": "true",
        "telegram_login_client_secret": "unit-oauth-login-secret",
        "login_email_enabled": "false",
    },
    "email": {
        "telegram_enabled": "false", "email_enabled": "true",
        "email_mailgun_api_key": "key-unit-oauth",
        "email_mailgun_domain": "mail.example.test",
        "email_from_address": "noreply@mail.example.test",
        "login_enabled": "false",
        "login_email_enabled": "true", "login_code_pepper": "unit-oauth-pepper",
    },
    "unknown": {
        "telegram_enabled": "false", "email_enabled": "false",
        "login_enabled": "yes", "login_email_enabled": "false",
    },
}

# A key left empty: named on the one line of every missing key.
_MISSING = "missing"
# OAUTH_CLIENT_HOSTS: the value, and the problem's words (None: none).
_HOSTS: dict[str, tuple[str, str | None]] = {
    "good": (f"claude.ai,{_MARK}.example.org", None),
    "empty": ("", _MISSING),
    "blank": ("   ", "OAUTH_CLIENT_HOSTS consists only of whitespace"),
    "literal": (_LITERAL, "OAUTH_CLIENT_HOSTS: item 1 is not a host name"),
    "scheme": (
        f"claude.ai,https://{_MARK}.example.org",
        "OAUTH_CLIENT_HOSTS: item 2 is not a host name",
    ),
    "repeated": (
        f"{_MARK}.example.org,claude.ai,{_MARK}.example.org",
        "OAUTH_CLIENT_HOSTS: item 3 repeats item 1",
    ),
}

# Both seams: the value of each, and the problem's words of each.
_SEAMS: dict[str, tuple[str, str, str | None]] = {
    "good": (
        f"https://auth.{_MARK}.example/", f"https://api.{_MARK}.example/mcp", None,
    ),
    "http": (
        f"http://auth.{_MARK}.example/", f"http://api.{_MARK}.example/mcp",
        "{key}: must use the scheme https",
    ),
    "empty": ("", "", _MISSING),
    "literal": (_LITERAL, _LITERAL, "{key}: must use the scheme https"),
    "query": (
        f"https://auth.{_MARK}.example/?a=1", f"https://api.{_MARK}.example/mcp?a=1",
        "{key}: must carry no query",
    ),
}

_FLAGS: list[str | None] = [None, "", "TRUE", "false", "true"]


def _settings(
    flag: str | None, sign_in: str, hosts: str, issuer: str, resource: str,
    **overrides: Any,
) -> Settings:
    return Settings(**{
        **_BASE,
        **_SIGN_INS[sign_in],
        "oauth_enabled": flag,
        "oauth_client_hosts": hosts,
        "oauth_issuer": issuer,
        "oauth_resource_url": resource,
        **overrides,
    })


def _refusal(*args: Any, **overrides: Any) -> str:
    with pytest.raises(ValidationError) as caught:
        _settings(*args, **overrides)
    return format_startup_error(caught.value)


_GOOD = (_HOSTS["good"][0], *_SEAMS["good"][:2])
_NEEDS = (
    "  needs one of the options 'login', 'login_email', all switched off "
    "(LOGIN_ENABLED=false, LOGIN_EMAIL_ENABLED=false)"
)


class TestTheGrid:
    @pytest.mark.parametrize("seams", sorted(_SEAMS))
    @pytest.mark.parametrize("hosts", sorted(_HOSTS))
    @pytest.mark.parametrize("sign_in", sorted(_SIGN_INS))
    @pytest.mark.parametrize("flag", _FLAGS, ids=repr)
    def test_every_cell(
        self, flag: str | None, sign_in: str, hosts: str, seams: str,
    ) -> None:
        hosts_value, hosts_problem = _HOSTS[hosts]
        issuer, resource, seams_problem = _SEAMS[seams]
        flag_bad = flag not in ("true", "false")
        on = flag == "true"
        sign_in_bad = sign_in == "unknown"
        needs = on and sign_in == "none"
        broken = on and (needs or hosts_problem or seams_problem)
        if not (flag_bad or sign_in_bad or broken):
            started = _settings(flag, sign_in, hosts_value, issuer, resource)
            assert started.oauth_enabled == flag
            return

        text = _refusal(flag, sign_in, hosts_value, issuer, resource)
        assert _MARK not in text
        assert ("OAUTH_ENABLED is not set" in text) == (flag is None)
        assert (f"OAUTH_ENABLED={flag!r} is not a switch" in text) == (
            flag_bad and flag is not None
        )
        assert ("LOGIN_ENABLED='yes' is not a switch" in text) == sign_in_bad
        assert ("option 'oauth' is misconfigured:" in text) == bool(broken)
        assert (_NEEDS in text) == needs
        for problem in (hosts_problem, seams_problem):
            for line in _lines(problem):
                assert (line in text) == (on and problem is not None), line
        missing = [
            *(["OAUTH_CLIENT_HOSTS"] if hosts_problem == _MISSING else []),
            *(
                ["OAUTH_ISSUER", "OAUTH_RESOURCE_URL"]
                if seams_problem == _MISSING else []
            ),
        ]
        assert (f"  missing: {', '.join(missing)}\n" in text) == bool(on and missing)
        assert ("  missing:" in text) == bool(on and missing)

    def test_the_grid_has_both_outcomes(self) -> None:
        """The pair: cells that start and cells refused, on and off alike;
        and the switched-off keys garbage that starts."""
        assert _settings("false", "none", _LITERAL, _LITERAL, _LITERAL)
        assert _settings("true", "login", *_GOOD).oauth_enabled == "true"
        assert _settings("true", "email", *_GOOD).oauth_enabled == "true"
        assert "option 'oauth'" in _refusal("true", "none", *_GOOD)


def _lines(problem: str | None) -> list[str]:
    if problem is None or problem == _MISSING:
        return []
    return [
        problem.format(key=key) for key in ("OAUTH_ISSUER", "OAUTH_RESOURCE_URL")
    ] if "{key}" in problem else [problem]


class TestTheRefusal:
    def test_the_whole_refusal_once(self) -> None:
        """REPEAT: every problem of the option is a line of ONE refusal,
        named once, and the line that says what to set names the sign-ins
        and the keys."""
        text = _refusal("true", "none", "", "", f"http://{_MARK}.example/")
        assert text.count("option 'oauth' is misconfigured:") == 1
        assert text.count(_NEEDS) == 1
        assert text.count("missing: OAUTH_CLIENT_HOSTS, OAUTH_ISSUER") == 1
        assert text.count("OAUTH_RESOURCE_URL: must use the scheme https") == 1
        assert (
            "  OAUTH_ENABLED=true: set one of LOGIN_ENABLED=true, "
            "LOGIN_EMAIL_ENABLED=true and every key of 'oauth' "
            "(OAUTH_CLIENT_HOSTS, OAUTH_ISSUER, OAUTH_RESOURCE_URL), or set "
            "OAUTH_ENABLED=false if this deploy has no oauth." in text
        )
        assert _MARK not in text

    def test_one_seam_missing_is_named_alone(self) -> None:
        """LACK: one seam given, the other not -- the missing one alone."""
        issuer, _, _ = _SEAMS["good"]
        text = _refusal("true", "login", _HOSTS["good"][0], issuer, "")
        assert "  missing: OAUTH_RESOURCE_URL\n" in text
        assert "  OAUTH_ISSUER:" not in text
        assert _MARK not in text

    def test_both_sign_ins_on(self) -> None:
        """REPEAT: both sign-ins on -- the need is met, the start goes."""
        both = {**_SIGN_INS["login"], **{
            k: v for k, v in _SIGN_INS["email"].items()
            if k not in ("telegram_enabled", "login_enabled")
        }}
        started = Settings(**{
            **_BASE, **both, "oauth_enabled": "true",
            "oauth_client_hosts": _GOOD[0], "oauth_issuer": _GOOD[1],
            "oauth_resource_url": _GOOD[2],
        })
        assert (started.login_enabled, started.login_email_enabled) == ("true", "true")

    def test_a_broken_sign_in_is_its_own_problem(self) -> None:
        """Crossing: `login` on and itself broken (its channel off) --
        `login`'s refusal; `oauth` needs its flag on, and has it."""
        text = _refusal("true", "login", *_GOOD, telegram_enabled="false")
        assert "option 'login' is misconfigured:" in text
        assert "option 'oauth'" not in text

    @pytest.mark.parametrize("slash", ["/", ""], ids=["slash", "none"])
    def test_the_seams_with_or_without_the_slash(self, slash: str) -> None:
        """The machine gives a seam with its trailing slash; comms neither
        asks for it nor refuses it."""
        started = _settings(
            "true", "email", _GOOD[0],
            f"https://auth.unit.example{slash}", f"https://api.unit.example/mcp{slash}",
        )
        assert started.oauth_issuer.endswith(f"example{slash}")


class TestTheRules:
    def test_the_spec(self) -> None:
        (spec,) = [spec for spec in MODULE_SPECS if spec.name == "oauth"]
        assert spec.flag == "OAUTH_ENABLED"
        assert spec.keys == ("OAUTH_CLIENT_HOSTS", "OAUTH_ISSUER", "OAUTH_RESOURCE_URL")
        assert spec.channels == ()
        assert spec.modules_any == ("login", "login_email")
        assert spec.channel_key_checks == (
            ("OAUTH_CLIENT_HOSTS", client_hosts_problem),
            ("OAUTH_ISSUER", https_address_problem),
            ("OAUTH_RESOURCE_URL", https_address_problem),
        )

    @pytest.mark.parametrize("value", [
        "claude.ai", "claude.ai,chatgpt.com", "a.b", "xn--80ak6aa92e.com",
        "a-1.b-2.example", f"{'a' * 63}.example",
    ])
    def test_host_names(self, value: str) -> None:
        assert client_hosts_problem(value) is None

    @pytest.mark.parametrize(("value", "problem"), [
        ("localhost", "item 1 is not a host name"),
        ("Claude.ai", "item 1 is not a host name"),
        ("claude.ai/x", "item 1 is not a host name"),
        ("claude.ai:443", "item 1 is not a host name"),
        ("claude.ai.", "item 1 is not a host name"),
        ("1.2.3.4", "item 1 is not a host name"),
        ("-a.b", "item 1 is not a host name"),
        ("a_b.c", "item 1 is not a host name"),
        (f"{'a' * 64}.example", "item 1 is not a host name"),
        (".".join(["a" * 63] * 4) + ".io", "item 1 is not a host name"),
        ("claude.ai, chatgpt.com", "item 2 is not a host name"),
        ("claude.ai,", "item 2 is empty"),
        (",,a.b", "items 1, 2 are empty"),
        ("x,y", "items 1, 2 are not host names"),
        ("a.b,c.d,a.b", "item 3 repeats item 1"),
    ])
    def test_what_is_no_host_list(self, value: str, problem: str) -> None:
        found = client_hosts_problem(value)
        assert found is not None and problem in found
        assert value.strip(", ") not in found

    def test_whitespace_alone_is_the_keys_rule(self) -> None:
        assert client_hosts_problem("   ") is None

    @pytest.mark.parametrize("value", [
        "https://a.example/", "http://a.example/", "https://a.example/?q",
        "https://u@a.example/", "https://a.example:0/", "   ", "a b",
    ])
    def test_email_open_keeps_its_rule(self, value: str) -> None:
        """The rule moved to https_address_problem; the link "Open" holds
        the same one, cell for cell."""
        assert email_open_url_problem(value) == https_address_problem(value)
