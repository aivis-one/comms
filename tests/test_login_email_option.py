"""A-1: the option `login_email` at startup (app/core/modules.py).

The sign-in by a code sent by e-mail is a module like `login` (L-1): the
flag LOGIN_EMAIL_ENABLED is exactly `true` or `false`, otherwise startup
is refused naming it. With `true` the channel `email` must be on and
LOGIN_CODE_PEPPER set -- a refusal names the option, the channel or the
key and never the pepper's value. With `false` the pepper is not read,
whatever it holds, the machine's `primer-switched-off` included. The
option neither needs nor excludes `login`: each is judged on its own.

The pepper is a secret of the instance (primer.yaml: `minted`, under
`when: login_email`): never in the repr of the settings, and hidden by
the sanitizer in every form it hides COMMS_SERVICE_TOKEN in
(tests/test_sanitizer_service_secrets.py, the forms imported, not
copied).

Mutations: the channel dropped from the spec (M1) or another named
(M2), the pepper dropped from the spec (M3), the pepper judged with the
flag false (M4), the flag read loosely (M5), repr=False taken off the
pepper (M6), its name out of the sanitizer's key (M7) -- each red here.
"""

from typing import Any

import pytest
from pydantic import ValidationError

from app.core.config import Settings, format_startup_error
from app.core.modules import MODULE_SPECS
from app.core.sanitize import is_secret_name, sanitize_text
from tests.test_sanitizer_service_secrets import _TOKEN_FORMS, _logged, _once

# The pepper is a value the test looks for, not a shape: assembled at
# run time (§0 §10), of no form any pattern of the sanitizer knows.
_PEPPER = "unit" + "-login-email-" + "pepper-mark"
# What the machine writes into a key of a switched-off option (the
# machine v0.1.8, pridem/stacks/options.py). Here only as INPUT.
_LITERAL = "primer-switched-off"

_BASE: dict[str, Any] = {
    "database_url": "postgresql+asyncpg://u:p@db/comms_unit",
    "comms_service_token": "unit-test-service-token",
    "telegram_enabled": "false",
    "llm_enabled": "false",
    "login_enabled": "false",
    "languages": "en",
    "default_language": "en",
}
_EMAIL_KEYS = {
    "email_mailgun_api_key": "key-unit-login-email",
    "email_mailgun_domain": "mail.example.test",
    "email_from_address": "noreply@mail.example.test",
}

# None: the flag is absent.
_FLAGS: list[str | None] = [None, "", "TRUE", " true", "1", "false", "true"]
_EMAIL_FLAGS = ["true", "false", "yes"]
_PEPPERS = ["", "   ", _LITERAL, _PEPPER]


def _settings(
    flag: str | None, email: str, pepper: str, **overrides: Any,
) -> Settings:
    kwargs: dict[str, Any] = {
        **_BASE,
        "email_enabled": email,
        "login_email_enabled": flag,
        "login_code_pepper": pepper,
        **(_EMAIL_KEYS if email == "true" else {}),
        **overrides,
    }
    return Settings(**kwargs)


def _refusal(
    flag: str | None, email: str, pepper: str, **overrides: Any,
) -> str:
    with pytest.raises(ValidationError) as caught:
        _settings(flag, email, pepper, **overrides)
    return format_startup_error(caught.value)


def _flag_is_bad(value: str | None) -> bool:
    return value not in ("true", "false")


class TestTheGrid:
    @pytest.mark.parametrize("pepper", _PEPPERS, ids=repr)
    @pytest.mark.parametrize("email", _EMAIL_FLAGS)
    @pytest.mark.parametrize("flag", _FLAGS, ids=repr)
    def test_every_cell(self, flag: str | None, email: str, pepper: str) -> None:
        flag_bad = _flag_is_bad(flag)
        email_bad = _flag_is_bad(email)
        on = flag == "true"
        needs_email = on and email == "false"
        empty = on and pepper == ""
        blank = on and pepper != "" and pepper.strip() == ""
        starts = not (flag_bad or email_bad or needs_email or empty or blank)

        if starts:
            started = _settings(flag, email, pepper)
            assert started.login_email_enabled == flag
            assert _PEPPER not in repr(started)
            return

        text = _refusal(flag, email, pepper)
        assert _PEPPER not in text
        assert ("LOGIN_EMAIL_ENABLED is not set" in text) == (flag is None)
        assert (f"LOGIN_EMAIL_ENABLED={flag!r} is not a switch" in text) == (
            flag_bad and flag is not None
        )
        assert ("EMAIL_ENABLED='yes' is not a switch" in text) == email_bad
        assert ("option 'login_email' is misconfigured:" in text) == (
            needs_email or empty or blank
        )
        assert (
            "needs channel 'email', which is switched off "
            "(EMAIL_ENABLED=false)" in text
        ) == needs_email
        assert ("missing: LOGIN_CODE_PEPPER" in text) == empty
        assert ("LOGIN_CODE_PEPPER consists only of whitespace" in text) == blank
        # The other sign-in is off: its module says nothing.
        assert "option 'login'" not in text

    def test_the_grid_has_both_outcomes(self) -> None:
        """The pair: the grid holds cells that start and cells refused --
        on and off alike."""
        assert _settings("false", "false", "").login_email_enabled == "false"
        assert _settings("true", "true", _PEPPER).login_email_enabled == "true"
        assert "option 'login_email'" in _refusal("true", "false", _PEPPER)


class TestTheRefusal:
    def test_each_problem_is_named_once(self) -> None:
        """REPEAT: two problems of the option are two lines of ONE
        refusal, each named once; the advice names the channel's flag and
        the key."""
        text = _refusal("true", "false", "")
        assert text.count("option 'login_email' is misconfigured:") == 1
        assert text.count("needs channel 'email'") == 1
        assert text.count("missing: LOGIN_CODE_PEPPER") == 1
        assert (
            "LOGIN_EMAIL_ENABLED=true: set EMAIL_ENABLED=true and every key "
            "of 'login_email' (LOGIN_CODE_PEPPER)" in text
        )

    def test_the_switched_off_pepper_is_never_compared(self) -> None:
        """With the flag false the machine's literal is not read; with
        true it is a set value like any other -- comms does not know it,
        and holds no form of its own over a minted value."""
        assert _settings("false", "true", _LITERAL).login_email_enabled == "false"
        assert _settings("true", "true", _LITERAL).login_email_enabled == "true"
        assert _settings("true", "true", "x").login_code_pepper == "x"


class TestTheTwoSignIns:
    """§1.1 of the contract's form: a product switches on one sign-in,
    the other, or both -- `login_email` does not depend on `login`."""

    _TELEGRAM_KEYS: dict[str, Any] = {
        "telegram_bot_token": "123456" + ":" + "unit-test-login-email",
        "telegram_bot_url": "https://t.me/unit_login_email_bot",
    }

    def test_without_telegram_and_login(self) -> None:
        """`login_email` on, telegram and `login` off: it starts."""
        started = _settings("true", "true", _PEPPER)
        assert (started.login_enabled, started.telegram_enabled) == ("false", "false")

    def test_both_on(self) -> None:
        started = _settings(
            "true", "true", _PEPPER,
            telegram_enabled="true", login_enabled="true",
            telegram_login_client_secret="unit-login-secret",
            **self._TELEGRAM_KEYS,
        )
        assert (started.login_enabled, started.login_email_enabled) == (
            "true", "true",
        )

    def test_one_broken_is_its_own_refusal(self) -> None:
        """`login` on and whole, `login_email` broken: the refusal is
        `login_email`'s alone -- and the other way."""
        text = _refusal(
            "true", "false", _PEPPER,
            telegram_enabled="true", login_enabled="true",
            telegram_login_client_secret="unit-login-secret",
            **self._TELEGRAM_KEYS,
        )
        assert "option 'login_email' is misconfigured:" in text
        assert "option 'login'" not in text
        text = _refusal(
            "true", "true", _PEPPER, login_enabled="true",
            telegram_login_client_secret="unit-login-secret",
        )
        assert "option 'login' is misconfigured:" in text
        assert "option 'login_email'" not in text

    def test_both_broken_in_one_message(self) -> None:
        """REPEAT across the modules: both refusals in one message, each
        named once."""
        text = _refusal("true", "false", "", login_enabled="true")
        assert text.count("option 'login' is misconfigured:") == 1
        assert text.count("option 'login_email' is misconfigured:") == 1
        assert text.count("comms: startup refused") == 1


class TestTheRegistry:
    def test_the_spec(self) -> None:
        (spec,) = [spec for spec in MODULE_SPECS if spec.name == "login_email"]
        assert spec.flag == "LOGIN_EMAIL_ENABLED"
        assert spec.keys == ("LOGIN_CODE_PEPPER",)
        assert spec.channels == ("email",)
        assert spec.channel_key_checks == ()


# -----------------------------------------------------------------------------
# item 2 -- the pepper is a secret
# -----------------------------------------------------------------------------


class TestThePepperIsASecret:
    def test_not_in_repr_or_str(self) -> None:
        """The pair: the repr prints the flag, a plain field beside it."""
        started = _settings("true", "true", _PEPPER)
        assert Settings.model_fields["login_code_pepper"].repr is False
        for text in (repr(started), str(started)):
            assert _PEPPER not in text
            assert "login_email_enabled='true'" in text
        assert started.model_dump()["login_code_pepper"] == _PEPPER

    @pytest.mark.parametrize("form", _TOKEN_FORMS)
    @pytest.mark.parametrize(
        "name", ["COMMS_SERVICE_TOKEN", "LOGIN_CODE_PEPPER", "login_code_pepper"],
    )
    def test_every_form_the_token_is_hidden_in(self, name: str, form: str) -> None:
        """The current token is the pair: the form is one the sanitizer
        hides at all."""
        cleaned = _once(form.format(n=name, v=_PEPPER))
        assert _PEPPER not in cleaned
        assert name in cleaned and "[redacted]" in cleaned

    @pytest.mark.parametrize("name", ["LOGIN_CODE_PEPPER", "login_code_pepper"])
    def test_a_field_of_the_log_by_its_name(self, name: str) -> None:
        assert is_secret_name(name)
        assert f'"{name}": "[redacted]"' in _logged(**{name: _PEPPER})

    def test_no_value_nothing_to_take(self) -> None:
        """EMPTY: the name alone stays as written."""
        assert sanitize_text("LOGIN_CODE_PEPPER=") == "LOGIN_CODE_PEPPER="

    def test_the_pair_the_mark_is_no_shape_a_pattern_knows(self) -> None:
        """Under a name the sanitizer does not know the pepper stays: the
        checks above are its name's work."""
        text = f"login_code_salt={_PEPPER}"
        assert sanitize_text(text) == text
