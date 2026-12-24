"""DUP-2: one rule of an e-mail address (app/core/email_address.py
email_address) and one rule of a host name (app/core/addresses.py
is_host_name), through the public entry of each place that holds them.

THE E-MAIL ADDRESS. One body, the strictness of the place by its
parameters:
  strict      the sign-in's `address` (POST /api/v1/login/email/start, a
              422) and the target `address` of a request (the intake's
              refusal): one address read alike by every reader -- no
              whitespace, nothing unprintable, none of < > ( ) " \\ : , ;
              [ ], exactly one @, both parts, a domain of labels none
              empty, at most MAX_EMAIL_LEN;
  book        a recipient's address (G14, has_address): the syntax is the
              provider's; comms refuses only no address, a space, CR/LF
              and a list separator -- a tab, a double @ or a dotless
              domain reach the provider;
  sender      EMAIL_FROM_ADDRESS: the strict address, a dot in its
              domain, bare or as `Name <address>`, CR/LF nowhere;
  mask        `{x:mask_email}`: an address by the strict rule masked, any
              other value `***`.
THE HOST NAME. Labels by RFC 1123, none empty, no hyphen at a label's
edge, at most 253; two labels or more and the last no number -- for
OAUTH_CLIENT_HOSTS and TELEGRAM_LINK_HOST; one word or an IPv4 address
too for PRODUCT_STORAGE_ADDRESS.
No refusal of the start carries the value -- EMAIL_MAILGUN_REGION's
included, and a set's name in the free route's refusal is held to the
rule of the set's other refusals.

Mutations (one run, each red here): M1a-M1l each rule of an address
removed (type, length, line break, name, space, unprintable, characters,
separator, @, parts, domain, dot), M2 the book made strict, M3a the value
in the region's refusal, M3b the value in an address's refusal, M4 a..b
taken as the storage's host, M5a a hyphen at a label's edge taken, M5b one
word refused to the storage, M5c an IPv4 address refused to the storage,
M5d a number taken as the last label, M6 the mask by a rule of its own,
M7 an address of 321 characters taken, M8 the free route's refusal naming
a set by its value.
"""

import json
from typing import Any

import pytest
from pydantic import ValidationError as BodyError

from app.api.login_email import EmailStartIn
from app.cli import DeriveRefusedError, derive_bot_url
from app.core.channels import evaluate_channels, storage_address_problem
from app.core.config import Settings, format_startup_error
from app.core.modules import client_hosts_problem
from app.engine.constants import ADDRESS_TARGET
from app.engine.formatters import has_address
from app.profile.template_fields import mask_email
from app.transport.events import ValidationError, _validate_target

# Assembled at run time (§0 §10): a literal of a real token's shape blocks
# a push.
_TOKEN = "123456" + ":" + "unit-test-email-and-host"
_MARK = "kumquat" + "4471"

# The rules, as the refusals word them.
TYPE = "must be a string"
LENGTH = "must be at most 320 characters"
LINE_BREAK = "must have no line break"
NAME = (
    "must be an address, or a non-empty name and the address in one pair "
    "of angle brackets at the end"
)
SPACE = "must have no space or line break"
UNPRINTABLE = "must have no character that does not print"
CHARACTERS = 'must have none of < > ( ) " \\ : , ; [ ]'
AT = "must have exactly one @"
PARTS = "must have a name before the @ and a domain after it"
DOMAIN = "must have a domain of labels joined by dots, none empty"
DOT = "must have a dot in its domain"

_LONG = "a@" + "b" * 315 + ".com"  # 321 characters

# id -> (value, strict, book takes it, sender, mask). strict and sender:
# None is an address of theirs, else the rule; mask: what it prints.
_ROWS: dict[str, tuple[str, str | None, bool, str | None, str]] = {
    "good": ("anna.k@example.com", None, True, None, "a***@e***.com"),
    "unicode": ("Ä@пример.рф", None, True, None, "Ä***@п***.рф"),
    "named": ("Shop <a@b.co>", SPACE, False, None, "***"),
    "dotless": ("a@localhost", None, True, DOT, "a***@l***"),
    "empty-label": ("a@b..c", DOMAIN, True, DOMAIN, "***"),
    "leading-dot": ("a@.com", DOMAIN, True, DOMAIN, "***"),
    "trailing-dot": ("a@b.", DOMAIN, True, DOMAIN, "***"),
    "two-at": ("a@b@c.d", AT, True, AT, "***"),
    "trailing-at": ("a@b.c@", AT, False, AT, "***"),
    "colon": ("a:b@c.example", CHARACTERS, True, CHARACTERS, "***"),
    "parens": ("a(b)@c.example", CHARACTERS, True, CHARACTERS, "***"),
    "brackets": ("<a@c.example>", CHARACTERS, True, NAME, "***"),
    "space": ("a b@c.example", SPACE, False, SPACE, "***"),
    "tab": ("a\tb@c.example", SPACE, True, SPACE, "***"),
    "nbsp": ("a\u00a0b@c.example", SPACE, True, SPACE, "***"),
    "line-break": ("a@b.example\nBcc: x@y.z", SPACE, False, LINE_BREAK, "***"),
    "carriage-return": ("a@b.example\r", SPACE, True, LINE_BREAK, "***"),
    "zero-width": ("a\u200bb@c.example", UNPRINTABLE, True, UNPRINTABLE, "***"),
    "control": ("a\x01b@c.example", UNPRINTABLE, True, UNPRINTABLE, "***"),
    "comma": ("a@b.example,x@y.example", CHARACTERS, False, CHARACTERS, "***"),
    "semicolon": ("a@b.example;", CHARACTERS, False, CHARACTERS, "***"),
    "no-at": ("anna", AT, False, AT, "***"),
    "no-name": ("@b.example", PARTS, False, PARTS, "***"),
    "no-domain": ("a@", PARTS, False, PARTS, "***"),
    "edges": (" a@b.example ", SPACE, True, SPACE, "***"),
    "longest": ("a@" + "b" * 314 + ".com", None, True, None, "a***@b***.com"),
    "too-long": (_LONG, LENGTH, True, LENGTH, "***"),
}
_IDS = list(_ROWS)


# -----------------------------------------------------------------------------
# The strict rule: the sign-in and the target
# -----------------------------------------------------------------------------


class TestTheStrictRule:
    @pytest.mark.parametrize("row", _IDS)
    def test_the_sign_in(self, row: str) -> None:
        value, rule, *_ = _ROWS[row]
        if rule is None:
            assert EmailStartIn(purpose="sign_in", address=value).address == value
            return
        with pytest.raises(BodyError) as caught:
            EmailStartIn(purpose="sign_in", address=value)
        (error,) = caught.value.errors()
        assert error["loc"] == ("address",)
        if row == "too-long":
            # The body's width is asked first: the same constant.
            assert error["type"] == "string_too_long"
            assert error["ctx"] == {"max_length": 320}
        else:
            assert error["msg"] == f"Value error, must be one email address: {rule}"

    @pytest.mark.parametrize("row", _IDS)
    def test_the_target(self, row: str) -> None:
        value, rule, *_ = _ROWS[row]
        if rule is None:
            assert _validate_target(
                ADDRESS_TARGET, value, "notification_request", address=True,
            ) == (ADDRESS_TARGET, value)
            return
        with pytest.raises(ValidationError) as caught:
            _validate_target(
                ADDRESS_TARGET, value, "notification_request", address=True,
            )
        assert str(caught.value) == (
            "notification_request: field 'target_value' must be one e-mail "
            f"address when target_type is {ADDRESS_TARGET}: it {rule}"
        )

    @pytest.mark.parametrize("value", [5, None, ["a@b.c"]], ids=repr)
    def test_a_target_that_is_no_string(self, value: Any) -> None:
        with pytest.raises(ValidationError) as caught:
            _validate_target(
                ADDRESS_TARGET, value, "notification_request", address=True,
            )
        assert str(caught.value).endswith(f"it {TYPE}")


# -----------------------------------------------------------------------------
# The book (G14)
# -----------------------------------------------------------------------------


class TestTheBook:
    @pytest.mark.parametrize("row", [row for row in _IDS if row != "too-long"])
    def test_the_gate(self, row: str) -> None:
        """The book trims a value's edges, then refuses what G14 names
        and nothing else. An address longer than the column cannot reach
        it (recipients.email, MAX_EMAIL_LEN)."""
        value, _, takes, *_ = _ROWS[row]
        assert has_address("email", telegram_id=None, email=value) is takes

    @pytest.mark.parametrize("value", [None, "", "   "], ids=repr)
    def test_no_address(self, value: str | None) -> None:
        """EMPTINESS: null, empty, blank -- no address."""
        assert has_address("email", telegram_id=None, email=value) is False


# -----------------------------------------------------------------------------
# The sender and the region
# -----------------------------------------------------------------------------


def _email(**values: str) -> list[str]:
    _, problems = evaluate_channels({
        "TELEGRAM_ENABLED": "false", "EMAIL_ENABLED": "true",
        "LLM_ENABLED": "false",
        "EMAIL_MAILGUN_API_KEY": "key-unit-email-and-host",
        "EMAIL_MAILGUN_DOMAIN": "mail.example.test",
        "EMAIL_FROM_ADDRESS": "noreply@mail.example.test",
        **values,
    })
    return problems


class TestTheSender:
    @pytest.mark.parametrize("row", _IDS)
    def test_bare(self, row: str) -> None:
        value, _, _, rule, _ = _ROWS[row]
        problems = _email(EMAIL_FROM_ADDRESS=value)
        if rule is None:
            assert problems == []
        else:
            (problem,) = problems
            assert (
                "EMAIL_FROM_ADDRESS is malformed: expected an address, or the "
                f"form 'Name <address>': {rule}"
            ) in problem

    @pytest.mark.parametrize(("value", "rule"), [
        ("Support <noreply@mail.example.test>", None),
        ("A B C <a@b.co>", None),
        ("Shop <a@localhost>", DOT),
        ("Shop <a:b@c.example>", CHARACTERS),
        ("Shop <a@b..co>", DOMAIN),
        ("<a@b.co>", NAME),
        ("   <a@b.co>", NAME),
        ("Name a@b.co>", NAME),
        ("Name <a@b.co<x>", CHARACTERS),
        ("Name<a@b.co", CHARACTERS),
        ("Name <a@b.co> x", SPACE),
        ("Name\r\n <a@b.co>", LINE_BREAK),
        ("Name <a@b.co>\n", LINE_BREAK),
    ])
    def test_named(self, value: str, rule: str | None) -> None:
        problems = _email(EMAIL_FROM_ADDRESS=value)
        if rule is None:
            assert problems == []
        else:
            (problem,) = problems
            assert f"'Name <address>': {rule}" in problem

    @pytest.mark.parametrize("region", ["eu", "us"])
    def test_a_region(self, region: str) -> None:
        assert _email(EMAIL_MAILGUN_REGION=region) == []

    def test_a_region_refused_without_its_value(self) -> None:
        (problem,) = _email(EMAIL_MAILGUN_REGION=_MARK)
        assert "EMAIL_MAILGUN_REGION is malformed: expected one of eu, us" in problem
        assert _MARK not in problem


# -----------------------------------------------------------------------------
# The mask
# -----------------------------------------------------------------------------


class TestTheMask:
    @pytest.mark.parametrize("row", _IDS)
    def test_by_the_strict_rule(self, row: str) -> None:
        value, _, _, _, masked = _ROWS[row]
        assert mask_email(value) == masked

    @pytest.mark.parametrize("value", [5, None, ""], ids=repr)
    def test_no_address(self, value: Any) -> None:
        assert mask_email(value) == "***"


# -----------------------------------------------------------------------------
# No refusal carries the address
# -----------------------------------------------------------------------------


@pytest.mark.parametrize("value", [
    f"{_MARK} x@b.example", f"{_MARK}@b..example", f"{_MARK}(x)@b.example",
    f"{_MARK}@localhost", f"<{_MARK}@b.example>", f"{_MARK}@b@c.example",
])
def test_no_refusal_carries_the_address(value: str) -> None:
    refusals = [*_email(EMAIL_FROM_ADDRESS=value)]
    try:
        EmailStartIn(purpose="sign_in", address=value)
    except BodyError as error:
        refusals.extend(str(item["msg"]) for item in error.errors())
    try:
        _validate_target(ADDRESS_TARGET, value, "notification_request", address=True)
    except ValidationError as error:
        refusals.append(str(error))
    assert refusals
    for text in refusals:
        assert _MARK not in text


# -----------------------------------------------------------------------------
# The host name
# -----------------------------------------------------------------------------

# id -> (value, an item of OAUTH_CLIENT_HOSTS, the storage's host,
# TELEGRAM_LINK_HOST): whether each takes it.
_HOSTS: dict[str, tuple[str, bool, bool, bool]] = {
    "name": ("claude.ai", True, True, True),
    "deep": ("store-files.internal.example", True, True, True),
    "one-word": ("storage", False, True, False),
    "one-word-digits": ("s3", False, True, False),
    "ipv4": ("10.0.0.7", False, True, False),
    "three-numbers": ("1.2.3", False, False, False),
    "number-last": ("a.1", False, False, False),
    "octet-too-big": ("999.1.1.1", False, False, False),
    "leading-zero": ("01.2.3.4", False, False, False),
    "number-alone": ("5000", False, False, False),
    "empty-label": ("a..b", False, False, False),
    "hyphen-end": ("a-.b", False, False, False),
    "hyphen-start": ("a.-b", False, False, False),
    "leading-dot": (".a.b", False, False, False),
    "trailing-dot": ("a.b.", False, False, False),
    "label-64": ("a" * 64 + ".b", False, False, False),
    "label-63": ("a" * 63 + ".b", True, True, True),
    "punycode-tld": ("a.xn--p1ai", True, True, True),
    "one-letter-tld": ("a.b", True, True, True),
    "digit-in-tld": ("a.b1", True, True, True),
    "upper": ("A.b", False, False, False),
    "underscore": ("a_b.c", False, False, False),
    "too-long": (".".join(["a" * 63] * 4) + ".io", False, False, False),
    "empty": ("", False, False, False),
}
_HOST_IDS = list(_HOSTS)


class TestTheHostName:
    @pytest.mark.parametrize("row", _HOST_IDS)
    def test_an_item_of_the_client_hosts(self, row: str) -> None:
        value, takes, _, _ = _HOSTS[row]
        problem = client_hosts_problem(f"{value},chatgpt.com")
        if takes:
            assert problem is None
        else:
            assert problem is not None and "item 1 " in problem

    @pytest.mark.parametrize("row", _HOST_IDS)
    def test_the_storage(self, row: str) -> None:
        value, _, takes, _ = _HOSTS[row]
        problem = storage_address_problem(f"{value}:9000")
        if takes:
            assert problem is None
        else:
            assert problem is not None
            assert problem.startswith("PRODUCT_STORAGE_ADDRESS is not <host>:<port>")

    @pytest.mark.parametrize("row", _HOST_IDS)
    async def test_the_link_host(self, row: str) -> None:
        """`comms derive bot-url`: a host it refuses is refused before
        Telegram is asked; one it takes goes on to getMe -- which the
        suite's network tripwire (tests/conftest.py) stops."""
        value, _, _, takes = _HOSTS[row]
        environ = {"TELEGRAM_BOT_TOKEN": _TOKEN, "TELEGRAM_LINK_HOST": value}
        if takes:
            with pytest.raises(RuntimeError, match="network tripwire"):
                await derive_bot_url(environ)
            return
        with pytest.raises(DeriveRefusedError) as refused:
            await derive_bot_url(environ)
        if value == "":
            assert refused.value.reason == "TELEGRAM_LINK_HOST is not set"
        else:
            assert refused.value.reason.startswith(
                "TELEGRAM_LINK_HOST is not a host name",
            )


# -----------------------------------------------------------------------------
# A set's name in the free route's refusal
# -----------------------------------------------------------------------------

_SETTINGS: dict[str, Any] = {
    "database_url": "postgresql+asyncpg://u:p@db/comms_unit",
    "comms_service_token": "unit-test-service-token",
    "telegram_enabled": "false",
    "email_enabled": "false",
    "llm_enabled": "true",
    "login_enabled": "false",
    "login_email_enabled": "false",
    "email_open_enabled": "false",
    "oauth_enabled": "false",
    "telegram_inbound_enabled": "false",
    "languages": "en",
    "default_language": "en",
}


@pytest.mark.parametrize(("name", "shown"), [
    ("llm.text", "set 'llm.text'"),
    (f"llm.{_MARK}{'x' * 20}", "set #2"),
])
def test_the_free_route_names_a_set_by_the_rule(name: str, shown: str) -> None:
    sets = {
        "llm.first": {"endpoint": "https://llm.example/v1", "key": "k",
                      "model": "m", "gateway": False},
        name: {"endpoint": "https://llm.example/v1", "key": "k",
               "model": "vendor/m:free", "gateway": True},
    }
    with pytest.raises(BodyError) as caught:
        Settings(**{**_SETTINGS, "llm_key_sets": json.dumps(sets)})
    text = format_startup_error(caught.value)
    assert f"LLM_KEY_SETS: {shown} names a free route" in text
    assert _MARK not in text
