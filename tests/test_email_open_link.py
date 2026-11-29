"""H: the link "Open" of a letter -- the option `email_open`
(app/core/modules.py), EMAIL_OPEN_URL, the variables open_link and
button_text of an email composed from the profile, the value of a link
by one rule with Telegram's deep link (app/engine/formatters.py
link_value).

THE VALUE: link_value is what Telegram's link is built of -- the same
value, the same refusals word for word, the edge of 64. THE OPTION: off,
the address is not read; on, it needs the channel email and an address
of its form -- https, a host, no query, no fragment, no user or password
-- or the start is refused naming the key. THE LETTER: the link and the
label in the subject and the body; no link when the option is off (the
value then neither built nor checked) or the job has nothing to link;
a value the rule refuses is message_rejected and the letter does not go;
comms' two variables win over action_data's; the sign-in's letter (A-3)
takes the same rule.

Mutations: a copy of the rule for email (M1), Telegram's text or outcome
changed (M2), each part of the address's form (M3), an empty address
taken (M4 -> the module's rule), the value built with the option off
(M5), the link without /open/ (M6), the label not rendered or rendered
without a link (M7), a refused value sent (M8), the flag read loosely /
on without email (M9), on with no address (M10) -- each red here, or in
the guards named in the report.
"""

from typing import Any

import pytest
from pydantic import ValidationError

from app.core.config import Settings, format_startup_error
from app.core.modules import MODULE_SPECS, email_open_url_problem
from app.engine.formatters import (
    AddressLetter,
    EmailFormatter,
    MessageRejectedError,
    TelegramFormatter,
    link_value,
)
from app.profile.registry import registry
from tests.test_email_channel import (
    _delivery,
    _notification,
    _Provider,
    _recipient,
    _settings,
)
from tests.test_formatters import BOT_URL, _FakeBot

_URL = "https://app.example.org"

# =============================================================================
# item 1 -- one value, Telegram's
# =============================================================================

_LINKABLE: list[dict[str, Any] | None] = [
    None,
    {},
    {"params": {"x": "1"}},
    {"action": "dashboard"},
    {"action": "open_thread", "params": {"thread_id": "a1-b2"}},
    {"action": "open", "params": {"id": None}},
    {"action": "open", "params": {"id": "x", "other": None}},
    {"action": "a" * 64},
]
_REFUSED: list[dict[str, Any]] = [
    {"action": "open", "params": {"a": "1", "b": "2"}},
    {"action": "a" * 65},
    {"action": "open practice"},
    {"action": "open", "params": {"id": "Ünïcode"}},
]


class TestOneValue:
    @pytest.mark.parametrize("action_data", _LINKABLE)
    def test_telegrams_link_is_the_value_on_the_bot(
        self, action_data: dict[str, Any] | None,
    ) -> None:
        telegram = TelegramFormatter(bot=_FakeBot(), bot_url=BOT_URL)
        value = link_value(action_data)
        link = telegram.format_deep_link(action_data)
        if value is None:
            assert link is None
        else:
            assert link == f"{BOT_URL.rstrip('/')}?startapp={value}"

    def test_the_values(self) -> None:
        assert link_value({"action": "dashboard"}) == "dashboard"
        assert link_value(
            {"action": "open_thread", "params": {"thread_id": "a1-b2"}},
        ) == "open_thread__a1-b2"
        assert link_value({"action": "open", "params": {"id": None}}) == "open"

    def test_telegrams_words_are_the_heads(self) -> None:
        """The words as Telegram's link had them before H, byte for byte:
        moving the rule moved no word."""
        texts = []
        for action_data in _REFUSED[:3]:
            with pytest.raises(MessageRejectedError) as caught:
                link_value(action_data)
            texts.append(str(caught.value))
        assert texts == [
            "deep link: the action carries 2 parameters; the startapp "
            "encoding fits at most ONE. Put composite targets behind an "
            "opaque token on the product side.",
            "deep link: startapp value is 65 chars, the Telegram limit is 64",
            "deep link: startapp value contains characters outside "
            "[A-Za-z0-9_-]",
        ]

    @pytest.mark.parametrize("action_data", _REFUSED)
    def test_the_same_refusal_word_for_word(
        self, action_data: dict[str, Any],
    ) -> None:
        telegram = TelegramFormatter(bot=_FakeBot(), bot_url=BOT_URL)
        with pytest.raises(MessageRejectedError) as by_value:
            link_value(action_data)
        with pytest.raises(MessageRejectedError) as by_telegram:
            telegram.format_deep_link(action_data)
        assert str(by_value.value) == str(by_telegram.value)
        assert str(by_value.value).startswith("deep link:")


# =============================================================================
# item 2 -- the option and its address
# =============================================================================

_BASE: dict[str, Any] = {
    "database_url": "postgresql+asyncpg://u:p@db/comms_unit",
    "comms_service_token": "unit-test-service-token",
    "telegram_enabled": "false",
    "llm_enabled": "false",
    "login_enabled": "false",
    "login_email_enabled": "false",
    "languages": "en",
    "default_language": "en",
}
_EMAIL = {
    "email_enabled": "true",
    "email_mailgun_api_key": "key-unit-open-link",
    "email_mailgun_domain": "mail.example.test",
    "email_from_address": "noreply@mail.example.test",
}


def _start(**given: Any) -> Settings:
    return Settings(**{**_BASE, **_EMAIL, **given})


def _refusal(**given: Any) -> str:
    with pytest.raises(ValidationError) as caught:
        _start(**given)
    return format_startup_error(caught.value)


class TestTheOption:
    def test_the_spec(self) -> None:
        (spec,) = [s for s in MODULE_SPECS if s.name == "email_open"]
        assert spec.flag == "EMAIL_OPEN_ENABLED"
        assert spec.keys == ("EMAIL_OPEN_URL",)
        assert spec.channels == ("email",)
        assert spec.channel_key_checks == (
            ("EMAIL_OPEN_URL", email_open_url_problem),
        )

    @pytest.mark.parametrize("url", [
        "", "   ", "primer-switched-off", "http://x", "anything",
    ], ids=repr)
    def test_off_the_address_is_not_read(self, url: str) -> None:
        assert _start(email_open_enabled="false", email_open_url=url)

    @pytest.mark.parametrize("url", [
        _URL, _URL + "/", _URL + "/velo", "https://app.example.org:8443/x",
    ])
    def test_on_with_an_address_of_its_form(self, url: str) -> None:
        started = _start(email_open_enabled="true", email_open_url=url)
        assert started.email_open_url == url

    @pytest.mark.parametrize(("url", "rule"), [
        ("http://app.example.org", "must use the scheme https"),
        ("app.example.org", "must use the scheme https"),
        ("https://", "must name a host"),
        ("https:///path", "must name a host"),
        (_URL + "?a=1", "must carry no query"),
        (_URL + "/?", "must carry no query"),
        (_URL + "#top", "must carry no fragment"),
        ("https://user:pass" + "@app.example.org", "must carry no user or password"),
        ("https://user" + "@app.example.org", "must carry no user or password"),
        (_URL + "/a b", "must have no space or line break"),
    ])
    def test_on_with_an_address_of_another_form(self, url: str, rule: str) -> None:
        text = _refusal(email_open_enabled="true", email_open_url=url)
        assert f"EMAIL_OPEN_URL: {rule}" in text
        assert "option 'email_open' is misconfigured" in text
        assert url not in text.replace("EMAIL_OPEN_URL", "")  # the rule, not the value

    @pytest.mark.parametrize(("url", "line"), [
        ("", "missing: EMAIL_OPEN_URL"),
        ("   ", "EMAIL_OPEN_URL consists only of whitespace"),
    ], ids=["empty", "blank"])
    def test_on_without_an_address(self, url: str, line: str) -> None:
        text = _refusal(email_open_enabled="true", email_open_url=url)
        assert line in text
        assert "EMAIL_OPEN_URL: must" not in text  # one line, the keys' rule

    def test_on_without_email(self) -> None:
        text = _refusal(
            email_enabled="false", email_open_enabled="true", email_open_url=_URL,
        )
        assert "needs channel 'email', which is switched off" in text

    @pytest.mark.parametrize("flag", [None, "", "TRUE", "1"], ids=repr)
    def test_the_flag_is_exactly_true_or_false(self, flag: str | None) -> None:
        text = _refusal(email_open_enabled=flag, email_open_url=_URL)
        if flag is None:
            assert "EMAIL_OPEN_ENABLED is not set" in text
        else:
            assert f"EMAIL_OPEN_ENABLED={flag!r} is not a switch" in text


# =============================================================================
# item 3 -- the letter
# =============================================================================

_SHEET = {
    "unit_event": {"email": {
        "subject": "S {title}|{open_link}",
        "body": "B [{button_text}] {open_link}",
        "button_text": "Open {title}",
    }},
}


@pytest.fixture
def sheet() -> None:
    registry.register_templates("en", _SHEET, source="unit-h")


def _email(provider: _Provider, open_url: str = _URL) -> EmailFormatter:
    source = _settings()
    return EmailFormatter(
        client=provider.client(),
        api_base_url=source.email_api_base_url,
        api_key=source.email_mailgun_api_key,
        domain=source.email_mailgun_domain,
        from_address=source.email_from_address,
        open_url=open_url,
    )


async def _send(
    action_data: dict[str, Any] | None, open_url: str = _URL,
) -> dict[str, str]:
    provider = _Provider()
    await _email(provider, open_url).deliver(
        _notification(action_data=action_data), _delivery(), _recipient(),
    )
    return provider.fields()


@pytest.mark.usefixtures("sheet")
class TestTheLetter:
    async def test_the_link_and_its_label(self) -> None:
        fields = await _send({"action": "open_thread", "params": {"t": "a1"}})
        link = f"{_URL}/open/open_thread__a1"
        assert fields["subject"] == f"S Hello|{link}"
        assert fields["text"] == f"B [Open Hello] {link}"

    async def test_a_trailing_slash_of_the_address(self) -> None:
        fields = await _send({"action": "go"}, open_url=_URL + "/")
        assert fields["text"] == f"B [Open Hello] {_URL}/open/go"

    async def test_nothing_to_link(self) -> None:
        for action_data in (None, {"params": {"x": "1"}}):
            fields = await _send(action_data)
            assert fields["text"] == "B [] "

    async def test_the_option_off_builds_and_checks_nothing(self) -> None:
        """Off, a value the rule would refuse goes nowhere: the letter is
        sent, both variables empty."""
        fields = await _send({"action": "a" * 65}, open_url="")
        assert fields["text"] == "B [] "

    @pytest.mark.parametrize("action_data", _REFUSED)
    async def test_a_refused_value_is_message_rejected(
        self, action_data: dict[str, Any],
    ) -> None:
        provider = _Provider()
        with pytest.raises(MessageRejectedError, match=r"^deep link:"):
            await _email(provider).deliver(
                _notification(action_data=action_data), _delivery(), _recipient(),
            )
        assert provider.requests == []  # the letter did not go

    async def test_comms_variables_win_over_action_datas(self) -> None:
        fields = await _send({
            "action": "go", "open_link": "x", "button_text": "y",
        })
        assert fields["text"] == f"B [Open Hello] {_URL}/open/go"

    async def test_the_letter_of_the_sign_in_alike(self) -> None:
        provider = _Provider()
        letter = AddressLetter(
            address="anna@example.test", code="123456", link_label=None,
            language="en",
        )
        await _email(provider).deliver_to_address(
            _notification(action_data={"purpose": "sign_in"}),
            _delivery(recipient_id=None), letter,
        )
        assert provider.fields()["text"] == "B [] "  # nothing to link


class TestNoLabelField:
    async def test_no_label_without_its_field(self) -> None:
        """The fixture's unit_event has no email button_text: the label
        is "" -- comms writes none of its own."""
        assert registry.get_template(
            "en", "unit_event", "email", "button_text",
        ) is None  # the pair: the field is truly absent
        registry.register_templates("en", {"unit_event": {"email": {
            "subject": "S", "body": "B [{button_text}] {open_link}",
        }}}, source="unit-h-no-label")
        fields = await _send({"action": "go"})
        assert fields["text"] == f"B [] {_URL}/open/go"


class TestTheRegistryBuildsIt:
    """The email channel as the deploy builds it (app/engine/formatters.py
    _build_email): the address only with the option on -- off, the key
    holds the machine's literal, never read."""

    @pytest.mark.parametrize(("enabled", "link"), [
        ("true", f"{_URL}/open/go"), ("false", ""),
    ])
    async def test_the_option_decides(self, enabled: str, link: str) -> None:
        from app.engine.formatters import _build_email, _Factories

        registry.register_templates("en", _SHEET, source="unit-h")
        provider = _Provider()
        source = _settings(
            email_open_enabled=enabled,
            email_open_url=_URL if enabled == "true" else "primer-switched-off",
        )
        built = _build_email(source, _Factories(
            bot=lambda *_: None,  # type: ignore[arg-type]
            http_client=provider.client,
            llm_http_client=provider.client,
            llm_body_client=provider.client,
        ))
        assert isinstance(built.formatter, EmailFormatter)
        await built.formatter.deliver(
            _notification(action_data={"action": "go"}), _delivery(),
            _recipient(),
        )
        assert provider.fields()["text"] == f"B [{'Open Hello' if link else ''}] {link}"

