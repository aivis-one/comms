# =============================================================================
# H3 Б2 -- every message to the mail provider goes without tracking
# =============================================================================
#
# Asserted on the request as it was BUILT, on a stand-in transport (the
# provider stub of tests/test_email_channel.py): the three per-message
# options switching tracking off, the same for every type and message.
#
# MUTATIONS these tests were written against (each turns one red):
#   M7  the tracking options removed          -> every test here
#   M8  o:tracking alone, without -clicks and
#       -opens                                -> test_..._the_three_options
#   M9  a value other than "no"               -> test_..._the_three_options
# =============================================================================


import pytest

from tests.test_email_channel import _Provider, _recipient, _send

_NO_TRACKING = {
    "o:tracking": "no",
    "o:tracking-clicks": "no",
    "o:tracking-opens": "no",
}


class TestTheRequest:
    async def test_every_message_carries_the_three_options(self) -> None:
        provider = _Provider()
        assert await _send(provider) is True
        fields = provider.fields()
        tracking = {k: v for k, v in fields.items() if k.startswith("o:tracking")}
        assert tracking == _NO_TRACKING
        # The pair: the message itself is there, untouched.
        assert fields["text"] == "World"
        assert fields["to"] == "user@example.test"

    @pytest.mark.parametrize("overrides", [
        {"type": "unit_event", "body": "plain words"},
        {"type": "unit_event", "body": "a link https://example.test/x?code=1"},
        {"type": "unit_routed", "body": "another type"},
    ])
    async def test_the_same_for_any_type_and_any_body(
        self, overrides: dict[str, str],
    ) -> None:
        """No knob: the options do not depend on the type, the body or a
        link in it."""
        provider = _Provider()
        await _send(provider, **overrides)
        fields = provider.fields()
        assert {k: fields[k] for k in _NO_TRACKING} == _NO_TRACKING

    async def test_the_same_for_any_recipient_locale(self) -> None:
        for locale in ("en", "ru", None):
            provider = _Provider()
            await _send(provider, recipient=_recipient(locale=locale))
            fields = provider.fields()
            assert {k: fields[k] for k in _NO_TRACKING} == _NO_TRACKING
