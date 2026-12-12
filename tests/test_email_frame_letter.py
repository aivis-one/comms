"""M-2: a letter composed from the profile, sent in the brand's frame
(app/engine/formatters.py EmailFormatter._framed, the form 4.5, parts A
and B: sections 1, 2, 4).

NO FRAME -- the request byte for byte as before, field by field and in
order, on both paths (deliver, deliver_to_address); the product's own
email (EM-1) passes the frame by, with a frame and without.
THE FRAME -- `html` (the frame, the letter in it) beside `text` (the
body, as before): {content} is the sheet's `html`, taken in the step of
the chain that holds the body's template (a body with no template leaves
it to the chain), else the body made HTML (a paragraph per block, <br>
per single line break, escaped) -- also when `html` does not render;
{subject} the final subject, {open_link} and {button_text} as the
letter's, {app_url} EMAIL_OPEN_URL with the option on and "" off;
{frame_<name>} a string by the chain of the texts. The frame and its
strings live in the registry: installed by install_profile, cleared by
reset. ESCAPING as Telegram's: the markup of
the frame, of a string, of `html` as it is, every value escaped -- in
text and in attributes; comms' own variables win over action_data's.
THE STRINGS -- optional by one rule: a variable not there, null or ""
drops the whole string to "", noted nowhere; a string without variables,
or with variables there, never drops; a string that does not render is
"" with a warning naming it and its class.

Mutations, each red here: values of `html` not escaped (M1), of a string
(M2), the frame's own values (M3); the body in {content} not escaped
(M4), without <br> or paragraphs (M5); an optional string kept for a
missing (M6a) or an empty value (M6b); a string with variables dropped
though they are there (M7); `html` in the request without a frame (M8);
EM-1 through the frame (M9); deliver_to_address without the frame (M10);
`html` by the plain chain (M11); a broken `html` failing the letter
(M12); strings from the default language alone (M13); action_data's
open_link winning (M14); app_url past the option (M15); install_profile
not holding the frame (M16), reset not clearing it (M17); a dropped
string noted as unresolved (M18).
"""

from typing import Any
from urllib.parse import parse_qsl

import pytest
from structlog.testing import capture_logs

from app.engine.formatters import (
    AddressLetter,
    EmailFormatter,
    Sent,
    body_as_html,
)
from app.profile.loader import (
    FileProfileSource,
    install_profile,
    load_profile,
)
from app.profile.registry import registry
from tests.test_email_channel import (
    _delivery,
    _notification,
    _Provider,
    _recipient,
    _settings,
)
from tests.test_email_frame import _root, _set

_URL = "https://app.example.org"
_FRAME = (
    "<html><head><title>{subject}</title>"
    "<style>p {{ margin: 0 }}</style></head><body>"
    "{frame_logo}<div>{content}</div>"
    '<a href="{open_link}">{button_text}</a>'
    "{frame_footer}{frame_unsub}</body></html>"
)
_STRINGS = {
    "en": {
        "logo": '<img src="{app_url}/logo.png" alt="Brand">',
        "footer": "<p>Brand, 24/7</p>",
        "unsub": '<a href="{unsubscribe_url}">Unsubscribe {title}</a>',
    },
    "ru": {"footer": "<p>Бренд</p>"},
}
_NASTY = "a&b<c>\"d'e"
_ESCAPED = "a&amp;b&lt;c&gt;&quot;d&#x27;e"
_TRACKING = [
    ("o:tracking", "no"), ("o:tracking-clicks", "no"),
    ("o:tracking-opens", "no"),
]


def _sheet(locale: str = "en", **fields: str) -> None:
    registry.register_templates(locale, {"unit_event": {"email": dict(fields)}})


def _frame(
    frame: str = _FRAME, strings: dict[str, dict[str, str]] | None = None,
) -> None:
    registry.register_frame(frame, _STRINGS if strings is None else strings)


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


def _pairs(provider: _Provider) -> list[tuple[str, str]]:
    (request,) = provider.requests
    return parse_qsl(request.content.decode(), keep_blank_values=True)


async def _send(
    provider: _Provider | None = None,
    open_url: str = _URL,
    locale: str = "en",
    **overrides: Any,
) -> tuple[dict[str, str], bool | Sent]:
    provider = provider or _Provider()
    outcome = await _email(provider, open_url).deliver(
        _notification(**overrides), _delivery(), _recipient(locale=locale),
    )
    return dict(_pairs(provider)), outcome


async def _html(**overrides: Any) -> str:
    fields, _ = await _send(**overrides)
    return fields["html"]


def _between(html: str, start: str, end: str) -> str:
    return html.split(start, 1)[1].split(end, 1)[0]


def _content(html: str) -> str:
    return _between(html, "<div>", "</div><a")


async def _to_address(provider: _Provider, **overrides: Any) -> bool | Sent:
    letter = AddressLetter(
        address="anna@example.test", code="123456", link_label=None,
        language="en",
    )
    return await _email(provider).deliver_to_address(
        _notification(**overrides), _delivery(recipient_id=None), letter,
    )


# =============================================================================
# item 1 -- no frame: as before; the product's own email passes it by
# =============================================================================


class TestNoFrame:
    async def test_deliver_byte_for_byte(self) -> None:
        _sheet(subject="S {title}", body="B {body}", html="<p>{title}</p>")
        assert registry.email_frame() is None  # the pair: truly none
        provider = _Provider()
        await _send(provider)
        assert _pairs(provider) == [
            ("from", _settings().email_from_address),
            ("to", "user@example.test"),
            ("subject", "S Hello"),
            ("text", "B World"),
            *_TRACKING,
        ]

    async def test_deliver_to_address_byte_for_byte(self) -> None:
        _sheet(subject="S {title}", body="B {code}")
        provider = _Provider()
        await _to_address(provider)
        assert _pairs(provider) == [
            ("from", _settings().email_from_address),
            ("to", "anna@example.test"),
            ("subject", "S Hello"),
            ("text", "B 123456"),
            *_TRACKING,
        ]

    async def test_with_a_frame_the_html_comes_between(self) -> None:
        """The pair of both: the same fields, html after text, the
        tracking last -- on both paths."""
        _sheet(subject="S {title}", body="B {body}")
        _frame()
        provider = _Provider()
        await _send(provider)
        assert [key for key, _ in _pairs(provider)] == [
            "from", "to", "subject", "text", "html",
            *(key for key, _ in _TRACKING),
        ]
        provider = _Provider()
        await _to_address(provider)
        assert [key for key, _ in _pairs(provider)] == [
            "from", "to", "subject", "text", "html",
            *(key for key, _ in _TRACKING),
        ]

    @pytest.mark.parametrize("framed", [False, True])
    async def test_the_products_own_email_passes_the_frame_by(
        self, framed: bool,
    ) -> None:
        if framed:
            _frame()
        block = {"subject": "own", "text": "own text", "html": "<i>own</i>"}
        fields, _ = await _send(email=block)
        assert {k: fields[k] for k in ("subject", "text", "html")} == block
        fields, _ = await _send(email={"subject": "own", "text": "own text"})
        assert "html" not in fields
        assert fields["text"] == "own text"


# =============================================================================
# item 2 -- the letter in the frame
# =============================================================================


class TestTheFramedLetter:
    async def test_the_whole_letter(self) -> None:
        _sheet(
            subject="S {title}", body="B {body}", html="<h1>{title}</h1>",
            button_text="Open {title}",
        )
        _frame()
        fields, outcome = await _send(
            action_data={"action": "go", "unsubscribe_url": "https://u.test/x"},
        )
        assert outcome is True
        assert fields["text"] == "B World"
        assert fields["html"] == (
            "<html><head><title>S Hello</title>"
            "<style>p { margin: 0 }</style></head><body>"
            f'<img src="{_URL}/logo.png" alt="Brand">'
            "<div><h1>Hello</h1></div>"
            f'<a href="{_URL}/open/go">Open Hello</a>'
            "<p>Brand, 24/7</p>"
            '<a href="https://u.test/x">Unsubscribe Hello</a>'
            "</body></html>"
        )

    async def test_no_html_the_body_made_html(self) -> None:
        _sheet(subject="S", body="One\ntwo\n\n  \nThree {title}")
        _frame()
        html = await _html()
        assert _content(html) == "<p>One<br>two</p>\n<p>Three Hello</p>"

    async def test_the_stored_body_made_html_too(self) -> None:
        """No body template anywhere: the job's body, as the text is."""
        _frame()
        fields, _ = await _send(body="first\r\nsecond")
        assert fields["text"] == "first\r\nsecond"
        assert _content(fields["html"]) == "<p>first<br>second</p>"

    async def test_the_subject_is_the_final_one(self) -> None:
        """Past the fallbacks and the cleaning of _compose."""
        _sheet(subject="S  {title}", body="B")
        _frame()
        fields, _ = await _send(title="a\nb")
        assert fields["subject"] == "S a b"
        assert _between(fields["html"], "<title>", "</title>") == "S a b"

    @pytest.mark.parametrize(("open_url", "logo"), [
        (_URL, f'<img src="{_URL}/logo.png" alt="Brand">'),
        (_URL + "/", f'<img src="{_URL}/logo.png" alt="Brand">'),
        ("", ""),
    ], ids=["on", "trailing-slash", "off"])
    async def test_app_url_is_the_options(self, open_url: str, logo: str) -> None:
        _sheet(subject="S", body="B")
        _frame()
        html = await _html(open_url=open_url, action_data={"action": "go"})
        assert _between(html, "<body>", "<div>") == logo
        link = f"{_URL}/open/go" if open_url else ""
        assert f'<a href="{link}">' in html

    async def test_the_letter_of_the_sign_in_in_the_frame(self) -> None:
        _sheet(subject="Code", body="Your code {code}", html="<b>{code}</b>")
        _frame()
        provider = _Provider()
        assert await _to_address(provider) is True
        fields = dict(_pairs(provider))
        assert fields["text"] == "Your code 123456"
        assert _content(fields["html"]) == "<b>123456</b>"
        assert "<p>Brand, 24/7</p>" in fields["html"]

    async def test_an_unresolved_path_of_html_is_tpl1(self) -> None:
        _sheet(subject="S", body="B", html="<p>{absent}</p>")
        _frame()
        fields, outcome = await _send()
        assert _content(fields["html"]) == "<p>{absent}</p>"
        assert outcome == Sent(("absent",))


class TestTheLanguageOfHtml:
    """Fork 2: `html` is the pair of `body` -- its step of the chain."""

    async def test_html_only_from_the_bodys_step(self) -> None:
        _sheet("en", subject="S", body="B en", html="<h1>EN</h1>")
        _sheet("ru", subject="S", body="B ru")
        _frame()
        fields, _ = await _send(locale="ru")
        assert fields["text"] == "B ru"
        assert _content(fields["html"]) == "<p>B ru</p>"

    async def test_the_pair_html_of_the_same_step(self) -> None:
        _sheet("en", subject="S", body="B en", html="<h1>EN</h1>")
        _sheet("ru", subject="S", body="B ru", html="<h1>RU</h1>")
        _frame()
        assert _content(await _html(locale="ru")) == "<h1>RU</h1>"

    async def test_a_body_in_the_default_takes_its_html(self) -> None:
        _sheet("en", subject="S", body="B en", html="<h1>EN</h1>")
        _sheet("ru", subject="S", html="<h1>RU</h1>")
        _frame()
        fields, _ = await _send(locale="ru")
        assert fields["text"] == "B en"
        assert _content(fields["html"]) == "<h1>EN</h1>"

    async def test_no_body_template_html_by_the_chain(self) -> None:
        """A sheet with `html` and no `body`: the text is the job's, the
        html found as any field is."""
        _sheet("en", subject="S", html="<h1>EN {title}</h1>")
        _frame()
        fields, _ = await _send(locale="ru")
        assert fields["text"] == "World"
        assert _content(fields["html"]) == "<h1>EN Hello</h1>"


class TestHtmlThatDoesNotRender:
    async def test_the_body_takes_its_place(self) -> None:
        """Fork 3: a spec over a value of another type -- `html` dropped,
        {content} the body made HTML, the letter goes, the class logged."""
        _sheet(subject="S", body="B {n}", html="<p>{n:,.2f}</p>")
        _frame()
        with capture_logs() as logs:
            fields, outcome = await _send(action_data={"n": "abc"})
        assert outcome is True
        assert _content(fields["html"]) == "<p>B abc</p>"
        (line,) = [e for e in logs if e["event"] == "template_render_error"]
        assert (line["field"], line["error_class"]) == ("html", "ValueError")
        assert "abc" not in str(line)

    async def test_the_pair_it_renders(self) -> None:
        _sheet(subject="S", body="B {n}", html="<p>{n:,.2f}</p>")
        _frame()
        assert _content(await _html(action_data={"n": 1234.5})) == (
            "<p>1,234.50</p>"
        )


class TestTheRegistry:
    def test_installed_with_the_profile(self, tmp_path: Any) -> None:
        texts = _set(tmp_path)
        profile = load_profile(FileProfileSource(_root(tmp_path), texts))
        registry.reset()
        install_profile(profile)
        assert registry.email_frame() == profile.email_frame is not None
        assert registry.frame_string("en", "footer") == (
            profile.email_frame_strings["en"]["footer"]
        )
        # Reset clears it.
        registry.reset()
        assert registry.email_frame() is None
        assert registry.frame_string("en", "footer") is None

    def test_a_profile_without_a_frame_holds_none(self, tmp_path: Any) -> None:
        _frame()
        texts = _set(tmp_path, frame=None, strings={})
        install_profile(load_profile(FileProfileSource(_root(tmp_path), texts)))
        assert registry.email_frame() is None
        assert registry.frame_string("en", "footer") is None


class TestBodyAsHtml:
    @pytest.mark.parametrize(("text", "html"), [
        ("", ""),
        (" \n\t\n", ""),
        ("one", "<p>one</p>"),
        ("a\nb", "<p>a<br>b</p>"),
        ("a\r\nb\rc", "<p>a<br>b<br>c</p>"),
        ("\n\na\n\n\n \nb\n", "<p>a</p>\n<p>b</p>"),
        ("  indented", "<p>  indented</p>"),
        (_NASTY, f"<p>{_ESCAPED}</p>"),
    ])
    def test_the_forms(self, text: str, html: str) -> None:
        assert body_as_html(text) == html


# =============================================================================
# item 3 -- escaping
# =============================================================================


class TestEscaping:
    async def test_in_html_text_and_attribute(self) -> None:
        _sheet(subject="S", body="B", html='<p title="{x}"><b>{x}</b></p>')
        _frame()
        assert _content(await _html(action_data={"x": _NASTY})) == (
            f'<p title="{_ESCAPED}"><b>{_ESCAPED}</b></p>'
        )

    async def test_in_a_string_text_and_attribute(self) -> None:
        _sheet(subject="S", body="B")
        _frame()
        html = await _html(
            title=_NASTY, action_data={"unsubscribe_url": _NASTY},
        )
        assert f'<a href="{_ESCAPED}">Unsubscribe {_ESCAPED}</a>' in html

    async def test_in_the_body_made_html_the_text_plain(self) -> None:
        _sheet(subject="S", body="B {x}")
        _frame()
        fields, _ = await _send(action_data={"x": _NASTY})
        assert fields["text"] == f"B {_NASTY}"
        assert _content(fields["html"]) == f"<p>B {_ESCAPED}</p>"

    async def test_the_frames_own_values(self) -> None:
        _sheet(subject="S {x}", body="B", button_text="Go {x}")
        _frame()
        fields, _ = await _send(action_data={"action": "go", "x": _NASTY})
        assert fields["subject"] == f"S {_NASTY}"
        html = fields["html"]
        assert _between(html, "<title>", "</title>") == f"S {_ESCAPED}"
        assert f'<a href="{_URL}/open/go">Go {_ESCAPED}</a>' in html

    async def test_comms_own_win_over_action_data(self) -> None:
        _sheet(subject="S", body="B", html="<i>{open_link}|{button_text}</i>")
        _frame(strings={"en": {
            "footer": "<p>{subject}|{app_url}|{open_link}</p>",
            "logo": "", "unsub": "",
        }})
        html = await _html(action_data={
            "action": "go", "subject": "X", "app_url": "Y",
            "open_link": "Z", "button_text": "W",
        })
        link = f"{_URL}/open/go"
        assert _content(html) == f"<i>{link}|</i>"
        assert f"<p>S|{_URL}|{link}</p>" in html


# =============================================================================
# item 4 -- the strings of the frame
# =============================================================================


class TestTheStrings:
    @pytest.mark.parametrize("action_data", [
        None, {"unsubscribe_url": None}, {"unsubscribe_url": ""},
    ], ids=["no-key", "null", "empty"])
    async def test_an_optional_string_drops_whole(
        self, action_data: dict[str, Any] | None,
    ) -> None:
        _sheet(subject="S", body="B")
        _frame()
        with capture_logs() as logs:
            fields, outcome = await _send(action_data=action_data)
        html = fields["html"]
        assert html.endswith("<p>Brand, 24/7</p></body></html>")
        assert "Unsubscribe" not in html
        assert "{unsubscribe_url}" not in html
        assert outcome is True  # noted nowhere
        assert [e for e in logs if e["log_level"] == "warning"] == []

    async def test_the_pair_a_value_there_keeps_it(self) -> None:
        _sheet(subject="S", body="B")
        _frame()
        html = await _html(action_data={"unsubscribe_url": " "})
        assert '<a href=" ">Unsubscribe Hello</a>' in html

    async def test_a_path_that_does_not_go_through(self) -> None:
        _sheet(subject="S", body="B")
        _frame(strings={"en": {
            "footer": "<p>{params[id]}</p>", "logo": "", "unsub": "",
        }})
        html = await _html(action_data={"params": {"x": "1"}})
        assert html.endswith("</a></body></html>")
        assert "params" not in html
        html = await _html(action_data={"params": {"id": "7"}})
        assert html.endswith("</a><p>7</p></body></html>")

    async def test_a_mandatory_string_never_drops(self) -> None:
        _sheet(subject="S", body="B")
        _frame(strings={"en": {
            "footer": "<p>Brand</p>", "logo": "<p>{subject}</p>", "unsub": "",
        }})
        html = await _html(open_url="")
        assert "<p>Brand</p>" in html
        assert "<p>S</p>" in html

    async def test_the_language_of_the_person_then_the_default(self) -> None:
        _sheet("en", subject="S", body="B")
        _sheet("ru", subject="S", body="B")
        _frame()
        html = await _html(locale="ru", action_data={"unsubscribe_url": "u"})
        assert "<p>Бренд</p>" in html  # ru has it
        assert f'<img src="{_URL}/logo.png"' in html  # ru has none: en
        assert "<p>Brand, 24/7</p>" not in html

    async def test_a_string_nowhere_is_its_name(self) -> None:
        """TX-1: a set of texts may lack a string in every language of the
        chain (app/profile/loader.py set_at_the_start) -- the letter shows
        the hole by its name, never a silence."""
        _sheet(subject="S", body="B")
        _frame(strings={})
        html = await _html()
        assert html.startswith(
            "<html><head><title>S</title><style>p { margin: 0 }</style></head>"
            "<body>{frame_logo}<div>",
        )
        assert html.endswith("</a>{frame_footer}{frame_unsub}</body></html>")

    async def test_a_string_that_does_not_render(self) -> None:
        _sheet(subject="S", body="B")
        _frame(strings={"en": {
            "footer": "<p>{n:,.2f}</p>", "logo": "", "unsub": "",
        }})
        with capture_logs() as logs:
            fields, outcome = await _send(action_data={"n": "abc"})
        assert outcome is True
        assert fields["html"].endswith("</a></body></html>")
        (line,) = [
            e for e in logs if e["event"] == "email_frame_string_render_error"
        ]
        assert (line["name"], line["error_class"]) == ("footer", "ValueError")
        assert "abc" not in str(line)
