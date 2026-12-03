"""M-1: the frame of a letter, its strings and the field `html` of a sheet's
email -- read and checked at load (app/profile/email_html.py,
app/profile/loader.py), the start and `comms validate` alike.

THE FRAME: none -- as before; email_frame.html beside the sheets (a set
of texts, or a profile's templates/) is loaded; exactly one {content},
no placeholder but its own and frame_<name>, no format; no script,
iframe or form; tags balanced; at most 100 000 bytes; UTF-8; its
addresses https: or mailto: (literal ones lawful -- no fence of domains
on HTML), any other scheme and "//host" refused with their place.
THE STRINGS: the section email_frame of a sheet, no type; each a text of
HTML naming neither {content} nor another string; each {frame_<name>} a
string of the default language at the start, of some language without
an instance; strings with no frame are refused. THE FIELD html: loaded
with a frame, refused without, refused broken with its place. ONE PATH:
validate --texts, validate --profile --texts and the start name the same.

Mutations: the frame not read (M1), {content} not counted (M2), a foreign
placeholder let through (M3), each forbidden tag (M4), no balance (M5),
void elements closed (M6), the bound (M7), {frame_x} without its string
(M8), html without the frame (M9), email_frame taken for a type (M10),
validate --texts beside the checks (M11), http: or javascript: in an href
let through (M12a), https in an href refused (M12b), the scheme read
before the entities and tabs (M13), srcset / CSS url() / meta refresh not
read (M14), the fence of domains taken off the texts too (M15) -- each
red here.
"""

import shutil
from pathlib import Path
from typing import Any

import pytest

from app.core.config import settings
from app.core.exceptions import ProfileError
from app.profile.email_html import MAX_EMAIL_HTML_BYTES
from app.profile.loader import (
    FileOverlaySource,
    FileProfileSource,
    install_profile_from_settings,
    load_overlay,
    load_profile,
    validate_profile,
    validate_texts,
)
from app.profile.registry import registry
from tests.test_profile_texts import _full, _write

_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "profile"
_FRAME = (
    '<!DOCTYPE html>\n<html><body><table><tr><td>{content}</td></tr></table>'
    '<p><a href="{open_link}">{button_text}</a></p>{frame_footer}'
    "<style>p {{ color: #333 }}</style></body></html>\n"
)
_FOOTER = '<p>Sent by <a href="{app_url}">us</a></p>'


def _root(tmp_path: Path) -> Path:
    root = tmp_path / "profile"
    root.mkdir()
    shutil.copy(_FIXTURE / "types.yaml", root / "types.yaml")
    return root


def _set(
    tmp_path: Path, frame: str | None = _FRAME,
    strings: dict[str, dict[str, str]] | None = None, html: str | None = None,
) -> Path:
    sheets = _full()
    for locale, named in ({"en": {"footer": _FOOTER}} if strings is None
                          else strings).items():
        sheets[locale]["email_frame"] = named
    if html is not None:
        sheets["en"]["unit_event"]["email"]["html"] = html
        sheets["ru"]["unit_event"]["email"]["html"] = html
    texts = _write(tmp_path / "texts", sheets)
    if frame is not None:
        (texts / "email_frame.html").write_text(frame, encoding="utf-8")
    return texts


def _findings(tmp_path: Path, texts: Path) -> str:
    return "\n".join(validate_texts(texts))


# =============================================================================
# item 1 -- the frame
# =============================================================================


class TestTheFrame:
    def test_none_as_before(self, tmp_path: Path) -> None:
        texts = _set(tmp_path, frame=None, strings={})
        assert validate_texts(texts) == ()
        profile = load_profile(FileProfileSource(_root(tmp_path), texts))
        assert (profile.email_frame, profile.email_frame_strings) == (None, {})

    def test_loaded_with_its_strings(self, tmp_path: Path) -> None:
        texts = _set(tmp_path, html="<p>{title}</p>")
        assert validate_texts(texts) == ()
        profile = load_profile(FileProfileSource(_root(tmp_path), texts))
        assert profile.email_frame == _FRAME
        assert profile.email_frame_strings == {"en": {"footer": _FOOTER}}
        assert profile.templates["en"]["unit_event"]["email"]["html"] == (
            "<p>{title}</p>"
        )

    def test_in_a_profiles_templates_too(self, tmp_path: Path) -> None:
        root = tmp_path / "with"
        shutil.copytree(_FIXTURE, root)
        (root / "templates" / "email_frame.html").write_text(
            "<div>{content}</div>", encoding="utf-8",
        )
        assert load_profile(FileProfileSource(root)).email_frame == (
            "<div>{content}</div>"
        )
        # The pair: another file there is still refused.
        (root / "templates" / "frame.html").write_text("x", encoding="utf-8")
        with pytest.raises(ProfileError, match="is not a templates file"):
            load_profile(FileProfileSource(root))

    @pytest.mark.parametrize(("frame", "word"), [
        ("<div></div>", "holds {content} 0 times"),
        ("<div>{content}{content}</div>", "holds {content} 2 times"),
        ("<div>{content}{body}</div>", "names {body}"),
        ("<div>{content}{user[name]}</div>", "names {user[name]}"),
        ("<div>{content:>5}</div>", "gives {content} a format"),
        ("<div>{content!r}</div>", "gives {content} a format"),
        ("<div>{content}<script>x</script></div>", "carries <script>"),
        ("<div>{content}<SCRIPT>x</SCRIPT></div>", "carries <script>"),
        ("<div>{content}<iframe src=x></iframe></div>", "carries <iframe>"),
        ("<div>{content}<Form></Form></div>", "carries <form>"),
        ("<div>{content}<p></div>", "closes </div> while <p> is open"),
        ("<div>{content}", "leaves <div> open"),
        ("{content}</p>", "closes </p> with nothing open"),
        ("{content}<br></br>", "closes <br>"),
        ("{content}<a", "ends inside a tag"),
        ("<div>{content}<style>p { color: red }</style></div>", "names"),
        ("<div>{content}}</div>", "brace that is no placeholder"),
    ])
    def test_refused(self, tmp_path: Path, frame: str, word: str) -> None:
        found = _findings(tmp_path, _set(tmp_path, frame=frame, strings={}))
        assert "email_frame.html" in found and word in found, found

    def test_the_bound(self, tmp_path: Path) -> None:
        head = "<div>{content}</div>"
        filler = MAX_EMAIL_HTML_BYTES - len(head) - len("<!---->")
        frame = head + "<!--" + "x" * filler + "-->"
        assert len(frame.encode()) == MAX_EMAIL_HTML_BYTES
        assert validate_texts(_set(tmp_path, frame=frame, strings={})) == ()
        bigger = _set(tmp_path / "o", frame=frame + "x", strings={})
        over = _findings(tmp_path / "o", bigger)
        assert f"more than {MAX_EMAIL_HTML_BYTES} bytes" in over

    def test_not_utf8(self, tmp_path: Path) -> None:
        texts = _set(tmp_path, frame=None, strings={})
        (texts / "email_frame.html").write_bytes(b"<div>{content}\xff</div>")
        assert "cannot be read as UTF-8" in _findings(tmp_path, texts)

    def test_void_elements_need_no_close(self, tmp_path: Path) -> None:
        frame = '<div>{content}<br><img src="{app_url}/l.png"><hr/></div>'
        assert validate_texts(_set(tmp_path, frame=frame, strings={})) == ()


# =============================================================================
# item 2 -- the strings of the frame
# =============================================================================


@pytest.fixture
def deploy(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setattr(settings, "templates_overlay_dir", "")
    monkeypatch.setattr(settings, "languages", "en,ru")
    monkeypatch.setattr(settings, "default_language", "en")
    monkeypatch.setattr(settings, "login_email_enabled", "false")

    def start(root: Path, texts: Path) -> bool:
        monkeypatch.setattr(settings, "templates_dir", str(root))
        monkeypatch.setattr(settings, "templates_texts_dir", str(texts))
        registry.reset()
        return install_profile_from_settings()

    yield start
    registry.reset()


class TestTheStrings:
    def test_a_string_of_another_language_than_the_default(
        self, tmp_path: Path, deploy: Any,
    ) -> None:
        """Without an instance, some language will do; at the start, the
        default language must have it.

        The pair was "in en, the start goes", right until M-6: since then
        the start holds the set's coverage of LANGUAGES for the strings of
        the frame too (texts_coverage_problems), so the start goes with
        the string in en AND in ru."""
        texts = _set(tmp_path, strings={"ru": {"footer": _FOOTER}})
        assert validate_texts(texts) == ()
        with pytest.raises(ProfileError, match="default language en has no"):
            deploy(_root(tmp_path), texts)
        # The pair: in every language of LANGUAGES, the start goes.
        good = _set(tmp_path / "g", strings={
            "en": {"footer": _FOOTER}, "ru": {"footer": _FOOTER},
        })
        assert deploy(_root(tmp_path / "g"), good)

    def test_a_string_in_no_language(self, tmp_path: Path) -> None:
        found = _findings(tmp_path, _set(tmp_path, strings={"en": {}}))
        assert "names {frame_footer}, and no language has" in found

    @pytest.mark.parametrize(("value", "word"), [
        ("<p>{content}</p>", "names {content}"),
        ("<p>{frame_other}</p>", "names {frame_other}"),
        ("<p>open", "leaves <p> open"),
        ("<p>{title:zz}</p>", "email_frame.footer"),
    ])
    def test_a_string_refused(self, tmp_path: Path, value: str, word: str) -> None:
        found = _findings(
            tmp_path, _set(tmp_path, strings={"en": {"footer": value}}),
        )
        assert word in found and "email_frame" in found, found

    def test_strings_without_a_frame(self, tmp_path: Path) -> None:
        found = _findings(tmp_path, _set(tmp_path, frame=None))
        assert "strings of a frame, and TEMPLATES_TEXTS_DIR/ has no" in found

    def test_a_name_of_another_form(self, tmp_path: Path) -> None:
        found = _findings(
            tmp_path,
            _set(tmp_path, strings={"en": {"footer": _FOOTER, "Bad-Name": "x"}}),
        )
        assert "is no [a-z0-9_]+" in found

    def test_the_section_is_no_type(self, tmp_path: Path) -> None:
        """In en alone, the strings break no rule of languages (every
        language has every type), and with a profile no type is asked."""
        texts = _set(tmp_path)
        assert validate_texts(texts) == ()
        assert validate_profile(_root(tmp_path), texts) == ()

    def test_a_type_of_that_name_is_refused(self, tmp_path: Path) -> None:
        root = _root(tmp_path)
        types = root / "types.yaml"
        types.write_text(
            types.read_text(encoding="utf-8")
            + "  email_frame:\n    channels: [in_app]\n",
            encoding="utf-8",
        )
        assert any(
            "type 'email_frame'" in f
            for f in validate_profile(root, _set(tmp_path))
        )


# =============================================================================
# item 3 -- the field html
# =============================================================================


class TestTheHtmlField:
    def test_without_the_frame(self, tmp_path: Path) -> None:
        found = _findings(
            tmp_path, _set(tmp_path, frame=None, strings={}, html="<p>x</p>"),
        )
        assert "unit_event.email.html needs the frame of a letter" in found

    @pytest.mark.parametrize(("html", "word"), [
        ("<p>{title}", "leaves <p> open (line 1, column 1)"),
        ("<p>{title}</p>\n<form></form>", "(line 2, column 1)"),
        ('<a href="http://x.example">x</a>', "the address scheme 'http:'"),
    ])
    def test_broken_with_its_place(self, tmp_path: Path, html: str, word: str) -> None:
        found = _findings(tmp_path, _set(tmp_path, html=html))
        assert "unit_event.email.html" in found and word in found, found


# =============================================================================
# item 4 -- one path
# =============================================================================


class TestOnePath:
    def test_the_same_findings(self, tmp_path: Path, deploy: Any) -> None:
        texts = _set(tmp_path, frame="<div>{content}{content}</div>", strings={})
        root = _root(tmp_path)
        word = "holds {content} 2 times"
        assert any(word in f for f in validate_texts(texts))
        assert any(word in f for f in validate_profile(root, texts))
        with pytest.raises(ProfileError) as refused:
            deploy(root, texts)
        assert any(word in f for f in refused.value.findings)

    def test_an_overlay_touches_no_frame(self, tmp_path: Path) -> None:
        texts = _set(tmp_path)
        profile = load_profile(FileProfileSource(_root(tmp_path), texts))
        overlay = _write(tmp_path / "overlay", {
            "en": {"email_frame": {"footer": "<p>x</p>"}},
        })
        with pytest.raises(ProfileError, match="email_frame"):
            load_overlay(FileOverlaySource(overlay), profile)


# =============================================================================
# the addresses of the HTML (the form 4.5, §4) -- one rule for the frame,
# its strings and the field html
# =============================================================================

_LAWFUL = [
    '<a href="https://brand.example/privacy">privacy</a>',
    '<a href="mailto:help@brand.example">help</a>',
    '<a href="{open_link}">open</a>',
    '<img src="{app_url}/logo.png" alt="">',
    '<a href="#top">top</a>',
    '<a href="/terms">terms</a>',
    '<p>see http://not.an.address -- text</p>',
]
_REFUSED_ADDRESS = [
    ('<a href="http://brand.example">x</a>', "'http:' in href of <a>"),
    ('<a href="javascript:alert(1)">x</a>', "'javascript:'"),
    ('<a href="JavaScript:x">x</a>', "'javascript:'"),
    ('<a href=" java&#9;script:x">x</a>', "'javascript:'"),
    ('<a href="&#106;avascript:x">x</a>', "'javascript:'"),
    ('<img src="data:image/png;base64,AA" alt="">', "'data:' in src of <img>"),
    (
        '<img srcset="https://a.example/1.png 1x, http://a.example/2.png 2x" alt="">',
        "'http:' in srcset of <img>",
    ),
    ('<p style="background:url(http://a.example/b.png)">x</p>', "the style of <p>"),
    (
        "<style>p {{ background: url('data:x') }}</style>",
        "'data:' in the CSS of <style>",
    ),
    ("<style>@import 'http://a.example/x.css';</style>", "the CSS of <style>"),
    (
        '<meta http-equiv="refresh" content="0;url=http://x.example">',
        "the refresh of <meta>",
    ),
    ('<a href="//brand.example">x</a>', "no scheme of its own (//)"),
    ('<a href="tel:+100">x</a>', "'tel:'"),
]


class TestTheAddresses:
    @pytest.mark.parametrize("html", _LAWFUL)
    @pytest.mark.parametrize("where", ["frame", "string", "field"])
    def test_lawful(self, tmp_path: Path, where: str, html: str) -> None:
        assert validate_texts(_placed(tmp_path, where, html)) == ()

    @pytest.mark.parametrize(("html", "word"), _REFUSED_ADDRESS)
    @pytest.mark.parametrize("where", ["frame", "string", "field"])
    def test_refused_with_its_place(
        self, tmp_path: Path, where: str, html: str, word: str,
    ) -> None:
        found = _findings(tmp_path, _placed(tmp_path, where, html))
        assert word in found and "(line 1, column" in found, found

    def test_the_texts_keep_their_fence(self, tmp_path: Path) -> None:
        """Decision 13: a literal https in a body of text is refused as
        before -- the rule of addresses is the HTML's alone."""
        sheets = _full()
        sheets["en"]["unit_event"]["email"]["body"] = "see https://x.example"
        found = "\n".join(validate_texts(_write(tmp_path / "t", sheets)))
        assert "external domain literal" in found


def _placed(tmp_path: Path, where: str, html: str) -> Path:
    """`html` as the frame (beside {content}), a string of it, or the
    field html of a sheet -- one rule for the three."""
    if where == "frame":
        return _set(tmp_path, frame="<div>{content}</div>" + html, strings={})
    if where == "string":
        return _set(
            tmp_path, frame="<div>{content}{frame_x}</div>",
            strings={"en": {"x": html}},
        )
    return _set(tmp_path, frame="<div>{content}</div>", strings={}, html=html)

