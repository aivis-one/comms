# =============================================================================
# M-6 -- the overlay's HTML of a letter; the strings of the frame in the
# coverage of the languages
# =============================================================================
#
# app/profile/loader.py _overlay_leaf_complaint holds an overlay's
# `email.html` to the rule of the base's (app/profile/email_html.py
# email_html_problem) in place of the fence of domains; every other leaf
# of the overlay as before. texts_coverage_problems asks, with the frame
# of a letter, every string the frame names in every language -- one rule
# for the start and `comms validate --languages`.
#
# MUTATIONS these tests were written against (each turns one red):
#   M6-1 the overlay's html under the fence of domains  -> TestTheOverlay
#   M6-2 the overlay's html without email_html_problem  -> TestTheOverlay
#   M6-3 the HTML branch for every field of email       -> TestTheOverlay
#   M6-4 the frame's strings not in the coverage        -> TestTheCoverage
#   M6-5 the coverage asks strings the frame does not name -> TestTheCoverage
# Not built: "an overlay's html taken with no frame" -- no such input: an
# overlay replaces only a field the base has, and the base has html only
# beside a frame; TestTheOverlay holds the refusal there is on it.
# =============================================================================

from pathlib import Path
from typing import Any

import pytest

from app.core.exceptions import ProfileError
from app.profile.loader import (
    FileOverlaySource,
    FileProfileSource,
    load_overlay,
    load_profile,
    validate_profile,
    validate_texts,
)
from tests.test_email_frame import (
    _FOOTER,
    _LAWFUL,
    _REFUSED_ADDRESS,
    _root,
    _set,
    _write,
    deploy,
)

__all__ = ["deploy"]  # the fixture, used by name

_HTML = '<p>{body}</p><p><a href="{open_link}">{button_text}</a></p>'


def _overlay(
    tmp_path: Path, leaves: dict[str, Any], *, frame: bool = True,
) -> str | None:
    """The overlay `leaves` (en, unit_event.email) over a base whose set
    has a frame and an html field (or neither): its refusal, or None."""
    texts = _set(
        tmp_path, html=_HTML if frame else None,
        **({} if frame else {"frame": None, "strings": {}}),
    )
    base = load_profile(FileProfileSource(_root(tmp_path), texts))
    overlay = _write(tmp_path / "overlay", {"en": {"unit_event": {"email": leaves}}})
    try:
        load_overlay(FileOverlaySource(overlay), base)
    except ProfileError as refused:
        return str(refused)
    return None


# -----------------------------------------------------------------------------
# item 1 -- the overlay's html
# -----------------------------------------------------------------------------


class TestTheOverlay:
    @pytest.mark.parametrize("html", [
        *[html for html in _LAWFUL if "{app_url}" not in html],
        '<p>{body}</p><a href="https://brand.example/a">brand</a>',
    ])
    def test_a_lawful_html_is_taken(self, tmp_path: Path, html: str) -> None:
        """The literal https:// of the brand, mailto:, the letter's own
        link -- the rule of the base's html, not the fence of domains.
        ({app_url} is the frame's, no variable of a letter's html.)"""
        assert _overlay(tmp_path, {"html": html}) is None

    @pytest.mark.parametrize(("html", "word"), [
        ("<p>{body}</p><script>x()</script>", "<script>"),
        ('<p><a href="http://brand.example">x</a></p>', "'http:' in href of <a>"),
        ("<div><p>{body}</p>", "leaves <div> open"),
        ("<p>" + "x" * 100_001 + "</p>", "is more than 100000 bytes"),
        *_REFUSED_ADDRESS[1:3],
    ])
    def test_a_refused_html_is_named_with_its_place(
        self, tmp_path: Path, html: str, word: str,
    ) -> None:
        refusal = _overlay(tmp_path, {"html": html})
        assert refusal is not None
        assert "unit_event.email.html" in refusal and word in refusal, refusal

    def test_another_field_of_the_email_keeps_the_fence(
        self, tmp_path: Path,
    ) -> None:
        """The pair: another field of the email -- its subject -- with a
        literal domain is refused by the fence, as before."""
        refusal = _overlay(tmp_path, {"subject": "see https://brand.example/x"})
        assert refusal is not None
        assert "unit_event.email.subject contains an external domain literal" in (
            refusal
        )

    def test_no_html_where_the_base_has_none(self, tmp_path: Path) -> None:
        """No frame, no html in the base: an overlay's html is refused as
        any field the base sheet lacks."""
        refusal = _overlay(tmp_path, {"html": _HTML}, frame=False)
        assert refusal is not None
        assert "unit_event.email.html is not a field of the base sheet" in refusal


# -----------------------------------------------------------------------------
# item 2 -- the strings of the frame in the coverage
# -----------------------------------------------------------------------------


_IN_EN = {"en": {"footer": _FOOTER}}
_IN_BOTH = {"en": {"footer": _FOOTER}, "ru": {"footer": _FOOTER}}
_MISSING_RU = (
    "TEMPLATES_TEXTS_DIR/ru.yaml: email_frame.footer is missing -- "
    "email_frame.html names {frame_footer}, every language of LANGUAGES has it"
)


class TestTheCoverage:
    def test_a_string_missing_in_a_language_is_named(
        self, tmp_path: Path,
    ) -> None:
        texts = _set(tmp_path, strings=_IN_EN)
        assert validate_texts(texts, languages=["en", "ru"]) == (_MISSING_RU,)
        assert validate_profile(
            _root(tmp_path), texts, languages=["en", "ru"],
        ) == (_MISSING_RU,)
        # Without --languages: as before, the set is good.
        assert validate_texts(texts) == ()

    def test_every_language_has_it(self, tmp_path: Path) -> None:
        texts = _set(tmp_path, strings=_IN_BOTH)
        assert validate_texts(texts, languages=["en", "ru"]) == ()

    def test_a_string_the_frame_does_not_name_is_not_asked(
        self, tmp_path: Path,
    ) -> None:
        """A string beside the frame's ones -- in one language only --
        asks nothing of the others."""
        texts = _set(tmp_path, strings={
            "en": {"footer": _FOOTER, "extra": "<p>x</p>"}, "ru": {"footer": _FOOTER},
        })
        assert validate_texts(texts, languages=["en", "ru"]) == ()

    def test_no_frame_as_before(self, tmp_path: Path) -> None:
        texts = _set(tmp_path, frame=None, strings={})
        assert validate_texts(texts, languages=["en", "ru"]) == ()

    def test_the_start_holds_it_too(self, tmp_path: Path, deploy: Any) -> None:
        """One rule: an instance with the frame and a string missing in a
        language of LANGUAGES does not start, naming it."""
        with pytest.raises(ProfileError) as refused:
            deploy(_root(tmp_path), _set(tmp_path, strings=_IN_EN))
        assert _MISSING_RU in refused.value.findings
        good = _set(tmp_path / "g", strings=_IN_BOTH)
        assert deploy(_root(tmp_path / "g"), good)
