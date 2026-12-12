# =============================================================================
# M-6 -- the strings of the frame in the coverage of the languages
# =============================================================================
#
# texts_coverage_problems asks, with the frame of a letter, every string
# the frame names in every language -- one rule for the start and
# `comms validate --languages`: validate refuses, the start on a set of
# texts names it in its log and starts (TX-1).
#
# MUTATIONS these tests were written against (each turns one red):
#   M6-4 the frame's strings not in the coverage        -> TestTheCoverage
#   M6-5 the coverage asks strings the frame does not name -> TestTheCoverage
# =============================================================================

from pathlib import Path
from typing import Any

from structlog.testing import capture_logs

from app.profile.loader import validate_profile, validate_texts
from tests.test_email_frame import _FOOTER, _root, _set, deploy
from tests.test_profile_texts import _gaps

__all__ = ["deploy"]  # the fixture, used by name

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

    def test_the_start_names_it_too(self, tmp_path: Path, deploy: Any) -> None:
        """One rule: an instance with the frame and a string missing in a
        language of LANGUAGES names it, word for word as validate refuses
        it (test_a_string_missing_in_a_language_is_named) -- in its log,
        and starts (TX-1)."""
        with capture_logs() as logs:
            assert deploy(_root(tmp_path), _set(tmp_path, strings=_IN_EN))
        assert _gaps(logs) == [_MISSING_RU]
        good = _set(tmp_path / "g", strings=_IN_BOTH)
        with capture_logs() as logs:
            assert deploy(_root(tmp_path / "g"), good)
        assert _gaps(logs) == []
