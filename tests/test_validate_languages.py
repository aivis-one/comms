# =============================================================================
# M-4 -- `comms validate --languages`; the e-mail's words for a link refused
# =============================================================================
#
# `comms validate --texts <dir> [--profile <p>] --languages <en,ru>` asks a
# set of texts the start's coverage of the languages (app/profile/loader.py
# texts_coverage_problems), the list held to the form of LANGUAGES
# (app/core/languages.py languages_problems, read with no settings);
# --languages without --texts, or a list of another form, is a wrong
# command line. The refusal of a link's value (app/engine/formatters.py
# link_value) speaks each channel's words: Telegram's as before H, byte
# for byte; the e-mail's of the link's value -- one check, one number.
#
# MUTATIONS these tests were written against (each turns one red):
#   M4-1 --languages read and not applied          -> TestTheLanguages
#   M4-2 the coverage by type, not by channel      -> TestTheLanguages
#   M4-3 --languages taken without --texts         -> TestTheCommandLine
#   M4-4 the form of the list not held             -> TestTheCommandLine
#   M4-5 the e-mail asks link_value without its channel -> TestTheWords
#   M4-6 the channel by default the e-mail         -> TestTheWords and
#        tests/test_email_open_link.py (Telegram's words, pinned)
# =============================================================================

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from app import cli
from app.core.languages import languages_problems
from app.engine.formatters import MessageRejectedError, link_value
from tests.test_email_open_link import _REFUSED
from tests.test_profile_texts import _full, _write, root

__all__ = ["root"]  # the fixture, used by name

_REPO = Path(__file__).resolve().parents[1]


def _validate(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str]:
    code = cli.main(["validate", *argv])
    out = capsys.readouterr()
    return code, out.out + out.err


def _holed(tmp_path: Path) -> Path:
    """A set that covers en and ru by type but not by channel: ru has no
    email sheet of unit_event -- the profile's rule (by type) takes it,
    the start's coverage (by channel) does not."""
    sheets = _full()
    del sheets["ru"]["unit_event"]["email"]
    return _write(tmp_path / "holed", sheets)


class TestTheLanguages:
    def test_a_hole_by_channel_is_named(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path,
    ) -> None:
        holed = _holed(tmp_path)
        code, out = _validate(capsys, "--texts", str(holed), "--languages", "en,ru")
        assert code == 1
        assert out == (
            "comms validate: TEMPLATES_TEXTS_DIR/ru.yaml: unit_event.email is "
            "missing -- every language of LANGUAGES has every type and channel "
            "the set has templates of\n"
        )

    def test_with_the_profile_too(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path, root: Path,
    ) -> None:
        holed = _holed(tmp_path)
        code, out = _validate(
            capsys, "--profile", str(root), "--texts", str(holed),
            "--languages", "en,ru",
        )
        assert code == 1
        assert "ru.yaml: unit_event.email is missing" in out

    def test_without_languages_as_before(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path, root: Path,
    ) -> None:
        """The pair: the same set, no --languages -- good, as today."""
        holed = _holed(tmp_path)
        assert _validate(capsys, "--texts", str(holed))[0] == 0
        assert _validate(
            capsys, "--profile", str(root), "--texts", str(holed),
        )[0] == 0

    def test_a_full_set_is_good(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path, root: Path,
    ) -> None:
        full = _write(tmp_path / "full", _full())
        assert _validate(capsys, "--texts", str(full), "--languages", "en,ru") == (
            0, f"comms validate: the set of texts at {full} is good\n",
        )
        assert _validate(
            capsys, "--profile", str(root), "--texts", str(full),
            "--languages", "en,ru",
        )[0] == 0

    def test_a_language_the_set_does_not_have(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path,
    ) -> None:
        full = _write(tmp_path / "full", _full())
        code, out = _validate(capsys, "--texts", str(full), "--languages", "en,uk")
        assert code == 1
        assert "uk.yaml: unit_event.telegram is missing" in out
        assert "en.yaml" not in out

    def test_another_problem_is_said_first_alone(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path,
    ) -> None:
        """As at the start: a set with another problem says it, and its
        coverage is not asked."""
        sheets = _full()
        del sheets["ru"]["unit_event"]["email"]
        sheets["en"]["unit_event"]["telegram"]["title"] = "   "
        broken = _write(tmp_path / "broken", sheets)
        code, out = _validate(capsys, "--texts", str(broken), "--languages", "en,ru")
        assert code == 1
        assert "is blank" in out
        assert "is missing" not in out


class TestTheCommandLine:
    def test_languages_take_texts(
        self, capsys: pytest.CaptureFixture[str], root: Path,
    ) -> None:
        with pytest.raises(SystemExit) as exited:
            cli.main(["validate", "--profile", str(root), "--languages", "en"])
        assert exited.value.code == 2
        assert "--languages takes --texts" in capsys.readouterr().err

    @pytest.mark.parametrize("languages,said", [
        ("EN", "'EN' is not a language code"),
        ("en,,ru", "'' is not a language code"),
        ("en,ru,en", "en is named twice"),
        ("en, ru", "' ru' is not a language code"),
    ])
    def test_a_list_of_another_form(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path,
        languages: str, said: str,
    ) -> None:
        full = _write(tmp_path / "full", _full())
        with pytest.raises(SystemExit) as exited:
            cli.main(["validate", "--texts", str(full), "--languages", languages])
        assert exited.value.code == 2
        assert said in capsys.readouterr().err
        assert said in " ".join(languages_problems(languages))  # the start's words

    def test_no_settings_are_read(self, tmp_path: Path) -> None:
        """In a container with no variable of the instance, as the
        machine's and a product's CI run it: the check, not a refusal of
        the settings."""
        holed = _holed(tmp_path)
        done = subprocess.run(
            [sys.executable, "-c",
             "import sys; from app import cli; "
             "sys.exit(cli.main(sys.argv[1:]))",
             "validate", "--texts", str(holed), "--languages", "en,ru"],
            cwd=_REPO, capture_output=True, text=True,
            env={"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(_REPO)},
            timeout=60,
        )
        assert done.returncode == 1, done.stderr
        assert "ru.yaml: unit_event.email is missing" in done.stderr


class TestTheWords:
    @pytest.mark.parametrize("action_data,words", [
        (_REFUSED[0],
         "deep link: the action carries 2 parameters; the link's value fits "
         "at most ONE. Put composite targets behind an opaque token on the "
         "product side."),
        (_REFUSED[1], "deep link: the link's value is 65 chars, the limit is 64"),
        (_REFUSED[2],
         "deep link: the link's value contains characters outside "
         "[A-Za-z0-9_-]"),
    ], ids=["two_params", "too_long", "bad_characters"])
    def test_the_e_mails_words(
        self, action_data: dict[str, Any], words: str,
    ) -> None:
        with pytest.raises(MessageRejectedError) as caught:
            link_value(action_data, channel="email")
        assert str(caught.value) == words
        assert "startapp" not in words and "Telegram" not in words

    async def test_the_letter_speaks_them(self) -> None:
        """Through EmailFormatter: the refusal of a letter's link is the
        e-mail's (its prefix the stable one)."""
        from tests.test_email_channel import _Provider
        from tests.test_email_open_link import (
            _delivery,
            _email,
            _notification,
            _recipient,
        )

        provider = _Provider()
        with pytest.raises(MessageRejectedError) as caught:
            await _email(provider).deliver(
                _notification(action_data=_REFUSED[1]), _delivery(), _recipient(),
            )
        assert str(caught.value) == (
            "deep link: the link's value is 65 chars, the limit is 64"
        )
        assert provider.requests == []
