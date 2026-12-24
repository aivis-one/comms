"""TX-2: whatever a brand's set of texts holds, the start goes.

app/profile/loader.py set_at_the_start: A FILE THAT CANNOT BE READ -- not
UTF-8, nested past the parser or past x-maxDepth, a value PyYAML fails to
build with an error that is not its own, half a character -- is a language
left out and a line of the log, and `comms validate` names the file. A KEY
WITH A DOT, or one that is no string, is left out by itself: a piece is
the keys that lead to it, never a string of them. THE LOG of a start says
at most MAX_GAP_LINES problems and the number of the rest, a key and a
line cut. A TELEGRAM TEXT NO LETTER OF WHICH WOULD FIT is left out of a
set, and refused in the profile's templates/ and by validate; a length
that hangs on a variable is not judged.

Mutations, each red here: the error of the decoding, of the recursion, of
the building let out raw (M1a-c), no bound of the depth (M2), half a
character taken (M3), the piece found by a string split at its dots (M4),
the telegram pair told by the field's name (M5), a piece another finding
took taken for one not found (M6), findings alike in words made one (M7),
no bound of the lines (M8a), no line of the rest (M8b), a key not cut
(M8c), cut before it is sanitized (M8d), no check of the length (M9a),
counted with the markup (M9b), a variable counted as written (M9c), the
two fields not counted together (M9d).

NOT KILLED, by its nature: the end of the loop of set_at_the_start when a
pass leaves nothing out -- every check names its piece, so no set of texts
is known to reach it.
"""

import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml
from structlog.testing import capture_logs

from app import cli
from app.core.exceptions import ProfileError
from app.core.profile_contract import PROFILE_SCHEMA, profile_def
from app.profile.loader import (
    MAX_GAP_LINES,
    FileProfileSource,
    _unfolded_problem,
    load_profile,
    set_at_the_start,
    validate_profile,
    validate_texts,
)
from app.profile.registry import registry
from tests.test_login_letter import _TYPE
from tests.test_oauth_profile import VELO, make_profile, page_texts
from tests.test_profile_texts import _FIXTURE, _full, _gaps, _write, deploy, root

__all__ = ["deploy", "root"]  # the fixtures, used by name

_CHARS: int = profile_def("channelSheet")["x-telegramMaxChars"]
_BYTES: int = profile_def("channelSheet")["x-telegramMaxUtf8Bytes"]


def _deep_by_anchors() -> str:
    """Thirty anchors of 200 levels, each inside the next: 200 levels to
    the parser, 6 000 to whoever walks what it built."""
    levels = 200
    lines = ["oauth:", "  title:", f"  - &a0 {'[' * levels}x{']' * levels}"]
    for step in range(1, 30):
        lines.append(
            f"  - &a{step} {'[' * levels}*a{step - 1}{']' * levels}",
        )
    return "\n".join(lines) + "\n"


_UNREADABLE = [
    pytest.param("unit_event: привет\n".encode("cp1251"), id="cp1251"),
    pytest.param(b"unit_event: " + b"[" * 600 + b"]" * 600, id="deep-to-the-parser"),
    pytest.param(_deep_by_anchors().encode(), id="deep-by-anchors"),
    pytest.param(b"unit_event: 2026-99-99\n", id="no-such-date"),
    pytest.param(b"unit_event: " + b"9" * 5000 + b"\n", id="number-too-long"),
    pytest.param(b'unit_event: !!bool "zq7"\n', id="no-bool"),
    pytest.param(b'unit_event: !!timestamp "zq7"\n', id="no-timestamp"),
    pytest.param(b'unit_event: !!int "zq7"\n', id="no-int"),
    pytest.param(b'unit_event: "\\UFFFFFFFF"\n', id="no-character"),
    pytest.param(
        b'unit_event: {email: {html: "\\ud800"}}\n', id="half-a-character",
    ),
]


def _start(deploy: Any, root: Path, texts: Path, **given: str) -> list[str]:
    """The start on the set: it goes; the lines it logged of the set."""
    with capture_logs() as logs:
        assert deploy(templates_dir=str(root), templates_texts_dir=str(texts), **given)
    return _gaps(logs)


def _text(locale: str, channel: str, field: str, key: str = "unit_event") -> Any:
    return registry.get_template(locale, key, channel, field)


class TestAFileThatCannotBeRead:
    @pytest.mark.parametrize("content", _UNREADABLE)
    def test_the_language_is_left_out(
        self, root: Path, tmp_path: Path, deploy: Any, content: bytes,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """M1a-c, M2, M3."""
        texts = _write(tmp_path / "set", _full())
        (texts / "ru.yaml").write_bytes(content)
        found = _start(deploy, root, texts)
        (line,) = [each for each in found if "is missing" not in each]
        assert line.startswith("TEMPLATES_TEXTS_DIR/ru.yaml: ")
        assert "zq7" not in line  # the class of the error, not its value
        assert _text("ru", "email", "subject") is None
        assert _text("en", "email", "subject") is not None
        capsys.readouterr()
        assert cli.main(["validate", "--texts", str(texts)]) == 1
        said = capsys.readouterr().err
        assert f"comms validate: {line}\n" in said and "failed (" not in said

    @pytest.mark.parametrize("content", _UNREADABLE)
    def test_the_profile_is_refused_naming_the_file(
        self, tmp_path: Path, content: bytes,
    ) -> None:
        """The profile's own files stay strict: a refusal of the loader,
        with the file, not an error of the parser."""
        profile = tmp_path / "p"
        shutil.copytree(_FIXTURE, profile)
        (profile / "templates" / "ru.yaml").write_bytes(content)
        with pytest.raises(ProfileError, match=r"templates/ru\.yaml: "):
            load_profile(FileProfileSource(profile))
        (profile / "types.yaml").write_bytes(content)
        with pytest.raises(ProfileError, match=r"types\.yaml"):
            load_profile(FileProfileSource(profile))

    def test_every_language_unreadable(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """EMPTY: nothing of the set is left -- the start of an empty one."""
        texts = _write(tmp_path / "set", _full())
        for locale in ("en", "ru"):
            (texts / f"{locale}.yaml").write_bytes(b"\xcf\xf0")
        found = _start(deploy, root, texts)
        assert [line.split(": ")[0] for line in found] == [
            "TEMPLATES_TEXTS_DIR/en.yaml", "TEMPLATES_TEXTS_DIR/ru.yaml",
        ]
        assert _text("en", "email", "subject") is None

    def test_the_depth_at_the_bound_taken_past_it_refused(self) -> None:
        """A scalar in n sequences is n + 1 levels."""
        limit: int = PROFILE_SCHEMA["x-maxDepth"]
        at = yaml.compose("[" * (limit - 1) + "x" + "]" * (limit - 1))
        past = yaml.compose("[" * limit + "x" + "]" * limit)
        assert _unfolded_problem(at) is None
        problem = _unfolded_problem(past)
        assert problem is not None and f"deeper than {limit} levels" in problem


class TestThePiece:
    @pytest.mark.parametrize("channel", ["telegram.title", "telegram.title+body"])
    def test_a_channel_with_a_dot(
        self, root: Path, tmp_path: Path, deploy: Any, channel: str,
    ) -> None:
        """M4, M5. In both languages; the sheet named beside it stays."""
        sheets = _full()
        for tree in sheets.values():
            tree["unit_event"][channel] = "x"
        found = _start(deploy, root, _write(tmp_path / "set", sheets))
        assert len(found) == 2 and all(repr(channel) in line for line in found)
        for locale in ("en", "ru"):
            assert _text(locale, "telegram", "title") is not None
            assert _text(locale, "telegram", "body") is not None

    def test_a_key_of_the_page_with_a_dot(self, tmp_path: Path) -> None:
        """M4. The page's own texts stay, and so does the right beside."""
        section = page_texts("en")
        section["ti.tle"] = "x"
        section["scopes.read"] = "x"
        section["scopes"]["Re.ad"] = "x"
        profile = make_profile(tmp_path / "p", VELO, templates=False)
        texts = _write(tmp_path / "set", {"en": {"oauth": section}})
        taken, gaps = set_at_the_start(FileProfileSource(profile, texts).load())
        assert len(gaps) == 3
        assert dict(taken.oauth_texts["en"].page) == {
            key: text for key, text in page_texts("en").items() if key != "scopes"
        }
        assert dict(taken.oauth_texts["en"].scopes) == page_texts("en")["scopes"]

    def test_a_key_that_is_no_string_beside_its_namesake(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """M4. 1 is no name of a field, "1" is one."""
        sheets = _full()
        sheets["ru"]["unit_event"]["email"].update({1: "wrong", "1": "good"})
        found = _start(deploy, root, _write(tmp_path / "set", sheets))
        assert len(found) == 1 and "got 1" in found[0]
        assert _text("ru", "email", "1") == "good"

    def test_a_piece_in_a_piece_left_out(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """M6. A blank text in a sheet of an undeclared type: both said,
        the type gone, the rest of the language there."""
        sheets = _full()
        sheets["ru"]["brand.unknown"] = {"email": {"subject": "  "}}
        found = _start(deploy, root, _write(tmp_path / "set", sheets))
        assert len(found) == 2
        assert _text("ru", "email", "subject", "brand.unknown") is None
        assert _text("ru", "email", "subject") is not None

    def test_a_sheet_shared_by_an_anchor(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """REPEAT: left out of telegram, there in the inbox."""
        texts = _write(tmp_path / "set", _full())
        (texts / "ru.yaml").write_text(
            f"unit_event:\n  in_app: &s {{title: T, body: {'x' * 5000}}}\n"
            f"  telegram: *s\n", encoding="utf-8",
        )
        found = _start(deploy, root, texts)
        assert any("telegram.body is too long" in line for line in found)
        assert _text("ru", "telegram", "body") is None
        assert _text("ru", "in_app", "body") == "x" * 5000


class TestTheLog:
    @pytest.mark.parametrize("wrong", [MAX_GAP_LINES, MAX_GAP_LINES + 1, 1000])
    def test_so_many_lines_and_the_rest(
        self, root: Path, tmp_path: Path, deploy: Any, wrong: int,
    ) -> None:
        """M8a, M8b. At the bound every one, and no line of the rest."""
        sheets = _full()
        for number in range(wrong):
            sheets["ru"]["unit_event"]["email"][f"f{number}"] = 1
        texts = _write(tmp_path / "set", sheets)
        found = _start(deploy, root, texts)
        named = [line for line in found if "must be a string" in line]
        assert len(named) == MAX_GAP_LINES
        rest = wrong - MAX_GAP_LINES
        assert found[MAX_GAP_LINES:] == ([
            f"and {rest} more problems of the set of texts, not shown",
        ] if rest else [])
        assert _text("ru", "email", "subject") is not None
        assert len(validate_texts(texts)) == wrong  # validate names each

    def test_the_letter_of_the_sign_in_is_said_past_the_bound(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        sheets = _full()
        for number in range(MAX_GAP_LINES + 1):
            sheets["ru"]["unit_event"]["email"][f"f{number}"] = 1
        texts = _write(tmp_path / "set", sheets)
        types = root / "types.yaml"
        types.write_text(types.read_text(encoding="utf-8") + _TYPE, encoding="utf-8")
        with capture_logs() as logs:
            assert deploy(
                templates_dir=str(root), templates_texts_dir=str(texts),
                login_email_enabled="true",
            )
        assert len(_gaps(logs)) == MAX_GAP_LINES + 1
        assert len(_gaps(logs, "error")) == 1

    def test_a_long_key_is_cut(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """M8c. Under a key of a type, of a channel, of a field."""
        key = "K" * 100_000
        sheets = _full()
        sheets["ru"][key] = {key: 1, "email": {key: 1}}
        found = _start(deploy, root, _write(tmp_path / "set", sheets))
        assert len(found) == 3
        assert all("K" * 70 in line and "K" * 81 not in line for line in found)

    def test_a_long_line_is_cut(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """The parser's own words quote the file: a line ends at 1000."""
        texts = _write(tmp_path / "set", _full())
        (texts / "ru.yaml").write_text(f"a: *{'K' * 100_000}\n", encoding="utf-8")
        assert max(map(len, _start(deploy, root, texts))) == 1000

    def test_keys_alike_up_to_the_cut_are_each_left_out(
        self, root: Path, tmp_path: Path,
    ) -> None:
        """M7. Three keys that read the same are three problems, all found
        by one pass."""
        sheets = _full()
        for end in "abc":
            sheets["ru"]["unit_event"]["K" * 100 + end] = {}
        texts = _write(tmp_path / "set", sheets)
        _, gaps = set_at_the_start(FileProfileSource(root, texts).load())
        assert len(gaps) == 3 and len(set(gaps)) == 1
        assert len(validate_profile(root, texts)) == 3

    def test_a_secret_in_a_key_is_not_cut_in_two(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """M8d. Sanitized, then cut: half a token is one no pattern knows."""
        token = "4242424242" + ":" + "T" * 35
        sheets = _full()
        sheets["ru"]["unit_event"]["k" * 50 + " " + token] = {}
        (line,) = _start(deploy, root, _write(tmp_path / "set", sheets))
        assert "k" * 50 in line and "TTT" not in line


def _telegram(locale_texts: dict[str, dict[str, str]]) -> dict[str, dict[str, Any]]:
    """The full set with the telegram title and body of unit_event given."""
    sheets = _full()
    for locale, given in locale_texts.items():
        sheets[locale]["unit_event"]["telegram"] = dict(given)
    return sheets


# (what Telegram would take on some letter, what it refuses on every one)
_EDGES = [
    pytest.param("x" * _CHARS, "x" * (_CHARS + 1), id="characters"),
    pytest.param(
        f"<b>{'x' * _CHARS}</b>", f"<b>{'x' * (_CHARS + 1)}</b>", id="markup",
    ),
    pytest.param("&amp;" * _CHARS, "&amp;" * (_CHARS + 1), id="entities"),
    pytest.param(
        "x" * _CHARS + "{long_name}", "x" * (_CHARS + 1) + "{long_name}",
        id="a-variable",
    ),
    pytest.param(
        "&{x};" + "x" * (_CHARS - 1), "&{x}; " + "x" * _CHARS,
        id="a-variable-in-an-entity",
    ),
    pytest.param(
        f'<a href="{"p" * (_BYTES - 16)}">T</a>',
        f'<a href="{"p" * (_BYTES - 15)}">T</a>', id="bytes",
    ),
]


class TestTheTelegramLength:
    @pytest.mark.parametrize("field", ["title", "body"])
    @pytest.mark.parametrize(("taken", "refused"), _EDGES)
    def test_a_field_at_the_limit_and_past_it(
        self, root: Path, tmp_path: Path, deploy: Any,
        field: str, taken: str, refused: str,
    ) -> None:
        """M9a-c. The one field alone: the other is the request's."""
        good = _write(tmp_path / "good", _telegram(
            {"en": {field: taken}, "ru": {field: taken}},
        ))
        assert validate_texts(good) == ()
        assert _start(deploy, root, good) == []
        assert _text("ru", "telegram", field) == taken
        bad = _write(tmp_path / "bad", _telegram(
            {"en": {field: "T"}, "ru": {field: refused, "button_text": "Go"}},
        ))
        (line,) = _start(deploy, root, bad)
        assert f"unit_event.telegram.{field} is too long: Telegram" in line
        assert _text("ru", "telegram", field) is None
        assert _text("ru", "telegram", "button_text") == "Go"
        assert _text("en", "telegram", field) == "T"
        assert validate_texts(bad) == (line,)

    def test_the_two_together(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """M9d. Each within the limit; with the blank line between, at it
        and past it."""
        title = "x" * 3000
        at = {"title": title, "body": "y" * (_CHARS - 3002)}
        past = {"title": title, "body": "y" * (_CHARS - 3001)}
        good = _write(tmp_path / "good", _telegram({"en": at, "ru": at}))
        assert validate_texts(good) == () and _start(deploy, root, good) == []
        en = {"title": "T", "body": "B"}
        bad = _write(tmp_path / "bad", _telegram({"en": en, "ru": past}))
        (line,) = _start(deploy, root, bad)
        assert "title+body for a ru recipient" in line and "4097 characters" in line
        assert _text("ru", "telegram", "title") is None
        assert _text("ru", "telegram", "body") is None
        assert _text("en", "telegram", "title") == "T"
        assert len(validate_texts(bad)) >= 1

    def test_the_two_of_two_languages(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """The ru title goes over the en body, as the send takes them."""
        texts = _write(tmp_path / "set", _telegram({
            "en": {"title": "T", "body": "y" * 3000}, "ru": {"title": "x" * 3000},
        }))
        (line,) = _start(deploy, root, texts)
        assert "title+body for a ru recipient" in line
        assert _text("ru", "telegram", "title") is None
        assert _text("en", "telegram", "body") == "y" * 3000

    @pytest.mark.parametrize("given", [
        {"body": "x" * (_CHARS + 1)}, {"title": "x" * 3000, "body": "y" * 3000},
    ], ids=["field", "together"])
    def test_the_profiles_templates_are_refused(
        self, tmp_path: Path, deploy: Any, given: dict[str, str],
    ) -> None:
        profile = tmp_path / "p"
        shutil.copytree(_FIXTURE, profile)
        _write(profile / "templates", _telegram({"en": given}))
        with pytest.raises(ProfileError, match="Telegram would refuse every letter"):
            deploy(templates_dir=str(profile))
        assert validate_profile(profile) != ()
