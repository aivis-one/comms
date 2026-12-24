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

TX-3: ONE TEXT, OR KEY, NAMED BY AN ALIAS AT THOUSANDS OF PLACES is asked
of each rule once in a load, its answer said at every place, and two places
of two rules are two questions (app/profile/findings.py). AN EMPTY FILE of
a set is one line among the others. A TITLE AND BODY OF TAGS ALONE leave
Telegram nothing to read: as a text too long. A CHARACTER WRITTEN AS THE TWO
HALVES OF A PAIR, as JSON does, is the character; a half alone is refused.

Mutations, each red here: the error of the decoding, of the recursion, of
the building let out raw (M1a-c), no bound of the depth (M2), half a
character taken (M3), the piece found by a string split at its dots (M4),
the telegram pair told by the field's name (M5), a piece another finding
took taken for one not found (M6), findings alike in words made one (M7),
no bound of the lines (M8a), no line of the rest (M8b), a key not cut
(M8c), cut before it is sanitized (M8d), no check of the length (M9a),
counted with the markup (M9b), a variable counted as written (M9c), the
two fields not counted together (M9d).
Of TX-3: a rule asked at every place (N1), a key cut at every place (N2),
the answer said at the first place alone (N3), its whole text (N9); out of
the memory's key -- the rule (N4a), the text (N4b), the names a text may
carry (N4c), the title (N4d), the body (N4e); an empty file past the bound
of the lines (N5a), said by every pass (N5b); an empty pair taken (N6a), a
variable of the text no word (N6b), a variable of an address a word (N6c); a
pair of halves not joined (N7a), joined after the check of a half (N7b), any
two halves joined (N8).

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
from app.core.sanitize import cut_text
from app.profile import findings, loader, oauth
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


_MANY = 1000


def _counted(
    monkeypatch: pytest.MonkeyPatch, module: Any, name: str, text: str,
) -> list[str]:
    """Every call of module.name whose first argument is `text`."""
    calls: list[str] = []
    asked = getattr(module, name)

    def counting(first: Any, *rest: Any, **named: Any) -> Any:
        if first == text:
            calls.append(name)
        return asked(first, *rest, **named)

    monkeypatch.setattr(module, name, counting)
    return calls


class TestOneTextAtManyPlaces:
    """REPEAT. The calls are counted, not the seconds: the colour is the
    code's, not the machine's."""

    @pytest.mark.parametrize(("section", "module", "check"), [
        ("unit_event:\n  email:\n", loader, "field_problem"),
        ("email_frame:\n  x:\n", loader, "field_problem"),
        ("oauth:\n  scopes:\n", oauth, "placeholders"),
        ("oauth:\n  scopes:\n", loader, "_domain_literal"),
    ], ids=["fields", "frame", "rights", "rights-fence"])
    def test_a_rule_is_asked_once(
        self, root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        section: str, module: Any, check: str,
    ) -> None:
        """N1. Over every pass: the wrong key makes the second."""
        text = "Only words here"
        places = "".join(f"    f{n}: *t\n" for n in range(_MANY))
        if section.startswith("email_frame"):
            section, places = "email_frame:\n", places.replace("    f", "  f")
        texts = _write(tmp_path / "set", _full())
        (texts / "email_frame.html").write_text("<p>{content}</p>", encoding="utf-8")
        (texts / "ru.yaml").write_text(
            f'wrong: &t "{text}"\n{section}{places}', encoding="utf-8",
        )
        calls = _counted(monkeypatch, module, check, text)
        set_at_the_start(FileProfileSource(root, texts).load())
        assert len(calls) == 1

    def test_a_title_and_body_are_asked_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """N1. One telegram sheet of a thousand types."""
        texts = tmp_path / "set"
        texts.mkdir()
        named = "".join(f"t{n}: *s\n" for n in range(_MANY))
        (texts / "en.yaml").write_text(
            "t: &s {telegram: {title: T, body: B}}\n" + named, encoding="utf-8",
        )
        calls = _counted(monkeypatch, loader, "telegram_html_problem", "T\n\nB")
        assert validate_texts(texts) == ()
        assert len(calls) == 1

    @pytest.mark.parametrize("said", ["_said_key", "_said_key_repr"])
    def test_a_key_is_cut_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, said: str,
    ) -> None:
        """N2. One long key of a channel in a thousand types."""
        key = "K" * 5000
        texts = tmp_path / "set"
        texts.mkdir()
        (texts / "en.yaml").write_text(f"t: {{email: {{a: &k {key}}}}}\n" + "".join(
            f"t{n}: {{*k : {{}}}}\n" for n in range(_MANY)
        ), encoding="utf-8")
        calls = _counted(monkeypatch, findings, said, key)
        assert len(validate_texts(texts)) == _MANY
        assert len(calls) == 1

    def test_a_wrong_text_is_left_out_of_every_place(
        self, root: Path, tmp_path: Path,
    ) -> None:
        """N3."""
        texts = _write(tmp_path / "set", _full())
        (texts / "ru.yaml").write_text(
            "unit_event:\n  email:\n    subject: Good\n    f: &t '{x'\n" + "".join(
                f"    f{n}: *t\n" for n in range(_MANY - 1)
            ), encoding="utf-8",
        )
        taken, gaps = set_at_the_start(FileProfileSource(root, texts).load())
        assert len(gaps) == _MANY
        assert taken.templates["ru"]["unit_event"]["email"] == {"subject": "Good"}

    def test_an_answer_that_quotes_a_long_text_is_cut_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """N9. No finding is made of the whole text: each would be
        sanitized whole before its cut."""
        texts = tmp_path / "set"
        texts.mkdir()
        (texts / "en.yaml").write_text(
            f't: {{email: {{f: &t "{{{"n" * 50_000}.a}}"}}}}\n' + "".join(
                f"t{n}: {{email: {{f: *t}}}}\n" for n in range(_MANY)
            ), encoding="utf-8",
        )
        given: list[int] = []

        def measuring(text: str, limit: int) -> str:
            given.append(len(text))
            return cut_text(text, limit)

        monkeypatch.setattr(loader, "cut_text", measuring)
        assert len(validate_texts(texts)) == _MANY + 1
        assert len(given) > _MANY and max(given) < 2000

    @pytest.mark.parametrize("swapped", [False, True], ids=["as-is", "swapped"])
    @pytest.mark.parametrize(("text", "good", "wrong"), [
        ("<script>x</script>", ("email", "subject"), ("email", "html")),
        ("x" * (_CHARS + 1), ("in_app", "body"), ("telegram", "body")),
        ("see t.me/x", ("email", "html"), ("email", "subject")),
    ], ids=["html", "telegram", "fence"])
    def test_a_text_of_two_places_answers_to_both_rules(
        self, tmp_path: Path, text: str, good: tuple[str, str],
        wrong: tuple[str, str], swapped: bool,
    ) -> None:
        """N4a. Whichever of the two is asked first."""
        places = [wrong, good] if swapped else [good, wrong]
        tree: dict[str, dict[str, str]] = {}
        for channel, field in places:
            tree.setdefault(channel, {})[field] = text
        texts = _write(tmp_path / "set", {"en": {"t": tree}})
        (texts / "email_frame.html").write_text("<p>{content}</p>", encoding="utf-8")
        (line,) = validate_texts(texts)
        assert f"t.{'.'.join(wrong)} " in line

    def test_two_texts_of_one_rule(self, tmp_path: Path) -> None:
        """N4b."""
        texts = _write(tmp_path / "set", {
            "en": {"t": {"email": {"a": "good", "b": "{x", "c": "good too"}}},
        })
        (line,) = validate_texts(texts)
        assert "t.email.b " in line

    @pytest.mark.parametrize("swapped", [False, True], ids=["as-is", "swapped"])
    def test_a_text_that_may_name_the_client_at_one_place(
        self, tmp_path: Path, swapped: bool,
    ) -> None:
        """N4c. {client} is a name of the page's texts, not of a right's."""
        text = "For {client}"
        section = page_texts("en")
        section["consent_heading"] = text
        section["scopes"] = {**section["scopes"], next(iter(section["scopes"])): text}
        ordered = dict(sorted(section.items(), reverse=swapped))
        texts = _write(tmp_path / "set", {"en": {"oauth": ordered}})
        (line,) = validate_texts(texts)
        assert "oauth.scopes." in line and "may name nothing" in line

    @pytest.mark.parametrize("shared", ["title", "body"])
    def test_a_title_or_a_body_of_two_pairs(self, tmp_path: Path, shared: str) -> None:
        """N4d, N4e. Empty with one, a letter with the other."""
        other = "body" if shared == "title" else "title"
        texts = _write(tmp_path / "set", {"en": {
            "a": {"telegram": {shared: "<b></b>", other: "Word"}},
            "b": {"telegram": {shared: "<b></b>", other: "<i></i>"}},
            "c": {"telegram": {shared: "<b></b>", other: "Word"}},
        }})
        (line,) = validate_texts(texts)
        assert "b.telegram.title+body" in line


class TestAnEmptyFile:
    def test_a_line_of_its_own_once(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """N5b. Two passes: something else is wrong."""
        sheets = _full()
        sheets["en"]["brand.unknown"] = {"email": {"subject": "S"}}
        texts = _write(tmp_path / "set", sheets)
        (texts / "ru.yaml").write_text("# none yet\n", encoding="utf-8")
        with capture_logs() as logs:
            assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert [line for line in _gaps(logs) if "is empty" in line] == [
            "TEMPLATES_TEXTS_DIR/ru.yaml: is empty, or comments alone: a "
            "language with no sheet",
        ]
        assert not [e for e in logs if e["event"] == "profile_templates_empty"]
        assert _text("en", "email", "subject") is not None

    def test_many_are_under_the_bound(
        self, root: Path, tmp_path: Path, deploy: Any,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """N5a. And validate takes them: an empty file is lawful."""
        texts = _write(tmp_path / "set", _full())
        for number in range(MAX_GAP_LINES + 5):
            (texts / f"x{number}.yaml").write_text("", encoding="utf-8")
        with capture_logs() as logs:
            assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        lines = _gaps(logs)
        assert len(lines) == MAX_GAP_LINES + 1
        assert lines[-1] == "and 5 more problems of the set of texts, not shown"
        assert len([e for e in logs if e["log_level"] == "warning"]) == len(lines)
        for sheet in ("en", "ru"):
            (texts / f"{sheet}.yaml").write_text("", encoding="utf-8")
        capsys.readouterr()
        assert cli.main(["validate", "--texts", str(texts)]) == 0


class TestAPairWithNothingToRead:
    @pytest.mark.parametrize(("title", "body"), [
        ("<b></b>", "<i></i>"), ("<b> </b>", "&#32;"),
        ("<b></b>", '<a href="{link}"></a>'),
    ], ids=["tags", "spaces", "a-variable-of-an-address"])
    def test_left_out_of_a_set_refused_in_a_profile(
        self, root: Path, tmp_path: Path, deploy: Any, title: str, body: str,
    ) -> None:
        """N6a, N6c."""
        good = {"title": "T", "body": "B"}
        given = _telegram({"en": good, "ru": {"title": title, "body": body}})
        texts = _write(tmp_path / "set", given)
        (line,) = _start(deploy, root, texts)
        assert "title+body for a ru recipient" in line and "the text is empty" in line
        assert _text("ru", "telegram", "title") is None
        assert _text("ru", "telegram", "body") is None
        assert _text("en", "telegram", "title") == "T"
        assert any("the text is empty" in each for each in validate_texts(texts))
        profile = tmp_path / "p"
        shutil.copytree(_FIXTURE, profile)
        _write(profile / "templates", given)
        with pytest.raises(ProfileError, match="the text is empty once"):
            deploy(templates_dir=str(profile), templates_texts_dir="")

    def test_by_the_chain_of_languages(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        texts = _write(tmp_path / "set", _telegram(
            {"en": {"body": "<i></i>"}, "ru": {"title": "<b></b>"}},
        ))
        (line,) = _start(deploy, root, texts)
        assert "for a ru recipient" in line
        assert _text("ru", "telegram", "title") is None
        assert _text("en", "telegram", "body") == "<i></i>"

    @pytest.mark.parametrize("given", [
        {"title": "<b></b>", "body": "{x}"}, {"title": "<b></b>", "body": "."},
        {"title": "<b></b>"}, {"body": "<i></i>"},
    ], ids=["a-variable", "a-word", "title-alone", "body-alone"])
    def test_the_pair_with_something_is_taken(
        self, root: Path, tmp_path: Path, deploy: Any, given: dict[str, str],
    ) -> None:
        """N6b. A field alone: the other is the request's."""
        texts = _write(tmp_path / "set", _telegram({"en": given, "ru": given}))
        assert _start(deploy, root, texts) == [] and validate_texts(texts) == ()


_EMOJI = chr(0x1F600)


class TestACharacterInTwoHalves:
    @pytest.mark.parametrize("written", [
        r"\ud83d\ude00", r"\uD83D\U0000DE00", "\\ud83d\\\n      \\ude00",
    ], ids=["json", "two-escapes", "over-an-escaped-line-end"])
    def test_side_by_side_are_the_character(
        self, root: Path, tmp_path: Path, deploy: Any, written: str,
    ) -> None:
        """N7a, N7b."""
        texts = _write(tmp_path / "set", _full())
        (texts / "ru.yaml").write_text(
            f'unit_event:\n  telegram:\n    title: "a {written} b"\n', encoding="utf-8",
        )
        _start(deploy, root, texts)
        assert _text("ru", "telegram", "title") == f"a {_EMOJI} b"

    def test_in_a_key_and_in_the_types(self, tmp_path: Path) -> None:
        """REPEAT: a key written both ways is one key, declared twice."""
        texts = tmp_path / "set"
        texts.mkdir()
        (texts / "en.yaml").write_text(
            't: {email: {"\\ud83d\\ude00": a, "' + _EMOJI + '": b}}\n',
            encoding="utf-8",
        )
        (line,) = validate_texts(texts)
        assert _EMOJI in line and "declared a second time" in line
        profile = tmp_path / "p"
        shutil.copytree(_FIXTURE, profile)
        with (profile / "types.yaml").open("a", encoding="utf-8") as types:
            types.write('\nx-note: "\\ud83d\\ude00"\n')
        assert validate_profile(profile) == ()

    @pytest.mark.parametrize("written", [
        r"\ud83d", r"\ude00", r"\ude00\ud83d", r"\ud83d\ud83d\ude00",
        "\\ud83d\n      \\ude00", r"\ud83d \ude00",
    ], ids=["high", "low", "reversed", "one-too-many", "over-a-line-end", "apart"])
    def test_a_half_alone_is_refused(
        self, root: Path, tmp_path: Path, deploy: Any, written: str,
    ) -> None:
        """N8."""
        texts = _write(tmp_path / "set", _full())
        (texts / "ru.yaml").write_text(
            f'unit_event:\n  telegram:\n    title: "{written}"\n', encoding="utf-8",
        )
        found = _start(deploy, root, texts)
        assert sum("holds half a character" in line for line in found) == 1
        assert _text("ru", "telegram", "title") is None
        assert _text("en", "telegram", "title") is not None
