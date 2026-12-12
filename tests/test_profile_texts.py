"""D: the set of texts -- TEMPLATES_TEXTS_DIR (app/profile/loader.py,
app/cli.py, primer.yaml `accepts.texts`, .github/workflows/ci.yml).

THE SET: set, the templates are the set's alone -- never merged with the
profile's templates/, and a profile that has templates/ too (an empty one
as well) refuses, naming both; unset, as before; a set that is not there
refuses; findings name TEMPLATES_TEXTS_DIR/<locale>.yaml. THE LANGUAGES:
with a set every language of LANGUAGES has every type and channel the
set has templates of, or the start names each in its log and starts (TX-1)
-- and without a set the profile's rule alone holds. VALIDATE:
--texts alone (no profile: types not asked), --profile with --texts, the
profile alone as before, neither a wrong command line. THE LETTER of the
sign-in (A-3) is checked on the templates in effect. THE START IS
TOLERANT of a set (TX-1, app/profile/loader.py set_at_the_start): a piece
wrong is left out and logged, the profile's templates/ as strict as before.

Mutations: the set not read (M1), merged (M2), no refusal of both (M3),
no coverage, by type only, without the
default (M5), coverage without a set (M6), --texts without the Telegram
or blank check (M7), --texts asking for declared types (M8), --profile
--texts not reading the set (M9), --profile required (M10), the
`accepts.texts` of primer.yaml (M11, its guards), the letter's check on
the base (M12), a missing set skipped (M13) -- each red here.
"""

import copy
import json
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from structlog.testing import capture_logs

from app import cli
from app.core.config import settings
from app.core.exceptions import ProfileError
from app.engine.login_letter import letter_ready
from app.profile.loader import (
    FileProfileSource,
    install_profile_from_settings,
    load_profile,
    validate_texts,
)
from app.profile.registry import registry
from tests.test_login_letter import _SHEETS, _TYPE

_REPO = Path(__file__).resolve().parents[1]
_FIXTURE = _REPO / "tests" / "fixtures" / "profile"
_MARK = "unit-d-set-mark"


def _sheets(directory: Path) -> dict[str, dict[str, Any]]:
    """The sheets of `directory`, each type its own copy: the fixture's
    YAML anchors share one sheet among types, and a test changes one."""
    return {
        path.stem: json.loads(json.dumps(
            yaml.safe_load(path.read_text(encoding="utf-8")),
        ))
        for path in sorted(directory.glob("*.yaml"))
    }


def _write(directory: Path, sheets: dict[str, dict[str, Any]]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    for locale, tree in sheets.items():
        (directory / f"{locale}.yaml").write_text(
            yaml.safe_dump(tree, allow_unicode=True), encoding="utf-8",
        )
    return directory


def _full() -> dict[str, dict[str, Any]]:
    """A set that covers en and ru channel by channel: the fixture's en
    sheets in both -- the fixture's own ru has fewer channels, which the
    profile's rule (by type) allows and a set's (by channel) does not."""
    en = _sheets(_FIXTURE / "templates")["en"]
    return {"en": en, "ru": copy.deepcopy(en)}


@pytest.fixture
def root(tmp_path: Path) -> Path:
    """The fixture profile without its templates/: types.yaml alone."""
    root = tmp_path / "profile"
    root.mkdir()
    shutil.copy(_FIXTURE / "types.yaml", root / "types.yaml")
    return root


@pytest.fixture
def texts(tmp_path: Path) -> Path:
    """The fixture's templates as a set, one text marked."""
    sheets = _full()
    sheets["en"]["unit_event"]["telegram"]["title"] = _MARK
    return _write(tmp_path / "texts", sheets)


@pytest.fixture
def deploy(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    """Settings of a start, for install_profile_from_settings."""
    monkeypatch.setattr(settings, "templates_texts_dir", "")
    monkeypatch.setattr(settings, "languages", "en,ru")
    monkeypatch.setattr(settings, "default_language", "en")
    monkeypatch.setattr(settings, "login_email_enabled", "false")

    def start(**given: str) -> bool:
        for name, value in given.items():
            monkeypatch.setattr(settings, name, value)
        registry.reset()
        return install_profile_from_settings()

    yield start
    registry.reset()


def _gaps(logs: list[dict[str, Any]], level: str = "warning") -> list[str]:
    """The lines the start logged of a set (profile_texts_gap) at `level`."""
    return [
        entry["problem"] for entry in logs
        if entry["event"] == "profile_texts_gap" and entry["log_level"] == level
    ]


def _title(locale: str = "en", type_key: str = "unit_event") -> Any:
    return registry.get_template(locale, type_key, "telegram", "title")


# =============================================================================
# item 1 -- the set
# =============================================================================


class TestTheSet:
    def test_the_set_alone_gives_the_templates(
        self, root: Path, texts: Path, deploy: Any,
    ) -> None:
        assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert _title() == _MARK
        # The pair: without the set the fixture's own text.
        assert deploy(templates_dir=str(_FIXTURE), templates_texts_dir="")
        assert _title() not in (None, _MARK)

    def test_never_merged(self, root: Path, tmp_path: Path, deploy: Any) -> None:
        """A type the set has no sheet of has no template -- the profile's
        templates/ are not there to lend one."""
        sheets = _full()
        for tree in sheets.values():
            del tree["unit_presented"]
        texts = _write(tmp_path / "less", sheets)
        assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert _title(type_key="unit_presented") is None
        assert _title() is not None  # the pair

    @pytest.mark.parametrize("empty", [False, True], ids=["full", "empty"])
    def test_a_profile_with_templates_and_a_set_is_refused(
        self, texts: Path, tmp_path: Path, empty: bool,
    ) -> None:
        root = tmp_path / "both"
        shutil.copytree(_FIXTURE, root)
        if empty:
            shutil.rmtree(root / "templates")
            (root / "templates").mkdir()
        with pytest.raises(ProfileError) as refused:
            load_profile(FileProfileSource(root, texts))
        text = str(refused.value)
        assert "templates/" in text and "TEMPLATES_TEXTS_DIR" in text

    def test_a_set_that_is_not_there_refuses(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        with pytest.raises(ProfileError, match="Check TEMPLATES_TEXTS_DIR"):
            deploy(
                templates_dir=str(root),
                templates_texts_dir=str(tmp_path / "nowhere"),
            )

    def test_a_finding_names_the_set(
        self, root: Path, tmp_path: Path,
    ) -> None:
        sheets = _full()
        sheets["ru"]["unit_event"]["email"]["subject"] = "   "
        texts = _write(tmp_path / "blank", sheets)
        with pytest.raises(ProfileError) as refused:
            load_profile(FileProfileSource(root, texts))
        assert "TEMPLATES_TEXTS_DIR/ru.yaml" in str(refused.value)
        assert "is blank" in str(refused.value)


# =============================================================================
# item 2 -- every language of the instance
# =============================================================================


class TestTheLanguages:
    def test_a_language_of_the_instance_the_set_lacks(
        self, root: Path, texts: Path, deploy: Any,
    ) -> None:
        """TX-1: the start goes, one line of its log per piece missing."""
        with capture_logs() as logs:
            assert deploy(
                templates_dir=str(root), templates_texts_dir=str(texts),
                languages="en,ru,uk",
            )
        found = _gaps(logs)
        assert "TEMPLATES_TEXTS_DIR/uk.yaml: unit_event.telegram is missing" in (
            " ".join(found)
        )
        assert all(f.startswith("TEMPLATES_TEXTS_DIR/uk.yaml") for f in found)
        assert len(found) == 13  # 7 types: 6 with two channels, 1 with one

    def test_without_a_set_as_before(self, deploy: Any) -> None:
        """INERT: the profile's templates/ and a language of LANGUAGES it
        has no texts in -- lawful, as before D."""
        assert deploy(templates_dir=str(_FIXTURE), languages="en,ru,uk")

    def test_a_channel_missing_in_one_language(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """The type is in both languages -- the profile's rule holds --
        but its email is not in ru."""
        sheets = _full()
        del sheets["ru"]["unit_event"]["email"]
        texts = _write(tmp_path / "set", sheets)
        with capture_logs() as logs:
            assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert _gaps(logs) == [
            "TEMPLATES_TEXTS_DIR/ru.yaml: unit_event.email is missing -- every "
            "language of LANGUAGES has every type and channel the set has "
            "templates of",
        ]

    def test_the_default_language_too(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        sheets = _full()
        texts = _write(tmp_path / "ru-only", {"ru": sheets["ru"]})
        with capture_logs() as logs:
            assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        found = _gaps(logs)
        assert found and all(
            f.startswith("TEMPLATES_TEXTS_DIR/en.yaml") for f in found
        )

    def test_a_channel_missing_in_the_default_language(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """The default is one of LANGUAGES like any: a channel it lacks
        is named -- the profile's rule (by type) does not see it."""
        sheets = _full()
        del sheets["en"]["unit_event"]["email"]
        texts = _write(tmp_path / "set", sheets)
        with capture_logs() as logs:
            assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert _gaps(logs) == [
            "TEMPLATES_TEXTS_DIR/en.yaml: unit_event.email is missing -- every "
            "language of LANGUAGES has every type and channel the set has "
            "templates of",
        ]

    def test_the_pair_a_set_that_covers(
        self, root: Path, texts: Path, deploy: Any,
    ) -> None:
        assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))


# =============================================================================
# item 3 -- comms validate
# =============================================================================


def _validate(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str]:
    code = cli.main(["validate", *argv])
    out = capsys.readouterr()
    return code, out.out + out.err


class TestValidate:
    def test_the_set_alone(
        self, capsys: pytest.CaptureFixture[str], texts: Path,
    ) -> None:
        assert _validate(capsys, "--texts", str(texts)) == (
            0, f"comms validate: the set of texts at {texts} is good\n",
        )

    def test_the_set_alone_asks_no_declared_type(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path, root: Path,
    ) -> None:
        sheets = _full()
        for tree in sheets.values():
            tree["unit_never_declared"] = {"email": {"subject": "S", "body": "B"}}
        texts = _write(tmp_path / "set", sheets)
        assert _validate(capsys, "--texts", str(texts))[0] == 0
        code, out = _validate(
            capsys, "--profile", str(root), "--texts", str(texts),
        )
        assert code == 1 and "unit_never_declared" in out
        assert "which types.yaml does not declare" in out

    @pytest.mark.parametrize(("change", "word"), [
        (("unit_event", "telegram", "title", "<b>open"), "telegram.title+body"),
        (("unit_event", "email", "subject", "   "), "is blank"),
        (
            ("unit_event", "email", "subject", "visit https://example.org now"),
            "unit_event.email.subject",
        ),
    ], ids=["telegram", "blank", "domain"])
    def test_the_set_alone_finds(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path,
        change: tuple[str, str, str, str], word: str,
    ) -> None:
        type_key, channel, field, value = change
        sheets = _full()
        sheets["en"][type_key][channel][field] = value
        texts = _write(tmp_path / "set", sheets)
        code, out = _validate(capsys, "--texts", str(texts))
        assert code == 1 and word in out
        assert "TEMPLATES_TEXTS_DIR/en.yaml" in out or "en" in out

    def test_the_set_alone_holds_its_languages(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path,
    ) -> None:
        sheets = _full()
        del sheets["ru"]["unit_event"]
        texts = _write(tmp_path / "set", sheets)
        code, out = _validate(capsys, "--texts", str(texts))
        assert code == 1 and "unit_event has no sheet in ru" in out

    def test_the_set_with_the_profile(
        self, capsys: pytest.CaptureFixture[str], root: Path, texts: Path,
    ) -> None:
        assert _validate(capsys, "--profile", str(root), "--texts", str(texts)) == (
            0,
            f"comms validate: the profile at {root} with the set of texts at "
            f"{texts} is good\n",
        )
        code, out = _validate(
            capsys, "--profile", str(_FIXTURE), "--texts", str(texts),
        )
        assert code == 1 and "TEMPLATES_TEXTS_DIR" in out  # templates/ too

    def test_the_profile_alone_as_before(
        self, capsys: pytest.CaptureFixture[str],
    ) -> None:
        assert _validate(capsys, "--profile", str(_FIXTURE)) == (
            0, f"comms validate: the profile at {_FIXTURE} is good\n",
        )

    def test_a_set_that_is_not_there(
        self, capsys: pytest.CaptureFixture[str], tmp_path: Path,
    ) -> None:
        assert validate_texts(tmp_path / "nowhere") != ()
        code, out = _validate(capsys, "--texts", str(tmp_path / "nowhere"))
        assert code == 1 and "Check TEMPLATES_TEXTS_DIR" in out

    def test_neither_is_a_wrong_command_line(
        self, capsys: pytest.CaptureFixture[str],
    ) -> None:
        with pytest.raises(SystemExit) as stopped:
            cli.main(["validate"])
        assert stopped.value.code == 2
        assert "--profile, --texts or both" in capsys.readouterr().err


# =============================================================================
# item 4 -- the letter of the sign-in on the templates in effect; the image
# =============================================================================


class TestTheLetter:
    def test_the_letters_type_in_the_set_alone(
        self, tmp_path: Path, deploy: Any,
    ) -> None:
        root = tmp_path / "profile"
        root.mkdir()
        (root / "types.yaml").write_text(
            (_FIXTURE / "types.yaml").read_text(encoding="utf-8") + _TYPE,
            encoding="utf-8",
        )
        texts = _write(tmp_path / "texts", _full())
        for locale, sheet in _SHEETS.items():
            path = texts / f"{locale}.yaml"
            path.write_text(
                path.read_text(encoding="utf-8") + sheet, encoding="utf-8",
            )
        assert deploy(
            templates_dir=str(root), templates_texts_dir=str(texts),
            login_email_enabled="true",
        )
        assert letter_ready(None) and letter_ready("ru")
        # The pair: the same set without the letter's sheets starts (TX-1)
        # -- an error in the log, and no sign-in by e-mail in a language
        # whose letter has no text (app/engine/login_letter.py).
        bare = _write(tmp_path / "bare", _full())
        with capture_logs() as logs:
            assert deploy(templates_texts_dir=str(bare))
        (line,) = _gaps(logs, "error")
        assert line.startswith("type login.email_code: no email subject and body in en")
        assert not letter_ready(None) and not letter_ready("ru")


# =============================================================================
# TX-1 -- the start reads a set tolerantly; validate and templates/ strictly
# =============================================================================


def _extra(sheets: dict[str, dict[str, Any]], _texts: Path) -> None:
    for tree in sheets.values():
        tree["brand.unknown"] = {"telegram": {"title": "T", "body": "B"}}


def _blank(sheets: dict[str, dict[str, Any]], _texts: Path) -> None:
    sheets["ru"]["unit_event"]["email"]["subject"] = "   "


def _domain(sheets: dict[str, dict[str, Any]], _texts: Path) -> None:
    sheets["ru"]["unit_event"]["email"]["subject"] = "see t.me/brand"


def _telegram(sheets: dict[str, dict[str, Any]], _texts: Path) -> None:
    sheets["ru"]["unit_event"]["telegram"]["title"] = "<b>open"


def _channel(sheets: dict[str, dict[str, Any]], _texts: Path) -> None:
    sheets["ru"]["unit_event"]["fax"] = {"title": "T"}


def _not_yaml(_sheets: dict[str, dict[str, Any]], texts: Path) -> None:
    (texts / "ru.yaml").write_text("unit_event: [\n", encoding="utf-8")


def _twice(_sheets: dict[str, dict[str, Any]], texts: Path) -> None:
    path = texts / "ru.yaml"
    path.write_text(
        path.read_text(encoding="utf-8")
        + "unit_event:\n  telegram:\n    title: again\n",
        encoding="utf-8",
    )


def _list(_sheets: dict[str, dict[str, Any]], texts: Path) -> None:
    (texts / "ru.yaml").write_text("- unit_event\n", encoding="utf-8")


def _stray(_sheets: dict[str, dict[str, Any]], texts: Path) -> None:
    (texts / "en.yml").write_text("unit_event: {}\n", encoding="utf-8")


def _ru(field: str, channel: str = "email") -> Any:
    return registry.get_template("ru", "unit_event", channel, field)


# (the change, the words of its line, what is left out -- checked on the
# registry the start installed, what stays beside it)
_PIECES = [
    pytest.param(
        _extra, "template for type 'brand.unknown'",
        lambda: registry.get_template("en", "brand.unknown", "telegram", "title")
        is None and _title() is not None,
        id="undeclared-type",
    ),
    pytest.param(
        _blank, "unit_event.email.subject is blank",
        lambda: _ru("subject") is None and _ru("title", "telegram") is not None
        and registry.get_template("en", "unit_event", "email", "subject"),
        id="blank-text",
    ),
    pytest.param(
        _domain, "unit_event.email.subject contains an external domain",
        lambda: _ru("subject") is None and _ru("title", "telegram") is not None
        and registry.get_template("en", "unit_event", "email", "subject"),
        id="domain-literal",
    ),
    pytest.param(
        _telegram, "Telegram would not parse",
        lambda: _ru("title", "telegram") is None
        and _ru("body", "telegram") is None and _ru("subject") is not None
        and _title() is not None,
        id="telegram-markup",
    ),
    pytest.param(
        _channel, "channel key 'fax'",
        lambda: _ru("fax", "fax") is None and _ru("subject") is not None,
        id="unknown-channel",
    ),
    pytest.param(
        _not_yaml, "Invalid YAML",
        lambda: _ru("subject") is None and _ru("title", "telegram") is None
        and _title() is not None,
        id="not-yaml",
    ),
    pytest.param(
        _twice, "is declared a second time",
        lambda: _ru("subject") is None and _ru("title", "telegram") is None
        and _title() is not None,
        id="key-twice",
    ),
    pytest.param(
        _list, "must be a mapping",
        lambda: _ru("subject") is None and _ru("title", "telegram") is None
        and _title() is not None,
        id="not-a-mapping",
    ),
    pytest.param(
        _stray, "en.yml: is not a templates file",
        lambda: _title() is not None and _ru("subject") is not None,
        id="stray-entry",
    ),
]


class TestTheStartIsTolerant:
    @pytest.mark.parametrize(("change", "words", "left_out"), _PIECES)
    def test_a_piece_wrong_is_left_out_and_logged(
        self, root: Path, tmp_path: Path, deploy: Any,
        change: Any, words: str, left_out: Any,
    ) -> None:
        """Items 1-3: the start goes; the piece is left out -- the rest of
        the set installed --, its problem a line of the log; and `comms
        validate` refuses the same set with the same line (item 4)."""
        sheets = _full()
        texts = tmp_path / "set"
        _write(texts, sheets)
        change(sheets, texts)
        if change in (_extra, _blank, _domain, _telegram, _channel):
            _write(texts, sheets)
        with capture_logs() as logs:
            assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        found = [line for line in _gaps(logs) if words in line]
        assert found, _gaps(logs)
        assert left_out()
        with pytest.raises(ProfileError) as refused:
            load_profile(FileProfileSource(root, texts))
        assert set(found) <= set(refused.value.findings)

    def test_validate_says_the_same_and_exits_1(
        self, root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Item 4: `--texts` and `--profile --texts` on a set the start
        takes -- every problem, exit 1, as before."""
        sheets = _full()
        _extra(sheets, tmp_path)
        _blank(sheets, tmp_path)
        texts = _write(tmp_path / "set", sheets)
        code, out = _validate(capsys, "--texts", str(texts))
        assert code == 1 and "unit_event.email.subject is blank" in out
        assert "brand.unknown" not in out  # no profile: types not asked
        code, out = _validate(
            capsys, "--profile", str(root), "--texts", str(texts),
            "--languages", "en,ru,uk",
        )
        assert code == 1
        assert "template for type 'brand.unknown'" in out
        assert "unit_event.email.subject is blank" in out

    def test_the_frame_wrong_its_html_goes_with_it(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """R8: the frame left out, an `html` field leans on nothing -- left
        out too, on the next pass; the letter goes as text."""
        sheets = _full()
        sheets["en"]["unit_event"]["email"]["html"] = "<p>{body}</p>"
        texts = _write(tmp_path / "set", sheets)
        (texts / "email_frame.html").write_text(
            "<div>{content}{content}</div>", encoding="utf-8",
        )
        with capture_logs() as logs:
            assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        found = _gaps(logs)
        assert any("holds {content} 2 times" in line for line in found)
        assert any("unit_event.email.html needs the frame" in line for line in found)
        assert registry.email_frame() is None
        assert registry.get_template("en", "unit_event", "email", "html") is None
        assert registry.get_template("en", "unit_event", "email", "subject")

    def test_nothing_wrong_nothing_said(
        self, root: Path, texts: Path, deploy: Any,
    ) -> None:
        """The pair: a set that covers LANGUAGES -- no line."""
        with capture_logs() as logs:
            assert deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert _gaps(logs) == [] and _gaps(logs, "error") == []

    def test_the_profiles_templates_stay_strict(
        self, deploy: Any, tmp_path: Path,
    ) -> None:
        """Item 5: the profile's templates/ with a sheet of a type it does
        not declare -- the start refuses, as before."""
        root = tmp_path / "profile"
        shutil.copytree(_FIXTURE, root)
        path = root / "templates" / "en.yaml"
        path.write_text(
            path.read_text(encoding="utf-8")
            + "\nbrand.unknown:\n  telegram:\n    title: T\n",
            encoding="utf-8",
        )
        with pytest.raises(ProfileError) as refused:
            deploy(templates_dir=str(root))
        assert any(
            "template for type 'brand.unknown'" in finding
            for finding in refused.value.findings
        )

    def test_a_set_not_there_and_both_still_refuse(
        self, root: Path, texts: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """R1, R2 stay refusals: a set that is not there (the deploy's
        error), templates/ beside a set (the product's code)."""
        with pytest.raises(ProfileError, match="Check TEMPLATES_TEXTS_DIR"):
            deploy(
                templates_dir=str(root),
                templates_texts_dir=str(tmp_path / "nowhere"),
            )
        (root / "templates").mkdir()
        with pytest.raises(ProfileError, match="TEMPLATES_TEXTS_DIR is set"):
            deploy(templates_dir=str(root), templates_texts_dir=str(texts))
