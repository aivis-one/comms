"""D: the set of texts -- TEMPLATES_TEXTS_DIR (app/profile/loader.py,
app/cli.py, primer.yaml `accepts.texts`, .github/workflows/ci.yml).

THE SET: set, the templates are the set's alone -- never merged with the
profile's templates/, and a profile that has templates/ too (an empty one
as well) refuses, naming both; unset, as before; a set that is not there
refuses; findings name TEMPLATES_TEXTS_DIR/<locale>.yaml; the overlay lies
over the set. THE LANGUAGES: with a set every language of LANGUAGES has
every type and channel the set has templates of, or the start refuses
naming each -- and without a set the profile's rule alone holds. VALIDATE:
--texts alone (no profile: types not asked), --profile with --texts, the
profile alone as before, neither a wrong command line. THE LETTER of the
sign-in (A-3) is checked on the templates in effect. THE IMAGE STEP of CI
runs the set's validator as the machine does.

Mutations: the set not read (M1), merged (M2), no refusal of both (M3),
the overlay over templates/ (M4), no coverage, by type only, without the
default (M5), coverage without a set (M6), --texts without the Telegram
or blank check (M7), --texts asking for declared types (M8), --profile
--texts not reading the set (M9), --profile required (M10), the
`accepts.texts` of primer.yaml (M11, its guards), the letter's check on
the base (M12), a missing set skipped (M13) -- each red here.
"""

import copy
import json
import re
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from app import cli
from app.core.config import settings
from app.core.exceptions import ProfileError
from app.profile.loader import (
    FileProfileSource,
    install_profile_from_settings,
    load_profile,
    validate_texts,
)
from app.profile.registry import registry
from tests.test_deploy_hardening import _CI, _image_runs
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
    monkeypatch.setattr(settings, "templates_overlay_dir", "")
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

    def test_the_overlay_lies_over_the_set(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        sheets = _full()
        for tree in sheets.values():
            del tree["unit_presented"]
        texts = _write(tmp_path / "set", sheets)
        good = _write(tmp_path / "overlay", {
            "en": {"unit_event": {"telegram": {"title": "unit-d-overlay"}}},
        })
        assert deploy(
            templates_dir=str(root), templates_texts_dir=str(texts),
            templates_overlay_dir=str(good),
        )
        assert _title() == "unit-d-overlay"
        # A coordinate of the profile's templates/ the set has not: refused.
        bad = _write(tmp_path / "overlay-bad", {
            "en": {"unit_presented": {"telegram": {"title": "x"}}},
        })
        with pytest.raises(ProfileError, match="unit_presented"):
            deploy(templates_overlay_dir=str(bad))


# =============================================================================
# item 2 -- every language of the instance
# =============================================================================


class TestTheLanguages:
    def test_a_language_of_the_instance_the_set_lacks(
        self, root: Path, texts: Path, deploy: Any,
    ) -> None:
        with pytest.raises(ProfileError) as refused:
            deploy(
                templates_dir=str(root), templates_texts_dir=str(texts),
                languages="en,ru,uk",
            )
        findings = refused.value.findings
        assert "TEMPLATES_TEXTS_DIR/uk.yaml: unit_event.telegram is missing" in (
            " ".join(findings)
        )
        assert all(f.startswith("TEMPLATES_TEXTS_DIR/uk.yaml") for f in findings)
        assert len(findings) == 13  # 7 types: 6 with two channels, 1 with one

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
        with pytest.raises(ProfileError) as refused:
            deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert refused.value.findings == (
            "TEMPLATES_TEXTS_DIR/ru.yaml: unit_event.email is missing -- every "
            "language of LANGUAGES has every type and channel the set has "
            "templates of",
        )

    def test_the_default_language_too(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        sheets = _full()
        texts = _write(tmp_path / "ru-only", {"ru": sheets["ru"]})
        with pytest.raises(ProfileError) as refused:
            deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert any(f.startswith("TEMPLATES_TEXTS_DIR/en.yaml") for f in (
            refused.value.findings
        ))

    def test_a_channel_missing_in_the_default_language(
        self, root: Path, tmp_path: Path, deploy: Any,
    ) -> None:
        """The default is one of LANGUAGES like any: a channel it lacks
        is named -- the profile's rule (by type) does not see it."""
        sheets = _full()
        del sheets["en"]["unit_event"]["email"]
        texts = _write(tmp_path / "set", sheets)
        with pytest.raises(ProfileError) as refused:
            deploy(templates_dir=str(root), templates_texts_dir=str(texts))
        assert refused.value.findings == (
            "TEMPLATES_TEXTS_DIR/en.yaml: unit_event.email is missing -- every "
            "language of LANGUAGES has every type and channel the set has "
            "templates of",
        )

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
        # The pair: the same set without the letter's sheets refuses.
        bare = _write(tmp_path / "bare", _full())
        with pytest.raises(ProfileError, match=re.escape("login.email_code")):
            deploy(templates_texts_dir=str(bare))


class TestTheImageStep:
    def test_the_set_is_validated_as_the_machine_does(self) -> None:
        """The command of `accepts.texts`, read from primer.yaml, <dir>
        the copy's path, no network, no capability, nothing of the
        instance but the path -- in the runtime image."""
        step = _CI.split("- name: The image has the comms command", 1)[1]
        step = step.split("\n      - name:", 1)[0]
        assert "['accepts']['texts']['validate']" in step
        (stage, run), = [
            (s, r) for s, r in _image_runs(_CI) if "${texts_validate//<dir>/" in r
        ]
        assert stage == "runtime"
        assert "--network none" in run and "--cap-drop ALL" in run
        assert "-e TEMPLATES_TEXTS_DIR=/primer/data/texts" in run
        assert "tests/fixtures/profile/templates:/primer/data/texts:ro" in run
        assert not re.search(r"-e (?!TEMPLATES_TEXTS_DIR=)", run), run
