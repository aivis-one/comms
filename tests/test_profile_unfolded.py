"""R-3: a file of the profile is measured with its aliases unfolded
(app/profile/loader.py MAX_EXPANDED_NODES, _unfolded_problem).

THE BOMB of the review (ten anchors, each ten aliases of the one before:
a few hundred bytes, 10**10 nodes unfolded) is refused naming its file,
at once -- in types.yaml, a sheet of templates/, a set of texts, an
overlay, and by `comms validate` alike. An alias inside the node it
names is refused too. THE EDGE: the bound itself taken, one more
refused. THE LAWFUL ANCHOR: the fixture shares a sheet between types --
it loads, both types read the one sheet. Each test of a bomb runs in a
process of its own with a timeout: a mutation that hangs fails it there,
never hangs the suite.

Mutations: no pass (M1), the pass without its memory (M2), each node
counted once (M3), no cycle seen (M4), the pass on types.yaml alone
(M5), the bound taken as a refusal (M6), a bound below the fixture
(M7) -- each red here.
"""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from app.profile import loader
from app.profile.loader import (
    MAX_EXPANDED_NODES,
    FileProfileSource,
    load_profile,
)
from app.profile.registry import registry

_REPO = Path(__file__).resolve().parents[1]
_FIXTURE = _REPO / "tests" / "fixtures" / "profile"
_TIMEOUT = 20.0  # seconds; the refusal itself takes milliseconds


def _bomb() -> str:
    """The review's file: ten anchors, each ten aliases of the one before."""
    lines = ["x-a0: &a0 [" + ", ".join(["a"] * 10) + "]"]
    for level in range(1, 10):
        aliases = ", ".join([f"*a{level - 1}"] * 10)
        lines.append(f"x-a{level}: &a{level} [{aliases}]")
    return "\n".join(lines) + "\n"


def _profile(tmp_path: Path) -> Path:
    root = tmp_path / "profile"
    shutil.copytree(_FIXTURE, root)
    return root


def _in_a_process(code: str) -> subprocess.CompletedProcess[str]:
    """`code` in a python of its own, killed at _TIMEOUT: a hang is a
    failure here, never the suite's."""
    try:
        return subprocess.run(
            [sys.executable, "-c", code], cwd=_REPO, capture_output=True,
            text=True, timeout=_TIMEOUT, check=False,
        )
    except subprocess.TimeoutExpired:
        pytest.fail(f"hung past {_TIMEOUT} s: the bomb was walked")


_LOAD = """
from pathlib import Path
from app.core.exceptions import ProfileError
from app.profile.loader import FileProfileSource, load_profile, load_overlay
from app.profile.loader import FileOverlaySource
texts = {texts!r}
overlay = {overlay!r}
try:
    profile = load_profile(FileProfileSource(
        Path({root!r}), Path(texts) if texts else None,
    ))
    if overlay:
        load_overlay(FileOverlaySource(Path(overlay)), profile)
except ProfileError as refused:
    print("REFUSED", refused)
else:
    print("LOADED")
"""


def _load(root: Path, texts: Path | None = None, overlay: Path | None = None) -> str:
    done = _in_a_process(_LOAD.format(
        root=str(root), texts=str(texts) if texts else "",
        overlay=str(overlay) if overlay else "",
    ))
    assert done.returncode == 0, done.stderr
    return done.stdout


class TestTheBomb:
    def test_in_types_yaml(self, tmp_path: Path) -> None:
        root = _profile(tmp_path)
        types = root / "types.yaml"
        types.write_text(types.read_text(encoding="utf-8") + _bomb(), encoding="utf-8")
        out = _load(root)
        assert out.startswith("REFUSED"), out
        assert "types.yaml" in out
        assert f"more than {MAX_EXPANDED_NODES} nodes" in out

    def test_in_a_sheet_of_templates(self, tmp_path: Path) -> None:
        root = _profile(tmp_path)
        sheet = root / "templates" / "ru.yaml"
        sheet.write_text(sheet.read_text(encoding="utf-8") + _bomb(), encoding="utf-8")
        out = _load(root)
        assert out.startswith("REFUSED") and "ru.yaml" in out, out
        assert f"more than {MAX_EXPANDED_NODES} nodes" in out

    def test_in_a_set_of_texts(self, tmp_path: Path) -> None:
        root = _profile(tmp_path)
        texts = tmp_path / "texts"
        shutil.move(str(root / "templates"), str(texts))
        sheet = texts / "en.yaml"
        sheet.write_text(sheet.read_text(encoding="utf-8") + _bomb(), encoding="utf-8")
        out = _load(root, texts=texts)
        assert out.startswith("REFUSED") and "en.yaml" in out, out
        assert f"more than {MAX_EXPANDED_NODES} nodes" in out

    def test_in_an_overlay(self, tmp_path: Path) -> None:
        root = _profile(tmp_path)
        overlay = tmp_path / "overlay"
        overlay.mkdir()
        (overlay / "en.yaml").write_text(_bomb(), encoding="utf-8")
        out = _load(root, overlay=overlay)
        assert out.startswith("REFUSED") and "en.yaml" in out, out
        assert f"more than {MAX_EXPANDED_NODES} nodes" in out

    @pytest.mark.parametrize("kind", ["profile", "texts"])
    def test_validate_names_it(self, tmp_path: Path, kind: str) -> None:
        root = _profile(tmp_path)
        sheet = root / "templates" / "en.yaml"
        sheet.write_text(sheet.read_text(encoding="utf-8") + _bomb(), encoding="utf-8")
        target = str(root) if kind == "profile" else str(root / "templates")
        done = _in_a_process(
            "from app.cli import main; "
            f"raise SystemExit(main(['validate', '--{kind}', {target!r}]))",
        )
        assert done.returncode == 1, done.stdout + done.stderr
        assert f"more than {MAX_EXPANDED_NODES} nodes" in done.stderr
        assert "en.yaml" in done.stderr


class TestTheCycle:
    def test_an_alias_inside_its_node(self, tmp_path: Path) -> None:
        root = _profile(tmp_path)
        types = root / "types.yaml"
        types.write_text(
            types.read_text(encoding="utf-8") + "x-loop: &loop [1, *loop]\n",
            encoding="utf-8",
        )
        out = _load(root)
        assert out.startswith("REFUSED") and "types.yaml" in out, out
        assert "names the node it is inside" in out


class TestTheEdge:
    def test_the_bound_taken_one_more_refused(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """[1, 2, 3] is four nodes; an alias of it twice is nine."""
        node = yaml.compose("a: &x [1, 2, 3]\nb: *x\n")
        # mapping 1 + key a 1 + list 4 + key b 1 + the alias unfolded 4
        monkeypatch.setattr(loader, "MAX_EXPANDED_NODES", 11)
        assert loader._unfolded_problem(node) is None
        monkeypatch.setattr(loader, "MAX_EXPANDED_NODES", 10)
        assert loader._unfolded_problem(node) is not None


class TestTheLawfulAnchor:
    def test_the_fixture_shares_one_sheet(self) -> None:
        """The fixture's sheets name one anchor for several types
        (templates/en.yaml): it loads, and both types read the sheet."""
        profile = load_profile(FileProfileSource(_FIXTURE))
        en = profile.templates["en"]
        assert en["unit_event_in_app"] == en["unit_event_email"]
        assert registry is not None  # the pair: the loader is the start's

    def test_far_below_the_bound(self) -> None:
        """Measured 30.11 on the products' comms-profile/ (velo test
        @44083fb: templates/en.yaml 503 nodes; aivis @b6cad39: types.yaml
        211): the bound stands two orders above."""
        assert MAX_EXPANDED_NODES >= 100 * 503
        for path in sorted(_FIXTURE.rglob("*.yaml")):
            node = yaml.compose(path.read_text(encoding="utf-8"))
            assert loader._unfolded_problem(node) is None, path
