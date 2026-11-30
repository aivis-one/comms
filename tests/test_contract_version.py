"""K: the version of comms and the contract's account of it -- the
version of pyproject.toml (the one place that holds it; release.yml tags
by it) is the release the contract's "What changed in X.Y" describes,
and that account names every part of the release's form.

Mutations: the version left at the release before (M6), a part of the
form left out of the account (M7) -- each red here.
"""

import re
import tomllib
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
_DOC = (_ROOT / "deploy" / "INTEGRATION.md").read_text(encoding="utf-8")


def _version() -> str:
    with (_ROOT / "pyproject.toml").open("rb") as fh:
        version: str = tomllib.load(fh)["project"]["version"]
    return version


def _account() -> tuple[str, str]:
    """(X.Y, its section) of the contract's "What changed in X.Y"."""
    (release,) = re.findall(r"^## What changed in (\d+\.\d+)$", _DOC, re.M)
    start = _DOC.index(f"\n## What changed in {release}\n")
    return release, _DOC[start:_DOC.index("\n## ", start + 1)]


class TestTheVersion:
    def test_the_version_is_the_release_the_contract_describes(self) -> None:
        version = _version()
        assert re.fullmatch(r"\d+\.\d+\.\d+", version), version
        release, _ = _account()
        assert version.rsplit(".", 1)[0] == release

    def test_the_account_names_every_part(self) -> None:
        """The form of 4.4 has parts A to H; each is a bullet of the
        account, with what a product does to take it."""
        _, account = _account()
        parts = re.findall(r"^- \*\*([A-H])\. ", account, re.M)
        assert parts == list("ABCDEFGH")
