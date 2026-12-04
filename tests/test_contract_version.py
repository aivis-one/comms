"""K: the version of comms and the contract's account of it -- the
version of pyproject.toml (the one place that holds it; release.yml tags
by it) is the release the contract's LATEST "What changed in X.Y"
describes, and each account names every part of its release's form.

The accounts stay, newest first: a product that comes from an older
release reads every one since (M-5: 4.4's below 4.5's). The latest is
the greatest X.Y by its numbers, not the first by its place -- and the
order is held apart.

Mutations: the version left at the release before (M6, M-5 V1), a part
of the form left out of the account (M7, M-5 V2), an older account
above a newer one (M-5 V3), the latest taken by its place (M-5 V4), an
account of a release this file does not know (M-5 V5) -- each red here.
"""

import re
import tomllib
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
_DOC = (_ROOT / "deploy" / "INTEGRATION.md").read_text(encoding="utf-8")
_HEADING = re.compile(r"^## What changed in (\d+)\.(\d+)$", re.M)

# The parts of each release's form, as its account names them; a new
# release adds its row with its account.
PARTS: dict[str, str] = {
    "4.4": "ABCDEFGH",
    "4.5": "ABCDE",
}


def _version() -> str:
    with (_ROOT / "pyproject.toml").open("rb") as fh:
        version: str = tomllib.load(fh)["project"]["version"]
    return version


def _releases() -> list[tuple[int, int]]:
    """The releases the contract gives an account of, in its order."""
    return [(int(a), int(b)) for a, b in _HEADING.findall(_DOC)]


def _account(release: str) -> str:
    """The section "What changed in <release>"."""
    start = _DOC.index(f"\n## What changed in {release}\n")
    return _DOC[start:_DOC.index("\n## ", start + 1)]


def _latest() -> str:
    major, minor = max(_releases())
    return f"{major}.{minor}"


class TestTheVersion:
    def test_the_version_is_the_release_the_contract_describes(self) -> None:
        version = _version()
        assert re.fullmatch(r"\d+\.\d+\.\d+", version), version
        assert version.rsplit(".", 1)[0] == _latest()

    def test_the_accounts_go_newest_first(self) -> None:
        """The pair of the reader: there are accounts, more than one."""
        releases = _releases()
        assert len(releases) >= 2
        assert releases == sorted(releases, reverse=True)
        assert len(set(releases)) == len(releases)

    def test_every_account_names_every_part(self) -> None:
        """Each account is a bullet per part of its release's form, with
        what a product does to take it -- and its release is one this
        file knows."""
        for major, minor in _releases():
            release = f"{major}.{minor}"
            assert release in PARTS, f"no parts known for {release}"
            parts = re.findall(r"^- \*\*([A-Z])\. ", _account(release), re.M)
            assert parts == list(PARTS[release]), release
