"""O-10: the version of comms, from one place -- pyproject.toml's
[project] version (app/core/version.py) -- and named by the contract of
the API (deploy/contract/openapi.json info.version, scripts/openapi.py).

Mutations (one run, each red here):
  Mv1  the application without the version (FastAPI's 0.1.0)
  Mv2  the version a literal, not the file's
"""

from pathlib import Path

import pytest

from app.api.contract import openapi_document
from app.core.version import VERSION, VersionUnreadableError, comms_version
from app.main import OPTION_ROUTERS, app, create_app


def _pyproject(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "pyproject.toml"
    path.write_text(text)
    return path


def test_the_files_version(tmp_path: Path) -> None:
    """Mv2. What the file says, whatever it says."""
    path = _pyproject(tmp_path, '[project]\nname = "x"\nversion = "9.8.7"\n')
    assert comms_version(path) == "9.8.7"


@pytest.mark.parametrize("text", [
    None, '[project]\nname = "x"\n', "[tool]\nx = 1\n", "version = \n",
    "[project]\nversion = 4\n", '[project]\nversion = ""\n',
], ids=["no-file", "no-key", "no-project", "no-toml", "no-string", "empty"])
def test_no_version_no_start(tmp_path: Path, text: str | None) -> None:
    """No file, no key, no TOML: refused, the file named."""
    path = tmp_path / "pyproject.toml"
    if text is not None:
        path.write_text(text)
    with pytest.raises(VersionUnreadableError, match=str(path)):
        comms_version(path)


def test_the_contract_names_it() -> None:
    """Mv1. The application, as the suite's and as scripts/openapi.py
    builds it with every option, says the version the file gives; the
    file's is no FastAPI default."""
    assert comms_version() == VERSION
    assert VERSION != "0.1.0"
    every = frozenset(name for name, _ in OPTION_ROUTERS)
    assert openapi_document(create_app(every))["info"]["version"] == VERSION
    assert app.version == VERSION
