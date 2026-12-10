# =============================================================================
# COMMS Service -- the version of comms, from one place (O-10)
# =============================================================================
#
# THE VERSION IS pyproject.toml's `[project] version` -- the one the
# release tags (.github/workflows/release.yml: v<version>) -- and nothing
# else: no copy in the code. comms is not installed as a package in its
# image (the Dockerfile installs requirements.lock alone), so the version
# is read from the file, which the image copies beside the code (/app);
# the certification of the company's code deletes .md files, comments and
# docstrings, not this file. No file, no key, or a file that is no TOML --
# the import refuses, naming the file and the key: a process that cannot
# say its version does not start.
#
# Where comms names it: the contract of its API (app/main.py ->
# deploy/contract/openapi.json `info.version`). comms-auth, the internet's
# address, names no version (app/auth.py).
# =============================================================================

import tomllib
from pathlib import Path

PYPROJECT = Path(__file__).resolve().parents[2] / "pyproject.toml"


class VersionUnreadableError(Exception):
    """pyproject.toml gives no `[project] version`."""


def comms_version(path: Path = PYPROJECT) -> str:
    """The `[project] version` of the pyproject.toml at `path`."""
    try:
        with path.open("rb") as source:
            project = tomllib.load(source)["project"]
        version = project["version"]
    except (OSError, tomllib.TOMLDecodeError, KeyError, TypeError) as failed:
        raise VersionUnreadableError(
            f"comms: no version -- {path} gives no [project] version "
            f"({type(failed).__name__})"
        ) from None
    if not isinstance(version, str) or not version:
        raise VersionUnreadableError(
            f"comms: no version -- [project] version of {path} is no string"
        )
    return version


VERSION = comms_version()
