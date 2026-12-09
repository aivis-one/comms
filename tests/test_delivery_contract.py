# =============================================================================
# COMMS Service -- what the delivery promises outside the code
# =============================================================================
#
# Facts that live in files nobody imports -- the dependency lock -- and
# that an on-call engineer reads before they ever read a module. Each of
# them is a
# claim made in one place and consumed in another, which is the shape that
# rots silently: nothing fails when they drift, the failure arrives later
# and somewhere else.
# =============================================================================

import re
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parent.parent
# THE TWO LOCKS (W1-1): the runtime's, `dependencies` only, and the dev
# one, `dependencies` + `dev` -- what each is for and how both are made is
# written once, in pyproject.toml above [project.optional-dependencies].
_RUNTIME_LOCK = "requirements.lock"
_DEV_LOCK = "requirements-dev.lock"
_LOCKS = {
    name: (_ROOT / name).read_text() for name in (_RUNTIME_LOCK, _DEV_LOCK)
}


_STANZA = re.compile(
    r"^(?P<name>[A-Za-z0-9_.\-]+)==(?P<version>[^\s\\;]+)"
    r"(?P<hashes>(?:[ \t]*\\\n[ \t]+--hash=sha256:[0-9a-f]{64})*)",
    re.M,
)


def _stanzas(text: str) -> dict[str, tuple[str, frozenset[str]]]:
    """name -> (version, its hashes), one entry per pinned package. A name
    pinned twice is refused, not read as its last stanza: a hand edit can
    leave two, and a dict would keep one of them silently."""
    found: dict[str, tuple[str, frozenset[str]]] = {}
    for match in _STANZA.finditer(text):
        name = match["name"].lower().replace("_", "-")
        assert name not in found, f"{name} is pinned twice"
        found[name] = (
            match["version"],
            frozenset(re.findall(r"sha256:([0-9a-f]{64})", match["hashes"])),
        )
    return found


def _disagreeing(
    runtime: dict[str, tuple[str, frozenset[str]]],
    dev: dict[str, tuple[str, frozenset[str]]],
) -> list[str]:
    """The packages of the runtime lock the dev lock pins otherwise -- by
    version or by artifact -- or does not pin at all."""
    return sorted(name for name, pin in runtime.items() if dev.get(name) != pin)


class TestTheTwoLocksAreOneResolution:
    """W1-1: two files, one resolution. The runtime lock is resolved
    under the dev lock as a constraint, so a package both carry is one
    release and one set of artifacts -- what the suite ran against in the
    test stage is what the runtime image installs. Held here, because a
    file regenerated alone, or edited by hand, still installs."""

    def test_the_shared_packages_are_pinned_alike(self) -> None:
        runtime = _stanzas(_LOCKS[_RUNTIME_LOCK])
        dev = _stanzas(_LOCKS[_DEV_LOCK])
        # The pair: both read, the runtime's packages a part of the dev
        # lock's, and the dev lock larger by the tools.
        assert len(runtime) > 30, len(runtime)
        assert runtime.keys() < dev.keys()
        assert _disagreeing(runtime, dev) == []

    def test_the_guard_sees_a_drift(self) -> None:
        dev = _stanzas(_LOCKS[_DEV_LOCK])
        version, hashes = dev["fastapi"]
        moved = {"fastapi": ("0.0.1", hashes)}
        other = {"fastapi": (version, frozenset({"0" * 64}))}
        assert _disagreeing(moved, dev) == ["fastapi"]
        assert _disagreeing(other, dev) == ["fastapi"]
        assert _disagreeing({"fastapi": dev["fastapi"]}, dev) == []

    def test_a_package_pinned_twice_is_refused(self) -> None:
        stanza = "a==1.0 \\\n    --hash=sha256:" + "1" * 64 + "\n"
        with pytest.raises(AssertionError, match="pinned twice"):
            _stanzas(stanza + stanza)
        assert _stanzas(stanza) == {"a": ("1.0", frozenset({"1" * 64}))}
