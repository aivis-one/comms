# =============================================================================
# COMMS Service -- what the delivery promises outside the code
# =============================================================================
#
# Facts that live in files nobody imports -- the dependency lock, the
# stream names of the seams -- and that an integrator or an
# on-call engineer reads before they ever read a module. Each of them is a
# claim made in one place and consumed in another, which is the shape that
# rots silently: nothing fails when they drift, the failure arrives later
# and somewhere else.
# =============================================================================

import json
import re
from pathlib import Path
from typing import Any

import pytest

from app.api.prefs import PeriodIn, PreferencesPatch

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


# -----------------------------------------------------------------------------
# The preferences contract: one full copy, held to the code
# -----------------------------------------------------------------------------


_DOC = (_ROOT / "deploy" / "INTEGRATION.md").read_text(encoding="utf-8")
_PREFS_SOURCE = (_ROOT / "app" / "api" / "prefs.py").read_text(encoding="utf-8")

# The 1.x schedule, in every form it was written: one quiet window as an
# object {from, to, days} whose `days` were the days it STARTED on,
# crossing midnight when from > to, with all three fields required.
_REMOVED_MODEL_FORMS = (
    '"days"', "`days`", "START", "overnight", "from > to",
    "all three fields", "{from, to, days}", "FROZEN",
)


def _preferences_section() -> str:
    start = _DOC.index("## 6. Preferences")
    return _DOC[start:_DOC.index("\n## ", start + 1)]


def _json_examples() -> list[dict[str, Any]]:
    blocks = re.findall(r"```json\n(.*?)\n```", _preferences_section(), re.S)
    return [json.loads(block) for block in blocks]


def _prefs_header() -> str:
    """The leading comment block of app/api/prefs.py."""
    lines = []
    for line in _PREFS_SOURCE.splitlines():
        if not line.startswith("#"):
            break
        lines.append(line)
    return "\n".join(lines)


def _period_fields() -> set[str]:
    return {
        field.alias or name for name, field in PeriodIn.model_fields.items()
    }


class TestThePreferencesContract:
    """The contract of the settings screen lives in ONE full copy --
    deploy/INTEGRATION.md, "6. Preferences" -- and the header of
    app/api/prefs.py points at it. Before 3.0.0 the header was the only
    copy, and it described the 1.x schedule (one quiet window, `days` as
    start days, crossing midnight) years after the code had turned it
    into a list of ALLOWED periods: a connector written from it would
    have stored the opposite of the person's choice."""

    def test_the_get_example_has_the_keys_get_returns(self) -> None:
        """`channels` since G1, the outside channels a person may switch
        off."""
        get_example, _ = _json_examples()
        assert set(get_example) == {
            "categories", "channels", "schedule", "timezone",
        }

    async def test_the_get_example_matches_a_real_answer(
        self, client: Any, db_session: Any,
    ) -> None:
        """What GET REALLY returns -- the facade's own keys and the
        period's own keys -- is what the document shows."""
        from tests.helpers import create_recipient

        recipient = await create_recipient(db_session)
        await db_session.commit()
        get_example, _ = _json_examples()
        url = f"/api/v1/recipients/{recipient.id}/preferences"
        written = await client.patch(
            url, json={"schedule": get_example["schedule"]},
        )
        assert written.status_code == 200, written.text
        answer = (await client.get(url)).json()
        assert set(answer) == set(get_example)
        assert answer["schedule"], "the pair: a schedule was really stored"
        for period in answer["schedule"]:
            assert set(period) == set(get_example["schedule"][0])

    def test_the_patch_example_has_the_writable_parts(self) -> None:
        _, patch_example = _json_examples()
        assert set(patch_example) == set(PreferencesPatch.model_fields)

    def test_a_period_has_the_fields_the_model_takes(self) -> None:
        get_example, patch_example = _json_examples()
        for period in [*get_example["schedule"], *patch_example["schedule"]]:
            assert set(period) == _period_fields()
        table = re.findall(r"^\| `(\w+)` \|", _preferences_section(), re.M)
        assert set(table) == _period_fields()

    @pytest.mark.parametrize("form", _REMOVED_MODEL_FORMS)
    def test_the_removed_model_is_gone(self, form: str) -> None:
        assert form not in _preferences_section(), form
        assert form not in _prefs_header(), form

    def test_the_new_model_is_there(self) -> None:
        """The pair: the section describes the list of allowed periods,
        and the header points at the section instead of copying it."""
        section = _preferences_section()
        assert "list of ALLOWED periods" in section
        assert '"day"' in section
        assert "6. Preferences" in _prefs_header()
        assert "GET /api" not in _prefs_header()
