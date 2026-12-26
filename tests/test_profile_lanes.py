"""RS1: the places of the lanes, declared by the profile (types.yaml `lanes`,
app/profile/loader.py _parse_lanes, _check_lane_bounds).

Past a bound -- the calls to models a worker makes, the connections its lanes
have, the audio bodies it holds -- the profile is refused at the start and by
`comms validate` alike, naming the lane, the number, the bound and the types
in the way; nothing is cut down. A profile without the section has comms' own
numbers.

Mutations (one run, each red here): M4 the bounds not checked -- the models',
the sessions', the audio's, each.
"""

import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml

from app import worker
from app.core.config import settings
from app.core.exceptions import ProfileError
from app.core.lanes import LANE_CONCURRENCY, LANE_JOBS, Lane
from app.engine import service
from app.engine.processor import LaneJobs
from app.profile.loader import (
    MAX_LANE_AUDIO_BYTES,
    MAX_LANE_SESSIONS,
    MAX_MODEL_JOBS,
    FileProfileSource,
    install_profile,
    load_profile,
    validate_profile,
)
from app.profile.registry import registry

_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "profile"
_MIB = 1024 * 1024


def _model(lane: str, audio: int | None = None) -> dict[str, Any]:
    record: dict[str, Any] = {"channels": ["llm"], "llm_sets": ["s"], "lane": lane}
    return record if audio is None else {**record, "max_audio_bytes": audio}


def _letter(lane: str) -> dict[str, Any]:
    return {"category": "messages", "lane": lane}


def _profile(root: Path, lanes: Any, **types: dict[str, Any]) -> Path:
    """The fixture profile with the types given and the section `lanes`."""
    shutil.copytree(_FIXTURE, root)
    doc = yaml.safe_load((root / "types.yaml").read_text(encoding="utf-8"))
    doc["types"].update(types)
    if lanes is not ...:
        doc["lanes"] = lanes
    (root / "types.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    return root


def _start(root: Path) -> None:
    registry.reset()
    install_profile(load_profile(FileProfileSource(root)))


def _refusal(root: Path) -> list[str]:
    """The lines that refuse it -- the start's and the validation's, one."""
    with pytest.raises(ProfileError) as refused:
        load_profile(FileProfileSource(root))
    assert validate_profile(root) == refused.value.findings
    return list(refused.value.findings)


def _numbers() -> dict[Lane, tuple[int, int]]:
    return {
        lane: (service.lane_jobs(lane), service.lane_concurrency(lane))
        for lane in Lane
    }


_OWN = {lane: (LANE_JOBS[lane], LANE_CONCURRENCY[lane]) for lane in Lane}


@pytest.mark.parametrize("lanes", [..., None, {}], ids=["none", "null", "empty"])
def test_without_a_number_comms_own(tmp_path: Path, lanes: Any) -> None:
    root = _profile(tmp_path / "p", lanes, ask=_model("critical"))
    assert validate_profile(root) == ()
    _start(root)
    assert _numbers() == _OWN == {
        Lane.INTERACTIVE: (2, 2), Lane.CRITICAL: (2, 2),
        Lane.NORMAL: (4, 20), Lane.BULK: (1, 1),
    }
    assert service.lane_batch(Lane.CRITICAL) == (
        settings.notification_lane_critical_batch_size
    )


async def test_forty_for_a_lane_of_models(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lane named has its forty -- the places, the slots, the batch, the
    worker's line of its start --, the others comms' own."""
    root = _profile(tmp_path / "p", {"critical": {"jobs": 40}}, ask=_model("critical"))
    assert validate_profile(root) == ()
    _start(root)
    assert _numbers() == {**_OWN, Lane.CRITICAL: (40, 40)}
    jobs = LaneJobs(Lane.CRITICAL, None)  # type: ignore[arg-type]
    assert (jobs.places._value, jobs.slots._value) == (40, 40)
    assert (jobs.sessions._value, jobs.answers._value) == _OWN[Lane.CRITICAL]

    async def idle(*args: Any, **kwargs: Any) -> None:
        return None

    said: dict[str, Any] = {}
    monkeypatch.setattr(worker, "_poll_loop", idle)
    monkeypatch.setattr(worker, "listen_for_wakes", idle)
    monkeypatch.setattr(
        worker.logger, "info",
        lambda event, **fields: said.setdefault(event, fields),
    )
    await worker.run_worker_loop()
    budget = said["notification_worker_started"]["lane_budgets"]["critical"]
    assert (budget["jobs"], budget["concurrency"], budget["batch_size"]) == (
        40, 40, 40,
    )


@pytest.mark.parametrize(("given", "has"), [
    ({"jobs": 3}, (3, 20)), ({"jobs": 3, "concurrency": 5}, (3, 5)),
    ({"jobs": 1, "concurrency": 1}, (1, 1)),
])
def test_the_calls_at_once(
    tmp_path: Path, given: dict[str, int], has: tuple[int, int],
) -> None:
    """Not declared: the greater of the places and comms' own."""
    _start(_profile(tmp_path / "p", {"normal": given}))
    assert _numbers()[Lane.NORMAL] == has


def test_the_most_calls_to_models(tmp_path: Path) -> None:
    """M4. At the bound taken; past it refused, over the lanes together, one
    not named counted by comms' own number."""
    types = {"a": _model("critical", 1), "b": _model("bulk", 1)}
    own = LANE_JOBS[Lane.BULK]
    _start(_profile(
        tmp_path / "at", {"critical": {"jobs": MAX_MODEL_JOBS - own}}, **types,
    ))
    (line,) = _refusal(_profile(
        tmp_path / "past", {"critical": {"jobs": MAX_MODEL_JOBS}}, **types,
    ))
    for said in (
        "lanes.critical", f"jobs {MAX_MODEL_JOBS}", "critical, bulk",
        f"{MAX_MODEL_JOBS + own} calls", f"at most {MAX_MODEL_JOBS}",
    ):
        assert said in line, line


def test_a_type_for_people_in_the_lane(tmp_path: Path) -> None:
    """M4. The lane of the models has a letter: refused, the letter named;
    without it, taken."""
    lanes = {"critical": {"jobs": 40}}
    (line,) = _refusal(_profile(
        tmp_path / "p", lanes, ask=_model("critical"), pay=_letter("critical"),
    ))
    for said in (
        "lanes.critical", "jobs 40, concurrency 40", "(pay)",
        f"of the {MAX_LANE_SESSIONS}", "a lane without types for people",
    ):
        assert said in line, line
    assert validate_profile(
        _profile(tmp_path / "pair", lanes, ask=_model("critical")),
    ) == ()


def test_a_lane_grows_by_what_another_gives(tmp_path: Path) -> None:
    """M4. comms' own numbers use every session there is: one more place is
    refused, and taken when `normal` gives two calls away -- a lane of models
    alone beside them counted by comms' own numbers, whatever it has."""
    assert sum(sum(pair) for pair in _OWN.values()) == MAX_LANE_SESSIONS
    more = {"interactive": {"jobs": 3, "concurrency": 3}}
    (line,) = _refusal(_profile(tmp_path / "past", more, x=_letter("interactive")))
    assert "lanes.interactive" in line and f"{MAX_LANE_SESSIONS + 2} of" in line
    _start(_profile(
        tmp_path / "at",
        {
            **more, "normal": {"jobs": 4, "concurrency": 18},
            "critical": {"jobs": 40},
        },
        x=_letter("interactive"), ask=_model("critical"),
    ))
    assert _numbers()[Lane.INTERACTIVE] == (3, 3)
    (empty,) = _refusal(_profile(tmp_path / "empty", {"bulk": {"jobs": 9}}))
    assert "a lane with no type of a model" in empty


def test_the_audio_a_worker_holds(tmp_path: Path) -> None:
    """M4. Places times the largest body of the lane's types: 40 of the
    default 2 MiB taken, 40 of 20 MiB refused; at the bound taken."""
    forty = {"critical": {"jobs": 40}}
    _start(_profile(tmp_path / "default", forty, ask=_model("critical")))
    (line,) = _refusal(_profile(
        tmp_path / "large", forty, ask=_model("critical"),
        voice=_model("critical", 20 * _MIB),
    ))
    for said in (
        "lanes.critical", "jobs 40", "max_audio_bytes", str(800 * _MIB),
        str(MAX_LANE_AUDIO_BYTES),
    ):
        assert said in line, line
    each = MAX_LANE_AUDIO_BYTES // 16
    lanes = {"critical": {"jobs": 16}}
    _start(_profile(tmp_path / "at", lanes, ask=_model("critical", each)))
    past = _model("critical", each + 1)
    assert _refusal(_profile(tmp_path / "past", lanes, ask=past))


@pytest.mark.parametrize(("lanes", "says"), [
    ([1], "must be a mapping"),
    ({"urgent": {"jobs": 1}}, "'urgent' is not a lane"),
    ({7: {"jobs": 1}}, "7 is not a lane"),
    ({"bulk": 40}, "lanes.bulk must be a mapping"),
    ({"bulk": None}, "lanes.bulk must be a mapping"),
    ({"bulk": {}}, "no `jobs`"),
    ({"bulk": {"concurrency": 1}}, "no `jobs`"),
    ({"bulk": {"jobs": 1, "places": 2}}, "unknown field 'places'"),
    ({"bulk": {"jobs": 0}}, "lanes.bulk.jobs: found 0"),
    ({"bulk": {"jobs": 65}}, "from 1 to 64"),
    ({"bulk": {"jobs": True}}, "lanes.bulk.jobs"),
    ({"bulk": {"jobs": 1.5}}, "lanes.bulk.jobs"),
    ({"bulk": {"jobs": "2"}}, "lanes.bulk.jobs"),
    ({"bulk": {"jobs": 1, "concurrency": None}}, "lanes.bulk.concurrency"),
    ({"bulk": {"jobs": 2, "concurrency": 1}}, "concurrency 1 is less than jobs 2"),
])
def test_a_broken_form_is_refused(tmp_path: Path, lanes: Any, says: str) -> None:
    (line,) = _refusal(_profile(tmp_path / "p", lanes))
    assert line.startswith("types.yaml") and says in line, line
