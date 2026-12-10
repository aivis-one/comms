# =============================================================================
# CT-3 -- the loader stops at every bound of the profile contract
# =============================================================================
#
# deploy/contract/profile.schema.json is the one place the profile's
# record, sets, bounds and defaults are written; the loader reads them
# from it at import (app/core/profile_contract.py). This file holds the
# BEHAVIOUR, by going over the file itself -- a profile is built, loaded
# as the start loads it, and is taken or refused:
#
#   1 every bound of the type record -- a number, a length, a count, a
#     duration's ceiling in each unit -- and the type key's: a value AT
#     the bound is taken, one PAST it refused naming the field
#     (TestEveryBoundOfTheRecord);
#   2 every field of the record, every value of each closed set, every
#     channel, every key of the files' closed forms is taken, and one
#     outside is refused naming it; the llm kind's fields where the file
#     puts them (TestTheClosedSets);
#   3 the sets and bounds of the sheets, the frame of a letter, the
#     section `oauth` and the page (TestTheTextsAndTheFrames);
#   4 a type that declares nothing gets the file's defaults (TestTheDefaults);
#   5 a contract that cannot be read refuses the start, and so does one
#     with a value or a field comms has no code for (TestTheStart).
#
# The cases are the file's: a bound or a value added to it is a case
# here, and one with no way to build its value fails its own case by name.
#
# MUTATIONS these tests were written against (each turns one red):
#   M1 a field removed from the type record in the file -> a profile
#      declaring it refused naming it (the fixture profile at the suite's
#      start; TestTheClosedSets) -- a field the code looks up there is a
#      refused start instead (KeyError at the import)
#   M2 `bulk` removed from `lane` in the file -> a profile with it refused
#      (TestTheClosedSets.test_every_value_comms_has_behaviour_for_is_offered)
#   M3 a literal in the code that differs from the file's number or set
#      (max_body_chars <= 4999, 99 999 nodes, a spec width of 4095, a
#      category of 49, the attempts 1..99, `form` not forbidden, `u` not a
#      Telegram tag, the page's names) -> the case of that bound or value
#   M4 the contract file broken -> the import of app (TestTheStart holds
#      the reader)
#   M5 a literal default in the loader (lane bulk, max_audio_bytes 1024)
#      -> TestTheDefaults
#   M6 `urgent` added to `lane` in the file -> the start refused (no member;
#      TestTheStart in a process of its own)
#   M7 a field added to the record in the file without its check -> the
#      start refused (TestTheStart)
# =============================================================================

import re
import shutil
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.core.channels import CHANNEL_SPECS
from app.core.contract import ContractError, load_contract
from app.core.exceptions import ProfileError
from app.core.lanes import Lane
from app.core.profile_contract import (
    LLM_KIND_FIELDS,
    LLM_ROUTE,
    PERSON_FIELDS,
    PROFILE_SCHEMA,
    RECORD,
    bound,
    profile_def,
    record_field,
    resolved,
)
from app.profile.loader import (
    FileProfileSource,
    ProfileDeploy,
    _unfolded_problem,
    checked_against,
    load_profile,
)
from app.profile.registry import Delivery, PushOn, RecipientSchedule

_REPO = Path(__file__).resolve().parents[1]
_FIXTURE = _REPO / "tests" / "fixtures" / "profile"
_LANGUAGES = ("en", "ru")
_TYPE = "t_case"
_SET = "main"

# The deploy the cases are checked against: no retention (so the llm
# answer's term is held by the file's ceiling alone) and the backoff cap
# at the file's maximum (so the first wait's range is the file's alone).
_DEPLOY = ProfileDeploy(
    default_language=None,
    max_delivery_attempts=record_field("retry_max_attempts")["minimum"],
    backoff_base_seconds=record_field("retry_backoff_seconds")["minimum"],
    backoff_max_seconds=record_field("retry_backoff_seconds")["maximum"],
    retention_days=0,
)

_LLM_BASE: dict[str, Any] = {"channels": list(LLM_ROUTE), "llm_sets": [_SET]}
# A channel for a person's type that is not the inbox: any field of a
# person may be declared on it.
_PERSON_CHANNEL = next(
    channel for channel in profile_def("channel")["enum"]
    if [channel] != list(LLM_ROUTE) and channel != "in_app"
)
_PERSON_BASE: dict[str, Any] = {"channels": [_PERSON_CHANNEL]}


def _base(field: str) -> dict[str, Any]:
    return dict(_LLM_BASE if field in LLM_KIND_FIELDS else _PERSON_BASE)


# ---------------------------------------------------------------------------
# A profile, loaded as the start loads it
# ---------------------------------------------------------------------------


def _profile(
    root: Path,
    record: Any = None,
    *,
    top: dict[str, Any] | None = None,
    sheet: dict[str, Any] | None = None,
    frame: str | None = None,
    strings: dict[str, str] | None = None,
    page: str | None = None,
    oauth_texts: dict[str, Any] | None = None,
    set_names: list[str] | None = None,
) -> str:
    """The fixture profile at `root` with one change -- a type `t_case`
    of `record`, keys of types.yaml, a sheet of `t_case` in every
    language, the frame and its strings, the page, the texts of the page
    -- loaded under _DEPLOY: "" when it is taken, else the refusal."""
    shutil.copytree(_FIXTURE, root)
    types = yaml.safe_load((root / "types.yaml").read_text(encoding="utf-8"))
    if record is not None:
        types["types"][_TYPE] = record
    types.update(top or {})
    (root / "types.yaml").write_text(
        yaml.safe_dump(types, allow_unicode=True), encoding="utf-8",
    )
    for language in _LANGUAGES:
        path = root / "templates" / f"{language}.yaml"
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        if sheet is not None:
            doc[_TYPE] = sheet
        if strings is not None:
            doc["email_frame"] = strings
        if oauth_texts is not None:
            doc["oauth"] = oauth_texts
        path.write_text(yaml.safe_dump(doc, allow_unicode=True), encoding="utf-8")
    if frame is not None:
        (root / "templates" / profile_def("emailFrame")["x-fileName"]).write_text(
            frame, encoding="utf-8",
        )
    if page is not None:
        (root / "templates" / profile_def("oauthPage")["x-fileName"]).write_text(
            page, encoding="utf-8",
        )
    try:
        with checked_against(_DEPLOY):
            load_profile(FileProfileSource(root), llm_set_names=set_names or [_SET])
    except ProfileError as refused:
        return str(refused)
    return ""


def _taken(found: str) -> None:
    assert found == "", found


def _refused(found: str, name: str) -> None:
    assert found, "taken"
    assert name in found, found


# ---------------------------------------------------------------------------
# 1 -- every bound of the record, at it and past it
# ---------------------------------------------------------------------------

# (field, keyword, at the bound, past it)
Case = tuple[str, str, Any, Any]


def _keywords(node: dict[str, Any]) -> set[str]:
    return set(node) | set(node.get("x-boundFrom", {}))


def _record_bounds() -> Iterator[Case]:
    for field, raw in RECORD["properties"].items():
        node = resolved(raw)
        keywords = _keywords(node)
        if "minimum" in keywords:
            low = bound(node, "minimum")
            yield field, "minimum", low, low - 1
        if "maximum" in keywords:
            high = bound(node, "maximum")
            yield field, "maximum", high, high + 1
        if "minLength" in keywords:
            short = bound(node, "minLength")
            yield field, "minLength", "c" * short, "c" * (short - 1)
        if "maxLength" in keywords:
            long = bound(node, "maxLength")
            yield field, "maxLength", "c" * long, "c" * (long + 1)
        if "minItems" in keywords:
            item = _SET if field == "llm_sets" else _PERSON_CHANNEL
            count = bound(node, "minItems")
            yield field, "minItems", [item] * count, [item] * (count - 1)
        items = node.get("items", {})
        if "maxLength" in items:
            long = items["maxLength"]
            yield field, "items.maxLength", ["s" * long], ["s" * (long + 1)]
        if "minLength" in items:
            short = items["minLength"]
            yield field, "items.minLength", ["s" * short], ["s" * (short - 1)]
        if "x-maxDays" in keywords:
            seconds = bound(node, "x-maxDays") * node["x-durationUnits"]["d"]
            for unit, size in node["x-durationUnits"].items():
                count = seconds // size
                yield field, f"x-maxDays.{unit}", f"{count}{unit}", f"{count + 1}{unit}"


_RECORD_BOUNDS = list(_record_bounds())


class TestEveryBoundOfTheRecord:
    @pytest.mark.parametrize(
        ("field", "keyword", "at", "past"), _RECORD_BOUNDS,
        ids=[f"{case[0]}-{case[1]}" for case in _RECORD_BOUNDS],
    )
    def test_at_the_bound_taken_past_it_refused(
        self, tmp_path: Path, field: str, keyword: str, at: Any, past: Any,
    ) -> None:
        # A name of a key set is one the instance defines: the case's own.
        names = at if field == "llm_sets" else None
        _taken(_profile(tmp_path / "at", {**_base(field), field: at},
                        set_names=names))
        _refused(_profile(tmp_path / "past", {**_base(field), field: past}),
                 f"`{field}`")

    def test_the_walk_is_not_empty(self) -> None:
        """The pair: the file's bounds are found -- every number of the
        record that holds one, the type key's, the durations'."""
        walked = {(field, keyword) for field, keyword, _at, _past in _RECORD_BOUNDS}
        assert ("max_body_chars", "maximum") in walked
        assert ("retry_max_attempts", "minimum") in walked
        assert ("category", "maxLength") in walked
        assert ("expires_after", "x-maxDays.d") in walked

    def test_the_type_key(self, tmp_path: Path) -> None:
        names = resolved(
            profile_def("typesFile")["properties"]["types"]["propertyNames"],
        )
        longest, shortest = names["maxLength"], names["minLength"]
        _taken(_profile(tmp_path / "at", top={
            "types": {**_types(), "k" * longest: {}},
        }))
        _refused(_profile(tmp_path / "past", top={
            "types": {**_types(), "k" * (longest + 1): {}},
        }), "type key")
        _taken(_profile(tmp_path / "short", top={
            "types": {**_types(), "k" * shortest: {}},
        }))
        _refused(_profile(tmp_path / "empty", top={
            "types": {**_types(), "k" * (shortest - 1): {}},
        }), "type key")


def _types() -> dict[str, Any]:
    types: dict[str, Any] = yaml.safe_load(
        (_FIXTURE / "types.yaml").read_text(encoding="utf-8"),
    )["types"]
    return types


# ---------------------------------------------------------------------------
# 2 -- every field and every value of a closed set, and one outside
# ---------------------------------------------------------------------------


def _sample(field: str) -> Any:
    """A value of the field the file takes: its default, its first value,
    its least -- or, for a field with none of those, its form."""
    node = resolved(RECORD["properties"][field])
    if "default" in _keywords(node):
        return bound(node, "default")
    if "enum" in node:
        return node["enum"][0]
    if "minimum" in node:
        return node["minimum"]
    if node.get("pattern"):
        return f"1{next(iter(node['x-durationUnits']))}"
    if field == "llm_sets":
        return [_SET]
    return "c" * node.get("minLength", 1)


# The values comms has behaviour for: the registry's.
_MEMBERS = [
    (field, member.value)
    for field, enum in (
        ("lane", Lane), ("push_on", PushOn),
        ("recipient_schedule", RecipientSchedule), ("delivery", Delivery),
    )
    for member in enum
]

_ENUMS = [
    (field, value)
    for field, raw in RECORD["properties"].items()
    for value in resolved(raw).get("enum", [])
]


class TestTheClosedSets:
    @pytest.mark.parametrize("field", list(RECORD["properties"]))
    def test_every_field_of_the_record_is_taken(
        self, tmp_path: Path, field: str,
    ) -> None:
        record = {**_base(field), field: _sample(field)}
        if field == "channels":
            record = {field: _sample(field)}
        _taken(_profile(tmp_path / "p", record))

    def test_a_field_outside_the_record_is_refused_by_name(
        self, tmp_path: Path,
    ) -> None:
        _refused(_profile(tmp_path / "p", {"not_a_field": 1}), "'not_a_field'")

    @pytest.mark.parametrize(("field", "value"), _ENUMS,
                             ids=[f"{f}={v}" for f, v in _ENUMS])
    def test_every_value_of_a_closed_set_is_taken(
        self, tmp_path: Path, field: str, value: str,
    ) -> None:
        _taken(_profile(tmp_path / "p", {**_base(field), field: value}))

    @pytest.mark.parametrize(("field", "value"), _MEMBERS,
                             ids=[f"{f}={v}" for f, v in _MEMBERS])
    def test_every_value_comms_has_behaviour_for_is_offered(
        self, tmp_path: Path, field: str, value: str,
    ) -> None:
        """The other side: a lane, a push, a schedule, a delivery comms
        has behaviour for is one a profile may declare -- the file's set
        is the registry's, not less."""
        _taken(_profile(tmp_path / "p", {**_base(field), field: value}))

    @pytest.mark.parametrize("field", sorted({field for field, _value in _ENUMS}))
    def test_a_value_the_file_does_not_list_is_refused(
        self, tmp_path: Path, field: str,
    ) -> None:
        _refused(_profile(tmp_path / "p", {**_base(field), field: "not_listed"}),
                 f"`{field}`")

    @pytest.mark.parametrize("channel", profile_def("channel")["enum"])
    def test_every_channel_is_taken(self, tmp_path: Path, channel: str) -> None:
        record = dict(_LLM_BASE) if [channel] == list(LLM_ROUTE) else {
            "channels": [channel],
        }
        _taken(_profile(tmp_path / "p", record))

    @pytest.mark.parametrize("channel", sorted(spec.name for spec in CHANNEL_SPECS))
    def test_every_channel_comms_implements_is_offered(
        self, tmp_path: Path, channel: str,
    ) -> None:
        record = dict(_LLM_BASE) if [channel] == list(LLM_ROUTE) else {
            "channels": [channel],
        }
        _taken(_profile(tmp_path / "p", record))

    def test_a_channel_outside_is_refused(self, tmp_path: Path) -> None:
        _refused(_profile(tmp_path / "p", {"channels": ["not_a_channel"]}),
                 "`channels`")

    @pytest.mark.parametrize("field", PERSON_FIELDS)
    def test_a_field_of_a_person_is_refused_on_the_llm_kind(
        self, tmp_path: Path, field: str,
    ) -> None:
        _refused(_profile(tmp_path / "p", {**_LLM_BASE, field: _sample(field)}),
                 f"`{field}`")

    @pytest.mark.parametrize("field", LLM_KIND_FIELDS)
    def test_a_field_of_the_llm_kind_is_refused_off_it(
        self, tmp_path: Path, field: str,
    ) -> None:
        _refused(_profile(tmp_path / "p", {**_PERSON_BASE, field: _sample(field)}),
                 f"`{field}`")

    @pytest.mark.parametrize("unit", list(profile_def("duration")["x-durationUnits"]))
    def test_every_unit_of_a_duration_is_taken(
        self, tmp_path: Path, unit: str,
    ) -> None:
        _taken(_profile(tmp_path / "p", {**_PERSON_BASE, "expires_after": f"1{unit}"}))

    def test_a_unit_the_file_does_not_list_is_refused(self, tmp_path: Path) -> None:
        units = profile_def("duration")["x-durationUnits"]
        other = next(c for c in "abcdefghijklmnopqrstuvwxyz" if c not in units)
        record = {**_PERSON_BASE, "expires_after": f"1{other}"}
        _refused(_profile(tmp_path / "p", record), "`expires_after`")

    def test_the_version_is_the_files(self, tmp_path: Path) -> None:
        version = profile_def("typesFile")["properties"]["version"]["const"]
        _taken(_profile(tmp_path / "now", top={"version": version}))
        _refused(_profile(tmp_path / "old", top={"version": version - 1}), "version")
        _refused(_profile(tmp_path / "new", top={"version": version + 1}), "version")

    def test_a_key_outside_types_yaml_is_refused_by_name(self, tmp_path: Path) -> None:
        _taken(_profile(tmp_path / "ext", top={"x-anything": 1}))
        _refused(_profile(tmp_path / "p", top={"not_a_key": 1}), "'not_a_key'")


# ---------------------------------------------------------------------------
# 3 -- the sheets, the frame, the section `oauth` and the page
# ---------------------------------------------------------------------------

_SHEET = profile_def("channelSheet")
_FRAME = profile_def("emailFrame")
_TEXT_FIELDS = {"telegram": ("title", "body"), "email": ("subject", "body"),
                "in_app": ("title", "body")}
# A tag Telegram takes, as it takes it: some need an attribute.
_TAG_TEXT = {
    "a": '<a href="{link}">x</a>',
    "span": '<span class="tg-spoiler">x</span>',
    "tg-emoji": '<tg-emoji emoji-id="1">x</tg-emoji>',
    "tg-time": '<tg-time unix="1">x</tg-time>',
}


_PAGE_KEYS = [key for key in profile_def("oauthTexts")["properties"] if key != "scopes"]


def _frame(inner: str = "") -> str:
    return f"<html><body>{{content}}{inner}</body></html>"


def _page(inner: str = "") -> str:
    return f"<html><body>{{content}}{inner}</body></html>"


def _oauth(scopes: list[str], roles: dict[str, list[str]]) -> dict[str, Any]:
    return {"oauth": {"scopes": scopes, "roles": roles}}


class TestTheTextsAndTheFrames:
    @pytest.mark.parametrize("channel", profile_def("sheet")["propertyNames"]["enum"])
    def test_every_channel_of_a_sheet_is_taken(
        self, tmp_path: Path, channel: str,
    ) -> None:
        fields = _TEXT_FIELDS[channel]
        _taken(_profile(tmp_path / "p", {"channels": [channel]}, sheet={
            channel: {field: "{title}" for field in fields},
        }))

    def test_a_channel_outside_a_sheet_is_refused(self, tmp_path: Path) -> None:
        _refused(_profile(tmp_path / "p", {"channels": ["telegram"]}, sheet={
            "not_a_channel": {"body": "x"},
        }), "'not_a_channel'")

    @pytest.mark.parametrize("flag", [
        name for name, schema in _SHEET["properties"].items()
        if schema.get("type") == "boolean"
    ])
    def test_a_flag_takes_a_boolean_alone(self, tmp_path: Path, flag: str) -> None:
        sheet = {"title": "{title}", "body": "{body}"}
        _taken(_profile(tmp_path / "bool", {"channels": ["telegram"]}, sheet={
            "telegram": {**sheet, flag: True},
        }))
        _refused(_profile(tmp_path / "text", {"channels": ["telegram"]}, sheet={
            "telegram": {**sheet, flag: "yes"},
        }), flag)

    def test_a_width_at_the_bound_taken_past_it_refused(self, tmp_path: Path) -> None:
        width = _SHEET["x-maxSpecWidth"]
        for name, spec, good in [
            ("at", f"{width}", True), ("past", f"{width + 1}", False),
            ("prec-at", f".{width}", True), ("prec-past", f".{width + 1}", False),
        ]:
            found = _profile(tmp_path / name, {"channels": ["telegram"]}, sheet={
                "telegram": {"title": f"{{title:{spec}}}", "body": "{body}"},
            })
            if good:
                _taken(found)
            else:
                _refused(found, "width or precision")

    @pytest.mark.parametrize("tag", _SHEET["x-telegramTags"])
    def test_every_telegram_tag_is_taken(self, tmp_path: Path, tag: str) -> None:
        text = _TAG_TEXT.get(tag, f"<{tag}>x</{tag}>")
        _taken(_profile(tmp_path / "p", {"channels": ["telegram"]}, sheet={
            "telegram": {"title": "{title}", "body": text},
        }))

    def test_a_tag_outside_is_refused_by_name(self, tmp_path: Path) -> None:
        other = next(t for t in ("div", "p", "br") if t not in _SHEET["x-telegramTags"])
        _refused(_profile(tmp_path / "p", {"channels": ["telegram"]}, sheet={
            "telegram": {"title": "{title}", "body": f"<{other}>x</{other}>"},
        }), f'"{other}"')

    @pytest.mark.parametrize("name", [
        name for name in _FRAME["x-placeholders"] if name != "content"
    ])
    def test_every_name_of_the_frame_is_taken(self, tmp_path: Path, name: str) -> None:
        _taken(_profile(tmp_path / "p", frame=_frame(f"<p>{{{name}}}</p>")))

    def test_a_name_outside_the_frame_is_refused(self, tmp_path: Path) -> None:
        _refused(_profile(tmp_path / "p", frame=_frame("<p>{not_named}</p>")),
                 "{not_named}")

    def test_a_string_of_the_frame_by_the_files_form(self, tmp_path: Path) -> None:
        _taken(_profile(tmp_path / "good", frame=_frame("<p>{frame_a_1}</p>"),
                        strings={"a_1": "text"}))
        _refused(_profile(tmp_path / "bad", frame=_frame("<p>{frame_a_1}</p>"),
                          strings={"a_1": "text", "Not-A-Name": "x"}),
                 "Not-A-Name")

    @pytest.mark.parametrize("tag", _FRAME["x-forbiddenTags"])
    def test_every_forbidden_tag_is_refused(self, tmp_path: Path, tag: str) -> None:
        _refused(_profile(tmp_path / "p", frame=_frame(f"<{tag}></{tag}>")),
                 f"<{tag}>")

    @pytest.mark.parametrize("scheme", _FRAME["x-allowedSchemes"])
    def test_every_scheme_of_the_file_is_taken(
        self, tmp_path: Path, scheme: str,
    ) -> None:
        _taken(_profile(tmp_path / "p", frame=_frame(f'<a href="{scheme}:x">x</a>')))

    @pytest.mark.parametrize("attribute", _FRAME["x-urlAttributes"])
    def test_a_scheme_outside_is_refused_in_every_attribute(
        self, tmp_path: Path, attribute: str,
    ) -> None:
        other = next(
            s for s in ("ftp", "javascript") if s not in _FRAME["x-allowedSchemes"]
        )
        frame = _frame(f'<p {attribute}="{other}:x">x</p>')
        _refused(_profile(tmp_path / "p", frame=frame), f"'{other}:'")

    def test_an_attribute_outside_carries_any_text(self, tmp_path: Path) -> None:
        """The pair: an attribute that is no address is not read as one."""
        _taken(_profile(tmp_path / "p", frame=_frame('<p title="ftp:x">x</p>')))

    def test_the_bytes_of_an_html(self, tmp_path: Path) -> None:
        limit = bound(_FRAME, "x-maxUtf8Bytes")
        bare = len(_frame("<p></p>").encode("utf-8"))
        at = _frame("<p>" + "a" * (limit - bare) + "</p>")
        past = _frame("<p>" + "a" * (limit - bare + 1) + "</p>")
        assert len(at.encode("utf-8")) == limit
        _taken(_profile(tmp_path / "at", frame=at))
        _refused(_profile(tmp_path / "past", frame=past), f"more than {limit} bytes")

    def test_a_name_of_a_right_at_its_bound(self, tmp_path: Path) -> None:
        name = resolved(profile_def("oauthSection")["properties"]["scopes"]["items"])
        longest = name["maxLength"]
        at, past = "r" * longest, "r" * (longest + 1)
        _taken(_profile(tmp_path / "at", top=_oauth([at], {"user": [at]})))
        _refused(_profile(tmp_path / "past", top=_oauth([past], {"user": [past]})),
                 "oauth.scopes")

    @pytest.mark.parametrize("key", profile_def("oauthSection")["required"])
    def test_every_key_of_the_section_is_required(
        self, tmp_path: Path, key: str,
    ) -> None:
        section = {"scopes": ["read"], "roles": {"user": ["read"]}}
        del section[key]
        _refused(_profile(tmp_path / "p", top={"oauth": section}), f"oauth.{key}")

    def test_a_key_outside_the_section_is_refused(self, tmp_path: Path) -> None:
        _refused(_profile(tmp_path / "p", top={"oauth": {
            "scopes": ["read"], "roles": {"user": ["read"]}, "not_a_key": 1,
        }}), "'not_a_key'")

    @pytest.mark.parametrize("key", _PAGE_KEYS)
    def test_every_text_of_the_page_is_taken(self, tmp_path: Path, key: str) -> None:
        """Every key of the file, its text naming what the file lets it --
        the page whole, in every language of the profile (R-E2)."""
        client = profile_def("oauthTexts")["x-placeholders"][0]
        texts: dict[str, Any] = {name: "x" for name in _PAGE_KEYS}
        texts[key] = f"x {{{client}}}"
        texts["scopes"] = {"read": "reads"}
        _taken(_profile(tmp_path / "p", top=_oauth(["read"], {"user": ["read"]}),
                        oauth_texts=texts))

    def test_a_text_missing_in_a_language_is_refused(self, tmp_path: Path) -> None:
        """R-E2: the page given, one key short in every language -- named."""
        texts: dict[str, Any] = {name: "x" for name in _PAGE_KEYS[1:]}
        texts["scopes"] = {"read": "reads"}
        _refused(_profile(tmp_path / "p", top=_oauth(["read"], {"user": ["read"]}),
                          oauth_texts=texts), f"oauth.{_PAGE_KEYS[0]} is missing")

    def test_a_text_outside_the_page_is_refused(self, tmp_path: Path) -> None:
        _refused(_profile(tmp_path / "p", top=_oauth(["read"], {"user": ["read"]}),
                          oauth_texts={"not_a_text": "x"}), "'not_a_text'")

    def test_a_text_names_what_the_file_lets_it(self, tmp_path: Path) -> None:
        _refused(_profile(tmp_path / "p", top=_oauth(["read"], {"user": ["read"]}),
                          oauth_texts={"title": "x {not_named}"}), "{not_named}")

    @pytest.mark.parametrize("name", [
        name for name in profile_def("oauthPage")["x-placeholders"] if name != "content"
    ])
    def test_every_name_of_the_page_is_taken(self, tmp_path: Path, name: str) -> None:
        _taken(_profile(tmp_path / "p", top=_oauth(["read"], {"user": ["read"]}),
                        page=_page(f"<p>{{{name}}}</p>")))

    def test_a_name_outside_the_page_is_refused(self, tmp_path: Path) -> None:
        _refused(_profile(tmp_path / "p", top=_oauth(["read"], {"user": ["read"]}),
                          page=_page("<p>{not_named}</p>")), "{not_named}")


class TestWhatTheSchemaSays:
    """R-E2: a validator of the product applies the schema's own keywords
    -- `pattern` by a search, as JSON Schema says --, and they say what
    the loader does."""

    def test_a_trailing_newline_is_no_duration(self, tmp_path: Path) -> None:
        pattern = profile_def("duration")["pattern"]
        assert re.search(pattern, "15m") is not None
        assert re.search(pattern, "15m\n") is None
        _refused(_profile(tmp_path / "p", {**_PERSON_BASE, "expires_after": "15m\n"}),
                 "`expires_after`")

    def test_an_empty_file_of_sheets_is_taken(self, tmp_path: Path) -> None:
        """A language file with nothing in it -- empty, or a comment -- is a
        language with no sheet: the loader takes it, and the schema's form
        of the file is an object or null."""
        root = tmp_path / "p"
        shutil.copytree(_FIXTURE, root)
        for sheet in (root / "templates").glob("*.yaml"):
            sheet.unlink()
        (root / "templates" / "en.yaml").write_text("", encoding="utf-8")
        (root / "templates" / "ru.yaml").write_text("# none yet\n", encoding="utf-8")
        with checked_against(_DEPLOY):
            load_profile(FileProfileSource(root))


class TestTheNodesOfAFile:
    def test_at_the_bound_taken_past_it_refused(self) -> None:
        """A sequence of n scalars is n + 1 nodes."""
        limit = PROFILE_SCHEMA["x-maxExpandedNodes"]
        at = yaml.compose("[" + ",".join(["1"] * (limit - 1)) + "]")
        past = yaml.compose("[" + ",".join(["1"] * limit) + "]")
        assert _unfolded_problem(at) is None
        problem = _unfolded_problem(past)
        assert problem is not None and str(limit) in problem

    def test_a_file_past_it_is_refused_naming_the_file(self, tmp_path: Path) -> None:
        limit = PROFILE_SCHEMA["x-maxExpandedNodes"]
        _refused(_profile(tmp_path / "p", top={"x-big": [1] * limit}), "types.yaml")


# ---------------------------------------------------------------------------
# 4 -- the defaults
# ---------------------------------------------------------------------------


class TestTheDefaults:
    @pytest.mark.parametrize("field", [
        field for field, raw in RECORD["properties"].items()
        if "default" in _keywords(resolved(raw))
    ])
    def test_a_type_that_declares_nothing_gets_the_files(
        self, tmp_path: Path, field: str,
    ) -> None:
        shutil.copytree(_FIXTURE, tmp_path / "p")
        with checked_against(_DEPLOY):
            profile = load_profile(FileProfileSource(tmp_path / "p"))
        bare = next(
            record for key, record in profile.types.items() if key == "unit_bare"
        )
        node = resolved(RECORD["properties"][field])
        expected = bound(node, "default")
        got = bare.value(field)
        if isinstance(got, tuple):
            got = list(got)
        elif "x-durationUnits" in node:
            unit = expected[-1]
            expected = int(expected[:-1]) * node["x-durationUnits"][unit]
            got = int(got.total_seconds())
        assert got == expected


# ---------------------------------------------------------------------------
# 5 -- the start
# ---------------------------------------------------------------------------


def _start(patch: str) -> subprocess.CompletedProcess[str]:
    """Import the loader -- every process's -- after `patch` changed the
    profile contract as read, in a process of its own."""
    code = (
        "import app.core.profile_contract as c\n"
        "record = c.PROFILE_SCHEMA['$defs']['typeRecord']['properties']\n"
        f"{patch}\n"
        "import app.profile.loader\n"
    )
    return subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True,
        cwd=_REPO, timeout=120, check=False,
    )


class TestTheStart:
    @pytest.mark.parametrize(("content", "said"), [
        (None, "cannot be read"),
        (b"{\"$defs\": ", "is not JSON"),
        (b"\xff\xfe", "cannot be read"),
        (b"[]", "is not a JSON object"),
    ], ids=["missing", "broken", "not-utf8", "not-an-object"])
    def test_a_file_that_cannot_be_read_refuses(
        self, tmp_path: Path, content: bytes | None, said: str,
    ) -> None:
        path = tmp_path / "profile.schema.json"
        if content is not None:
            path.write_bytes(content)
        with pytest.raises(ContractError, match=said) as caught:
            load_contract(path, "profile")
        assert f"the profile contract {path}" in str(caught.value)

    def test_the_file_of_the_tree_is_read(self) -> None:
        """The pair: the same reader takes the file the tree ships."""
        document = load_contract(
            _REPO / "deploy" / "contract" / "profile.schema.json", "profile",
        )
        assert document["$defs"]["typeRecord"]["properties"]

    def test_the_tree_starts(self) -> None:
        """The pair of the two below: unpatched, the import goes."""
        done = _start("pass")
        assert done.returncode == 0, done.stderr

    def test_a_value_comms_has_no_behaviour_for_refuses_the_start(self) -> None:
        done = _start("record['lane']['enum'].append('urgent')")
        assert done.returncode != 0
        assert "ContractError" in done.stderr and "urgent" in done.stderr

    def test_a_channel_comms_does_not_implement_refuses_the_start(self) -> None:
        done = _start(
            "c.PROFILE_SCHEMA['$defs']['channel']['enum'].append('pigeon')",
        )
        assert done.returncode != 0
        assert "ContractError" in done.stderr and "pigeon" in done.stderr

    def test_a_field_comms_does_not_check_refuses_the_start(self) -> None:
        done = _start("record['priority'] = {'type': 'integer'}")
        assert done.returncode != 0
        assert "ContractError" in done.stderr and "priority" in done.stderr
