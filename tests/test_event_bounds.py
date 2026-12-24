# =============================================================================
# CT-1 -- the parse stops at every bound of the event contract
# =============================================================================
#
# deploy/contract/events.schema.json is the one place the events' field
# sets and bounds are written; the code reads them from it at import
# (app/core/contract.py). This file holds the BEHAVIOUR, by going over
# the file itself:
#
#   1 every bound of the file -- a length, a count, a range, a size in
#     bytes, a depth -- of every event and of the PUT body: a value AT
#     the bound is taken, one PAST it refused naming the field
#     (TestEveryBoundOfTheFile);
#   2 every field of an event's set in the file is taken, and a field
#     outside it is refused -- counted, never named: its name is the
#     product's (R-J); the PUT body's 422 names it, a class of its own
#     (TestTheClosedSets);
#   3 a contract that cannot be read refuses the start, and so does one
#     whose events are not the ones comms parses (TestTheStart).
#
# The cases are the file's: a bound added to it is a case here, and a
# bound with no way to build its value fails its own case by name.
#
# MUTATIONS these tests were written against (each turns one red):
#   M1 a field removed from an event's set in the file -> the event
#      carrying it refused (TestTheClosedSets, and every
#      bound case that carries it)
#   M2 a literal in the parse that differs from the file's number
#      (group_key max_len=99, the file 100) -> TestEveryBoundOfTheFile
#      [group_changed.group_key maxLength]
#   M3 a literal in the PUT body that differs from the file's number ->
#      TestEveryBoundOfTheFile[recipient_put...]
#   M4 the contract file broken -> TestTheStart, and the import of app
# =============================================================================

import json
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError as BodyError

from app.api.recipients import RecipientSnapshot
from app.core.contract import (
    SCHEMA,
    ContractError,
    fields,
    load_contract,
    prop,
    resolved,
)
from app.core.exceptions import ValidationError
from app.transport.events import (
    KNOWN_EVENTS,
    NotificationRequest,
    RejectedNotificationRequest,
    parse_event,
)

_REPO = Path(__file__).resolve().parents[1]

# The keywords of a bound, the schema's and the file's own; for each, the
# direction one step past it.
_MAX = ("maxLength", "maxItems", "maximum", "x-maxJsonBytes",
        "x-maxUtf8Bytes", "x-maxDataBytes", "x-maxDepth")
_MIN = ("minLength", "minItems", "minimum")
# Checked at intake against the live profile, not by the parse; their
# edges are the intake's tests (tests/test_email_letter.py, the REV-8
# schedule ceiling; tests/test_llm_channel.py, the llm letter's size).
_AT_INTAKE = ("x-maxDaysAhead", "x-maxCanonicalJsonChars")

_PUT = "recipient_put"
_FRAME = "frame"

Bound = tuple[str, str, str, int]


def _walk(event: str, node: dict[str, Any], path: str) -> Iterator[Bound]:
    """Every bound under one node of the file: (event, path, keyword,
    number). A path names the fields from the event's data down, `[]`
    for an array's items, `(x)` for the branch of target_type x."""
    node = resolved(node)
    for keyword in (*_MAX, *_MIN, *_AT_INTAKE):
        if keyword in node:
            yield event, path, keyword, node[keyword]
    for name, child in node.get("properties", {}).items():
        yield from _walk(event, child, f"{path}.{name}" if path else name)
    if "items" in node:
        yield from _walk(event, node["items"], f"{path}[]")
    for part in node.get("allOf", []):
        ((_key, condition),) = part["if"]["properties"].items()
        for name, child in part["then"]["properties"].items():
            yield from _walk(event, child, f"{name}({condition['const']})")


def file_bounds() -> list[Bound]:
    """Every bound of the file: the frame's, every event's, the PUT
    body's."""
    found = [(_FRAME, "data", keyword, SCHEMA[keyword])
             for keyword in _MAX if keyword in SCHEMA]
    for event in (*sorted(KNOWN_EVENTS), _PUT):
        found += _walk(event, prop(event), "")
    return found


_BOUNDS = file_bounds()


# ---------------------------------------------------------------------------
# Values of a size
# ---------------------------------------------------------------------------


def _request(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "v": 1, "idempotency_key": f"key-{uuid4().hex}", "type": "unit_event",
        "target_type": "user", "target_value": str(uuid4()),
        "title": "T", "body": "B",
    }
    data.update(overrides)
    return data


def _snapshot(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "v": 1, "recipient_id": str(uuid4()), "version": 1,
        "telegram_id": None, "email": None, "locale": "en",
        "timezone": "Europe/Berlin", "active": True,
    }
    data.update(overrides)
    return data


def _put(**overrides: Any) -> dict[str, Any]:
    body = _snapshot(**overrides)
    del body["v"], body["recipient_id"]
    return body


def _cancel(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {"v": 1, "correlation": "c", "types": ["t"]}
    data.update(overrides)
    return data


def _padded_uuid(length: int) -> str:
    text = str(uuid4())
    return "-" * (length - len(text)) + text


def _address(length: int) -> str:
    return "a" * (length - 13) + "@example.test"


def _nested(levels: int) -> dict[str, Any]:
    """An object nested `levels` deep: {} is one level."""
    node: dict[str, Any] = {}
    for _ in range(levels - 1):
        node = {"a": node}
    return node


def _letter(**overrides: Any) -> dict[str, Any]:
    letter: dict[str, Any] = {"messages": [{"role": "user", "content": "c"}]}
    letter.update(overrides)
    return letter


Build = Callable[[int], Any]

# (event, path) -> (the field a refusal names, the value of a size n).
# The value is the event's data -- for the frame, the entry's data as
# bytes; for the PUT body, the body.
_BUILD: dict[tuple[str, str], tuple[str, Build]] = {
    (_FRAME, "data"): ("data", lambda n: n),
    ("notification_request", "idempotency_key"): (
        "idempotency_key", lambda n: _request(idempotency_key="k" * n)),
    ("notification_request", "type"): ("type", lambda n: _request(type="t" * n)),
    ("notification_request", "language"): ("language", lambda n: _request(
        target_type="address", target_value=_address(20), language="l" * n)),
    ("notification_request", "correlation"): (
        "correlation", lambda n: _request(correlation="c" * n)),
    ("notification_request", "title"): ("title", lambda n: _request(title="t" * n)),
    ("notification_request", "body"): ("body", lambda n: _request(body="b" * n)),
    # {"k":"..."} -- eight bytes besides the value.
    ("notification_request", "action_data"): ("action_data", lambda n: _request(
        action_data={"k": "x" * (n - 8)})),
    ("notification_request", "action_data.action"): (
        "action_data.action", lambda n: _request(action_data={"action": "a" * n})),
    ("notification_request", "llm.messages"): ("llm.messages", lambda n: _request(
        llm=_letter(messages=[{"role": "user", "content": "c"}] * n))),
    ("notification_request", "llm.messages[].role"): ("role", lambda n: _request(
        llm=_letter(messages=[{"role": "r" * n, "content": "c"}]))),
    ("notification_request", "email.subject"): ("email.subject", lambda n: _request(
        email={"subject": "s" * n, "text": "x"})),
    ("notification_request", "email.text"): ("email.text", lambda n: _request(
        email={"subject": "s", "text": "x" * n})),
    ("notification_request", "email.html"): ("email.html", lambda n: _request(
        email={"subject": "s", "text": "x", "html": "h" * n})),
    # ASCII: a byte a character; across a character of several bytes it is
    # tests/test_content_html.py's (test_the_bound_in_bytes).
    ("notification_request", "content_html"): (
        "content_html", lambda n: _request(content_html="h" * n)),
    ("notification_request", "telegram.edit_of"): (
        "telegram.edit_of", lambda n: _request(
            telegram={"edit_of": "r" * n, "buttons": []})),
    ("notification_request", "telegram.file"): (
        "telegram.file", lambda n: _request(telegram={"file": "r" * n})),
    ("notification_request", "telegram.buttons"): (
        "telegram.buttons", lambda n: _request(
            telegram={"buttons": [[{"name": "b", "data": "d"}]] * n})),
    ("notification_request", "telegram.buttons[]"): (
        "telegram.buttons", lambda n: _request(
            telegram={"buttons": [[{"name": "b", "data": "d"}] * n]})),
    ("notification_request", "telegram.buttons[][].name"): (
        "telegram.buttons[].name", lambda n: _request(
            telegram={"buttons": [[{"name": "b" * n, "data": "d"}]]})),
    ("notification_request", "telegram.buttons[][].data"): (
        "telegram.buttons[].data", lambda n: _request(
            telegram={"buttons": [[{"name": "b", "data": "d" * n}]]})),
    ("notification_request", "llm_audio.url"): ("llm_audio.url", lambda n: _request(
        llm_audio={"url": "http://h/" + "p" * (n - 9), "format": "wav"})),
    ("notification_request", "llm_audio.format"): (
        "llm_audio.format", lambda n: _request(
            llm_audio={"url": "http://h/a", "format": "w" * n})),
    ("notification_request", "target_value(user)"): (
        "target_value", lambda n: _request(target_value=_padded_uuid(n))),
    ("notification_request", "target_value(group)"): (
        "target_value", lambda n: _request(target_type="group",
                                           target_value="g" * n)),
    ("notification_request", "target_value(address)"): (
        "target_value", lambda n: _request(target_type="address",
                                           target_value=_address(n))),
    ("reminder_cancel", "types"): ("types", lambda n: _cancel(
        types=[f"t{i}" for i in range(n)])),
    ("reminder_cancel", "types[]"): ("types[]", lambda n: _cancel(types=["t" * n])),
    ("reminder_cancel", "correlation"): (
        "correlation", lambda n: _cancel(correlation="c" * n)),
    ("reminder_cancel", "target_value(user)"): ("target_value", lambda n: _cancel(
        target_type="user", target_value=_padded_uuid(n))),
    ("reminder_cancel", "target_value(group)"): ("target_value", lambda n: _cancel(
        target_type="group", target_value="g" * n)),
    ("user_upserted", "version"): ("version", lambda n: _snapshot(version=n)),
    ("user_upserted", "telegram_id"): (
        "telegram_id", lambda n: _snapshot(telegram_id=n)),
    ("user_upserted", "email"): ("email", lambda n: _snapshot(email="e" * n)),
    ("user_upserted", "timezone"): ("timezone", lambda n: _snapshot(timezone="z" * n)),
    ("user_upserted", "roles"): ("roles", lambda n: _snapshot(
        roles=[f"role{i}" for i in range(n)])),
    ("user_upserted", "roles[]"): ("roles[]", lambda n: _snapshot(roles=["r" * n])),
    ("user_deleted", "version"): ("version", lambda n: {
        "v": 1, "recipient_id": str(uuid4()), "version": n}),
    ("group_changed", "group_key"): ("group_key", lambda n: {
        "v": 1, "group_key": "g" * n, "recipient_id": str(uuid4()),
        "member": True}),
    ("section_membership_changed", "section_key"): ("section_key", lambda n: {
        "v": 1, "section_key": "k" * n, "section_label": "L",
        "operator_id": str(uuid4()), "member": True}),
    ("section_membership_changed", "section_label"): ("section_label", lambda n: {
        "v": 1, "section_key": "k", "section_label": "L" * n,
        "operator_id": str(uuid4()), "member": True}),
    (_PUT, "version"): ("version", lambda n: _put(version=n)),
    (_PUT, "telegram_id"): ("telegram_id", lambda n: _put(telegram_id=n)),
    (_PUT, "email"): ("email", lambda n: _put(email="e" * n)),
    (_PUT, "timezone"): ("timezone", lambda n: _put(timezone="z" * n)),
    (_PUT, "roles"): ("roles", lambda n: _put(roles=[f"role{i}" for i in range(n)])),
    (_PUT, "roles[]"): ("roles", lambda n: _put(roles=["r" * n])),
}


def _depth(n: int) -> dict[str, Any]:
    """A request whose data nests n levels: data, llm, response_format,
    then the rest inside it."""
    return _request(llm=_letter(response_format=_nested(n - 2)))


def _entry(event: str, data: Any) -> dict[str, Any]:
    return {"event": event, "data": json.dumps(data)}


def _data_of_bytes(n: int) -> dict[str, Any]:
    """An entry whose data is n bytes: a JSON string -- not an object,
    refused for that, never for its size."""
    return {"event": "user_deleted", "data": b'"' + b"x" * (n - 2) + b'"'}


# ---------------------------------------------------------------------------
# Taken, or refused naming the field
# ---------------------------------------------------------------------------


def _taken(event: str, data: Any) -> None:
    if event == _PUT:
        RecipientSnapshot.model_validate(data)
        return
    parsed = parse_event(_entry(event, data))
    if event == "notification_request":
        assert isinstance(parsed, NotificationRequest), parsed


def _rejected_reason(data: Any) -> str:
    parsed = parse_event(_entry("notification_request", data))
    assert isinstance(parsed, RejectedNotificationRequest), parsed
    return parsed.reason


def _refused(event: str, data: Any, field: str) -> None:
    if event == _PUT:
        with pytest.raises(BodyError) as body:
            RecipientSnapshot.model_validate(data)
        assert [error["loc"][0] for error in body.value.errors()] == [field]
        return
    if event == "notification_request" and field != "idempotency_key":
        parsed = parse_event(_entry(event, data))
        assert isinstance(parsed, RejectedNotificationRequest), parsed
        assert field in parsed.reason, parsed.reason
        return
    with pytest.raises(ValidationError) as caught:
        parse_event(_entry(event, data))
    assert field in str(caught.value), str(caught.value)


def _case_id(bound: Bound) -> str:
    event, path, keyword, _number = bound
    return f"{event}.{path}-{keyword}"


class TestEveryBoundOfTheFile:
    @pytest.mark.parametrize(
        "bound", [b for b in _BOUNDS if b[2] not in _AT_INTAKE], ids=_case_id,
    )
    def test_at_the_bound_and_one_past_it(self, bound: Bound) -> None:
        event, path, keyword, number = bound
        past = number + 1 if keyword in _MAX else number - 1
        if keyword == "x-maxDepth":
            _taken("notification_request", _depth(number))
            _refused("notification_request", _depth(past), "llm")
            return
        if keyword == "x-maxDataBytes":
            with pytest.raises(ValidationError) as at:
                parse_event(_data_of_bytes(number))
            assert "larger than" not in str(at.value), str(at.value)
            with pytest.raises(ValidationError) as over:
                parse_event(_data_of_bytes(past))
            assert "'data' is larger than" in str(over.value), str(over.value)
            return
        assert (event, path) in _BUILD, f"no value is built for {event}.{path}"
        field, build = _BUILD[(event, path)]
        _taken(event, build(number))
        _refused(event, build(past), field)

    def test_the_file_has_bounds_of_every_kind(self) -> None:
        """The pair of the cases above: the walk found the bounds -- of
        every event and the PUT body, of every kind -- not none."""
        assert {event for event, *_ in _BOUNDS} == {*KNOWN_EVENTS, _PUT, _FRAME}
        assert {keyword for _e, _p, keyword, _n in _BOUNDS} == {
            *_MAX, *_MIN, *_AT_INTAKE}

    def test_repeats_count_in_the_list_of_types(self) -> None:
        """The list's length as sent: one key one past the bound is
        refused, though it names one type."""
        (number,) = [n for e, p, k, n in _BOUNDS
                     if (e, p, k) == ("reminder_cancel", "types", "maxItems")]
        _refused("reminder_cancel", _cancel(types=["t"] * (number + 1)), "types")


# ---------------------------------------------------------------------------
# The closed sets
# ---------------------------------------------------------------------------

_FUTURE = "2999-01-01T00:00:00+00:00"

# Data that carries, together, every field an event may carry -- the
# parse takes each.
_SAMPLES: dict[str, list[dict[str, Any]]] = {
    "notification_request": [
        _request(target_type="address", target_value=_address(20),
                 language="en", scheduled_at=_FUTURE, expiry_at=_FUTURE,
                 correlation="c", action_data={"action": "a", "params": {}},
                 email={"subject": "s", "text": "t"}),
        _request(llm=_letter(), llm_audio={"url": "http://h/a", "format": "wav"},
                 content_html="<p>x</p>",
                 telegram={"buttons": [[{"name": "b", "data": "d"}]],
                           "one_shot": True}),
    ],
    "reminder_cancel": [_cancel(target_type="group", target_value="g")],
    "user_upserted": [_snapshot(roles=["r"])],
    "user_deleted": [{"v": 1, "recipient_id": str(uuid4()), "version": 1}],
    "group_changed": [{"v": 1, "group_key": "g", "recipient_id": str(uuid4()),
                       "member": True}],
    "section_membership_changed": [{
        "v": 1, "section_key": "k", "section_label": "L",
        "operator_id": str(uuid4()), "member": False}],
    _PUT: [_put(roles=["r"])],
}

_FIELDS = [(event, name) for event in (*sorted(KNOWN_EVENTS), _PUT)
           for name in sorted(fields(event))]


class TestTheClosedSets:
    @pytest.mark.parametrize(("event", "name"), _FIELDS,
                             ids=[f"{e}.{n}" for e, n in _FIELDS])
    def test_every_field_of_the_file_is_taken(self, event: str, name: str) -> None:
        carrying = [data for data in _SAMPLES[event] if name in data]
        assert carrying, f"no sample carries {event}.{name}"
        for data in carrying:
            _taken(event, data)

    @pytest.mark.parametrize("event", [*sorted(KNOWN_EVENTS), _PUT])
    def test_a_field_outside_the_file_is_refused(self, event: str) -> None:
        """Counted, never named in a refusal of the stream (R-J): a key
        the product sent is its data. The PUT body's 422 still names it
        by its loc -- the API's echo, a class of its own."""
        data = dict(_SAMPLES[event][0], zz_not_in_the_file=1)
        if event == _PUT:
            _refused(event, data, "zz_not_in_the_file")
            return
        _refused(event, data, "1 unknown field(s); allowed: ")
        if event == "notification_request":
            said = _rejected_reason(data)
        else:
            with pytest.raises(ValidationError) as caught:
                parse_event(_entry(event, data))
            said = str(caught.value)
        assert "zz_not_in_the_file" not in said


# ---------------------------------------------------------------------------
# The start
# ---------------------------------------------------------------------------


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
        path = tmp_path / "events.schema.json"
        if content is not None:
            path.write_bytes(content)
        with pytest.raises(ContractError, match=said) as caught:
            load_contract(path)
        assert str(path) in str(caught.value)

    def test_the_file_of_the_tree_is_read(self) -> None:
        """The pair: the same reader takes the file the tree ships."""
        document = load_contract(_REPO / "deploy" / "contract" / "events.schema.json")
        assert set(document["$defs"]["events"]) == KNOWN_EVENTS

    def test_an_event_comms_does_not_parse_refuses_the_start(self) -> None:
        """The contract names an event comms has no parser for: the import
        of the parse -- every process's -- refuses. In a subprocess: the
        parse is imported once per process."""
        code = (
            "import app.core.contract as c\n"
            "c.EVENT_NAMES = c.EVENT_NAMES | {'no_parser_for_it'}\n"
            "import app.transport.events\n"
        )
        done = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True,
            cwd=_REPO, timeout=120, check=False,
        )
        assert done.returncode != 0
        assert "ContractError" in done.stderr
        assert "no_parser_for_it" in done.stderr
