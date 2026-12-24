# =============================================================================
# COMMS Service -- Event Wire Contract (Phase 3c) -- FROZEN
# =============================================================================
#
# The contract the product's outbox relay (Phase 6) writes against.
#
# THE FIELDS OF EVERY EVENT ARE WRITTEN ONCE, in the event contract,
# deploy/contract/events.schema.json (CT-1), which the product reads too:
# the closed field set of every event, every bound a parser below checks
# -- a length, a count, a range, a size in bytes, a depth -- and every
# form it compiles are READ from it at import (app/core/contract.py),
# never written here. The parse at every bound of the file, and one past
# it, is tests/test_event_bounds.py's. Not repeated here: a second copy
# is the copy the next change forgets.
#
# THE FRAME: one Redis Stream entry is {event, data} and, optionally,
# request_id (protocol 9.6, W3-2); `event` names the kind (KNOWN_EVENTS),
# `data` is a UTF-8 JSON document. request_id is the address of the lines
# the entry's processing writes, not a part of the event: the consumer
# reads it from the raw entry (app/transport/consumer.py), and this
# parser never sees it (_decode_entry) -- whatever it holds, it refuses
# nothing.
#
# VERSIONING (frozen decision, review 3c part B): the EVENT -- {event,
# data} -- does not change: all evolution happens INSIDE data, gated by
# its required integer field "v". The consumer
# validates "v" on every event (review 3c amendment A): a missing or
# unsupported version is a refusal of the event, never a silent parse
# under old semantics. Currently supported: v=1.
#
# Validation failures raise ValidationError -- the product's input, which
# the consumer drops: one log line and XACK (app/transport/consumer.py,
# WHOSE ERROR IT IS). The one exception is a notification_request whose
# key is readable: it is returned as RejectedNotificationRequest and
# recorded under the key.
#
# KNOWN CEILING -- a request whose key cannot be read is invisible to
# the product.
#   1. Mechanics: without a readable idempotency_key (a field of the
#      entry is not UTF-8, data is not a JSON object, the key is absent,
#      not a string, empty or longer than the column) there is no
#      address to record the rejection under; the entry is dropped, one
#      line in comms' log, which the product does not read.
#   2. Status: acknowledged by design (spec §6.3 names this boundary).
#   3. Backlog ref: none -- no key, no address; nothing to build.
#   4. Promotion trigger (observable): an event_dropped log line of
#      kind notification_request.
#   5. Agreed fix shape: none on comms' side; the producer's outbox
#      must never emit a request without a well-formed key.
#   6. Rejected: recording under a DERIVED key (the entry id, a hash
#      of the bytes) -- the product never knew that key, so it could
#      never look the rejection up; a record nobody can find is not a
#      receipt.
# =============================================================================

import json
import math
import re
from collections.abc import Callable, Iterable, Iterator
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

from app.audience.sync import roles_of_snapshot
from app.core.constants import (
    MAX_ACTION_DATA_BYTES,
    MAX_BODY_LEN,
    MAX_CANCEL_TYPE_KEY_LEN,
    MAX_CANCEL_TYPES,
    MAX_CORRELATION_LEN,
    MAX_EMAIL_LEN,
    MAX_EVENT_DATA_BYTES,
    MAX_GROUP_KEY_LEN,
    MAX_IDEMPOTENCY_KEY_LEN,
    MAX_JSON_DEPTH,
    MAX_LLM_AUDIO_URL_LEN,
    MAX_LOCALE_LEN,
    MAX_SNAPSHOT_VERSION,
    MAX_TARGET_VALUE_LEN,
    MAX_TELEGRAM_ID,
    MAX_TIMEZONE_LEN,
    MAX_TITLE_LEN,
    MAX_TYPE_KEY_LEN,
    MIN_TELEGRAM_ID,
)
from app.core.contract import (
    EVENT_NAMES,
    ITEMS,
    SCHEMA,
    ContractError,
    fields,
    number,
    prop,
    the,
)
from app.core.email_address import EmailFlaw, email_address
from app.core.exceptions import ValidationError
from app.core.sanitize import exception_text
from app.core.storable import UNSTORABLE, storable
from app.engine.constants import ADDRESS_TARGET, TargetType
from app.engine.service import stream_fingerprint
from app.messaging.constants import MAX_SECTION_KEY_LEN, MAX_SECTION_LABEL_LEN
from app.profile.email_html import FORBIDDEN_TAGS, MAX_EMAIL_HTML_BYTES

# The version of the data's form: the contract's `v` (schemaVersion).
SUPPORTED_SCHEMA_VERSIONS = frozenset({the("schemaVersion")["const"]})

# Envelope field names (frozen).
ENVELOPE_EVENT_FIELD = "event"
ENVELOPE_DATA_FIELD = "data"
# The request id beside them (protocol 9.6): optional, read by the
# consumer, never by the parser (THE FRAME, above).
ENVELOPE_REQUEST_ID_FIELD = "request_id"
# The fields of the entry the contract names (its root's properties): a
# refusal names one of these, never another field of the entry (R-J).
_ENVELOPE_FIELDS = frozenset(SCHEMA["properties"])

EVENT_NOTIFICATION_REQUEST = "notification_request"
EVENT_USER_UPSERTED = "user_upserted"
EVENT_USER_DELETED = "user_deleted"
EVENT_GROUP_CHANGED = "group_changed"
EVENT_REMINDER_CANCEL = "reminder_cancel"
EVENT_SECTION_MEMBERSHIP_CHANGED = "section_membership_changed"

# The events of the contract; the start is refused unless they are
# exactly the ones parse_event parses (_PARSERS, at the end).
KNOWN_EVENTS = EVENT_NAMES

# What comms takes as "more than whitespace" -- an email's fields, the
# HTML of a letter's content and the body beside it: the contract's
# `notBlank`, searched.
_NOT_BLANK = re.compile(the("notBlank")["pattern"])

_SCALAR_TYPES = (str, int, float, bool, type(None))

# ---------------------------------------------------------------------------
# Parsed event dataclasses (what handlers.py consumes)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class NotificationRequest:
    """A parsed notification_request. The address and the letter for
    people (target_*, title, body) and the model's letter (llm) are each
    optional HERE: which of them a request must carry is decided by its
    TYPE (app/engine/service.py create_notification, P5-1), and the type
    is checked against the live profile there, not in the parser."""

    # -- envelope --
    idempotency_key: str
    fingerprint: str
    type: str
    target_type: str | None
    target_value: str | None
    scheduled_at: datetime | None
    expiry_at: datetime | None
    correlation: str | None
    # -- letter --
    title: str | None
    body: str | None
    action_data: dict[str, Any] | None
    llm: dict[str, Any] | None
    # The product's own email (EM-1): {subject, text[, html]}, sent to
    # the provider as it came; None -- the email is composed as before.
    email: dict[str, str] | None
    # The link to the audio body of an llm letter (P5-2) -- a field of
    # the ENVELOPE, beside the letter, not inside it: comms reads the
    # envelope and never the letter.
    llm_audio: dict[str, Any] | None
    # The language of a letter to an address (G2): no recipient to take
    # it from. Only beside `target_type: address`; the service checks it
    # against LANGUAGES.
    language: str | None = None
    # The HTML of the letter's content, sent in the brand's frame (M-3,
    # validate_content_html): part of the letter; None -- the email is
    # composed as before.
    content_html: str | None = None
    # What the Telegram message has besides its text (TI-4, TI-5,
    # validate_telegram_block): {buttons: rows of {name, data}, one_shot}
    # and one of edit_of and file at most; None -- nothing.
    telegram: dict[str, Any] | None = None


@dataclass(frozen=True)
class RejectedNotificationRequest:
    """A request whose key is readable but which cannot be parsed.

    Not an exception: it is recorded under its key (handlers.py), the
    product's side of the responsibility line (spec §5.4).
    """

    idempotency_key: str
    fingerprint: str
    reason: str


@dataclass(frozen=True)
class UserUpserted:
    recipient_id: UUID
    version: int
    telegram_id: int | None
    email: str | None
    locale: str | None
    timezone: str | None
    active: bool
    # The roles of the person (O-3, the form of 4.6 section 4): a set,
    # sorted; none -- the field absent, or [] -- is no role.
    roles: tuple[str, ...] = ()


@dataclass(frozen=True)
class UserDeleted:
    recipient_id: UUID
    version: int


@dataclass(frozen=True)
class GroupChanged:
    group_key: str
    recipient_id: UUID
    member: bool


@dataclass(frozen=True)
class SectionMembershipChanged:
    """One operator declared (or undeclared) as serving one section.

    The section travels as a KEY, never as an id. Section ids live in
    this service's database and do not survive its teardown, so a
    product that stored one would be pointing at nothing after a
    rebuild -- the key is the only stable name the two sides share.
    """

    section_key: str
    section_label: str
    operator_id: UUID
    member: bool


@dataclass(frozen=True)
class ReminderCancel:
    types: list[str]
    # The envelope correlation of the jobs to cancel (F1.3): matched by
    # equality against notifications.correlation, never inside the
    # letter.
    correlation: str
    target_type: str | None
    target_value: str | None


ParsedEvent = (
    NotificationRequest
    | RejectedNotificationRequest
    | UserUpserted
    | UserDeleted
    | GroupChanged
    | SectionMembershipChanged
    | ReminderCancel
)


# ---------------------------------------------------------------------------
# Field-level validators
# ---------------------------------------------------------------------------


def _require(data: dict[str, Any], key: str, event: str) -> Any:
    """Presence check: the KEY must exist (its value may be null where
    the schema says so -- snapshot discipline needs explicit nulls)."""
    if key not in data:
        raise ValidationError(
            f"{event}: required field {key!r} is missing"
        )
    return data[key]


def _string(value: Any, field: str, event: str, *, max_len: int) -> str:
    if not isinstance(value, str) or not value:
        raise ValidationError(
            f"{event}: field {field!r} must be a non-empty string"
        )
    if len(value) > max_len:
        raise ValidationError(
            f"{event}: field {field!r} exceeds {max_len} characters"
        )
    return value


def _optional_string(
    value: Any, field: str, event: str, *, max_len: int | None,
) -> str | None:
    """A nullable string, bounded like its column.

    max_len is REQUIRED, not defaulted: a nullable field is still a
    field with a column behind it, and the two values that used to
    arrive here unbounded (email, timezone) reached the INSERT and came
    back as a database error. An optional value is optional, not
    unmeasured. None says so in the call: a field bounded by its FORM,
    which a narrower rule holds (the snapshot's locale, two or three
    letters -- app/audience/sync.py, for both write paths).
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValidationError(
            f"{event}: field {field!r} must be a string or null"
        )
    if max_len is not None and len(value) > max_len:
        raise ValidationError(
            f"{event}: field {field!r} exceeds {max_len} characters"
        )
    return value


def _bool(value: Any, field: str, event: str) -> bool:
    if not isinstance(value, bool):
        raise ValidationError(
            f"{event}: field {field!r} must be a boolean"
        )
    return value


def _int(
    value: Any,
    field: str,
    event: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    # bool is an int subclass -- reject it explicitly: "telegram_id":
    # true is a producer bug, not id 1.
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValidationError(
            f"{event}: field {field!r} must be an integer"
        )
    # The range, where given, is the COLUMN's range: an integer outside
    # it is not a large value, it is a broken one, and unbounded it
    # reaches the INSERT.
    if minimum is not None and value < minimum:
        raise ValidationError(
            f"{event}: field {field!r} is below {minimum}"
        )
    if maximum is not None and value > maximum:
        raise ValidationError(
            f"{event}: field {field!r} exceeds {maximum}"
        )
    return value


def _uuid(value: Any, field: str, event: str) -> UUID:
    if not isinstance(value, str):
        raise ValidationError(
            f"{event}: field {field!r} must be a uuid string"
        )
    try:
        return UUID(value)
    except ValueError as exc:
        raise ValidationError(
            f"{event}: field {field!r} is not a valid uuid"
        ) from exc


def _datetime(value: Any, field: str, event: str) -> datetime:
    """ISO-8601 WITH timezone. A naive timestamp is ambiguous across
    the product/comms boundary and is rejected outright."""
    if not isinstance(value, str):
        raise ValidationError(
            f"{event}: field {field!r} must be an iso8601 string"
        )
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValidationError(
            f"{event}: field {field!r} is not valid iso8601"
        ) from exc
    if parsed.tzinfo is None:
        raise ValidationError(
            f"{event}: field {field!r} must carry a timezone offset "
            f"(naive timestamps are ambiguous on the wire)"
        )
    try:
        parsed.astimezone(UTC)
    except OverflowError as exc:
        # A value of the class check_event_data refuses (EM-1 FIX-2):
        # the year 1 at +01:00 is a datetime Python holds and a
        # timestamptz nobody can send -- in UTC it lies before the year
        # 1 (or, at 9999 and a negative offset, after 9999). The driver
        # refused it at the INSERT; here it is a refusal under the key.
        raise ValidationError(
            f"{event}: field {field!r} lies outside the range of a "
            f"timestamp (in UTC before the year 1 or after 9999)"
        ) from exc
    return parsed


def _is_scalar(value: Any) -> bool:
    return isinstance(value, _SCALAR_TYPES)


# THE DATA OF AN EVENT: ONE READER, ONE CHECK (EM-1 FIX, FIX-2).
#
# load_event_data is the only json.loads of an event's `data`: parse_event
# reads through it. check_event_data is the only walk over what
# it read -- iterative, so no depth of the data costs a frame -- and
# parse_event runs it first, before any rule that names a field or walks
# a value. One class is refused there: JSON the intake would let through
# and the parse, the database or the driver would then fail on --
#   - a STRING the database cannot store: Postgres keeps no NUL in text
#     or jsonb, and the driver sends UTF-8, which a lone surrogate
#     ("\ud800", valid JSON, a Python string) does not have;
#   - a NUMBER that is no JSON number comms can store: NaN, Infinity and
#     -Infinity (Python's json reads them), a literal past the float
#     range (1e309 -- read as infinity), an integer past Python's digit
#     limit (a ValueError of the decoder, not a JSONDecodeError);
#   - data nested deeper than MAX_JSON_DEPTH.
# The reader MARKS the numbers (_NOT_STORABLE) rather than raising, so a
# request's key stays readable and the refusal goes under it -- the line's
# principle: a refusal under the product's key wherever the key can be
# read. What cannot be read at all -- a nesting past the decoder's own
# recursion, broken JSON -- leaves no key: the entry is dropped. (A date is a
# value of the same class; it is a field's own rule, _datetime.)
# The string rule is the one the REST bodies use too: app/core/storable.py.
_NO_NUMBER = (
    "a number comms cannot store (NaN, Infinity, past the float range or "
    "past the digit limit)"
)


class _NotStorable:
    """What the reader puts where the JSON held a number comms cannot
    store. check_event_data refuses it; nothing writes it anywhere."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "<not a storable number>"


_NOT_STORABLE = _NotStorable()


def _float_or_mark(text: str) -> float | _NotStorable:
    value = float(text)
    return value if math.isfinite(value) else _NOT_STORABLE


def _int_or_mark(text: str) -> int | _NotStorable:
    try:
        return int(text)
    except ValueError:  # past sys.get_int_max_str_digits()
        return _NOT_STORABLE


def load_event_data(text: str, event: str) -> dict[str, Any]:
    """An event's `data` as a JSON object, or a ValidationError: the ONE
    reader of event data (see above)."""
    try:
        data = json.loads(
            text,
            parse_constant=lambda _name: _NOT_STORABLE,
            parse_float=_float_or_mark,
            parse_int=_int_or_mark,
        )
    except json.JSONDecodeError as exc:
        raise ValidationError(
            f"{event}: data is not valid JSON: {exception_text(exc)}"
        ) from exc
    except RecursionError as exc:
        raise ValidationError(
            f"{event}: data is nested deeper than {MAX_JSON_DEPTH} levels"
        ) from exc
    if not isinstance(data, dict):
        raise ValidationError(f"{event}: data must be a JSON object")
    return data


def _refuse_unknown(
    where: str, given: Iterable[Any], allowed: AbstractSet[str],
    hint: str = "",
) -> None:
    """Refuse the keys of a closed object that the contract does not
    declare: how many, and the names allowed -- never the unknown names
    themselves. A key the product sent is its data as much as a value
    is ({"Ivan Petrov, HIV+": 1}), and a refusal under the key is written
    down (R-J). `where` ends where the count goes: "<event>:" or
    "<event>: email has"."""
    count = sum(1 for key in given if key not in allowed)
    if count:
        raise ValidationError(
            f"{where} {count} unknown field(s); allowed: "
            f"{', '.join(sorted(allowed))}{hint}"
        )


def _defects(data: dict[str, Any]) -> Iterator[tuple[str, str]]:
    """Every thing in the data that comms cannot take, as (kind, the
    top-level field) -- kind "name", "string", "number" or "depth" -- in
    order. Iterative: a stack, never a recursion. The parse takes the
    first (_first_defect)."""
    for name, value in data.items():
        if not storable(name):
            yield "name", name
            continue
        stack: list[tuple[Any, int]] = [(value, 2)]
        while stack:
            item, depth = stack.pop()
            if item is _NOT_STORABLE:
                yield "number", name
            elif isinstance(item, str):
                if not storable(item):
                    yield "string", name
            elif isinstance(item, dict | list):
                if depth > MAX_JSON_DEPTH:
                    yield "depth", name
                    continue
                if isinstance(item, dict):
                    for key, child in item.items():
                        if not storable(key):
                            yield "string", name
                        stack.append((child, depth + 1))
                else:
                    stack.extend((child, depth + 1) for child in item)


def _first_defect(data: dict[str, Any]) -> tuple[str, str] | None:
    """The first defect of the data (_defects), or None."""
    return next(_defects(data), None)


def check_event_data(data: dict[str, Any], event: str) -> None:
    """Refuse the first defect of the data (see above), naming the
    top-level field, never the value. A field the contract declares is
    named; any other name is the product's data -- this runs before the
    unknown fields are refused -- and is not repeated (R-J), nor is a
    field NAME that is itself a string the database cannot store: the
    reason is written down too (a refusal under the key)."""
    defect = _first_defect(data)
    if defect is None:
        return
    kind, name = defect
    if kind == "name":
        raise ValidationError(f"{event}: a field name is {UNSTORABLE}")
    said = f"field {name!r}" if name in fields(event) else "an unknown field"
    if kind == "string":
        raise ValidationError(f"{event}: {said} is {UNSTORABLE}")
    if kind == "number":
        raise ValidationError(f"{event}: {said} holds {_NO_NUMBER}")
    raise ValidationError(
        f"{event}: {said} is nested deeper than {MAX_JSON_DEPTH} levels"
    )


# The fields of the product's own email and their limits, in the
# contract's order; which of them are required; the form of the subject
# (one line).
EMAIL_LETTER_LIMITS = {
    name: number(prop(EVENT_NOTIFICATION_REQUEST, "email", name), "maxLength")
    for name in prop(EVENT_NOTIFICATION_REQUEST, "email")["properties"]
}
_EMAIL_REQUIRED = frozenset(prop(EVENT_NOTIFICATION_REQUEST, "email")["required"])
_EMAIL_SUBJECT_FORM = re.compile(
    prop(EVENT_NOTIFICATION_REQUEST, "email", "subject")["pattern"]
)


def validate_email_letter(
    letter: Any, *, event: str = EVENT_NOTIFICATION_REQUEST,
) -> dict[str, str]:
    """The FORM of the product's own email (EM-1): `subject` and `text`
    required, `html` optional; each a string with something besides
    whitespace in it, within its limit in characters
    (EMAIL_LETTER_LIMITS); the subject on one line. Nothing is
    rewritten -- not a character of the subject, the text or the HTML:
    the provider gets them as they came. A subject with a line break is
    REFUSED rather than cleaned (FIX-2): the composed email cleans its
    own (formatters._clean_subject), the ready one is the product's, and
    a refusal under its key tells the product. `html: null` is no HTML,
    and is not kept.

    Every refusal names a field, never a value: the reason is recorded
    under the product's key, and the letter must not land there.
    """
    if not isinstance(letter, dict):
        raise ValidationError(f"{event}: email must be a JSON object")
    _refuse_unknown(f"{event}: email has", letter, EMAIL_LETTER_LIMITS.keys())
    kept: dict[str, str] = {}
    for name, limit in EMAIL_LETTER_LIMITS.items():
        value = letter.get(name)
        if value is None:
            if name not in _EMAIL_REQUIRED:
                continue
            raise ValidationError(
                f"{event}: email needs the field {name!r}"
            )
        if not isinstance(value, str) or not _NOT_BLANK.search(value):
            raise ValidationError(
                f"{event}: email.{name} must be a string with more than "
                f"whitespace in it"
            )
        if len(value) > limit:
            raise ValidationError(
                f"{event}: email.{name} exceeds {limit} characters"
            )
        if name == "subject" and not _EMAIL_SUBJECT_FORM.fullmatch(value):
            raise ValidationError(
                f"{event}: email.subject must hold no line break"
            )
        kept[name] = value
    return kept


CONTENT_HTML_FIELD = "content_html"

# A tag of the three no HTML of a letter carries (app/profile/email_html.py
# FORBIDDEN_TAGS), found WITHOUT PARSING (M-3): where a browser would open
# one -- "<" or "</" right before the name, the name in ASCII letters of
# any case, then a space of HTML, "/", ">" or the end. "< script" is text
# to a browser and passes; so do "<scripts>" and "<formula>", other names.
# ASCII: Python's IGNORECASE alone would take U+017F, the long s, for "s", which
# no browser does. A tag inside a comment or an attribute's value is
# refused too: the HTML is not parsed, and one refusal too many is the
# safe side.
_FORBIDDEN_TAG = re.compile(
    r"</?(" + "|".join(sorted(FORBIDDEN_TAGS)) + r")(?=[\s/>]|\Z)",
    re.IGNORECASE | re.ASCII,
)


def validate_content_html(
    value: Any, *, event: str = EVENT_NOTIFICATION_REQUEST,
) -> str:
    """The FORM of the HTML of a letter's content (M-3): a string with
    something besides whitespace in it, at most MAX_EMAIL_HTML_BYTES in
    UTF-8, holding no <script>, <iframe> or <form> in any case
    (_FORBIDDEN_TAG). Nothing else of it is read, and nothing of it is
    changed: it goes into the brand's frame as it came. Every refusal
    names the field -- and a tag by its name of the three --, never the
    value."""
    if not isinstance(value, str) or not _NOT_BLANK.search(value):
        raise ValidationError(
            f"{event}: field {CONTENT_HTML_FIELD!r} must be a string with "
            f"more than whitespace in it"
        )
    if len(value.encode("utf-8")) > MAX_EMAIL_HTML_BYTES:
        raise ValidationError(
            f"{event}: field {CONTENT_HTML_FIELD!r} exceeds "
            f"{MAX_EMAIL_HTML_BYTES} bytes in UTF-8"
        )
    found = _FORBIDDEN_TAG.search(value)
    if found is not None:
        raise ValidationError(
            f"{event}: field {CONTENT_HTML_FIELD!r} holds a "
            f"<{found.group(1).lower()}> tag: no script, iframe or form in "
            f"the HTML of a letter"
        )
    return value


_TELEGRAM = prop(EVENT_NOTIFICATION_REQUEST, "telegram")
_ROWS = prop(EVENT_NOTIFICATION_REQUEST, "telegram", "buttons")
_BUTTON = prop(EVENT_NOTIFICATION_REQUEST, "telegram", "buttons", ITEMS, ITEMS)
_BUTTON_NAME = _BUTTON["properties"]["name"]
_BUTTON_NAME_FORM = re.compile(_BUTTON_NAME["pattern"])
MAX_BUTTONS = number(_ROWS, "x-maxButtons")
MAX_BUTTON_DATA_BYTES = number(_BUTTON["properties"]["data"], "x-maxUtf8Bytes")


def _telegram_button(button: Any, event: str) -> dict[str, str]:
    where = "telegram.buttons"
    if not isinstance(button, dict):
        raise ValidationError(f"{event}: a button of {where} must be a JSON object")
    _refuse_unknown(
        f"{event}: a button of {where} has", button, _BUTTON["properties"].keys(),
    )
    name, data = button.get("name"), button.get("data")
    if (
        not isinstance(name, str)
        or len(name) > number(_BUTTON_NAME, "maxLength")
        or not _BUTTON_NAME_FORM.fullmatch(name)
    ):
        raise ValidationError(
            f"{event}: {where}[].name must be 1 to "
            f"{_BUTTON_NAME['maxLength']} characters of a-z, 0-9 and _"
        )
    if not isinstance(data, str) or not data:
        raise ValidationError(f"{event}: {where}[].data must be a non-empty string")
    if len(data.encode("utf-8")) > MAX_BUTTON_DATA_BYTES:
        raise ValidationError(
            f"{event}: {where}[].data exceeds {MAX_BUTTON_DATA_BYTES} bytes "
            f"in UTF-8"
        )
    return {"name": name, "data": data}


def _telegram_rows(rows: Any, event: str) -> list[list[dict[str, str]]]:
    if not isinstance(rows, list) or not all(
        isinstance(row, list) and row for row in rows
    ):
        raise ValidationError(
            f"{event}: telegram.buttons must be a list of non-empty rows of buttons"
        )
    count = sum(len(row) for row in rows)
    if count > MAX_BUTTONS:
        raise ValidationError(
            f"{event}: telegram.buttons has {count} buttons; the limit is "
            f"{MAX_BUTTONS}"
        )
    return [[_telegram_button(button, event) for button in row] for row in rows]


def validate_telegram_block(
    block: Any, *, event: str = EVENT_NOTIFICATION_REQUEST,
) -> dict[str, Any]:
    """The FORM of a request's `telegram` (TI-4, TI-5): buttons, a file, or
    an edit. In what it returns `buttons` and `one_shot` are always there,
    `edit_of` and `file` when given. Whose data it is comms does not ask: a
    refusal names the field, never a value."""
    if not isinstance(block, dict):
        raise ValidationError(f"{event}: telegram must be a JSON object")
    _refuse_unknown(
        f"{event}: telegram has", block, _TELEGRAM["properties"].keys(),
    )
    references: dict[str, str] = {}
    for field in ("edit_of", "file"):
        if field not in block:
            continue
        reference = block[field]
        longest = number(_TELEGRAM["properties"][field], "maxLength")
        if not isinstance(reference, str) or not 1 <= len(reference) <= longest:
            raise ValidationError(
                f"{event}: telegram.{field} must be a string of 1 to "
                f"{longest} characters"
            )
        references[field] = reference
    edit = "edit_of" in references
    if edit and "file" in references:
        raise ValidationError(
            f"{event}: telegram.edit_of and telegram.file exclude each other: "
            f"an edit does not change the file"
        )
    if edit and "buttons" not in block:
        raise ValidationError(
            f"{event}: telegram.edit_of needs telegram.buttons: an edit "
            f"replaces the buttons, an empty list leaves none"
        )
    if not references and "buttons" not in block:
        raise ValidationError(
            f"{event}: telegram must carry buttons, file or edit_of"
        )
    rows = _telegram_rows(block.get("buttons", []), event)
    if not rows and not edit and "buttons" in block:
        raise ValidationError(
            f"{event}: telegram.buttons may be empty only with telegram.edit_of"
        )
    one_shot = _bool(block.get("one_shot", False), "telegram.one_shot", event)
    if one_shot and not rows:
        raise ValidationError(
            f"{event}: telegram.one_shot needs telegram.buttons"
        )
    return {**references, "buttons": rows, "one_shot": one_shot}


def validate_action_data(
    action_data: Any, *, event: str = EVENT_NOTIFICATION_REQUEST
) -> dict[str, Any]:
    """Enforce the action_data rules (the contract's `action_data` of
    `notification_request`).

    The early line of defense (item 5): everything here would
    otherwise fail LATER and WORSE -- an empty key would name no
    variable and no parameter, a list variable would render as
    "['a', 'b']" in a user-facing message, a non-scalar param would
    blow up deep-link encoding at delivery after burning a resolve.

    AND A SIZE (PERF-3): at most MAX_ACTION_DATA_BYTES of compact UTF-8
    JSON, the whole object -- it is written to the job's row and read at
    every delivery. Measured, never read: the refusal names the field
    and the limit.
    """
    if not isinstance(action_data, dict):
        raise ValidationError(
            f"{event}: action_data must be a JSON object"
        )
    size = len(json.dumps(
        action_data, ensure_ascii=False, separators=(",", ":"),
    ).encode("utf-8", "surrogatepass"))
    if size > MAX_ACTION_DATA_BYTES:
        raise ValidationError(
            f"{event}: field 'action_data' is larger than "
            f"{MAX_ACTION_DATA_BYTES} bytes of JSON"
        )
    for key, value in action_data.items():
        if not isinstance(key, str) or not key:
            raise ValidationError(
                f"{event}: action_data keys must be non-empty strings"
            )
        if key == "action":
            if not isinstance(value, str) or not value:
                raise ValidationError(
                    f"{event}: action_data.action must be a non-empty "
                    f"string"
                )
        elif key == "params":
            if not isinstance(value, dict):
                raise ValidationError(
                    f"{event}: action_data.params must be a JSON object"
                )
            for p_key, p_value in value.items():
                if not isinstance(p_key, str) or not p_key:
                    raise ValidationError(
                        f"{event}: action_data.params keys must be "
                        f"non-empty strings"
                    )
                if not _is_scalar(p_value):
                    # The key is the product's, never said (R-J).
                    raise ValidationError(
                        f"{event}: action_data.params: a parameter must "
                        f"be a scalar (str/int/float/bool/null), got a "
                        f"value of type {type(p_value).__name__}"
                    )
        else:
            # A template variable: must survive str.format_map into
            # user-facing text -- scalars only.
            # The key is the product's, never said (R-J).
            if not _is_scalar(value):
                raise ValidationError(
                    f"{event}: action_data: a template variable must be "
                    f"a scalar (str/int/float/bool/null), got a value of "
                    f"type {type(value).__name__}"
                )
    return action_data


# The fields of an llm letter (P5-1, the contract's `llm`): the chat
# messages (required), the response schema the provider's structured
# output holds the answer to, and the model's parameters.
LLM_LETTER_FIELDS = frozenset(
    prop(EVENT_NOTIFICATION_REQUEST, "llm")["properties"]
)

# Request fields the TRANSPORT writes (app/engine/formatters.py
# LLMFormatter): the model is the key set's, the routing block is the
# gateway's conditions (spec §12.1), the answer comes whole (no stream).
# A `params` key among them would let the letter override the
# transport -- refused, not dropped. The contract's names `llm.params`
# may not take.
LLM_RESERVED_PARAMS = frozenset(
    prop(EVENT_NOTIFICATION_REQUEST, "llm", "params")["propertyNames"]["not"]["enum"]
)


def validate_llm_letter(
    letter: Any, *, event: str = EVENT_NOTIFICATION_REQUEST,
) -> dict[str, Any]:
    """The FORM of an llm letter -- types and field names, never what
    the messages say (spec §14.2: comms does not read the letter). The
    messages and the schema are handed to the model as they came.

    Every refusal names a field or a position, never a value: the
    reason is recorded under the product's key, and the letter's text
    must not land there.
    """
    if not isinstance(letter, dict):
        raise ValidationError(f"{event}: llm must be a JSON object")
    _refuse_unknown(f"{event}: llm has", letter, LLM_LETTER_FIELDS)
    messages = _require(letter, "messages", f"{event}: llm")
    if not isinstance(messages, list) or not messages:
        raise ValidationError(
            f"{event}: llm.messages must be a non-empty list of chat "
            f"messages"
        )
    for index, message in enumerate(messages):
        where = f"{event}: llm.messages[{index}]"
        if not isinstance(message, dict):
            raise ValidationError(f"{where} must be a JSON object")
        role = message.get("role")
        if not isinstance(role, str) or not role:
            raise ValidationError(f"{where}.role must be a non-empty string")
        if "content" not in message or not isinstance(
            message["content"], (str, list),
        ):
            raise ValidationError(
                f"{where}.content must be a string or a list of content "
                f"parts"
            )
    if "response_format" in letter and not isinstance(
        letter["response_format"], dict,
    ):
        raise ValidationError(
            f"{event}: llm.response_format must be a JSON object"
        )
    if "params" in letter:
        params = letter["params"]
        if not isinstance(params, dict):
            raise ValidationError(f"{event}: llm.params must be a JSON object")
        reserved = sorted(str(k) for k in params if k in LLM_RESERVED_PARAMS)
        if reserved:
            raise ValidationError(
                f"{event}: llm.params may not set "
                f"{', '.join(map(repr, reserved))}: the transport writes "
                f"them (the model is the key set's, the routing is the "
                f"gateway's, the schema is llm.response_format)"
            )
    return letter


# The fields of `llm_audio` (P5-2): the signed link to the body and the
# audio format the model is told (the `format` of an input_audio part) --
# its characters and its length, the contract's.
LLM_AUDIO_FIELDS = frozenset(
    prop(EVENT_NOTIFICATION_REQUEST, "llm_audio")["properties"]
)
_AUDIO_FORMAT = prop(EVENT_NOTIFICATION_REQUEST, "llm_audio", "format")
_AUDIO_FORMAT_RE = re.compile(_AUDIO_FORMAT["pattern"])
_MIN_AUDIO_FORMAT_LEN = number(_AUDIO_FORMAT, "minLength")
_MAX_AUDIO_FORMAT_LEN = number(_AUDIO_FORMAT, "maxLength")


def validate_llm_audio(
    audio: Any, *, event: str = EVENT_NOTIFICATION_REQUEST,
) -> dict[str, Any]:
    """The FORM of the link to an audio body. Every refusal names a
    field, never the link: it is signed, and the reason is recorded
    under the product's key. Whether the link may be fetched -- whether
    it is on the product's storage, PRODUCT_STORAGE_ADDRESS -- is decided
    at intake against the live settings (app/engine/service.py
    create_notification)."""
    if not isinstance(audio, dict):
        raise ValidationError(f"{event}: llm_audio must be a JSON object")
    _refuse_unknown(f"{event}: llm_audio has", audio, LLM_AUDIO_FIELDS)
    url = _require(audio, "url", f"{event}: llm_audio")
    if not isinstance(url, str) or not url or len(url) > MAX_LLM_AUDIO_URL_LEN:
        raise ValidationError(
            f"{event}: llm_audio.url must be a non-empty string of at most "
            f"{MAX_LLM_AUDIO_URL_LEN} characters"
        )
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        raise ValidationError(
            f"{event}: llm_audio.url is not a URL"
        ) from None
    if (
        parts.scheme not in ("http", "https")
        or not parts.hostname
        or parts.username is not None
        or parts.password is not None
        or parts.fragment
        or any(ch.isspace() for ch in url)
        or port == 0
    ):
        raise ValidationError(
            f"{event}: llm_audio.url must be an http(s) URL with a host and "
            f"no credentials, fragment or spaces"
        )
    fmt = _require(audio, "format", f"{event}: llm_audio")
    if (
        not isinstance(fmt, str)
        or not _MIN_AUDIO_FORMAT_LEN <= len(fmt) <= _MAX_AUDIO_FORMAT_LEN
        or _AUDIO_FORMAT_RE.fullmatch(fmt) is None
    ):
        raise ValidationError(
            f"{event}: llm_audio.format must be "
            f"{_MIN_AUDIO_FORMAT_LEN}..{_MAX_AUDIO_FORMAT_LEN} lower-case "
            f"letters or digits (an audio format: wav, mp3, ...)"
        )
    return audio


def _validate_target(
    target_type: Any, target_value: Any, event: str, *, address: bool = False,
) -> tuple[str, str]:
    """Per-target_type form check for target_value (early signal; the
    membership/type checks happen downstream).

    THE TARGET "address" (G2) only where `address` -- a request
    (notification_request), never a cancel: a job to an address keeps
    no address to match. Its value is one e-mail address by the strict
    rule (R-1, app/core/email_address.py): exactly one @, no whitespace,
    nothing unprintable, none of the brackets, quote, backslash, colon,
    comma, semicolon, a domain of labels none empty, at most
    MAX_EMAIL_LEN; a refusal names the field and
    the rule, never the value -- the address is a person's.

    THE LENGTH FIRST, for every target type (R-2): a uuid form passes
    UUID() at any length (it drops every '-', 'urn:' and 'uuid:'), and
    the value is kept as sent -- past the column's width it failed at
    the INSERT, and the request was held with its person behind it. A
    refusal here names the field and the width, never the value.
    """
    if address and target_type == ADDRESS_TARGET:
        found = email_address(target_value)
        if isinstance(found, EmailFlaw):
            raise ValidationError(
                f"{event}: field 'target_value' must be one e-mail address "
                f"when target_type is {ADDRESS_TARGET}: it {found.rule}"
            )
        return ADDRESS_TARGET, target_value
    if target_type not in (
        TargetType.USER,
        TargetType.GROUP,
        TargetType.ALL,
    ):
        kinds = "user/group/all/address" if address else "user/group/all"
        raise ValidationError(
            f"{event}: target_type must be one of {kinds}, "
            f"got a value of type {type(target_type).__name__}, none of them"
        )
    if isinstance(target_value, str) and len(target_value) > MAX_TARGET_VALUE_LEN:
        raise ValidationError(
            f"{event}: field 'target_value' exceeds "
            f"{MAX_TARGET_VALUE_LEN} characters"
        )
    if target_type == TargetType.USER:
        # Must be a uuid string (bare product user id).
        _uuid(target_value, "target_value", event)
        return str(target_type), str(target_value)
    if target_type == TargetType.GROUP:
        value = _string(
            target_value, "target_value", event,
            max_len=MAX_GROUP_KEY_LEN,
        )
        return str(target_type), value
    # ALL: "*" by convention -- anything else is a producer bug worth
    # a loud rejection, not a silent ignore.
    if target_value != "*":
        raise ValidationError(
            f'{event}: target_value must be "*" when target_type is '
            f"all, got another value, of type {type(target_value).__name__}"
        )
    return str(target_type), "*"


# ---------------------------------------------------------------------------
# Envelope + per-event parsing
# ---------------------------------------------------------------------------


def entry_field_name(name: str | bytes) -> str:
    """A stream entry's field name as text that can always be written
    and printed: UTF-8 where it is UTF-8, a backslash escape for every
    byte that is not. The one form a name takes in a refusal and in the
    consumer (app/transport/consumer.py)."""
    if isinstance(name, bytes):
        return name.decode("utf-8", errors="backslashreplace")
    return name


def _decode_entry(fields: dict[Any, Any]) -> dict[str, str]:
    """Every field name and value of the entry as UTF-8 text -- but the
    request id's.

    The frame is UTF-8 (section 7); a byte that is not refuses the
    ENTRY here, naming the field the contract names (any other field
    of the entry is the product's, R-J), so that it is dropped like any
    other broken frame. A decode error left to escape would end the
    consumer's process -- and the restart would replay the same entry
    from the pending list, forever (the poison-pill rule in
    app/transport/consumer.py).

    THE REQUEST ID IS LEFT OUT (W3-2): protocol 9.6 -- an event is never
    refused because of its request_id. Not UTF-8, it would have refused
    the entry here; the consumer reads it from the raw entry, and one not
    of its form is replaced by comms' own.
    """
    decoded: dict[str, str] = {}
    for key, value in fields.items():
        name = entry_field_name(key)
        if name == ENVELOPE_REQUEST_ID_FIELD:
            continue
        # A field of the entry the contract does not name is the
        # product's, never said (R-J); a name not UTF-8 is none of them.
        if not _is_utf8(key):
            raise ValidationError("envelope: a field name is not UTF-8")
        if not _is_utf8(value):
            said = (
                f"field {name!r}" if name in _ENVELOPE_FIELDS
                else "an unknown field"
            )
            raise ValidationError(f"envelope: {said} is not UTF-8")
        decoded[name] = value.decode("utf-8") if isinstance(value, bytes) else value
    return decoded


def _is_utf8(value: str | bytes) -> bool:
    if not isinstance(value, bytes):
        return True
    try:
        value.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def parse_event(fields: dict[Any, Any]) -> ParsedEvent:
    """Parse one stream entry's field map into a typed event.

    Raises ValidationError (the entry dropped) on ANY malformation:
    a field name or value that is not UTF-8, missing envelope fields,
    unknown event name, broken JSON, missing or unsupported schema
    version, schema violations -- EXCEPT for a notification_request
    whose key is readable, which comes back as a
    RejectedNotificationRequest (see _parse_notification_intake).
    """
    _check_data_size(fields)
    decoded = _decode_entry(fields)

    if ENVELOPE_EVENT_FIELD not in decoded:
        raise ValidationError(
            f"envelope: field {ENVELOPE_EVENT_FIELD!r} is missing"
        )
    if ENVELOPE_DATA_FIELD not in decoded:
        raise ValidationError(
            f"envelope: field {ENVELOPE_DATA_FIELD!r} is missing"
        )

    event = decoded[ENVELOPE_EVENT_FIELD]
    if event not in KNOWN_EVENTS:
        raise ValidationError(
            f"envelope: unknown event: field {ENVELOPE_EVENT_FIELD!r} names "
            f"none of {', '.join(sorted(KNOWN_EVENTS))}"
        )

    data = load_event_data(decoded[ENVELOPE_DATA_FIELD], event)
    if event == EVENT_NOTIFICATION_REQUEST:
        # The key first, then check_event_data under it -- see there.
        return _parse_notification_intake(data, _raw_data(fields))
    # Every other event: what comms cannot take is a malformation of the
    # event, refused first -- dropped at once, never a database error and
    # its retries.
    check_event_data(data, event)
    _check_version(data, event)
    return _PARSERS[event](data)


def _check_data_size(fields: dict[Any, Any]) -> None:
    """Refuse an entry whose `data` is larger than MAX_EVENT_DATA_BYTES
    -- by its length, BEFORE a byte of it is decoded or parsed (PERF-3).
    The refusal names the field and the limit, never the value; it is a
    defect like any other here, the entry dropped, and the line of the
    drop does not read the data either (it hashes the bytes)."""
    for key, value in fields.items():
        if entry_field_name(key) != ENVELOPE_DATA_FIELD:
            continue
        size = len(value) if isinstance(value, bytes) else len(
            str(value).encode("utf-8")
        )
        if size > MAX_EVENT_DATA_BYTES:
            raise ValidationError(
                f"envelope: field {ENVELOPE_DATA_FIELD!r} is larger than "
                f"{MAX_EVENT_DATA_BYTES} bytes"
            )


def _raw_data(fields: dict[Any, Any]) -> bytes:
    """The `data` field's bytes exactly as the stream delivered them."""
    for key, value in fields.items():
        if entry_field_name(key) == ENVELOPE_DATA_FIELD:
            return value if isinstance(value, bytes) else value.encode("utf-8")
    raise AssertionError("parse_event checked the data field first")


def _check_version(data: dict[str, Any], event: str) -> None:
    # Version barrier (review 3c amendment A): validated on EVERY
    # event, from day one with a single version -- a v2 payload must
    # never be silently parsed under v1 semantics. STRICTLY an int
    # (review 3c.1): Python's `True == 1` and `1.0 == 1` would
    # otherwise let "v": true / "v": 1.0 slip through a bare
    # membership test.
    version = data.get("v")
    if (
        not isinstance(version, int)
        or isinstance(version, bool)
        or version not in SUPPORTED_SCHEMA_VERSIONS
    ):
        raise ValidationError(
            f"{event}: unsupported schema version: field 'v' holds a value "
            f"of type {type(version).__name__}, none of the supported ("
            f"{sorted(SUPPORTED_SCHEMA_VERSIONS)}, strictly an "
            f"integer); a missing 'v' is a producer bug"
        )


# The closed field set of notification_request (F1.2): the contract's --
# the frame's version, the envelope comms reads, the letter it carries
# and never interprets (each field's `description` says which). Anything
# else refuses the request.
_NOTIFICATION_REQUEST_FIELDS = fields(EVENT_NOTIFICATION_REQUEST)


def _parse_notification_intake(
    data: dict[str, Any], raw: bytes,
) -> NotificationRequest | RejectedNotificationRequest:
    """The key first, then everything else.

    The key is read BEFORE any other rule, so that a malformed title
    does not take a readable key down with it: once the key
    is known, every refusal has an address (spec §6.3). An unreadable
    key raises -- see the KNOWN CEILING in the module header.
    """
    event = EVENT_NOTIFICATION_REQUEST
    idempotency_key = _string(
        _require(data, "idempotency_key", event),
        "idempotency_key", event, max_len=MAX_IDEMPOTENCY_KEY_LEN,
    )
    if not storable(idempotency_key):
        # A key that cannot be stored cannot carry a refusal either:
        # this is the unreadable key's path -- the entry dropped (spec
        # §6.3), its line keeping the address and never the letter.
        raise ValidationError(
            f"{event}: field 'idempotency_key' is {UNSTORABLE}; a refusal "
            f"cannot be recorded under it"
        )
    fingerprint = stream_fingerprint(raw)
    try:
        _check_version(data, event)
        return _parse_notification_request(data, idempotency_key, fingerprint)
    except ValidationError as exc:
        return RejectedNotificationRequest(
            idempotency_key=idempotency_key,
            fingerprint=fingerprint,
            reason=exception_text(exc),
        )


def _parse_notification_request(
    data: dict[str, Any], idempotency_key: str, fingerprint: str,
) -> NotificationRequest:
    event = EVENT_NOTIFICATION_REQUEST

    # WHAT COMMS CANNOT TAKE, FIRST (check_event_data): past the readable
    # key it is a refusal under the key -- naming the field, never the
    # value -- not a database error at the INSERT, nor a walk out of
    # stack.
    check_event_data(data, event)

    _refuse_unknown(
        f"{event}:", data, _NOTIFICATION_REQUEST_FIELDS,
        ". The channel is chosen by the profile, per type -- a request "
        "never names it",
    )

    # Type declaration is checked in the handler against the live
    # registry (create_notification); here only the string form.
    type_ = _string(
        # MAX_TYPE_KEY_LEN: a type longer than the column cannot be
        # declared (the profile loader caps keys at the same constant).
        _require(data, "type", event), "type", event,
        max_len=MAX_TYPE_KEY_LEN,
    )
    # The address and the letter for people, or the model's letter --
    # which of them is required is the TYPE's (create_notification);
    # here each is checked for form when it is present.
    target_type: str | None = None
    target_value: str | None = None
    if "target_type" in data or "target_value" in data:
        target_type, target_value = _validate_target(
            _require(data, "target_type", event),
            _require(data, "target_value", event),
            event,
            address=True,
        )
    language: str | None = None
    if "language" in data:
        if target_type != ADDRESS_TARGET:
            raise ValidationError(
                f"{event}: field 'language' goes only with target_type "
                f"{ADDRESS_TARGET} -- a recipient's language is their own"
            )
        language = _string(
            data["language"], "language", event, max_len=MAX_LOCALE_LEN,
        )
    title: str | None = None
    if "title" in data:
        title = _string(data["title"], "title", event, max_len=MAX_TITLE_LEN)
    body: str | None = None
    if "body" in data:
        body = _string(data["body"], "body", event, max_len=MAX_BODY_LEN)

    action_data: dict[str, Any] | None = None
    if data.get("action_data") is not None:
        action_data = validate_action_data(data["action_data"])

    llm: dict[str, Any] | None = None
    if "llm" in data:
        llm = validate_llm_letter(data["llm"])
    email: dict[str, str] | None = None
    if data.get("email") is not None:
        email = validate_email_letter(data["email"])
    content_html: str | None = None
    if data.get(CONTENT_HTML_FIELD) is not None:
        content_html = validate_content_html(data[CONTENT_HTML_FIELD])
        if email is not None:
            # Two sources of one email (M-3).
            raise ValidationError(
                f"{event}: fields 'email' and {CONTENT_HTML_FIELD!r} may not "
                f"come together: two sources of one email"
            )
        if body is None or not _NOT_BLANK.search(body):
            # The text part of that email is the request's body (M-3): an
            # HTML letter without its text alternative is not sent (the
            # same reason as for `email`, EM-1).
            raise ValidationError(
                f"{event}: field {CONTENT_HTML_FIELD!r} needs the field "
                f"'body' with more than whitespace in it: the text part of "
                f"the email"
            )
    telegram: dict[str, Any] | None = None
    if data.get("telegram") is not None:
        telegram = validate_telegram_block(data["telegram"])
    llm_audio: dict[str, Any] | None = None
    if "llm_audio" in data:
        llm_audio = validate_llm_audio(data["llm_audio"])

    scheduled_at: datetime | None = None
    if data.get("scheduled_at") is not None:
        scheduled_at = _datetime(
            data["scheduled_at"], "scheduled_at", event,
        )
    expiry_at: datetime | None = None
    if data.get("expiry_at") is not None:
        expiry_at = _datetime(data["expiry_at"], "expiry_at", event)

    correlation: str | None = None
    if data.get("correlation") is not None:
        # Non-empty: an empty reference is a producer bug, "no
        # reference" is the absence of the field.
        correlation = _string(
            data["correlation"], "correlation", event,
            max_len=MAX_CORRELATION_LEN,
        )

    return NotificationRequest(
        idempotency_key=idempotency_key,
        fingerprint=fingerprint,
        type=type_,
        target_type=target_type,
        target_value=target_value,
        scheduled_at=scheduled_at,
        expiry_at=expiry_at,
        correlation=correlation,
        title=title,
        body=body,
        action_data=action_data,
        llm=llm,
        email=email,
        llm_audio=llm_audio,
        language=language,
        content_html=content_html,
        telegram=telegram,
    )


# The closed field sets, the contract's. The membership events are
# closed like every other (D1 / R4): an unknown field refuses the event
# naming how many and the fields allowed -- never the unknown name, the
# product's (R-J) -- so a producer sending a field comms ignores learns
# it at once instead of believing it was read.
_USER_UPSERTED_FIELDS = fields(EVENT_USER_UPSERTED)
_USER_DELETED_FIELDS = fields(EVENT_USER_DELETED)
_GROUP_CHANGED_FIELDS = fields(EVENT_GROUP_CHANGED)
_SECTION_MEMBERSHIP_CHANGED_FIELDS = fields(EVENT_SECTION_MEMBERSHIP_CHANGED)
# The floor of a snapshot's version: 0 marks rows written before versions
# existed (migration 0014).
_MIN_SNAPSHOT_VERSION = number(the("snapshotVersion"), "minimum")


def _closed(data: dict[str, Any], allowed: frozenset[str], event: str) -> None:
    _refuse_unknown(f"{event}:", data, allowed)


def _version(data: dict[str, Any], event: str) -> int:
    return _int(
        _require(data, "version", event), "version", event,
        minimum=_MIN_SNAPSHOT_VERSION, maximum=MAX_SNAPSHOT_VERSION,
    )


def _parse_user_upserted(data: dict[str, Any]) -> UserUpserted:
    """The wire form only; the value rules -- blank strings and a zero
    telegram id refused -- live in ONE place for both write paths,
    audience/sync.py apply_snapshot, so the PUT route and this event
    cannot disagree again (before F1.4 this parser refused an empty
    locale and the route accepted it)."""
    event = EVENT_USER_UPSERTED
    _closed(data, _USER_UPSERTED_FIELDS, event)

    recipient_id = _uuid(
        _require(data, "recipient_id", event), "recipient_id", event,
    )
    version = _version(data, event)
    telegram_id_raw = _require(data, "telegram_id", event)
    telegram_id = (
        None
        if telegram_id_raw is None
        else _int(
            telegram_id_raw, "telegram_id", event,
            minimum=MIN_TELEGRAM_ID, maximum=MAX_TELEGRAM_ID,
        )
    )
    email = _optional_string(
        _require(data, "email", event), "email", event,
        max_len=MAX_EMAIL_LEN,
    )
    # Bounded by its form, not by a length: a language code, checked on
    # both write paths by app/audience/sync.py apply_snapshot.
    locale = _optional_string(
        _require(data, "locale", event), "locale", event, max_len=None,
    )
    timezone = _optional_string(
        _require(data, "timezone", event), "timezone", event,
        max_len=MAX_TIMEZONE_LEN,
    )
    active = _bool(_require(data, "active", event), "active", event)

    return UserUpserted(
        recipient_id=recipient_id,
        version=version,
        telegram_id=telegram_id,
        email=email,
        locale=locale,
        timezone=timezone,
        active=active,
        # The one field of the snapshot that may be absent (the form of
        # 4.6, section 4): absent is no role, mapped here explicitly.
        roles=roles_of_snapshot(data.get("roles", []), event),
    )



def _parse_user_deleted(data: dict[str, Any]) -> UserDeleted:
    event = EVENT_USER_DELETED
    _closed(data, _USER_DELETED_FIELDS, event)
    return UserDeleted(
        recipient_id=_uuid(
            _require(data, "recipient_id", event), "recipient_id", event,
        ),
        version=_version(data, event),
    )


def _parse_group_changed(data: dict[str, Any]) -> GroupChanged:
    event = EVENT_GROUP_CHANGED
    _closed(data, _GROUP_CHANGED_FIELDS, event)

    group_key = _string(
        _require(data, "group_key", event), "group_key", event,
        max_len=MAX_GROUP_KEY_LEN,
    )
    recipient_id = _uuid(
        _require(data, "recipient_id", event), "recipient_id", event,
    )
    member = _bool(_require(data, "member", event), "member", event)

    return GroupChanged(
        group_key=group_key,
        recipient_id=recipient_id,
        member=member,
    )


def _parse_section_membership_changed(
    data: dict[str, Any],
) -> SectionMembershipChanged:
    event = EVENT_SECTION_MEMBERSHIP_CHANGED
    _closed(data, _SECTION_MEMBERSHIP_CHANGED_FIELDS, event)

    section_key = _string(
        _require(data, "section_key", event), "section_key", event,
        max_len=MAX_SECTION_KEY_LEN,
    )
    # The label is carried because this event may be the FIRST mention
    # of a section: operators are hired before anybody writes in. The
    # handler create-or-finds by key, and an existing section keeps the
    # label it already has (create-or-find, not upsert), so a label sent
    # later never renames anything.
    section_label = _string(
        _require(data, "section_label", event), "section_label", event,
        max_len=MAX_SECTION_LABEL_LEN,
    )
    operator_id = _uuid(
        _require(data, "operator_id", event), "operator_id", event,
    )
    member = _bool(_require(data, "member", event), "member", event)

    return SectionMembershipChanged(
        section_key=section_key,
        section_label=section_label,
        operator_id=operator_id,
        member=member,
    )



# The closed field set of reminder_cancel (F1.3), the contract's. The
# two fields it had before -- correlation_key / correlation_value, a key
# INSIDE the letter and its value -- are refused by name: a producer
# still sending them must learn that the cancel reads the envelope now.
_REMINDER_CANCEL_FIELDS = fields(EVENT_REMINDER_CANCEL)


def _parse_reminder_cancel(data: dict[str, Any]) -> ReminderCancel:
    event = EVENT_REMINDER_CANCEL

    _refuse_unknown(
        f"{event}:", data, _REMINDER_CANCEL_FIELDS,
        ". The cancel matches the envelope `correlation` of the jobs, "
        "never a key of their action_data",
    )

    raw_types = _require(data, "types", event)
    if not isinstance(raw_types, list) or not raw_types:
        raise ValidationError(
            f"{event}: types must be a non-empty list of reminder "
            f"type keys"
        )
    # The length of the list as sent, repeats counted (R-2): unbounded,
    # a list past the driver's parameters held the cancel for good
    # (app/core/constants.py MAX_CANCEL_TYPES).
    if len(raw_types) > MAX_CANCEL_TYPES:
        raise ValidationError(
            f"{event}: types holds more than {MAX_CANCEL_TYPES} type keys"
        )
    types = [
        _string(t, "types[]", event, max_len=MAX_CANCEL_TYPE_KEY_LEN)
        for t in raw_types
    ]

    correlation = _string(
        _require(data, "correlation", event),
        "correlation", event, max_len=MAX_CORRELATION_LEN,
    )

    target_type_raw = data.get("target_type")
    target_value_raw = data.get("target_value")
    target_type: str | None = None
    target_value: str | None = None
    if target_type_raw is None and target_value_raw is not None:
        raise ValidationError(
            f"{event}: target_value without target_type is ambiguous "
            f"-- send both target fields or neither"
        )
    if target_type_raw is not None and target_value_raw is None:
        raise ValidationError(
            f"{event}: target_type without target_value is ambiguous "
            f"-- send both target fields or neither"
        )
    if target_type_raw is not None:
        target_type, target_value = _validate_target(
            target_type_raw, target_value_raw, event,
        )

    return ReminderCancel(
        types=types,
        correlation=correlation,
        target_type=target_type,
        target_value=target_value,
    )


# The parser of every event but notification_request (its key is read
# first: _parse_notification_intake). Together they are the events comms
# parses, and the contract must name exactly those: a file with an event
# comms has no parser for -- or without one comms parses -- refuses the
# start, here at the import.
_PARSERS: dict[str, Callable[[dict[str, Any]], ParsedEvent]] = {
    EVENT_USER_UPSERTED: _parse_user_upserted,
    EVENT_USER_DELETED: _parse_user_deleted,
    EVENT_GROUP_CHANGED: _parse_group_changed,
    EVENT_SECTION_MEMBERSHIP_CHANGED: _parse_section_membership_changed,
    EVENT_REMINDER_CANCEL: _parse_reminder_cancel,
}
if set(_PARSERS) | {EVENT_NOTIFICATION_REQUEST} != KNOWN_EVENTS:
    raise ContractError(
        f"the event contract names the events {sorted(KNOWN_EVENTS)}; comms "
        f"parses {sorted(set(_PARSERS) | {EVENT_NOTIFICATION_REQUEST})}"
    )
