# =============================================================================
# COMMS Service -- Product Profile Loader (Phase 2; strict schema since F1.1)
# =============================================================================
#
# Loads the per-deploy PRODUCT PROFILE (notification type records +
# templates) from disk into the ProfileRegistry at startup.
#
# LAYOUT (root = TEMPLATES_DIR: on a box the machine's copy of the
# product repo's comms-profile/, given as data comms takes -- primer.yaml
# `accepts.profile`, form D of protocol 4.5; the fixture directory in
# tests):
#
#   types.yaml  -- {version: 2, types: {type_key: {field: value}}}.
#                  Top-level keys are `version`, `types` and, optional,
#                  `oauth` -- the rights and roles of the door of the AI
#                  clients (O-2, app/profile/oauth.py) --, plus the
#                  reserved `x-...` namespace.
#   templates/{locale}.yaml -- {type: {channel: {field: template_str}}},
#                  1:1 with registry.register_templates.
#
# THE SET OF TEXTS (D, TEMPLATES_TEXTS_DIR; the contract's form 4.4, part
# D). The templates may come apart from the profile: a directory of
# {locale}.yaml files of the same shape, directly in its root -- on a
# box the comms/ directory of the product's package of texts, given by
# the machine (primer.yaml `accepts.texts`). Set, the templates are the
# set's ALONE, never merged with templates/, and a profile that has
# templates/ too (an empty one as well) refuses the start naming both:
# there is no implicit precedence. Read by FileProfileSource in place of
# templates/ and checked by every check of templates/ below, findings
# naming TEMPLATES_TEXTS_DIR/<locale>.yaml. At the start a set is read
# TOLERANTLY (TX-1, set_at_the_start): a piece of it found wrong is left
# out and is a line of the log (at most MAX_GAP_LINES of them), never a
# refusal of the start, whatever the set holds (TX-2) -- and its
# coverage of the instance (texts_coverage_problems: every language of
# LANGUAGES has every type and channel the set has templates of) is a
# line of the log per piece missing. An instance on the profile's
# templates/ starts as strictly as before. The machine checks a set
# alone before a deploy (`comms validate --texts`, validate_texts: no
# profile, no instance); a product checks both together (`comms
# validate --profile --texts`, validate_profile) -- both strict.
#
# THE PROFILE CONTRACT (CT-3): deploy/contract/profile.schema.json, which
# the product reads too, is the one place the record's fields, their
# closed sets, bounds and defaults, the forms of the files and the rules
# of the frame and of the AI clients' page are written; this loader reads
# them from it at import (app/core/profile_contract.py). What is code
# here is how each field is checked and what each value does.
#
# THE SCHEMA IS A CLOSED, TYPED RECORD (F1.1). A profile maps a type to
# how comms reaches out -- it declares, it never computes. That is not
# a rule written here for people to obey; it is the shape of the data.
# Every field has a fixed type (enumerations, lists drawn from
# enumerations, integers, a duration literal -- see _FIELDS), no field
# accepts a string that is later evaluated, and nothing in the schema
# can name the payload of a message. A condition such as "if the
# amount is large, use another channel" therefore cannot be WRITTEN:
# it would need to read the amount, and the schema has nothing to read
# it with. The product expresses such a choice by emitting a different
# type, each with its own record.
#
# STRICT INSIDE ONE VERSION, GROWTH THROUGH A NEW VERSION. The profile
# declares its schema version and exactly one version -- the current
# one -- is accepted. Any other version, or none, refuses startup and
# names both the declared and the required version: the version exists
# so that the refusal reads, not to keep an old format alive. Inside
# the version an unknown key -- at the top level or in a type record --
# refuses startup by name, with the list of allowed names: a typo such
# as `chanels:` must never be indistinguishable from "not declared",
# which is what silently falling back to the default would make it.
# Only keys in the reserved `x-...` namespace are tolerated; they are
# still covered by the domain fence and then dropped -- they never
# reach a type record. Rejected alternatives, so nobody reintroduces
# them as a "softer" mode: a warning instead of the refusal, a strict
# flag, a transition period, or reading two schema versions side by
# side -- each keeps a second format alive, and there is none.
#
# DEFAULTS COME IN LAYERS AND THE LAYER IS KEPT. comms supplies a
# default for every field; the profile overrides per type. For every
# field of every type the registry keeps the value AND the layer that
# decided it (registry.explain). The retry defaults are a REFERENCE to
# settings (NOTIFICATION_MAX_DELIVERY_ATTEMPTS and
# NOTIFICATION_RETRY_BACKOFF_BASE_SECONDS), not a copy: one knob, one
# number.
#
# THE LLM KIND (P5-1, spec §14.12). A type whose channels are exactly
# [llm] asks a model, not people: it routes to an ordered list of named
# key sets (`llm_sets`, required on that kind and refused on any other)
# and keeps the model's answer for `answer_keep` (a duration, default
# 24h, not longer than NOTIFICATION_RETENTION_DAYS); a body its jobs
# link to (P5-2) is held to `max_audio_bytes`. llm shares a type
# with no other channel, and the fields that concern a person --
# `category` (the mute gate), `recipient_schedule` (the person's hours),
# `max_body_chars` (the letter for people), `delivery` (the person's
# channels), `address_target` (a letter to an address, G2) -- are
# refused on it when declared; `answer_keep` and
# `max_audio_bytes` are refused when declared on a type for people.
#
# DELIVERY first_with_address (B) picks among the type's EXTERNAL
# channels -- every one but in_app -- so a type for people that declares
# it with in_app alone has nothing to pick from: refused, named.
# The kind is a SHAPE of the record, not a condition: nothing in it reads
# a message. The answer is kept by duration, not by a storage class: the
# owner's decision (§14.12 item 5) is a term per type, and no class set
# exists.
#
# CROSS-CHECK WITH THE DEPLOY (install_profile_from_settings): an llm
# type naming a key set that LLM_KEY_SETS does not define refuses
# startup -- when the llm channel is switched on; switched off, its key
# is not read and the sets are not checked. A type routed to a channel
# this deploy switched off (its flag false, app/core/channels.py) is
# ACCEPTED: the channel is an option of the instance, and a delivery
# into it ends in the outcome "channel unavailable" while the type's
# other channels go on (owner's decision 05.11; the product guards the
# channel it needs by its own options_required) -- except under
# `delivery: first_with_address`, which passes over a switched-off
# channel like one without the recipient's address (B,
# app/engine/service.py resolve_notification). The channel-name check
# against the capability registry is the same enumeration check every
# channel list gets. A broken flag or key set is not checked here at
# all: the settings validator refuses it before this module runs
# (app/core/config.py, via app/core/channels.py evaluate_channels).
#
# EVERY VIOLATION AT ONCE. A broken profile raises ONE ProfileError
# listing every violation -- type, field, what was found, what was
# expected -- in a deterministic order (file, type, field), so an
# installation is not fixed one typo per restart. One exception, on
# purpose: a missing or wrong schema VERSION is reported alone. The
# rest of such a document was written against another schema, and
# judging it by this one would bury the one real problem in noise.
# Unparseable YAML in types.yaml is reported alone for the same reason;
# a templates file that is not YAML is one problem of its own, and the
# other files are checked on (W4-1). Keys declared twice in one mapping
# (YAML would silently keep the last one) are collected over every file
# and reported with the rest.
#
# THE SAME CHECKS, WITHOUT AN INSTANCE: `comms validate --profile <dir>`
# (app/cli.py, W4-1) is this loader, run by the machine before a rollout
# in a container that has the profile's path and nothing else of the
# instance. So nothing here reads the settings at import: what of the
# deploy a check reads comes through ProfileDeploy -- this process's
# settings at the start, INSTANCE_NOT_KNOWN under `validate`.
#
# TEMPLATES ARE A SUBSTITUTION LANGUAGE AND MUST STAY ONE. The template
# language is str.format_map. It can navigate into a value
# ({user[name]}) and format it ({amount:,.2f}) -- that is filling in
# the sender's form with the sender's data. It has no conditions, no
# arithmetic and no function calls, and that is exactly why it is safe
# here. Choosing text by the value of a field is a decision, and
# decisions belong to the product. A template engine with conditions
# (the Jinja class, {% if %}) is REJECTED for that reason: it would
# bring an expression language in through the templates, the back
# door the closed schema above shuts. The dry run below is part of
# this boundary and must not be relaxed.
#
# TEMPLATE CHECKS, at startup:
#   - tree shape (mappings at every level, strings at the leaves);
#   - a template for a type the profile does not declare, and a
#     channel key that is not a channel of this service, refuse
#     startup -- both are typos that would otherwise never render; so
#     does the llm channel, which renders nothing (P5-1);
#   - the YAML flow-mapping trap: a bare `body: {title}` parses as a
#     dict, not a string -- caught with an explicit hint;
#   - presentation FLAG fields (disable_preview / silent) must be YAML
#     booleans; every other leaf must be a template string and is
#     dry-run;
#   - the dry run pushes every template through format_map with a
#     PROBE value whose __format__ accepts a spec iff at least one JSON
#     scalar type (str, int, float) accepts it. Money/number specs
#     ({amount:,.2f}) pass; garbage ({a:zzz}) and strftime specs
#     ({when:%d.%m}) die at startup -- variables travel through JSONB,
#     so a datetime can never reach render(). Attribute access
#     ({user.name}) is rejected too: JSON objects arrive as dicts, use
#     item access ({user[name]}).
#
# OTHER CHECKS:
#   - type keys and categories are length-checked against the widths
#     of the DB columns they land in (notifications.type,
#     category_mutes.category), shared with the column declarations
#     through app/core/constants.py;
#   - the CHAT-BASELINE contract (arch doc #15): comms emits the
#     built-in msg.* types unconditionally, so every profile must
#     declare all of MSG_TYPE_KEYS with a non-empty category -- a type
#     without a category bypasses the mute gate (§2.5);
#   - the DOMAIN fence over profile DATA (decision 13): an external
#     domain literal anywhere in types.yaml or in a template string
#     fails the startup -- domains live in env, URLs are assembled at
#     the edge. Patterns are shared with scripts/check_domain_literals.py
#     via app/core/constants.py (the image ships app/, not scripts/);
#   - the LANGUAGES of the profile (W4-1): a type with a sheet in one
#     language has one in each (_language_problems); at the start, the
#     instance's DEFAULT_LANGUAGE has templates when the profile has any.
#     The variables of a type are NOT held across languages: a product
#     may give a language its own variable ({topic_line_en} beside
#     {topic_line_ru}), and a type declares no variable list to check a
#     typo against.
#
# DESIGN: the loader is a SOCKET. The source of raw profile data is
# abstracted behind ProfileSource (files today; a DB or an editor UI
# later plug in without touching parsing/validation or the registry).
# That raises the stakes of the schema: once a profile is edited
# through a UI, review disappears and the schema is the only guard.
#
# A broken profile raises ProfileError -> the service does not start.
# =============================================================================

import dataclasses
import re
import string
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import timedelta
from pathlib import Path
from typing import Any, Protocol

import structlog
import yaml

from app.core.bounds import (
    NOTIFICATION_MAX_DELIVERY_ATTEMPTS,
    NOTIFICATION_RETENTION_DAYS,
    NOTIFICATION_RETRY_BACKOFF_BASE_SECONDS,
    NOTIFICATION_RETRY_BACKOFF_MAX_SECONDS,
)
from app.core.channels import CHANNEL_SPECS
from app.core.constants import (
    DOMAIN_LITERAL_PATTERNS,
    LOGIN_LETTER_TYPE,
    MAX_CATEGORY_LEN,
    MAX_LLM_SET_NAME_LEN,
    MSG_TYPE_KEYS,
)
from app.core.contract import ContractError
from app.core.exceptions import ProfileError
from app.core.lanes import LANE_CONCURRENCY, LANE_JOBS, Lane, LanePlaces
from app.core.languages import chain
from app.core.profile_contract import (
    LLM_KIND_FIELDS,
    LLM_ROUTE,
    PERSON_FIELDS,
    PROFILE_SCHEMA,
    RECORD,
    names,
    number,
    profile_def,
    record_field,
    resolved,
)
from app.core.sanitize import cut_text, exception_text
from app.profile.email_html import (
    FRAME_FILE,
    FRAME_KEY,
    FRAME_NAME,
    HTML_FIELD,
    email_html_problem,
    frame_problems,
    frame_string_problem,
    frame_strings_named,
)
from app.profile.findings import (
    SAID_LINE_MAX,
    complaint,
    cut_key,
    cut_key_repr,
    one_load,
)
from app.profile.oauth import (
    OAUTH_KEY,
    PAGE_FILE,
    SCOPES,
    OAuthDoor,
    OAuthGrants,
    OAuthTexts,
    grants_problems,
    missing_texts,
    oauth_texts_problems,
    page_problems,
    texts_problems,
)
from app.profile.registry import (
    Decided,
    Delivery,
    Layer,
    ProfileRegistry,
    PushOn,
    RecipientSchedule,
    TemplateTree,
    TypeRecord,
    registry,
)
from app.profile.telegram_html import (
    always_empty,
    never_fits,
    telegram_html_problem,
)
from app.profile.template_fields import MASK_EMAIL_SPEC, field_problem

logger = structlog.get_logger()

# File names inside the profile root: the profile contract's
# (deploy/contract/profile.schema.json, CT-3), as every set and number of
# the profile below.
_TYPES_FILE: str = profile_def("typesFile")["x-fileName"]
_TEMPLATES_SUBDIR: str = profile_def("templatesFile")["x-directory"]
# The label of a set of texts given apart from the profile (D): the
# variable that names it -- its path is the machine's.
_TEXTS_LABEL = "TEMPLATES_TEXTS_DIR"

# The one schema version this service reads. The pre-F1.1 format (a
# flat {type_key: spec} document without a version) is version 1 in
# retrospect -- which is what lets "older than required" name a real
# format instead of a number nobody ever wrote.
_TYPES_DOC = profile_def("typesFile")
SCHEMA_VERSION: int = _TYPES_DOC["properties"]["version"]["const"]

# Top-level keys of types.yaml besides the x- namespace, in the file's
# order: `types`, `version`, `oauth` (O-2, optional: the rights and
# roles of the AI clients' door) and `lanes` (RS1, optional: the places of
# the lanes).
_VERSION_KEY = "version"
_TYPES_KEY = "types"
_LANES_KEY = "lanes"
_TOP_LEVEL_KEYS: tuple[str, ...] = tuple(_TYPES_DOC["properties"])

# Reserved extension namespace: tolerated, fenced, dropped.
_EXTENSION_PREFIX = "x-"

# Presentation FLAG fields of a template sheet (Phase 3a item 1):
# bool leaves, read via registry.get_flag -- the contract's boolean fields
# of a channel's sheet. Everything else on a sheet is a template STRING
# (dry-run validated).
_FLAG_FIELDS = frozenset(
    name
    for name, schema in profile_def("channelSheet")["properties"].items()
    if schema.get("type") == "boolean"
)

# Type keys are stored in notifications.type; categories in
# category_mutes.category. The limits are the SHARED constants the
# column declarations use (app/core/constants.py).
_TYPE_KEY_MAX_LENGTH: int = resolved(
    _TYPES_DOC["properties"]["types"]["propertyNames"],
)["maxLength"]

# The values a channel list may hold: the contract's channels, each one
# this service implements (the capability registry, CHANNEL_SPECS).
CHANNEL_NAMES: tuple[str, ...] = tuple(sorted(names(profile_def("channel"), "enum")))

# The inbox channel, the one channel of a type for people that is not
# EXTERNAL: `delivery: first_with_address` (B) keeps it and picks among
# the rest.
_IN_APP = "in_app"


# The channels a template sheet may name: every channel but llm, whose
# letter is the product's own and never rendered (P5-1). in_app joined
# them in E: its title and body render for each recipient at the send
# (app/engine/formatters.py InAppFormatter), kept per delivery for the
# inbox (in_app_texts); until E a sheet for it was refused by name.
TEMPLATE_CHANNELS: tuple[str, ...] = names(
    profile_def("sheet")["propertyNames"], "enum",
)

# Lanes (spec §8.3): a closed set comms offers, the product picks one per
# type. A type that declares none goes to the normal lane. The values
# are the registry's Lane: the job keeps the one it was accepted with
# (notifications.lane), and the worker selects by it.
LANES: tuple[str, ...] = names(record_field("lane"), "enum")
_DEFAULT_LANE: str = record_field("lane")["default"]

# What a lane may have in a worker process (RS1, _parse_lanes): the fields of
# its record, and the three bounds over the lanes together.
_LANE_FIELDS: dict[str, Any] = profile_def("lanePlaces")["properties"]
_LANES_DOC = profile_def("lanesSection")
MAX_MODEL_JOBS: int = number(_LANES_DOC, "x-maxModelJobs")
MAX_LANE_SESSIONS: int = number(_LANES_DOC, "x-maxSessions")
MAX_LANE_AUDIO_BYTES: int = number(_LANES_DOC, "x-maxAudioBytes")

# What to push to the product (spec §7.4): one of three declarations --
# the outcome only, the outcome and deferrals, or nothing. A closed
# set of three, not a free subset: {deferral} alone is not a
# declaration §7.4 offers, so it must not be writable. The values are
# the registry's PushOn: the job keeps the one it was accepted with
# (notifications.push_on), and app/engine/journal.py push_due decides
# what each pushes.
PUSH_ON: tuple[str, ...] = names(record_field("push_on"), "enum")
_DEFAULT_PUSH_ON: str = record_field("push_on")["default"]

# Whether a type waits for the recipient's schedule (H3): one value of
# a closed set, an attribute and never a condition (spec §9.1) -- not a
# boolean, which YAML would also accept as yes/no/on/off. The values
# are the registry's RecipientSchedule; the default is today's
# behavior, the schedule is respected.
RECIPIENT_SCHEDULE: tuple[str, ...] = names(
    record_field("recipient_schedule"), "enum",
)
_DEFAULT_RECIPIENT_SCHEDULE: str = record_field("recipient_schedule")["default"]

# Which of a type's channels a recipient gets (B): one value of a closed
# set, like recipient_schedule -- a rule comms applies over the
# recipient's addresses, never a condition the profile writes. The
# values are the registry's Delivery; the default is today's behavior,
# every channel of the list.
DELIVERY: tuple[str, ...] = names(record_field("delivery"), "enum")
_DEFAULT_DELIVERY: str = record_field("delivery")["default"]

# A value of a closed set of the contract is one comms has behaviour
# for -- a member of the registry's enum, a channel it implements; one it
# has not refuses the start here, at the import. A member the contract
# does not list is not offered: a profile that names it is refused.
_CLOSED_SETS: dict[str, tuple[tuple[str, ...], frozenset[str]]] = {
    "lane": (LANES, frozenset(Lane)),
    "push_on": (PUSH_ON, frozenset(PushOn)),
    "recipient_schedule": (RECIPIENT_SCHEDULE, frozenset(RecipientSchedule)),
    "delivery": (DELIVERY, frozenset(Delivery)),
    "channels": (CHANNEL_NAMES, frozenset(spec.name for spec in CHANNEL_SPECS)),
    "a sheet's channels": (
        TEMPLATE_CHANNELS, frozenset(spec.name for spec in CHANNEL_SPECS),
    ),
}
for _where, (_listed, _known) in _CLOSED_SETS.items():
    if not set(_listed) <= _known:
        raise ContractError(
            f"the profile contract lists {sorted(set(_listed) - _known)} in "
            f"{_where}; comms has no behaviour for it"
        )

# Duration literal: a positive integer and one unit letter. No
# fractions, no compound forms ("1h30m"), no bare numbers -- a bare
# number would leave the unit to be guessed.
_DURATION = profile_def("duration")
_DURATION_UNITS: dict[str, int] = _DURATION["x-durationUnits"]
_DURATION_RE = re.compile(_DURATION["pattern"])
# The longest duration a profile may declare: ten years, a term past
# which "expires" and "keeps" both mean never. It fits what the durations
# become -- llm_calls.answer_keep_seconds is an int32 (315 360 000 s of
# 2 147 483 647), and an intake's scheduled_at + expires_after stays a
# date: scheduled_at is held to the same ceiling ahead of now at intake
# (app/engine/service.py create_notification, REV-8), so the sum is at
# most now + 2 x MAX_DURATION_DAYS -- whatever NOTIFICATION_RETENTION_DAYS
# is (0 is "keep forever", and then answer_keep had no bound at all).
# The one copy is the event contract's -- the ceiling of a request's
# `scheduled_at`, x-maxDaysAhead (deploy/contract/events.schema.json):
# the intake reads it from here. A larger number there must still fit
# answer_keep_seconds' int32.
MAX_DURATION_DAYS = number(_DURATION, "x-maxDays")
_MAX_DURATION_SECONDS = MAX_DURATION_DAYS * _DURATION_UNITS["d"]


# -----------------------------------------------------------------------------
# The deploy a profile is checked against (W4-1)
# -----------------------------------------------------------------------------


@dataclass(frozen=True)
class ProfileDeploy:
    """What of the deploy the checks of a profile read: the settings a
    type's defaults are a reference to (retry), the terms a declared
    value is held to (retention, the backoff cap), and the language a
    text falls back to.

    `default_language` None is an instance not known: `comms validate
    --profile`, run by the machine with the profile's path and nothing
    else (protocol 4.5). Then every language of the profile is checked
    as the default an instance may have (the telegram text), and the
    default's own templates are not asked for -- the start asks for
    them (_language_problems).
    """

    default_language: str | None
    max_delivery_attempts: int
    backoff_base_seconds: int
    backoff_max_seconds: int
    retention_days: int


# The deploy `comms validate --profile` checks against: no instance, and
# the numbers of every box -- none of the four is a key of primer.yaml
# `env`, so on a box each is its default (app/core/bounds.py).
INSTANCE_NOT_KNOWN = ProfileDeploy(
    default_language=None,
    max_delivery_attempts=NOTIFICATION_MAX_DELIVERY_ATTEMPTS,
    backoff_base_seconds=NOTIFICATION_RETRY_BACKOFF_BASE_SECONDS,
    backoff_max_seconds=NOTIFICATION_RETRY_BACKOFF_MAX_SECONDS,
    retention_days=NOTIFICATION_RETENTION_DAYS,
)

# Set only around a check against another deploy than this process's
# (checked_against); unset, the checks read this process's settings.
_DEPLOY: ContextVar[ProfileDeploy | None] = ContextVar("profile_deploy", default=None)


def _deploy() -> ProfileDeploy:
    """The deploy the profile is checked against now: the one set by
    checked_against, or this process's own settings, read at the call --
    imported here, not at the top: app/core/config.py refuses a process
    with no instance at its import, and `comms validate` is one."""
    given = _DEPLOY.get()
    if given is not None:
        return given
    from app.core.config import settings

    return ProfileDeploy(
        default_language=settings.default_language,
        max_delivery_attempts=settings.notification_max_delivery_attempts,
        backoff_base_seconds=settings.notification_retry_backoff_base_seconds,
        backoff_max_seconds=settings.notification_retry_backoff_max_seconds,
        retention_days=settings.notification_retention_days,
    )


@contextmanager
def checked_against(deploy: ProfileDeploy) -> Iterator[None]:
    """Every check of a profile inside reads `deploy`, not settings."""
    token = _DEPLOY.set(deploy)
    try:
        yield
    finally:
        _DEPLOY.reset(token)


# -----------------------------------------------------------------------------
# Violations: every problem is collected, then reported once
# -----------------------------------------------------------------------------


@dataclass(frozen=True, order=True)
class Violation:
    """One problem in the profile.

    Field order IS the report order: file, type, field, then the
    message -- deterministic whatever order the source produced the
    data in. `message` names the type, the field, what was found and
    what was expected; a line of a finding, its place included, is at most
    SAID_LINE_MAX characters.

    `path` is the piece of a sheet the problem is in, as the start on a set
    of texts leaves it out (set_at_the_start): the KEYS that lead to it
    from the root of the file, () the whole file, None -- no piece of a
    sheet. The keys themselves, never a string of them: a key may hold a
    dot, and be no string (TX-2). `telegram_pair` -- the piece is the
    telegram title and body of the type `path`, taken by the send's chain
    (_telegram_left_out). Neither is part of the order or of equality.
    """

    where: str
    type_key: str
    field: str
    message: str
    path: tuple[Any, ...] | None = dataclasses.field(default=None, compare=False)
    telegram_pair: bool = dataclasses.field(default=False, compare=False)

    def __post_init__(self) -> None:
        # Cut as it is made, not as it is logged: thousands of findings
        # may each carry one text of the brand's.
        room = SAID_LINE_MAX - len(self.where) - len(": ")
        object.__setattr__(self, "message", cut_text(self.message, room))

    def render(self) -> str:
        return f"{self.where}: {self.message}"


def _distinct(violations: Iterable[Violation]) -> list[Violation]:
    """Every violation once, in the report's order. Two of one text and of
    two pieces are two: keys alike up to where a finding cuts them read
    the same, and each is a piece of its own."""
    return sorted({(v, v.path): v for v in violations}.values())


def _raise_if_any(violations: list[Violation]) -> None:
    """One refusal naming every violation, sorted."""
    if not violations:
        return
    ordered = _distinct(violations)
    noun = "problem" if len(ordered) == 1 else "problems"
    raise ProfileError(
        f"The product profile is invalid ({len(ordered)} {noun}); the "
        f"service does not start until every one is fixed:\n"
        + "\n".join(f"  - {v.render()}" for v in ordered),
        tuple(v.render() for v in ordered),
    )


# -----------------------------------------------------------------------------
# Raw profile + sources (the socket)
# -----------------------------------------------------------------------------


@dataclass(frozen=True)
class RawProfile:
    """Unvalidated profile data as it came from a source.

    `types` is whatever the types document parsed to; `templates_by_locale`
    maps locale -> whatever that locale's template document parsed to.
    `problems` -- what the source found while reading (a key declared
    twice, an entry of templates/ that is not a <locale>.yaml, a
    templates file that is not YAML): parse_profile reports them with
    its own, in one refusal. Validation of the actual shapes happens in
    parse_profile().
    """

    types: Any
    templates_by_locale: dict[str, Any] = field(default_factory=dict)
    problems: tuple["Violation", ...] = ()
    # The frame of a letter (M-1): email_frame.html beside the sheets, its
    # text as read; None when there is none.
    email_frame: str | None = None
    # Where the templates came from, as a finding names it: the
    # profile's templates/, or the set of TEMPLATES_TEXTS_DIR (D).
    templates_label: str = _TEMPLATES_SUBDIR
    # The frame of the page of the AI clients' door (O-2): oauth_page.html
    # beside the sheets, its text as read; None when there is none.
    oauth_page: str | None = None


class ProfileSource(Protocol):
    """A source of raw profile data (files, DB, editor -- pluggable)."""

    def load(self) -> RawProfile:
        """Return the raw profile; raise ProfileError if unreadable."""
        ...


# THE SIZE OF A FILE, ITS ALIASES UNFOLDED (R-3; review 2.2). A YAML
# alias is no copy: PyYAML hands the same node, and the same object,
# wherever it is named, so a file of a few hundred bytes -- ten anchors,
# each a list of ten aliases of the one before -- loads in a moment and
# holds 10**10 nodes to every reader that walks it: comms' own walks of
# the profile (the domain fence, the checks of the sheets and fields)
# went into the one node again and again, and the start, and the
# machine's `comms validate` before a deploy, hung without a line. So
# every file read here -- types.yaml, templates/, a set of texts (one
# place: FileProfileSource._read_yaml) -- is measured on
# its graph of nodes between the parse and the building of objects, by
# one pass that visits each node once and remembers what it unfolds to.
# More than MAX_EXPANDED_NODES is refused naming the file; so is an
# alias inside the node it names (`&a [*a]`), which unfolds forever.
# An anchor that shares a sheet between types -- the lawful use, the
# fixture's -- costs what it unfolds to and stays well below.
#
# The bound: a real profile holds hundreds of nodes per file (measured
# 30.11: velo 503 in templates/en.yaml, aivis 211 in types.yaml); 300
# types of 3 channels of 3 fields hold about 6 000. 100 000 is orders
# above any of them and still walked in a fraction of a second.
MAX_EXPANDED_NODES: int = PROFILE_SCHEMA["x-maxExpandedNodes"]
# THE DEPTH (TX-2), measured by the same pass: a file a few levels deep to
# its parser may be thousands deep unfolded (an anchor nested 200 levels,
# thirty of them one in another), and comms' walks of what is read are
# recursive -- a RecursionError of the start. A sheet is 4 levels deep, a
# types.yaml 5. A file nested deeper than the parser itself can go never
# comes to this pass: _read_yaml names it.
MAX_NODE_DEPTH: int = PROFILE_SCHEMA["x-maxDepth"]
# Half a character of UTF-16: YAML's "\ud800" makes one, and no text with
# it can be written as UTF-8 -- to Telegram, a letter or the database.
_SURROGATE_RE = re.compile("[\ud800-\udfff]")
# The two halves of one character, in their order and side by side in the
# string as read; apart, or the other way round, they are two halves.
_SURROGATE_PAIR_RE = re.compile("([\ud800-\udbff])([\udc00-\udfff])")


def _joined(pair: re.Match[str]) -> str:
    high, low = (ord(half) for half in pair.groups())
    return chr(0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00))


def _unfolded_problem(root: yaml.Node) -> str | None:
    """Why the graph of nodes under `root` is refused, or None: more than
    MAX_EXPANDED_NODES nodes once every alias is unfolded, more than
    MAX_NODE_DEPTH levels, an alias inside the node it names, or half a
    character (_SURROGATE_RE). One pass, each node once (the memory of
    `unfolded`), no recursion of Python (a deep file is no RecursionError
    here). What bounds the work is the refusal at MAX_EXPANDED_NODES,
    checked as each node is done: even unfolded node by node the pass
    stops within that many visits; the memory makes it the number of
    distinct nodes."""
    unfolded: dict[int, int] = {}
    depth: dict[int, int] = {}
    on_path: set[int] = set()
    stack: list[tuple[yaml.Node, bool]] = [(root, False)]
    while stack:
        node, children_done = stack.pop()
        key = id(node)
        if children_done:
            on_path.discard(key)
            size = 1 + sum(unfolded[id(child)] for child in _children(node))
            if size > MAX_EXPANDED_NODES:
                return (
                    f"the YAML, its aliases unfolded, holds more than "
                    f"{MAX_EXPANDED_NODES} nodes -- a profile holds hundreds; "
                    f"share a sheet by an anchor, never nest aliases of "
                    f"aliases"
                )
            unfolded[key] = size
            depth[key] = 1 + max(
                (depth[id(child)] for child in _children(node)), default=0,
            )
            if depth[key] > MAX_NODE_DEPTH:
                return (
                    f"the YAML, its aliases unfolded, is nested deeper than "
                    f"{MAX_NODE_DEPTH} levels -- a profile is a few levels "
                    f"deep"
                )
            continue
        if key in unfolded:
            continue
        if isinstance(node, yaml.ScalarNode) and _SURROGATE_RE.search(node.value):
            return (
                f"line {node.start_mark.line + 1} holds half a character "
                f"(\\ud800..\\udfff), which is no text -- write the "
                f"character itself"
            )
        on_path.add(key)
        stack.append((node, True))
        for child in _children(node):
            child_key = id(child)
            if child_key in on_path:
                return (
                    "an alias names the node it is inside, which unfolds "
                    "forever -- an anchor names a finished node"
                )
            if child_key not in unfolded:
                stack.append((child, False))
    return None


def _children(node: yaml.Node) -> list[yaml.Node]:
    """The nodes right under `node`: a mapping's keys and values, a
    sequence's items, a scalar's none."""
    if isinstance(node, yaml.MappingNode):
        return [part for pair in node.value for part in pair]
    if isinstance(node, yaml.SequenceNode):
        return list(node.value)
    return []


class _DuplicateKeyLoader(yaml.SafeLoader):
    """safe_load that records keys declared twice in one mapping.

    Plain YAML keeps the LAST of two equal keys without a word, so a
    type declared twice, or `category:` written twice, would silently
    lose one of them. Only the mapping's OWN scalar keys are compared:
    keys brought in by a `<<` merge are overrides by design, and a
    non-scalar key is left to the constructor, which rejects it.
    """

    def __init__(self, stream: Any) -> None:
        super().__init__(stream)
        self.duplicates: list[tuple[str, int, int]] = []

    def compose_scalar_node(self, anchor: Any) -> yaml.ScalarNode:
        """A character JSON writes as two escapes, "\\ud83d\\ude00", is that
        character (TX-3): PyYAML leaves the two halves. Joined here, on the
        node, so a key is joined as a text is, before a half left alone is
        refused (_unfolded_problem) and before two keys are compared."""
        node: yaml.ScalarNode = super().compose_scalar_node(anchor)
        node.value = _SURROGATE_PAIR_RE.sub(_joined, node.value)
        return node

    def construct_mapping(
        self, node: yaml.MappingNode, deep: bool = False,
    ) -> dict[Any, Any]:
        seen: dict[Any, int] = {}
        for key_node, _ in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                continue
            if not isinstance(key_node, yaml.ScalarNode):
                continue
            key = self.construct_object(key_node)
            line = key_node.start_mark.line + 1
            if key in seen:
                self.duplicates.append((cut_key_repr(key), line, seen[key]))
            else:
                seen[key] = line
        return super().construct_mapping(node, deep=deep)


class FileProfileSource:
    """Reads the profile from a directory (types.yaml + templates/) -- or,
    with `texts`, its types from `root` and its templates from the set
    of texts `texts` alone (D, TEMPLATES_TEXTS_DIR): {locale}.yaml files
    in its root, of the shape of templates/{locale}.yaml. A profile that
    has templates/ beside a set is refused naming both: no text is
    taken over another without a word."""

    def __init__(self, root: Path, texts: Path | None = None) -> None:
        self._root = root
        self._texts = texts

    def load(self) -> RawProfile:
        """Read and YAML-parse the profile files; no shape validation.

        Keys declared twice are collected over EVERY file and handed to
        parse_profile with the rest (RawProfile.problems). Unparseable
        YAML in types.yaml is refused at once: nothing of the profile can
        be judged without its types. A templates file that is not YAML is
        one problem of that file, and its texts are left out -- the other
        files are read and checked on (W4-1): `comms validate` names
        every problem, not the first.
        """
        root = self._root
        if not root.is_dir():
            raise ProfileError(
                f"Profile directory does not exist: {root}. "
                f"Check TEMPLATES_DIR."
            )

        types_path = root / _TYPES_FILE
        if not types_path.is_file():
            raise ProfileError(
                f"Profile is missing {_TYPES_FILE}: expected at {types_path}"
            )
        violations: list[Violation] = []
        types_doc = self._read_yaml(types_path, _TYPES_FILE, violations)

        templates_dir = root / _TEMPLATES_SUBDIR
        label = _TEMPLATES_SUBDIR
        if self._texts is not None:
            # The set of texts (D): read IN PLACE of templates/, never
            # beside it -- and a profile that has templates/ too (an
            # empty one as well) is refused naming both: no implicit
            # precedence.
            if not self._texts.is_dir():
                raise ProfileError(
                    f"The set of texts does not exist: {self._texts}. "
                    f"Check {_TEXTS_LABEL}."
                )
            if templates_dir.is_dir():
                violations.append(Violation(
                    f"{_TEMPLATES_SUBDIR}/", "", "",
                    f"the profile has {_TEMPLATES_SUBDIR}/ and {_TEXTS_LABEL} "
                    f"is set: the templates come from one of them -- take "
                    f"{_TEMPLATES_SUBDIR}/ out of the profile, or leave "
                    f"{_TEXTS_LABEL} unset",
                ))
            templates_dir, label = self._texts, _TEXTS_LABEL
        templates_by_locale = self._read_templates(
            templates_dir, label, violations,
        )
        email_frame = self._read_frame(templates_dir, label, violations)
        oauth_page = self._read_frame(
            templates_dir, label, violations, PAGE_FILE,
        )
        # A directory beside types.yaml and templates/ is no part of the
        # profile -- `template/` may be templates/ mistyped. Said, not
        # refused: in v3 a refused profile is a comms that does not start,
        # and a product may keep its own directory there (TPL-2). A file
        # (a README) is not a directory, a hidden one (.git, .idea) is a
        # tool's: neither is said.
        for path in sorted(root.iterdir()):
            if (
                path.is_dir() and path.name != _TEMPLATES_SUBDIR
                and not path.name.startswith(".")
            ):
                logger.warning(
                    "profile_unknown_directory", directory=path.name,
                    templates=_TEMPLATES_SUBDIR,
                )

        return RawProfile(
            types=types_doc,
            templates_by_locale=templates_by_locale,
            problems=tuple(violations),
            templates_label=label,
            email_frame=email_frame,
            oauth_page=oauth_page,
        )

    @classmethod
    def _read_templates(
        cls, directory: Path, label: str, violations: list[Violation],
    ) -> dict[str, Any]:
        """The <locale>.yaml files of `directory`, parsed, by locale --
        templates/ of a profile, or a set of texts (D); `label` names the
        place in a finding. No directory at all is a profile whose
        letters come as the product wrote them -- lawful, said nothing
        about (TPL-2). What IS in it is read whole: an entry that is not
        a <locale>.yaml file (en.yml, a directory, any other file) was
        skipped silently, its texts with it -- a typo that took a
        locale's templates away. Refused. A hidden entry (.gitkeep,
        .DS_Store) is a tool's, not the profile's: skipped, said nothing
        about -- a service file must not keep comms from starting."""
        templates_by_locale: dict[str, Any] = {}
        if not directory.is_dir():
            return templates_by_locale
        for path in sorted(directory.iterdir()):
            if path.name.startswith("."):
                continue
            where = f"{label}/{path.name}"
            if path.name in (FRAME_FILE, PAGE_FILE) and path.is_file():
                # The frame of a letter (M-1) and of the page of the AI
                # clients' door (O-2): _read_frame.
                continue
            if not (path.is_file() and path.suffix == ".yaml"):
                violations.append(Violation(
                    where, "", "",
                    f"is not a templates file: {label}/ holds "
                    f"<locale>.yaml files only, and anything else in it "
                    f"would be skipped with its texts",
                ))
                continue
            try:
                templates_by_locale[path.stem] = cls._read_yaml(
                    path, where, violations,
                )
            except ProfileError as refused:
                # The refusal's own one problem -- comms' words, the
                # parser's built through exception_text (_read_yaml).
                (problem,) = refused.findings
                violations.append(Violation(where, "", "", problem))
        return templates_by_locale

    @staticmethod
    def _read_frame(
        directory: Path, label: str, violations: list[Violation],
        name: str = FRAME_FILE,
    ) -> str | None:
        """A frame beside the sheets of `directory` -- of a letter (M-1),
        email_frame.html; of the page of the AI clients' door (O-2),
        `name` oauth_page.html: the only files there that are no
        <locale>.yaml --, its text, or None when there is none. Its checks
        are _parse_templates'."""
        path = directory / name
        if not path.is_file():
            return None
        try:
            return path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            violations.append(Violation(
                f"{label}/{name}", "", "",
                f"cannot be read as UTF-8 text ({type(exc).__name__})",
            ))
            return None

    @staticmethod
    def _read_yaml(
        path: Path, where: str, violations: list[Violation],
    ) -> Any:
        """Safe-load a file, recording keys declared twice. Whatever of the
        file cannot be read is a ProfileError naming the file: PyYAML lets
        out its own errors and, building objects, any other -- a ValueError
        of a date that is none, a KeyError of `!!bool x`, a RecursionError
        of a deep file, a UnicodeDecodeError of a file in cp1251 --, so all
        are taken (TX-2), named by the class: the text of one may quote
        the file."""
        try:
            with path.open(encoding="utf-8") as fh:
                loader = _DuplicateKeyLoader(fh)
                try:
                    # get_single_data, in two steps: the graph of nodes
                    # first, measured unfolded (_unfolded_problem), and
                    # only then built into Python objects.
                    node = loader.get_single_node()
                    problem = (
                        None if node is None else _unfolded_problem(node)
                    )
                    if problem is not None:
                        raise ProfileError(f"{path}: {problem}")
                    doc = (
                        None if node is None
                        else loader.construct_document(node)
                    )
                finally:
                    loader.dispose()
        except yaml.YAMLError as exc:
            raise ProfileError(
                f"Invalid YAML in {path}: {exception_text(exc)}"
            ) from exc
        except OSError as exc:
            raise ProfileError(f"Cannot read {path}: {exception_text(exc)}") from exc
        except ProfileError:
            raise
        except Exception as exc:
            raise ProfileError(
                f"Cannot read {path} as YAML in UTF-8 ({type(exc).__name__})"
            ) from exc
        for key, line, first in loader.duplicates:
            violations.append(Violation(
                where, "", f"line {line:06d}",
                f"key {key} at line {line} is declared a second time "
                f"(first at line {first}); YAML would silently keep "
                f"only the last one -- declare each key once",
            ))
        return doc


# -----------------------------------------------------------------------------
# The type record schema
# -----------------------------------------------------------------------------


def _describe(value: Any) -> str:
    """How a found value is named in a refusal."""
    if value is None:
        return "an empty value (null)"
    return f"{value!r} ({type(value).__name__})"


def _strict_bool(value: Any) -> str | None:
    """Parser for a YAML boolean: true or false, nothing that looks like
    one (a quoted "true", a 1)."""
    if isinstance(value, bool):
        return None
    return f"found {_describe(value)}; expected true or false"


def _one_of(allowed: tuple[str, ...]) -> Callable[[Any], str | None]:
    """Parser for a single value from a closed set."""

    def check(value: Any) -> str | None:
        if isinstance(value, str) and value in allowed:
            return None
        return f"found {_describe(value)}; expected one of: {', '.join(allowed)}"

    return check


def _check_category(value: Any) -> str | None:
    if not isinstance(value, str) or not value:
        return f"found {_describe(value)}; expected a non-empty string"
    if len(value) > MAX_CATEGORY_LEN:
        return (
            f"found {value[:30]!r}... ({len(value)} characters); expected "
            f"at most {MAX_CATEGORY_LEN} (width of the "
            f"category_mutes.category column)"
        )
    return None


def _check_channels(value: Any) -> str | None:
    expected = (
        f"expected a non-empty list of distinct channel names from: "
        f"{', '.join(CHANNEL_NAMES)}"
    )
    if not isinstance(value, list):
        return f"found {_describe(value)}; {expected}"
    if not value:
        return f"found an empty list (routes the type nowhere); {expected}"
    problems: list[str] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str) or item not in CHANNEL_NAMES:
            problems.append(f"{_describe(item)} is not a channel of this service")
        elif item in seen:
            problems.append(f"{item!r} is listed twice")
        else:
            seen.add(item)
    if problems:
        return f"found {value!r}: {'; '.join(problems)}; {expected}"
    return None


# The llm channel's name (app/engine/constants.py DeliveryChannel.LLM,
# which this package cannot import: profile sits below engine). A type
# whose channels are exactly this one is of the llm kind.
LLM_CHANNEL = "llm"
_LLM_ROUTE = LLM_ROUTE
# The channel of the sign-in's letter (A-3, login_letter_problems).
_EMAIL_CHANNEL = "email"
_TELEGRAM_CHANNEL = "telegram"
# The fields of a telegram sheet that are the letter's text.
_TELEGRAM_FIELDS = ("title", "body")

# How long an llm answer is kept when the type does not say (P5-1,
# spec §14.12 item 5: "a short default"): a day covers a product that
# is down overnight; a support conversation is not kept for weeks.
_DEFAULT_ANSWER_KEEP: str = record_field("answer_keep")["default"]

# The largest audio body when the type does not say (P5-2): 2 MiB, the
# limit velo's own transcription holds today (spec §5.10) -- a chunk of
# 50 s of its 16 kHz mono WAV is about 1.6 MB.
_DEFAULT_MAX_AUDIO_BYTES: int = record_field("max_audio_bytes")["default"]

# The fields that concern a person, refused when DECLARED on an llm
# kind -- it has no person: no mute, no hours, no letter for people (the
# contract's llm kind, PERSON_FIELDS).
_PERSON_FIELDS = PERSON_FIELDS


# The llm kind's own fields, refused when DECLARED on any other type (the
# contract's LLM_KIND_FIELDS, in its order), each with why: a field the
# contract adds there without its why here is a KeyError at the import.
_LLM_KIND_WHY = {
    "llm_sets": "key sets belong to an llm type",
    "answer_keep": "only a model's answer is kept",
    "max_audio_bytes": "only a model is sent a body by link",
}
_LLM_KIND_OWN: tuple[tuple[str, str], ...] = tuple(
    (name, _LLM_KIND_WHY[name]) for name in LLM_KIND_FIELDS
)


def is_llm_route(channels: tuple[str, ...] | list[str]) -> bool:
    """Whether a type's channels make it the llm kind."""
    return tuple(channels) == _LLM_ROUTE


def _check_llm_sets(value: Any) -> str | None:
    expected = (
        "expected a non-empty list of distinct key set names, each a name "
        "of LLM_KEY_SETS"
    )
    if not isinstance(value, list):
        return f"found {_describe(value)}; {expected}"
    if not value:
        return f"found an empty list (routes the call nowhere); {expected}"
    problems: list[str] = []
    seen: set[str] = set()
    for item in value:
        if (
            not isinstance(item, str)
            or not item
            or len(item) > MAX_LLM_SET_NAME_LEN
        ):
            problems.append(f"{_describe(item)} is not a set name")
        elif item in seen:
            problems.append(f"{item!r} is listed twice")
        else:
            seen.add(item)
    if problems:
        return f"found {value!r}: {'; '.join(problems)}; {expected}"
    return None


def _check_answer_keep(value: Any) -> str | None:
    """A duration literal, and not longer than general retention: the
    retention pass deletes the job, and the answer with it -- a term
    past it would be declared and never kept."""
    problem = _check_duration(value)
    if problem is not None:
        return problem
    days = _deploy().retention_days
    if days > 0 and _duration_value(value) > timedelta(days=days):
        return (
            f"found {value!r}; longer than NOTIFICATION_RETENTION_DAYS="
            f"{days}, after which the job and its answer are deleted"
        )
    return None


def _check_duration(value: Any) -> str | None:
    """A duration literal -- the whole string, a trailing newline is not
    one (fullmatch) -- of at most MAX_DURATION_DAYS. The bound is held
    by comparing the count with the unit's share of it, so a count of any
    length is refused here, never multiplied into a timedelta that
    overflows."""
    match = _DURATION_RE.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        return (
            f"found {_describe(value)}; expected a duration literal: a "
            f"positive integer and one unit of {', '.join(_DURATION_UNITS)} "
            f"(e.g. \"15m\", \"24h\", \"7d\")"
        )
    digits, unit = match.group(1), match.group(2)
    # The length first (REV-6): int() refuses a string of more than 4300
    # digits with a bare ValueError, and a count longer than the ceiling
    # in digits is above it anyway.
    if (
        len(digits) > len(str(_MAX_DURATION_SECONDS))
        or int(digits) > _MAX_DURATION_SECONDS // _DURATION_UNITS[unit]
    ):
        return (
            f"found {value!r}; longer than {MAX_DURATION_DAYS}d, the "
            f"longest duration a profile may declare"
        )
    return None


def _int_in_range(
    minimum: int, maximum: int | None = None,
) -> Callable[[Any], str | None]:
    """Parser for an integer in a range; bool is not an integer here."""

    def check(value: Any) -> str | None:
        bound = (
            f"an integer >= {minimum}" if maximum is None
            else f"an integer from {minimum} to {maximum}"
        )
        if type(value) is not int:
            return f"found {_describe(value)}; expected {bound}"
        if value < minimum or (maximum is not None and value > maximum):
            return f"found {value}; expected {bound}"
        return None

    return check


_BACKOFF = record_field("retry_backoff_seconds")


def _backoff_base(value: Any) -> str | None:
    """Parser for retry_backoff_seconds: an integer in the setting's own
    range (NUMERIC_BOUNDS, the column's CHECK, migration 0021) and not
    above the deploy's backoff cap. Above the cap the first wait would
    already be clipped to it -- the profile would declare a backoff that
    is never honored -- so it is refused, the rule the settings pair
    base <= max already follows (app/core/config.py _ORDERED_PAIRS)."""
    problem = _int_in_range(
        _BACKOFF["minimum"], _BACKOFF["maximum"],
    )(value)
    if problem is not None:
        return problem
    cap = _deploy().backoff_max_seconds
    if value > cap:
        return (
            f"found {value}; above NOTIFICATION_RETRY_BACKOFF_MAX_SECONDS="
            f"{cap}, the cap every backoff is clipped to"
        )
    return None


def _duration_value(literal: str) -> timedelta:
    match = _DURATION_RE.fullmatch(literal)
    assert match is not None  # checked by _check_duration first
    return timedelta(
        seconds=int(match.group(1)) * _DURATION_UNITS[match.group(2)],
    )


@dataclass(frozen=True)
class _Field:
    """One field of the type record: its check, value and default."""

    check: Callable[[Any], str | None]
    # The comms default: (value, source) read at parse time, so a
    # setting-backed default follows the deploy's settings.
    default: Callable[[], tuple[Any, str]]
    convert: Callable[[Any], Any] = lambda value: value


# The defaults of the contract that are no string of a closed set.
_DEFAULT_CHANNELS: tuple[str, ...] = tuple(record_field("channels")["default"])
_DEFAULT_ADDRESS_TARGET: bool = record_field("address_target")["default"]
_MAX_BODY = record_field("max_body_chars")

# THE SCHEMA. Every field is here, with a fixed type; nothing else may
# appear in a type record except x- keys. No field holds a string that
# is evaluated later: the only strings are names from closed sets, the
# category (an opaque key, never interpreted), and the duration
# literal (parsed by one fixed regex).
_FIELDS: dict[str, _Field] = {
    # Preference category for mute gating (opaque product key).
    "category": _Field(
        check=_check_category,
        default=lambda: (None, "comms default: no category (not mute-gated)"),
    ),
    # Channels the type is delivered through.
    "channels": _Field(
        check=_check_channels,
        default=lambda: (
            _DEFAULT_CHANNELS,
            f"comms default: {', '.join(_DEFAULT_CHANNELS)} (the one channel "
            f"live on every deploy)",
        ),
        convert=tuple,
    ),
    # Isolation lane (spec §8.3). Applied (P4-1): snapshotted onto each
    # job at intake (notifications.lane); the worker selects by it.
    "lane": _Field(
        check=_one_of(LANES),
        default=lambda: (_DEFAULT_LANE, "comms default: lane not declared"),
    ),
    # What is pushed back to the product (spec §7.4).
    "push_on": _Field(
        check=_one_of(PUSH_ON),
        default=lambda: (
            _DEFAULT_PUSH_ON, "comms default: push_on not declared",
        ),
    ),
    # Whether its deliveries wait for the recipient's allowed periods
    # (H3). bypass skips that one gate -- never the mutes. Snapshotted
    # onto each job at intake (notifications.recipient_schedule).
    "recipient_schedule": _Field(
        check=_one_of(RECIPIENT_SCHEDULE),
        default=lambda: (
            _DEFAULT_RECIPIENT_SCHEDULE,
            "comms default: recipient_schedule not declared",
        ),
    ),
    # Which of the channels a recipient gets (B): every one, or in_app
    # plus the first external one with the recipient's address.
    # Snapshotted onto each job at intake (first_with_address_jobs).
    # Whether a request may send the type to an address outside the
    # address book (G2): `target_type: address`, the e-mail channel
    # alone (_check_kinds). Off by default.
    "address_target": _Field(
        check=_strict_bool,
        default=lambda: (
            _DEFAULT_ADDRESS_TARGET,
            "comms default: address_target not declared",
        ),
    ),
    "delivery": _Field(
        check=_one_of(DELIVERY),
        default=lambda: (
            _DEFAULT_DELIVERY, "comms default: delivery not declared",
        ),
    ),
    # How long a request of this type stays deliverable.
    "expires_after": _Field(
        check=_check_duration,
        default=lambda: (None, "comms default: no expiry declared"),
        convert=_duration_value,
    ),
    # Transport retry ceiling -- a number, never a condition (spec §9.7).
    # Applied (H1): snapshotted onto each job at intake
    # (notifications.retry_max_attempts) and burnt by its deliveries.
    "retry_max_attempts": _Field(
        # The range is the setting's own (app/core/config.py,
        # NUMERIC_BOUNDS), so the default layer can never hand out a
        # value a declared field would be refused for (D1 / R3), and a
        # declared one is as bounded as the setting it replaces -- the
        # same range the column's CHECK holds (migration 0021).
        check=_int_in_range(
            record_field("retry_max_attempts")["minimum"],
            record_field("retry_max_attempts")["maximum"],
        ),
        default=lambda: (
            _deploy().max_delivery_attempts,
            "settings: NOTIFICATION_MAX_DELIVERY_ATTEMPTS",
        ),
    ),
    # Transport retry backoff base, in seconds; 0 = no idle wait.
    # Applied (H1): snapshotted onto each job at intake
    # (notifications.retry_backoff_seconds); the cap stays the deploy's.
    "retry_backoff_seconds": _Field(
        check=_backoff_base,
        default=lambda: (
            _deploy().backoff_base_seconds,
            "settings: NOTIFICATION_RETRY_BACKOFF_BASE_SECONDS",
        ),
    ),
    # The llm kind's ordered key sets (P5-1): the call goes to the first,
    # and to the next on a transport failure only. Required on the llm
    # kind, refused on any other (_check_kinds).
    "llm_sets": _Field(
        check=_check_llm_sets,
        default=lambda: ((), "comms default: no key sets (not an llm type)"),
        convert=tuple,
    ),
    # How long the model's answer is kept after it came (P5-1). Applies
    # to the llm kind; refused when declared on any other.
    "answer_keep": _Field(
        check=_check_answer_keep,
        default=lambda: (
            _duration_value(_DEFAULT_ANSWER_KEEP),
            f"comms default: {_DEFAULT_ANSWER_KEEP} (the llm kind only)",
        ),
        convert=_duration_value,
    ),
    # Size limit, in characters of the body. The ceiling is the profile
    # contract's own `maximum` (R-E2: the keyword a validator of the
    # product applies), the same number as the width the body already
    # has (MAX_BODY_LEN): a type may tighten it, never widen it past the
    # column. Applied (H1) at intake: a longer body is refused there
    # (app/engine/service.py create_notification).
    "max_body_chars": _Field(
        check=_int_in_range(
            number(_MAX_BODY, "minimum"), number(_MAX_BODY, "maximum"),
        ),
        default=lambda: (
            number(_MAX_BODY, "default"), "comms default: MAX_BODY_LEN",
        ),
    ),
    # The largest audio body an llm type's job may link to, in bytes as
    # fetched (P5-2, spec §5.10): a body above it is refused without
    # being read further. Applies to the llm kind; refused when declared
    # on any other.
    "max_audio_bytes": _Field(
        check=_int_in_range(
            record_field("max_audio_bytes")["minimum"],
            record_field("max_audio_bytes")["maximum"],
        ),
        default=lambda: (
            _DEFAULT_MAX_AUDIO_BYTES,
            f"comms default: {_DEFAULT_MAX_AUDIO_BYTES} bytes, 2 MiB "
            f"(the llm kind only)",
        ),
    ),
}

# The fields a type may declare: the contract's record, each one checked
# here. A field of the contract without a check refuses the start at the
# import; a field checked here that the contract does not list is not
# offered -- declared, it is an unknown field -- and takes its default.
RECORD_FIELDS: tuple[str, ...] = tuple(sorted(RECORD["properties"]))
if not set(RECORD_FIELDS) <= set(_FIELDS):
    raise ContractError(
        f"the profile contract lists the type record's fields "
        f"{sorted(set(RECORD_FIELDS) - set(_FIELDS))}, which comms does not "
        f"check"
    )


def _is_extension(key: Any) -> bool:
    """A key of the reserved x- namespace (lowercase, non-empty tail)."""
    return (
        isinstance(key, str)
        and key.startswith(_EXTENSION_PREFIX)
        and len(key) > len(_EXTENSION_PREFIX)
    )


# -----------------------------------------------------------------------------
# Parsed profile
# -----------------------------------------------------------------------------


@dataclass(frozen=True)
class Profile:
    """Validated product profile, ready to install into the registry.

    `types` maps type_key -> TypeRecord (every field, with its layer);
    `templates` maps locale -> TemplateTree.
    """

    types: dict[str, TypeRecord]
    templates: dict[str, TemplateTree]
    # Where the templates came from (RawProfile.templates_label).
    templates_label: str = _TEMPLATES_SUBDIR
    # The frame of a letter and its strings by locale (M-1,
    # app/profile/email_html.py); installed into the registry beside the
    # templates, the letter assembled in them by the send (M-2,
    # app/engine/formatters.py EmailFormatter).
    email_frame: str | None = None
    email_frame_strings: dict[str, dict[str, str]] = field(default_factory=dict)
    # The door of the AI clients (O-2, app/profile/oauth.py): the rights
    # and roles of types.yaml `oauth` -- None, no section --, the texts of
    # the page by locale, the frame of the page.
    oauth: OAuthGrants | None = None
    oauth_texts: dict[str, OAuthTexts] = field(default_factory=dict)
    oauth_page: str | None = None
    # The lanes types.yaml `lanes` names, with what they have (RS1).
    lanes: dict[Lane, LanePlaces] = field(default_factory=dict)


def parse_profile(
    raw: RawProfile,
    llm_set_names: Collection[str] | None = None,
) -> Profile:
    """Validate a raw profile and return the parsed form.

    Source-independent: everything loaded by any ProfileSource goes
    through the same checks. `llm_set_names` is the names of this
    deploy's llm key sets; when given, llm routes are cross-checked
    against them (the startup path passes them when the llm channel is
    switched on, tests that only exercise the schema do not).

    Raises ProfileError: at once for a missing or wrong schema version;
    otherwise once, listing every violation found.
    """
    profile, violations = _checked(raw, llm_set_names)
    _raise_if_any(violations)
    return profile


def _checked(
    raw: RawProfile,
    llm_set_names: Collection[str] | None = None,
    *,
    holes: bool = True,
) -> tuple[Profile, list[Violation]]:
    """parse_profile's checks: the profile as parsed -- every piece found
    wrong left out of it -- and every violation, unsorted. `holes` False:
    the rules of a hole that exist because `comms validate` knows no
    LANGUAGES (_language_problems, a string of the frame missing in the
    default, the page in every language of the profile) are not asked --
    the start on a set of texts asks LANGUAGES instead (set_at_the_start).
    Raises ProfileError at once for a missing or wrong schema version."""
    body = _versioned_body(raw.types)
    violations: list[Violation] = list(raw.problems)
    types = _parse_types(body, violations)
    if types is not None:
        _require_msg_type_categories(types, violations)
        _check_kinds(types, violations)
        if llm_set_names is not None:
            _check_llm_set_routes(types, llm_set_names, violations)

    declared = types or {}
    lanes = _parse_lanes(body, violations)
    if types is not None:
        _check_lane_bounds(lanes, types, violations)
    if FRAME_KEY in declared:
        violations.append(Violation(
            _TYPES_FILE, FRAME_KEY, "",
            f"type {FRAME_KEY!r}: the name is the section of a sheet that "
            f"holds the strings of the frame of a letter -- name the type "
            f"otherwise",
        ))
    if OAUTH_KEY in declared:
        violations.append(Violation(
            _TYPES_FILE, OAUTH_KEY, "",
            f"type {OAUTH_KEY!r}: the name is the section of a sheet that "
            f"holds the texts of the page of the AI clients' door -- name "
            f"the type otherwise",
        ))
    grants = _parse_grants(body, violations)
    texts = _parse_templates(raw, declared, violations, holes=holes)
    if grants is not None:
        # A text of a right the profile does not declare: a typo, as a
        # template of a type it does not declare.
        for locale in sorted(texts.oauth_texts):
            for right in sorted(texts.oauth_texts[locale].scopes):
                if right not in grants.scopes:
                    violations.append(Violation(
                        f"{raw.templates_label}/{locale}.yaml", OAUTH_KEY,
                        f"{SCOPES}.{right}",
                        f"{OAUTH_KEY}.{SCOPES}.{right}: no right of "
                        f"{_TYPES_FILE} {OAUTH_KEY}.{SCOPES}",
                        path=(OAUTH_KEY, SCOPES, right),
                    ))
        # The page in every language of the profile (R-E2), once it is in
        # one: the rule of the sheets ("every language of the profile has
        # every type"), so that `comms validate`, which knows no
        # LANGUAGES, refuses what the start would refuse for whichever of
        # them an instance holds. No text in any language asks nothing:
        # a set of texts may bring them (TEMPLATES_TEXTS_DIR), held to
        # LANGUAGES at the start (texts_coverage_problems), which asks a
        # set this one instead (holes False).
        if holes and texts.oauth_texts:
            for language, key in missing_texts(
                texts.oauth_texts, sorted(raw.templates_by_locale),
                grants.scopes,
            ):
                violations.append(Violation(
                    f"{raw.templates_label}/{language}.yaml", OAUTH_KEY, key,
                    f"{OAUTH_KEY}.{key} is missing -- the page of the AI "
                    f"clients' door is in every language of the profile",
                ))
        # A text of a right the profile does not declare is no part of the
        # door: never drawn (named above, refused by parse_profile).
        texts = replace(texts, oauth_texts={
            locale: replace(given, scopes={
                right: text for right, text in given.scopes.items()
                if right in grants.scopes
            })
            for locale, given in texts.oauth_texts.items()
        })
    return Profile(
        types=declared, templates=texts.templates,
        templates_label=raw.templates_label,
        email_frame=raw.email_frame,
        email_frame_strings=texts.frame_strings,
        oauth=grants,
        oauth_texts=texts.oauth_texts,
        oauth_page=raw.oauth_page,
        lanes=lanes,
    ), violations


def _parse_lanes(
    body: dict[Any, Any], violations: list[Violation],
) -> dict[Lane, LanePlaces]:
    """The section `lanes` of types.yaml (RS1): the lanes it names with their
    places and slots, a broken one left out and named. None and an empty
    section name no lane."""
    section = body.get(_LANES_KEY)
    if section is None:
        return {}

    def wrong(lane: Any, problem: str) -> None:
        violations.append(Violation(
            _TYPES_FILE, _LANES_KEY, cut_key(str(lane)), problem,
        ))

    if not isinstance(section, dict):
        wrong("", f"`{_LANES_KEY}` must be a mapping {{lane: {{jobs: ...}}}}, "
                  f"got {_describe(section)}")
        return {}
    lanes: dict[Lane, LanePlaces] = {}
    for key, given in section.items():
        if key not in LANES:
            wrong(key, f"{_LANES_KEY}: {cut_key(repr(key))} is not a lane; the lanes: "
                       f"{', '.join(LANES)}")
            continue
        where = f"{_LANES_KEY}.{key}"
        if not isinstance(given, dict):
            wrong(key, f"{where} must be a mapping {{jobs: ...}}, got "
                       f"{_describe(given)}")
            continue
        found = len(violations)
        for name in given:
            if name not in _LANE_FIELDS:
                wrong(key, f"{where}: unknown field {cut_key(repr(name))}; expected "
                           f"only: {', '.join(_LANE_FIELDS)}")
        if "jobs" not in given:
            wrong(key, f"{where}: no `jobs` -- how many jobs the lane attempts at once")
        for name, node in _LANE_FIELDS.items():
            if name in given:
                complaint = _int_in_range(node["minimum"], node["maximum"])(given[name])
                if complaint is not None:
                    wrong(key, f"{where}.{name}: {complaint}")
        if len(violations) > found:
            continue
        jobs = given["jobs"]
        concurrency = given.get("concurrency", max(jobs, LANE_CONCURRENCY[Lane(key)]))
        if concurrency < jobs:
            wrong(key, f"{where}: concurrency {concurrency} is less than jobs {jobs} "
                       f"-- a job past the calls at once only waits for one")
            continue
        lanes[Lane(key)] = LanePlaces(jobs, concurrency)
    return lanes


def _check_lane_bounds(
    lanes: Mapping[Lane, LanePlaces],
    types: Mapping[str, TypeRecord],
    violations: list[Violation],
) -> None:
    """What the named lanes may have (RS1), by their types; refused past it,
    never cut down.

    A lane of models alone: a call to a model holds no connection
    (app/engine/processor.py THE CALL OF A MODEL), so its places are bounded
    by the calls themselves -- MAX_MODEL_JOBS over all such lanes, under the
    100 connections httpx keeps for a client. Any other lane: a letter's
    attempt holds one for its place and one for each of its slots, and the
    lanes together have MAX_LANE_SESSIONS of the worker's pool
    (app/core/lanes.py); a lane of models alone is counted there by comms'
    own numbers, which bound its short transactions. And the audio bodies the
    named lanes may hold in memory at once: about three times their bytes, as
    they came, encoded and in the request (measured: 40 of 2 MiB -- 250 MB,
    of 20 MiB -- 2.5 GB)."""
    if not lanes:
        return
    models: dict[Lane, list[TypeRecord]] = {lane: [] for lane in Lane}
    others: dict[Lane, list[str]] = {lane: [] for lane in Lane}
    for key in sorted(types):
        record = types[key]
        lane = Lane(record.value("lane"))
        if is_llm_route(record.value("channels")):
            models[lane].append(record)
        else:
            others[lane].append(key)
    alone = [lane for lane in Lane if models[lane] and not others[lane]]

    def refuse(lane: Lane, problem: str) -> None:
        violations.append(Violation(
            _TYPES_FILE, _LANES_KEY, lane.value,
            f"{_LANES_KEY}.{lane.value}: {problem}",
        ))

    asked = {
        lane: lanes.get(lane, LanePlaces(LANE_JOBS[lane], LANE_CONCURRENCY[lane]))
        for lane in Lane
    }
    jobs = sum(asked[lane].jobs for lane in alone)
    sessions = sum(
        LANE_JOBS[lane] + LANE_CONCURRENCY[lane] if lane in alone
        else asked[lane].jobs + asked[lane].concurrency
        for lane in Lane
    )
    audio = {
        lane: asked[lane].jobs * max(r.value("max_audio_bytes") for r in models[lane])
        for lane in lanes if models[lane]
    }
    for lane, places in lanes.items():
        if lane in alone:
            if jobs > MAX_MODEL_JOBS:
                refuse(lane, (
                    f"jobs {places.jobs} -- the lanes of models alone "
                    f"({', '.join(alone)}) come to {jobs} calls at once, and a "
                    f"worker makes at most {MAX_MODEL_JOBS}"
                ))
        elif sessions > MAX_LANE_SESSIONS:
            people = (
                f"its types for people ({_a_few(others[lane])}) hold a connection of "
                f"the database for each job and each call"
                if others[lane] else
                "a lane with no type of a model holds a connection of the database "
                "for each job and each call"
            )
            refuse(lane, (
                f"jobs {places.jobs}, concurrency {places.concurrency} -- {people}, "
                f"and the lanes come to {sessions} of the {MAX_LANE_SESSIONS} a "
                f"worker has for them"
                + (
                    "; give the types of a model a lane without types for people"
                    if models[lane] else ""
                )
            ))
        if lane in audio and sum(audio.values()) > MAX_LANE_AUDIO_BYTES:
            refuse(lane, (
                f"jobs {places.jobs} -- with the audio bodies its types take "
                f"(max_audio_bytes) the named lanes hold up to "
                f"{sum(audio.values())} bytes at once, and a worker holds at most "
                f"{MAX_LANE_AUDIO_BYTES}"
            ))


def _a_few(keys: list[str]) -> str:
    """The first type keys of a list, and how many more there are."""
    shown = ", ".join(cut_key(key) for key in keys[:3])
    return shown if len(keys) <= 3 else f"{shown} and {len(keys) - 3} more"


def _parse_grants(
    body: dict[Any, Any], violations: list[Violation],
) -> OAuthGrants | None:
    """The section `oauth` of types.yaml (O-2): the rights and roles, or
    None -- no section, or a broken one, its problems named."""
    if OAUTH_KEY not in body:
        return None
    grants, problems = grants_problems(body[OAUTH_KEY])
    violations.extend(
        Violation(_TYPES_FILE, OAUTH_KEY, "", problem) for problem in problems
    )
    return grants


@dataclass(frozen=True)
class _Texts:
    """The templates of a profile or a set, checked: the sheets by locale,
    and the strings of the frame of a letter by locale (M-1)."""

    templates: dict[str, TemplateTree]
    frame_strings: dict[str, dict[str, str]]
    # The texts of the page of the AI clients' door by locale (O-2).
    oauth_texts: dict[str, OAuthTexts] = field(default_factory=dict)


def _parse_templates(
    raw: RawProfile,
    types: dict[str, TypeRecord] | None,
    violations: list[Violation],
    *,
    holes: bool = True,
) -> _Texts:
    """Every locale's tree checked, then the Telegram text of each and
    the languages among them; the frame of a letter, its strings, and
    each `html` field (M-1, _frame_violations). `types` None: a set of
    texts read alone (`comms validate --texts`, D) -- whether a type is
    declared is not asked."""
    label = raw.templates_label
    templates: dict[str, TemplateTree] = {}
    frame_strings: dict[str, dict[str, str]] = {}
    oauth_texts: dict[str, OAuthTexts] = {}
    for locale, doc in raw.templates_by_locale.items():
        if isinstance(doc, dict) and FRAME_KEY in doc:
            # The strings of the frame: a section of the sheet, no type.
            doc = dict(doc)
            frame_strings[locale] = _parse_frame_strings(
                locale, doc.pop(FRAME_KEY), violations, label,
            )
        if isinstance(doc, dict) and OAUTH_KEY in doc:
            # The texts of the page of the AI clients' door (O-2): a
            # section of the sheet, no type.
            doc = dict(doc)
            oauth_texts[locale] = _parse_oauth_texts(
                locale, doc.pop(OAUTH_KEY), violations, label,
            )
        templates[locale] = _parse_template_tree(
            locale, doc, types, violations, label,
        )
    violations.extend(_frame_violations(
        raw.email_frame, frame_strings, templates, label, holes=holes,
    ))
    if raw.oauth_page is not None:
        violations.extend(
            Violation(f"{label}/{PAGE_FILE}", "", "", f"{PAGE_FILE} {problem}")
            for problem in page_problems(raw.oauth_page)
        )
    for locale, default, type_key, problem in _telegram_problems(templates):
        violations.append(Violation(
            f"{label}/{locale}.yaml", type_key, _TELEGRAM_TEXT,
            f"{cut_key(type_key)}.{_TELEGRAM_TEXT} for "
            f"{_recipient(locale, default)}: {problem}",
            path=(type_key,), telegram_pair=True,
        ))
    if holes:
        violations.extend(_language_problems(templates, label))
    return _Texts(
        templates=templates, frame_strings=frame_strings,
        oauth_texts=oauth_texts,
    )


def _parse_oauth_texts(
    locale: str, section: Any, violations: list[Violation], label: str,
) -> OAuthTexts:
    """The section `oauth:` of one sheet (O-2, app/profile/oauth.py
    texts_problems), under the domain fence of every text of a profile.
    The texts found good."""
    where = f"{label}/{locale}.yaml"
    if isinstance(section, dict):
        # The fence text by text, each named by its own place: a set read
        # at the start leaves out that text alone (set_at_the_start).
        for key, value in section.items():
            if key == SCOPES and isinstance(value, dict):
                for right, text in value.items():
                    place = f"{OAUTH_KEY}.{SCOPES}.{cut_key(right)}"
                    _fence(
                        violations, where, OAUTH_KEY, place, text, place,
                        (OAUTH_KEY, SCOPES, right),
                    )
            else:
                place = f"{OAUTH_KEY}.{cut_key(key)}"
                _fence(
                    violations, where, OAUTH_KEY, place, value, place,
                    (OAUTH_KEY, key),
                )
    texts, problems = texts_problems(section)
    violations.extend(
        Violation(
            where, OAUTH_KEY, ".".join(cut_key(key) for key in path), problem,
            path=path,
        )
        for path, problem in problems
    )
    return texts


def _parse_frame_strings(
    locale: str, section: Any, violations: list[Violation], label: str,
) -> dict[str, str]:
    """The section `email_frame:` of one sheet (M-1): name -> a string with
    markup, each a template of a text (_leaf_problem), HTML
    (email_html_problem, its addresses among its rules), naming neither
    {content} nor another string. The strings found good."""
    where = f"{label}/{locale}.yaml"
    if not isinstance(section, dict):
        violations.append(Violation(
            where, FRAME_KEY, "",
            f"{FRAME_KEY} must map names to strings, got "
            f"{type(section).__name__}",
            path=(FRAME_KEY,),
        ))
        return {}
    strings: dict[str, str] = {}
    for name, value in section.items():
        if not isinstance(name, str) or not FRAME_NAME.fullmatch(name):
            violations.append(Violation(
                where, FRAME_KEY, cut_key(name),
                f"{FRAME_KEY}: the name {cut_key_repr(name)} is no [a-z0-9_]+",
                path=(FRAME_KEY, name),
            ))
            continue
        problem = _leaf_problem(name, value, _frame_string_complaint)
        if problem is not None:
            violations.append(Violation(
                where, FRAME_KEY, cut_key(name),
                f"{FRAME_KEY}.{cut_key(name)} {problem}",
                path=(FRAME_KEY, name),
            ))
            continue
        strings[name] = value
    return strings


def _frame_violations(
    frame: str | None,
    frame_strings: dict[str, dict[str, str]],
    templates: dict[str, TemplateTree],
    label: str,
    *,
    holes: bool = True,
) -> list[Violation]:
    """The frame of a letter and what leans on it (M-1): the frame's own
    rules (app/profile/email_html.py frame_problems), its addresses among
    them; each {frame_<name>} a string of the instance's default
    language -- with no instance known (`comms validate`), of some
    language of the set -- unless `holes` is False (_checked); strings
    and `html` fields only with a frame."""
    out: list[Violation] = []
    where = f"{label}/{FRAME_FILE}"
    if frame is not None:
        for problem in frame_problems(frame):
            out.append(Violation(where, "", "", f"{FRAME_FILE} {problem}"))
        default = _deploy().default_language
        try:
            needed = frame_strings_named(frame)
        except ValueError:
            needed = set()  # its braces are named above
        for name in sorted(needed if holes else ()):
            if default is not None:
                if name not in frame_strings.get(default, {}):
                    out.append(Violation(
                        f"{label}/{default}.yaml", FRAME_KEY, name,
                        f"{FRAME_FILE} names {{frame_{name}}}, and the "
                        f"instance's default language {default} has no "
                        f"{FRAME_KEY}.{name}",
                    ))
            elif not any(name in strings for strings in frame_strings.values()):
                out.append(Violation(
                    where, FRAME_KEY, name,
                    f"{FRAME_FILE} names {{frame_{name}}}, and no language "
                    f"has {FRAME_KEY}.{name}",
                ))
        return out
    for locale in sorted(frame_strings):
        out.append(Violation(
            f"{label}/{locale}.yaml", FRAME_KEY, "",
            f"{FRAME_KEY}: strings of a frame, and {label}/ has no "
            f"{FRAME_FILE}",
            path=(FRAME_KEY,),
        ))
    for locale in sorted(templates):
        for type_key in sorted(templates[locale]):
            if HTML_FIELD in templates[locale][type_key].get("email", {}):
                out.append(Violation(
                    f"{label}/{locale}.yaml", type_key, f"email.{HTML_FIELD}",
                    f"{cut_key(type_key)}.email.{HTML_FIELD} needs the frame "
                    f"of a letter, {FRAME_FILE}, in {label}/ -- there is none",
                    path=(type_key, _EMAIL_CHANNEL, HTML_FIELD),
                ))
    return out


# EVERY LANGUAGE OF THE PROFILE HAS EVERY TYPE (W4-1). A type with a
# sheet in one language of the profile has a sheet in each: a text falls
# back to the instance's default language (app/engine/template_engine.py
# _locale_chain), and the profile cannot know which of its languages
# that is -- `comms validate` runs with no instance. A type missing in
# the default would reach every recipient whose language has no sheet as
# the product's stored text, beside a language that has one. At the
# start the instance is known, and its default must be a language of the
# profile when the profile has any template: one language of LANGUAGES
# the profile has no texts in (uk of en, ru) is lawful -- its recipients
# get the default's texts -- but no texts in the default itself is the
# same hole for every one of them.


def _language_problems(
    templates: Mapping[str, TemplateTree], label: str = _TEMPLATES_SUBDIR,
) -> list[Violation]:
    """Every type missing in a language of the profile; at the start,
    a default language the profile has no templates in. `label` -- where
    the templates came from (RawProfile.templates_label)."""
    violations: list[Violation] = []
    sheeted = {type_key for tree in templates.values() for type_key in tree}
    for locale in sorted(templates):
        for type_key in sorted(sheeted - set(templates[locale])):
            others = ", ".join(sorted(
                step for step in templates if type_key in templates[step]
            ))
            violations.append(Violation(
                f"{label}/{locale}.yaml", type_key, "",
                f"{cut_key(type_key)} has no sheet in {locale} and has one in "
                f"{others}: every language of the profile has every type, "
                f"for whichever of them is an instance's default language",
            ))
    default = _deploy().default_language
    if default is not None and sheeted and default not in templates:
        violations.append(Violation(
            f"{label}/{default}.yaml", "", "",
            f"the instance's default language {default} (DEFAULT_LANGUAGE) "
            f"has no templates; the profile's languages are "
            f"{', '.join(sorted(templates))} -- every text falls back to the "
            f"default, so a letter in no language of the profile would go "
            f"as the product's stored text",
        ))
    return violations


# THE TELEGRAM TEXT IS CHECKED AS IT IS SENT (TPL-2): the title and the
# body in one string, "\n\n" between, with ParseMode.HTML -- a tag may
# open in the title and close in the body. EACH FIELD COMES BY THE CHAIN
# OF LOCALES THE SEND WALKS (the recipient's, then DEFAULT_LANGUAGE --
# app/engine/template_engine.py _locale_chain), field by field: a ru
# title over the en body is a letter a ru recipient gets, so it is checked
# for every locale of the profile (a locale the profile has no texts in
# gets DEFAULT_LANGUAGE's alone, checked as that locale). With no instance
# (`comms validate`) the default is not known, and every language of the
# profile is checked as the default (_defaults, W4-1). A field no locale
# of the chain has stands as what the formatter puts there (the stored
# title in <b>, the stored body); a template field as _FIELD_STANDS_AS.
# The two together are held to Telegram's limits too (never_fits, TX-2):
# the limit is the letter's, and each may be within it alone.
_TELEGRAM_TEXT = "telegram.title+body"
# What a field stands as: a value the way it reaches the text -- escaped
# ("&amp;") and with the characters of a link (":", "/"). Text and a
# quoted attribute take it; an unquoted attribute does not, as it would
# not take the link the letter carries (parse_html reads an unquoted
# value as a name token: letters, digits, "." and "-").
_FIELD_STANDS_AS = "x:/&amp;"


def _defaults(templates: Mapping[str, TemplateTree]) -> list[str]:
    """The default languages a profile is checked under: the deploy's,
    or -- the instance not known (`comms validate`) -- every language of
    the profile, each an instance's default it may become (W4-1)."""
    known = _deploy().default_language
    return [known] if known is not None else sorted(templates)


def _telegram_problems(
    templates: Mapping[str, TemplateTree],
) -> list[tuple[str, str, str, str]]:
    """(locale, default, type, why) for every telegram text Telegram
    would refuse on every letter (_telegram_pair_complaint), the two
    taken by the send's chain, under every default of _defaults."""
    problems: list[tuple[str, str, str, str]] = []
    for default in _defaults(templates):
        for locale in sorted(templates):
            steps = chain(locale, default)
            type_keys = sorted({
                type_key for step in steps for type_key in templates.get(step, {})
            })
            for type_key in type_keys:
                title, body = (
                    _first_text(templates, steps, type_key, field)
                    for field in ("title", "body")
                )
                if title is None and body is None:
                    continue
                problem = complaint(_telegram_pair_complaint, title, body)
                if problem is not None:
                    problems.append((locale, default, type_key, problem))
    return problems


def _telegram_pair_complaint(title: str | None, body: str | None) -> str | None:
    """Why Telegram refuses every letter of this title and body, or None:
    the two do not parse, or -- both given -- leave nothing to read
    (always_empty, TX-3) or, each within the limits alone, are over them
    together (never_fits, TX-2)."""
    problem = telegram_html_problem(
        (_fields_as_one(title) if title is not None else "<b>1</b>")
        + "\n\n"
        + (_fields_as_one(body) if body is not None else "1")
    )
    if problem is not None:
        return f"Telegram would not parse the HTML of every letter -- {problem}"
    if title is None or body is None:
        return None
    return always_empty(title, body) or never_fits(title, body)


def _recipient(locale: str, default: str) -> str:
    """Whose letter a telegram text is: a recipient of `locale`, on an
    instance whose default is `default` when the chain reaches it."""
    if locale == default:
        return f"a {locale} recipient"
    return f"a {locale} recipient (default language {default})"


def _first_text(
    templates: Mapping[str, TemplateTree],
    steps: Sequence[str],
    type_key: str,
    field: str,
) -> str | None:
    """The telegram text of `field` the send would take -- the first of
    the chain `steps` that has it -- or None."""
    for step in steps:
        value = (
            templates.get(step, {}).get(type_key, {}).get("telegram", {})
        ).get(field)
        if isinstance(value, str):
            return value
    return None


# What `params` printed WHOLE stands as (REV-6): the one object the
# intake lets into action_data prints as its str() -- keys and values
# escaped, the quotes of the repr raw ("'"), unlike any scalar, whose
# "'" html.escape writes as &#x27;. In a single-quoted attribute those
# raw quotes end it early, as they would on the send.
_PARAMS_STANDS_AS = str({_FIELD_STANDS_AS: _FIELD_STANDS_AS})


def _fields_as_one(template: str) -> str:
    """The template with every field as what it stands as -- `params`
    whole as _PARAMS_STANDS_AS, any other as _FIELD_STANDS_AS -- and
    "{{" "}}" as braces."""
    return "".join(
        literal + (
            "" if name is None
            else _PARAMS_STANDS_AS if name == "params"
            else _FIELD_STANDS_AS
        )
        for literal, name, _, _ in string.Formatter().parse(template)
    )


def _versioned_body(doc: Any) -> dict[Any, Any]:
    """Gate on the schema version; return the top-level mapping.

    Reported ALONE on purpose (see the header): a document of another
    schema version is not judged by this one.
    """
    required = f"this comms requires `{_VERSION_KEY}: {SCHEMA_VERSION}`"
    if doc is None:
        raise ProfileError(
            f"{_TYPES_FILE} is empty: it declares no schema version; "
            f"{required}."
        )
    if isinstance(doc, list):
        raise ProfileError(
            f"{_TYPES_FILE} must be a mapping {{{_VERSION_KEY}: ..., "
            f"{_TYPES_KEY}: {{...}}}}, not a list; {required}."
        )
    if not isinstance(doc, dict):
        raise ProfileError(
            f"{_TYPES_FILE} must be a mapping {{{_VERSION_KEY}: ..., "
            f"{_TYPES_KEY}: {{...}}}}, got {type(doc).__name__}; {required}."
        )
    if _VERSION_KEY not in doc:
        raise ProfileError(
            f"{_TYPES_FILE} declares no schema version (declared: none); "
            f"{required}. A document without `{_VERSION_KEY}` is the "
            f"version-1 format (type keys at the top level): move them "
            f"under `{_TYPES_KEY}:` and declare `{_VERSION_KEY}: "
            f"{SCHEMA_VERSION}`."
        )
    declared = doc[_VERSION_KEY]
    if type(declared) is not int:
        raise ProfileError(
            f"{_TYPES_FILE}: schema version must be an integer, found "
            f"{_describe(declared)} (declared: {declared!r}); {required}."
        )
    if declared < SCHEMA_VERSION:
        raise ProfileError(
            f"{_TYPES_FILE} declares schema version {declared}, which is "
            f"older than this comms reads; {required}. Only the current "
            f"version is supported -- rewrite the profile to version "
            f"{SCHEMA_VERSION}."
        )
    if declared > SCHEMA_VERSION:
        raise ProfileError(
            f"{_TYPES_FILE} declares schema version {declared}, which is "
            f"newer than this comms reads; {required}. Deploy the comms "
            f"release that reads version {declared}, or write the profile "
            f"in version {SCHEMA_VERSION}."
        )
    return doc


def _parse_types(
    doc: dict[Any, Any], violations: list[Violation],
) -> dict[str, TypeRecord] | None:
    """Validate the top level and every type record.

    Returns None when there is no usable `types` section (then the
    chat-baseline check would only repeat that fact three times).
    """
    allowed_top = ", ".join(_TOP_LEVEL_KEYS)
    for key, value in doc.items():
        if key in _TOP_LEVEL_KEYS:
            continue
        if _is_extension(key):
            _fence(violations, _TYPES_FILE, "", str(key), value,
                   f"{key}")
            continue
        violations.append(Violation(
            _TYPES_FILE, "", str(key),
            f"unknown top-level key {key!r}; expected only: {allowed_top} "
            f"(or an `{_EXTENSION_PREFIX}...` extension key)",
        ))

    if _TYPES_KEY not in doc:
        violations.append(Violation(
            _TYPES_FILE, "", _TYPES_KEY,
            f"no `{_TYPES_KEY}` section; expected `{_TYPES_KEY}: "
            f"{{type_key: {{...}}}}` declaring every type the product emits",
        ))
        return None
    section = doc[_TYPES_KEY]
    if section is None:
        logger.warning("profile_types_empty")
        section = {}
    if isinstance(section, list):
        violations.append(Violation(
            _TYPES_FILE, "", _TYPES_KEY,
            f"`{_TYPES_KEY}` must be a mapping {{type_key: {{...}}}}, not a "
            f"list. A list cannot carry per-type fields such as `category`.",
        ))
        return None
    if not isinstance(section, dict):
        violations.append(Violation(
            _TYPES_FILE, "", _TYPES_KEY,
            f"`{_TYPES_KEY}` must be a mapping {{type_key: {{...}}}}, "
            f"got {type(section).__name__}",
        ))
        return None
    if not section:
        logger.warning("profile_types_empty")

    types: dict[str, TypeRecord] = {}
    for key, spec in section.items():
        if not isinstance(key, str) or not key:
            violations.append(Violation(
                _TYPES_FILE, str(key), "",
                f"type key must be a non-empty string, got {key!r}",
            ))
            continue
        if len(key) > _TYPE_KEY_MAX_LENGTH:
            violations.append(Violation(
                _TYPES_FILE, key, "",
                f"type key {key[:30]!r}... is {len(key)} characters; the "
                f"limit is {_TYPE_KEY_MAX_LENGTH} (width of the "
                f"notifications.type column).",
            ))
            continue
        record = _parse_record(key, spec, violations)
        if record is not None:
            types[key] = record
    return types


def _parse_record(
    key: str, spec: Any, violations: list[Violation],
) -> TypeRecord | None:
    """One type record: every field declared or defaulted."""
    where = f"type {key!r}"
    if spec is None:
        # A bare `type_key:` line: every field takes its default.
        spec = {}
    if not isinstance(spec, dict):
        violations.append(Violation(
            _TYPES_FILE, key, "",
            f"{where}: the record must be a mapping of fields (or empty "
            f"for all defaults), got {type(spec).__name__}",
        ))
        return None

    declared: dict[str, Any] = {}
    for fname, value in spec.items():
        _fence(violations, _TYPES_FILE, key, str(fname), value,
               f"{where}.{fname}")
        if _is_extension(fname):
            continue
        if not isinstance(fname, str) or fname not in RECORD_FIELDS:
            violations.append(Violation(
                _TYPES_FILE, key, str(fname),
                f"{where}: unknown field {fname!r}; expected one of: "
                f"{', '.join(RECORD_FIELDS)} (or an "
                f"`{_EXTENSION_PREFIX}...` extension key)",
            ))
            continue
        complaint = _FIELDS[fname].check(value)
        if complaint is not None:
            violations.append(Violation(
                _TYPES_FILE, key, fname, f"{where}: `{fname}` {complaint}",
            ))
            continue
        declared[fname] = value

    fields: dict[str, Decided] = {}
    for fname, spec_field in _FIELDS.items():
        if fname in declared:
            fields[fname] = Decided(
                value=spec_field.convert(declared[fname]),
                layer=Layer.PROFILE,
                source=f"{_TYPES_FILE}: {where}.{fname}",
            )
        else:
            value, source = spec_field.default()
            fields[fname] = Decided(
                value=value, layer=Layer.DEFAULT, source=source,
            )
    return TypeRecord(fields=fields)


def _require_msg_type_categories(
    types: dict[str, TypeRecord], violations: list[Violation],
) -> None:
    """Enforce the chat-baseline contract (arch doc #15).

    comms emits the MSG_TYPE_KEYS unconditionally (chat is a core
    capability), and a type without a category bypasses the mute gate
    (§2.5) -- chat notifications would be unmutable. So EVERY profile
    must declare all three keys, each with a non-empty category.
    """
    why = (
        "comms emits the built-in chat types unconditionally, so the "
        "profile must declare every one of them with a non-empty "
        "preference category -- otherwise chat notifications bypass the "
        "mute gate and cannot be muted. Declare each as e.g. "
        "`msg.support_message: {category: msg_support}`"
    )
    for key in MSG_TYPE_KEYS:
        if key not in types:
            violations.append(Violation(
                _TYPES_FILE, key, "",
                f"type {key!r} is not declared; {why}",
            ))
        elif types[key].value("category") is None:
            violations.append(Violation(
                _TYPES_FILE, key, "category",
                f"type {key!r} has no category; {why}",
            ))


def _check_kinds(
    types: dict[str, TypeRecord], violations: list[Violation],
) -> None:
    """The llm kind's shape (see the header): llm alone in `channels`,
    `llm_sets` exactly on that kind, no person's field declared on it,
    no `answer_keep` declared off it; `delivery: first_with_address`
    only on a type with a channel besides in_app; `address_target: true`
    only on a type of the e-mail channel alone (G2)."""
    for key, record in types.items():
        channels = record.value("channels")
        llm_sets = record.fields["llm_sets"]
        if is_llm_route(channels):
            if not llm_sets.value:
                violations.append(Violation(
                    _TYPES_FILE, key, "llm_sets",
                    f"type {key!r} routes to {LLM_CHANNEL!r} but declares no "
                    f"`llm_sets`; an llm type names the key sets its call "
                    f"goes through, in order",
                ))
            for fname in _PERSON_FIELDS:
                if record.fields[fname].layer is Layer.PROFILE:
                    violations.append(Violation(
                        _TYPES_FILE, key, fname,
                        f"type {key!r} routes to {LLM_CHANNEL!r} and declares "
                        f"`{fname}`, which concerns a person; an llm job has "
                        f"no recipient -- remove the field",
                    ))
            continue
        if (
            record.value("delivery") == Delivery.FIRST_WITH_ADDRESS
            and all(channel == _IN_APP for channel in channels)
        ):
            violations.append(Violation(
                _TYPES_FILE, key, "delivery",
                f"type {key!r} declares `delivery: "
                f"{Delivery.FIRST_WITH_ADDRESS.value}` but routes to "
                f"{_IN_APP!r} alone; the rule picks among the channels "
                f"besides {_IN_APP!r} -- add one, or remove the field",
            ))
        if record.value("address_target") and list(channels) != ["email"]:
            violations.append(Violation(
                _TYPES_FILE, key, "address_target",
                f"type {key!r} declares `address_target: true` but routes "
                f"to {', '.join(channels)}; a letter to an address goes by "
                f"the e-mail channel alone -- `channels: [email]`",
            ))
        if LLM_CHANNEL in channels:
            violations.append(Violation(
                _TYPES_FILE, key, "channels",
                f"type {key!r} routes to {LLM_CHANNEL!r} together with "
                f"{', '.join(c for c in channels if c != LLM_CHANNEL)}; a "
                f"model is not a person -- {LLM_CHANNEL!r} goes alone",
            ))
        for fname, why in _LLM_KIND_OWN:
            if record.fields[fname].layer is Layer.PROFILE:
                violations.append(Violation(
                    _TYPES_FILE, key, fname,
                    f"type {key!r} declares `{fname}` but does not route to "
                    f"{LLM_CHANNEL!r} alone; {why}",
                ))


def _check_llm_set_routes(
    types: dict[str, TypeRecord],
    llm_set_names: Collection[str],
    violations: list[Violation],
) -> None:
    """Refuse a key set this deploy does not define (LLM_KEY_SETS)."""
    defined = set(llm_set_names)
    for key, record in types.items():
        for name in record.value("llm_sets"):
            if name not in defined:
                violations.append(Violation(
                    _TYPES_FILE, key, "llm_sets",
                    f"type {key!r} routes to key set {name!r}, which "
                    f"LLM_KEY_SETS on this deploy does not define (defined: "
                    f"{', '.join(sorted(defined)) or 'none'})",
                ))


def _fence(
    violations: list[Violation],
    where: str,
    type_key: str,
    field_name: str,
    value: Any,
    path: str,
    piece: tuple[Any, ...] | None = None,
) -> None:
    """Domain fence over a YAML fragment (decision 13 extended to data).

    External domains must not live in profile YAML: links are assembled
    at the edge from env-held domains, so a domain baked into the
    profile dies with the domain (the t.me incident class). `piece` --
    the piece of a sheet `value` is (Violation.path). Walks every
    string, including x- extension values. YAML comments never reach
    here: safe_load drops them.
    """
    if isinstance(value, str):
        problem = complaint(_domain_literal, value)
        if problem is not None:
            violations.append(Violation(
                where, type_key, field_name, f"{path} {problem}",
                path=piece,
            ))
    elif isinstance(value, dict):
        for key, item in value.items():
            _fence(violations, where, type_key, field_name, item,
                   f"{path}.{cut_key(key)}", piece)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _fence(violations, where, type_key, field_name, item,
                   f"{path}[{index}]", piece)


def _domain_literal(value: str) -> str | None:
    """The fence's complaint about one string, or None."""
    for pattern in DOMAIN_LITERAL_PATTERNS:
        match = pattern.search(value)
        if match:
            return (
                f"contains an external domain literal "
                f"({match.group(0)!r}). Domains live in env and URLs "
                f"are assembled at send time (arch doc §2.6, decision "
                f"13) -- put a deep-link intent into action_data "
                f"instead of a URL into the profile."
            )
    return None


def _parse_template_tree(
    locale: str,
    doc: Any,
    types: dict[str, TypeRecord] | None,
    violations: list[Violation],
    label: str = _TEMPLATES_SUBDIR,
) -> TemplateTree:
    """Validate one locale's template document.

    Expected: {type: {channel: {field: template_str}}}. Every leaf is
    dry-run through format_map so a broken format spec is caught at
    startup instead of on the delivery path. `types` None: a set of
    texts read alone (D) -- a type is not asked to be declared.
    """
    where = f"{label}/{locale}.yaml"
    if doc is None:
        logger.warning("profile_templates_empty", locale=locale)
        return {}
    if not isinstance(doc, dict):
        violations.append(Violation(
            where, "", "",
            f"must be a mapping {{type: {{channel: {{field: str}}}}}}, "
            f"got {type(doc).__name__}",
            path=(),
        ))
        return {}

    tree: TemplateTree = {}
    for type_key, channels in doc.items():
        # The key as a finding names it, once: every finding under it does.
        said = cut_key(type_key)
        if not isinstance(type_key, str) or not type_key:
            violations.append(Violation(
                where, said, "",
                f"type key must be a non-empty string, got "
                f"{cut_key_repr(type_key)}",
                path=(type_key,),
            ))
            continue
        if types is not None and type_key not in types:
            violations.append(Violation(
                where, said, "",
                f"template for type {cut_key_repr(type_key)}, which "
                f"types.yaml does not declare; declare the type, or fix the "
                f"key -- a template under an undeclared key is never rendered",
                path=(type_key,),
            ))
        if not isinstance(channels, dict):
            violations.append(Violation(
                where, said, "",
                f"{said} must map channels to fields, "
                f"got {type(channels).__name__}",
                path=(type_key,),
            ))
            continue
        tree_channels: dict[str, dict[str, str | bool]] = {}
        for channel, fields in channels.items():
            if not isinstance(channel, str) or channel not in TEMPLATE_CHANNELS:
                violations.append(Violation(
                    where, said, cut_key(channel),
                    f"{said}: channel key {cut_key_repr(channel)} is not a "
                    f"channel of this service that renders a template; "
                    f"expected one of: {', '.join(TEMPLATE_CHANNELS)}",
                    path=(type_key, channel),
                ))
                continue
            if not isinstance(fields, dict):
                violations.append(Violation(
                    where, said, channel,
                    f"{said}.{channel} must map fields to template "
                    f"strings, got {type(fields).__name__}",
                    path=(type_key, channel),
                ))
                continue
            tree_fields: dict[str, str | bool] = {}
            for fname, template in fields.items():
                said_field = f"{channel}.{cut_key(fname)}"
                path = (type_key, channel, fname)
                if not isinstance(fname, str) or not fname:
                    violations.append(Violation(
                        where, said, said_field,
                        f"field key under {said}.{channel} must be a "
                        f"non-empty string, got {cut_key_repr(fname)}",
                        path=path,
                    ))
                    continue
                if channel == _EMAIL_CHANNEL and fname == HTML_FIELD:
                    rule = _html_complaint
                elif channel == _TELEGRAM_CHANNEL and fname in _TELEGRAM_FIELDS:
                    rule = _telegram_text_complaint
                else:
                    rule = _text_complaint
                problem = _leaf_problem(fname, template, rule)
                if problem is not None:
                    violations.append(Violation(
                        where, said, said_field,
                        f"{said}.{said_field} {problem}",
                        path=path,
                    ))
                    continue
                tree_fields[fname] = template
            tree_channels[channel] = tree_fields
        tree[type_key] = tree_channels
    return tree


class _FormatProbe:
    """Dry-run stand-in for one template variable.

    __format__ accepts a spec iff at least one JSON scalar runtime
    type (str, int, float) accepts it -- i.e. there EXISTS a value the
    template would render with. datetime is deliberately NOT probed:
    (a) datetime.__format__ delegates to strftime, which swallows any
    garbage literally -- the probe would accept everything and stop
    detecting anything; (b) template variables travel through the
    action_data JSONB column, so a datetime can never reach render()
    -- date-like specs are guaranteed runtime failures, rejecting them
    here is a true positive. Contract: the product sends dates as
    pre-formatted strings (same principle as pre-rendered digests).

    Item access returns another probe ({user[name]} works on the JSON
    dicts that actually arrive). Attribute access is not what refuses
    {user.name}: the probe has the attributes every object has
    (__class__, __doc__ ...), so the dry run alone let {x.__class__}
    through -- the path is refused before the probe is asked
    (app/profile/template_fields.py, TPL-1).
    """

    def __format__(self, spec: str) -> str:
        if not spec or spec == MASK_EMAIL_SPEC:
            # The spec of comms' own (G2) takes any value: a value that
            # is no address prints `***` (template_fields.mask_email).
            return ""
        for probe_value in ("", 0, 0.0):
            try:
                format(probe_value, spec)
            except (ValueError, TypeError):
                continue
            return ""
        raise ValueError(
            f"format spec {spec!r} is not valid for any JSON scalar "
            f"type (str, int, float)"
        )

    def __getitem__(self, key: object) -> "_FormatProbe":
        return self

    def __str__(self) -> str:
        # For the !s conversion: the result is a str, so the spec is
        # then checked against str semantics -- same as at runtime.
        return ""


class _ProbeDict(dict[str, Any]):
    """format_map mapping for the dry run: every name is a probe."""

    def __missing__(self, key: str) -> _FormatProbe:
        return _FormatProbe()


def _leaf_problem(
    fname: str, template: Any, rule: Callable[[str], str | None],
) -> str | None:
    """Validate a single template leaf; the complaint, or None.

    Flag fields (_FLAG_FIELDS) must be booleans; every other field
    must be a template string that `rule` takes -- the rule of the place
    the leaf is in, one of the four below, asked once in a load for one
    text (app/profile/findings.py): a rule reads the text alone.

    The dict case gets a dedicated message: in YAML a bare
    `body: {title}` is a FLOW MAPPING (a dict {"title": None}), not
    the string "{title}" -- the single most likely authoring mistake.
    """
    if fname in _FLAG_FIELDS:
        # Presentation flags (Phase 3a item 1) are booleans, not
        # templates: no rendering, no dry run. Strict bool -- a quoted
        # "true" is a string and a 1 is an int; both are authoring
        # mistakes that must die at startup, not resolve to a
        # surprising default on the delivery path.
        if not isinstance(template, bool):
            return (
                f"is a presentation flag and must be a YAML boolean "
                f"(true / false), got {type(template).__name__}. Unquoted "
                f'true/false only -- "true" in quotes is a string.'
            )
        return None
    if isinstance(template, dict):
        return (
            f"is a mapping, not a string. In YAML a bare "
            f"`{cut_key(fname)}: {{title}}` parses as a flow mapping; quote the "
            f'value ("{{title}}") or use a block scalar (|-).'
        )
    if not isinstance(template, str):
        return f"must be a string, got {type(template).__name__}"
    return complaint(rule, template)


def _text_complaint(template: str) -> str | None:
    """The rule of a text: a template, not blank, no address in it."""
    return _filled_complaint(template) or _domain_literal(template)


def _telegram_text_complaint(template: str) -> str | None:
    """The rule of a telegram title or body: a text's, and Telegram's
    limits -- over them whatever the variables carry, it is refused here,
    never at each send (TX-2)."""
    problem = _text_complaint(template)
    if problem is None and (problem := never_fits(template)) is not None:
        problem = f"is too long: {problem}"
    return problem


def _html_complaint(template: str) -> str | None:
    """The rule of the HTML of a letter (M-1, app/profile/email_html.py):
    the fence of domains is the texts'; it has its rule of addresses."""
    return _filled_complaint(template) or email_html_problem(template)


def _frame_string_complaint(template: str) -> str | None:
    """The rule of a string of the frame: HTML too, no fence of domains
    but the rule of addresses (the form 4.5, §4); blank is lawful."""
    return (
        _template_complaint(template) or email_html_problem(template)
        or frame_string_problem(template)
    )


def _filled_complaint(template: str) -> str | None:
    """A template that is not blank."""
    problem = _template_complaint(template)
    if problem is None and not template.strip():
        # TPL-2: a blank base text renders blank on every letter of the
        # type -- refused here, never at the send.
        problem = (
            "is blank: every letter of the type would carry "
            "nothing there -- write the text, or leave the field "
            "out for the product's own title and body (the "
            "default label for a button)"
        )
    return problem


def _template_complaint(template: str) -> str | None:
    """A template that survives a dry run."""
    try:
        # The fields themselves first (TPL-1, app/profile/template_fields.py):
        # an attribute anywhere in a path, a field inside a format spec,
        # a width or precision wider than a letter. BEFORE the dry run --
        # a width of 10**8 would make the dry run itself build the string.
        # A template the parser refuses is the dry run's to name.
        problem = field_problem(template)
    except ValueError:
        problem = None
    if problem is not None:
        return problem
    try:
        # Dry run against probes: parser errors (unbalanced braces,
        # bad conversions) and specs no JSON scalar accepts surface
        # here -- exactly what must kill startup instead of the
        # delivery path. Specs valid for SOME runtime value pass.
        # Attribute access no longer reaches it: field_problem above
        # refuses every attribute by the path, which the probe could not
        # (every object has __class__).
        template.format_map(_ProbeDict())
    except (ValueError, TypeError, IndexError, KeyError) as exc:
        return (
            f"has a broken format spec or field path: "
            f"{exception_text(exc)}. Template "
            f"language is str.format_map -- check braces and format specs."
        )
    return None


# -----------------------------------------------------------------------------
# Installation
# -----------------------------------------------------------------------------


@one_load()
def load_profile(
    source: ProfileSource,
    llm_set_names: Collection[str] | None = None,
) -> Profile:
    """Load and validate a profile from a source."""
    return parse_profile(source.load(), llm_set_names)


# THE SET OF TEXTS AT THE START IS READ TOLERANTLY (TX-1, the owner's rule
# DM-291: code and services strict, the brands' packages not). The product,
# comms and the brand's package of texts are updated apart and in any
# order, and the machine rolls out a package that `comms validate --texts`
# refuses, with a warning; a comms that refused to start on it would stop
# every letter of the product for a text of the brand. So at the start a
# set's every problem leaves out the smallest piece it is in -- a string,
# a field, the sheet of a type and channel, a type's sheets, the file of a
# language that is not read or not of the form, the frame of a letter or
# of the page -- and is one line of the log; the chain of the texts
# (app/engine/template_engine.py _locale_chain) does the rest: the default
# language, then the request's title and body; a string with no text to
# fall to prints its name (frame_string, app/oauth/page.py). What is left
# out is sent to nobody, so the rules of what a person gets hold. A piece
# left out may uncover another (the frame gone, its `html` fields and
# strings lean on nothing): the checks run again on what is left until
# nothing of the set is named. A finding carries its piece as the keys
# that lead to it (Violation.path), so a piece is taken out at once, not
# looked for: a set of 49 000 keys wrong is seconds (TX-2). Two refusals
# stay -- a set that is not there (an error of the deploy) and templates/
# beside a set (of the product's code) -- and the profile itself,
# types.yaml, is as strict as ever.
# `comms validate --texts` and `--profile --texts` stay strict, word for
# word: the machine prints their exit as a warning.


@one_load()
def set_at_the_start(
    raw: RawProfile,
    llm_set_names: Collection[str] | None = None,
) -> tuple[Profile, list[str]]:
    """The profile whose templates are a set of texts (D), as the start
    takes it: the set's problems left out piece by piece (the header), the
    rules of a hole asked of LANGUAGES instead (texts_coverage_problems).
    The profile and every problem of the set, one line each, as `comms
    validate` words it. Raises ProfileError for the profile's own problems
    alone."""
    in_set = f"{raw.templates_label}/"
    docs: dict[str, Any] = {
        locale: _unshared(doc) for locale, doc in raw.templates_by_locale.items()
    }
    frame, page = raw.email_frame, raw.oauth_page
    # Findings by their piece, not by their text (_distinct).
    gaps: dict[tuple[Violation, tuple[Any, ...] | None], str] = {}
    kept: list[Violation] = []
    for violation in raw.problems:
        if not violation.where.startswith(in_set):
            kept.append(violation)
            continue
        gaps[violation, violation.path] = violation.render()
        # A file read with a key twice: which of the two was meant is not
        # known -- the language is left out whole. A file not read is not
        # among `docs`.
        name = violation.where[len(in_set):]
        if name.endswith(".yaml"):
            docs.pop(name.removesuffix(".yaml"), None)
    for locale in [locale for locale, doc in docs.items() if doc is None]:
        # An empty file is lawful, a language with no sheet: a line of the
        # log all the same, among the others and once (TX-3), not one of
        # each pass below.
        empty = Violation(
            f"{in_set}{locale}.yaml", "", "",
            "is empty, or comments alone: a language with no sheet",
        )
        gaps[empty, empty.path] = empty.render()
        docs[locale] = {}
    while True:
        current = replace(
            raw, problems=tuple(kept), templates_by_locale=docs,
            email_frame=frame, oauth_page=page,
        )
        profile, violations = _checked(current, llm_set_names, holes=False)
        _raise_if_any([v for v in violations if not v.where.startswith(in_set)])
        found = _distinct(v for v in violations if v.where.startswith(in_set))
        if not found:
            return profile, list(gaps.values())
        left_out = False
        for violation in found:
            gaps[violation, violation.path] = violation.render()
            frame, page, dropped = _left_out(
                docs, frame, page, violation, violation.where[len(in_set):],
            )
            left_out = left_out or dropped
        if not left_out:
            # THE END OF THE LOOP: a pass that left nothing out would find
            # the same for ever. Every check of a set names its piece, so
            # nothing of a brand's is known to come here; a check that
            # did not is a fault of this module, and the start goes on
            # what parsed, said in the log -- never refused, never hung.
            return profile, [
                *gaps.values(),
                f"{raw.templates_label}: the reading of the set stopped with "
                f"{len(found)} of its problems left in no piece to leave out",
            ]


def _unshared(value: Any) -> Any:
    """`value` copied with no part shared: an anchor of YAML hands the same
    object wherever it is named, and a piece left out of one place must not
    leave the others."""
    if isinstance(value, dict):
        return {key: _unshared(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_unshared(item) for item in value]
    return value


def _left_out(
    docs: dict[str, Any],
    frame: str | None,
    page: str | None,
    violation: Violation,
    name: str,
) -> tuple[str | None, str | None, bool]:
    """The smallest piece `violation` is in, left out of the set: the frame
    of a letter or of the page, or a part of the file of a language --
    `name`, its file in the set. The frame and the page as they are now,
    and whether anything was left out."""
    if name == FRAME_FILE:
        return None, page, frame is not None
    if name == PAGE_FILE:
        return frame, None, page is not None
    locale = name.removesuffix(".yaml")
    doc = docs.get(locale) if name.endswith(".yaml") else None
    if doc is None:
        return frame, page, False
    path = violation.path
    if path is None:
        return frame, page, False
    if not path:
        del docs[locale]
        return frame, page, True
    if violation.telegram_pair:
        return frame, page, _telegram_left_out(docs, locale, path[0])
    return frame, page, _pop(doc, path)


def _telegram_left_out(docs: dict[str, Any], locale: str, type_key: str) -> bool:
    """A telegram title and body Telegram would not take for a recipient
    of `locale`: the two of the first step of its chain that has either --
    its own, else the default's --, left out; the chain falls further."""
    for step in chain(locale, _deploy().default_language or locale):
        sheet = docs.get(step)
        sheet = sheet.get(type_key) if isinstance(sheet, dict) else None
        sheet = sheet.get(_TELEGRAM_CHANNEL) if isinstance(sheet, dict) else None
        if isinstance(sheet, dict) and any(f in sheet for f in _TELEGRAM_FIELDS):
            for name in _TELEGRAM_FIELDS:
                sheet.pop(name, None)
            return True
    return False


def _pop(doc: dict[Any, Any], path: tuple[Any, ...]) -> bool:
    """The piece at the keys `path` taken out of `doc`; whether it was
    there -- not when another finding of the pass took it, or a piece it
    was in, and then nothing more goes."""
    node: Any = doc
    for key in path[:-1]:
        node = node.get(key) if isinstance(node, dict) else None
    if not isinstance(node, dict) or path[-1] not in node:
        return False
    del node[path[-1]]
    return True


# How many lines a start says of a set of texts (profile_texts_gap): a
# set with ordinary mistakes is named whole, and one that is no set of
# texts does not fill the log of every process (TX-2).
MAX_GAP_LINES = 100


def _log_gaps(gaps: Sequence[str]) -> None:
    """The problems of a set as lines of the log: the first MAX_GAP_LINES,
    and one more with the number of the rest."""
    for line in gaps[:MAX_GAP_LINES]:
        logger.warning("profile_texts_gap", problem=line)
    if len(gaps) > MAX_GAP_LINES:
        logger.warning(
            "profile_texts_gap",
            problem=(
                f"and {len(gaps) - MAX_GAP_LINES} more problems of the set of "
                f"texts, not shown"
            ),
        )


@one_load()
def validate_profile(
    root: Path,
    texts: Path | None = None,
    *,
    languages: Sequence[str] | None = None,
) -> tuple[str, ...]:
    """Every problem of the profile at `root`, checked as the start
    checks it but with no instance (INSTANCE_NOT_KNOWN): empty when the
    profile is good. `comms validate --profile` (W4-1); with `texts`, its
    templates are the set of texts there (D, `--profile --texts`); with
    `languages` too, the set's coverage of them, as the start holds it
    for LANGUAGES (texts_coverage_problems, M-4) -- asked, as at the
    start, of a profile with nothing else to say. Reads no settings,
    installs nothing."""
    with checked_against(INSTANCE_NOT_KNOWN):
        try:
            profile = load_profile(FileProfileSource(root, texts))
        except ProfileError as refused:
            return refused.findings
    if texts is not None and languages is not None:
        return tuple(texts_coverage_problems(
            profile.templates, languages,
            frame=profile.email_frame, frame_strings=profile.email_frame_strings,
            oauth_texts=profile.oauth_texts,
            scopes=profile.oauth.scopes if profile.oauth is not None else None,
        ))
    return ()


@one_load()
def validate_texts(
    directory: Path, *, languages: Sequence[str] | None = None,
) -> tuple[str, ...]:
    """Every problem of the set of texts at `directory` by itself (D,
    `comms validate --texts`): the form of its files and trees, the
    channels and their fields, the domain fence, the Telegram text, a
    blank text, the languages among its own -- with no profile, so no
    type is asked to be declared, and with no instance. With `languages`
    (`--languages`, M-4), a set with nothing else to say is asked its
    coverage of them, as the start asks it of LANGUAGES
    (texts_coverage_problems). Empty when the set is good. Reads no
    settings, installs nothing."""
    if not directory.is_dir():
        return (
            f"The set of texts does not exist: {directory}. "
            f"Check {_TEXTS_LABEL}.",
        )
    violations: list[Violation] = []
    with checked_against(INSTANCE_NOT_KNOWN):
        raw = RawProfile(
            types=None,
            templates_by_locale=FileProfileSource._read_templates(
                directory, _TEXTS_LABEL, violations,
            ),
            templates_label=_TEXTS_LABEL,
            email_frame=FileProfileSource._read_frame(
                directory, _TEXTS_LABEL, violations,
            ),
            oauth_page=FileProfileSource._read_frame(
                directory, _TEXTS_LABEL, violations, PAGE_FILE,
            ),
        )
        parsed = _parse_templates(raw, None, violations)
        try:
            _raise_if_any(violations)
        except ProfileError as refused:
            return refused.findings
    if languages is not None:
        return tuple(texts_coverage_problems(
            parsed.templates, languages,
            frame=raw.email_frame, frame_strings=parsed.frame_strings,
            oauth_texts=parsed.oauth_texts,
        ))
    return ()


def texts_coverage_problems(
    templates: Mapping[str, TemplateTree],
    languages: Sequence[str],
    *,
    frame: str | None = None,
    frame_strings: Mapping[str, Mapping[str, str]] | None = None,
    oauth_texts: Mapping[str, OAuthTexts] | None = None,
    scopes: Sequence[str] | None = None,
) -> list[str]:
    """What a set of texts (D) misses for the instance: every channel of
    every type that has a sheet in any language of the set, in every
    language of LANGUAGES -- the default among them. Stricter than the
    profile's rule (every language OF THE PROFILE has every type): asked
    of a set alone -- at the start, where LANGUAGES is known (the
    contract's form 4.4, part D), each a line of the log
    (install_profile_from_settings), and by `comms validate --texts
    --languages` (M-4), the product's CI, a refusal. One problem per
    language, type and channel. With the frame of a letter (M-6, the form 4.5, §5): also
    every string the frame names ({frame_<name>}) in every language --
    its key, not its value: a string whose variable a letter lacks drops
    out at the send (M-2), it is there all the same. One problem per
    language and string. With the texts of the page of the AI clients'
    door (O-2): their coverage too, by the one rule of the start and of
    `comms validate --languages` (app/profile/oauth.py
    oauth_texts_problems) -- `scopes` the profile's rights, None with no
    profile or no door."""
    needed = sorted({
        (type_key, channel)
        for tree in templates.values()
        for type_key, channels in tree.items()
        for channel in channels
    })
    problems = [
        f"{_TEXTS_LABEL}/{language}.yaml: {cut_key(type_key)}.{channel} is missing "
        f"-- every language of LANGUAGES has every type and channel the "
        f"set has templates of"
        for language in languages
        for type_key, channel in needed
        if channel not in templates.get(language, {}).get(type_key, {})
    ]
    if oauth_texts is not None or scopes is not None:
        problems += oauth_texts_problems(
            oauth_texts or {}, languages, scopes, _TEXTS_LABEL,
        )
    if frame is None:
        return problems
    strings = frame_strings or {}
    named = sorted(frame_strings_named(frame))
    return problems + [
        f"{_TEXTS_LABEL}/{language}.yaml: {FRAME_KEY}.{cut_key(name)} is missing -- "
        f"{FRAME_FILE} names {{frame_{cut_key(name)}}}, every language of LANGUAGES "
        f"has it"
        for language in languages
        for name in named
        if name not in strings.get(language, {})
    ]


@dataclass(frozen=True)
class LaneMix:
    """A lane that carries llm types beside types for people."""

    lane: str
    llm_types: tuple[str, ...]
    other_types: tuple[str, ...]


def lanes_mixing_llm(target: ProfileRegistry = registry) -> list[LaneMix]:
    """Every lane the installed profile gives both llm types and types
    for people, in lane order -- the input of the worker's startup
    warning (app/worker.py). A model writing for a minute holds one of
    its lane's places (app/engine/service.py lane_jobs) all that time,
    and as many models as the lane has places hold every job of the
    lane behind them: the KNOWN CEILING on app/engine/service.py
    _deliver_single."""
    by_lane: dict[str, tuple[list[str], list[str]]] = {
        lane: ([], []) for lane in LANES
    }
    for key in sorted(target.registered_types()):
        record = target.record_of(key)
        if record is None:
            continue
        llm, other = by_lane[record.value("lane")]
        (llm if is_llm_route(record.value("channels")) else other).append(key)
    return [
        LaneMix(lane=lane, llm_types=tuple(llm), other_types=tuple(other))
        for lane, (llm, other) in by_lane.items()
        if llm and other
    ]


def models_alone(lane: str, target: ProfileRegistry = registry) -> bool:
    """Whether the installed profile gives `lane` llm types and no other."""
    kinds = {
        is_llm_route(record.value("channels"))
        for key in target.registered_types()
        if (record := target.record_of(key)) is not None
        and record.value("lane") == lane
    }
    return kinds == {True}


def longest_llm_list(lane: str, target: ProfileRegistry = registry) -> int:
    """The most key sets an llm type of `lane` names in the installed
    profile; 0 when the lane has no llm type. A model's call is bounded by
    LLM_DELIVER_TIMEOUT_SECONDS for each set of its list
    (app/engine/service.py _deliver_single), so this is the lane's
    longest call -- the input of the worker's liveness bound
    (app/worker.py lane_step_bound)."""
    longest = 0
    for key in target.registered_types():
        record = target.record_of(key)
        if record is None or record.value("lane") != lane:
            continue
        if is_llm_route(record.value("channels")):
            longest = max(longest, len(record.value("llm_sets")))
    return longest


def install_profile(
    profile: Profile,
    target: ProfileRegistry = registry,
) -> None:
    """Install a validated profile into a registry.

    Types are registered with their categories and full records;
    template trees are merged per locale via the registry's normal
    merge semantics; the frame of a letter and its strings (M-1) are held
    as they are -- none, when the texts carry no frame (M-2).
    """
    for type_key, record in profile.types.items():
        target.register_type(
            type_key, category=record.value("category"), record=record,
        )
    for locale, tree in profile.templates.items():
        target.register_templates(locale, tree)
    target.register_lanes(profile.lanes)
    target.register_frame(profile.email_frame, profile.email_frame_strings)
    target.register_oauth(
        None if profile.oauth is None
        else OAuthDoor(
            grants=profile.oauth, texts=dict(profile.oauth_texts),
            page=profile.oauth_page,
        ),
    )
    logger.info(
        "profile_installed",
        types=len(profile.types),
        locales=sorted(profile.templates.keys()),
    )


# The fields of the sign-in's letter that its texts are made of: an
# email's subject and body (A-3). Without either the letter would go
# with the job's stored text, which for this type is empty.
_LOGIN_LETTER_FIELDS = ("subject", "body")


def login_letter_problems(
    profile: Profile, languages: Sequence[str],
) -> list[str]:
    """What keeps the profile from carrying the letter of a sign-in by a
    code (A-3, the contract's form 4.4, part A 1.5), asked only with
    LOGIN_EMAIL_ENABLED true: the type LOGIN_LETTER_TYPE declared, its
    channels exactly [email], no address_target (R-1: the type is comms'
    own), its lane interactive, and an email subject
    and body in every one of `languages` -- the instance's LANGUAGES: the
    start may name any of them. Each problem names the type and what is
    missing; empty when the profile is good."""
    problems = _login_record_problems(profile)
    if profile.types.get(LOGIN_LETTER_TYPE) is not None:
        problems += login_text_problems(profile, languages)
    return problems


def _login_record_problems(profile: Profile) -> list[str]:
    """login_letter_problems of the type's record: declared, its channels,
    its address_target, its lane."""
    record = profile.types.get(LOGIN_LETTER_TYPE)
    if record is None:
        return [
            f"type {LOGIN_LETTER_TYPE} is not declared: the option "
            f"login_email sends its code by a letter of that type -- "
            f"channels [email], lane interactive, an email subject and "
            f"body in every language of LANGUAGES"
        ]
    problems: list[str] = []
    channels = list(record.value("channels"))
    if channels != [_EMAIL_CHANNEL]:
        problems.append(
            f"type {LOGIN_LETTER_TYPE}: channels {channels} -- the letter "
            f"of a sign-in goes by email alone: channels [email]"
        )
    if record.value("address_target"):
        problems.append(
            f"type {LOGIN_LETTER_TYPE}: address_target -- the letter of the "
            f"sign-in is comms' own; a product's request of this type is "
            f"refused, so the type takes no target of a product's"
        )
    if record.value("lane") != Lane.INTERACTIVE:
        problems.append(
            f"type {LOGIN_LETTER_TYPE}: lane {record.value('lane')} -- a "
            f"code someone waits for goes in the lane interactive"
        )
    return problems


def login_text_problems(profile: Profile, languages: Sequence[str]) -> list[str]:
    """login_letter_problems of the letter's texts: an email subject and
    body of the type in each of `languages`."""
    problems: list[str] = []
    for language in languages:
        sheet = profile.templates.get(language, {}).get(LOGIN_LETTER_TYPE, {})
        email = sheet.get(_EMAIL_CHANNEL, {})
        missing = [
            field for field in _LOGIN_LETTER_FIELDS
            if not isinstance(email.get(field), str)
        ]
        if missing:
            problems.append(
                f"type {LOGIN_LETTER_TYPE}: no email {' and '.join(missing)} "
                f"in {language} -- every language of LANGUAGES has the "
                f"letter's subject and body"
            )
    return problems


def _oauth_option_problem(profile: Profile, door: bool) -> str | None:
    """The section `oauth` of the profile against the option (O-2, the form
    of 4.6 section 9) -- at the start, where the option is known: the
    section with the option off, the option without the section."""
    if profile.oauth is not None and not door:
        return (
            f"the profile declares the rights and roles of the AI clients' "
            f"door ({_TYPES_FILE} {OAUTH_KEY}), and OAUTH_ENABLED=false: switch "
            f"the option {OAUTH_KEY} on for this instance, or take the section "
            f"out of the profile"
        )
    if profile.oauth is None and door:
        return (
            f"OAUTH_ENABLED=true, and the profile declares no {OAUTH_KEY} in "
            f"{_TYPES_FILE}: the door of the AI clients has no rights to give "
            f"-- declare its scopes and roles"
        )
    return None


def install_profile_from_settings() -> bool:
    """Startup entry point: load the profile from TEMPLATES_DIR -- its
    templates from TEMPLATES_TEXTS_DIR instead when that is set (D), the
    set then read tolerantly (set_at_the_start) and its coverage of every
    language of LANGUAGES said in the log (profile_texts_gap), a line each
    up to MAX_GAP_LINES.

    Returns True when a profile was installed. An empty TEMPLATES_DIR
    is a deploy error -> ProfileError, in every environment (LEG-1:
    comms has one mode; mirrors the DATABASE_URL policy). llm routes
    are cross-checked against this deploy's key sets when the llm
    channel is switched on; a route into a switched-off channel is
    accepted (see CROSS-CHECK WITH THE DEPLOY).
    Nothing is installed until the profile passed.
    """
    from app.core.config import settings

    if not settings.templates_dir:
        raise ProfileError(
            "TEMPLATES_DIR is required. "
            "Point it at the product profile directory."
        )
    # The set of texts (D): set -- the templates are its alone; unset
    # (empty) -- the profile's templates/, as before it.
    texts = (
        Path(settings.templates_texts_dir) if settings.templates_texts_dir
        else None
    )
    source = FileProfileSource(Path(settings.templates_dir), texts)
    llm_set_names = (
        tuple(settings.llm_sets) if settings.llm_enabled == "true" else None
    )
    # A set of texts is read tolerantly (set_at_the_start): its problems
    # are lines of the log, each piece wrong left out; the profile's own
    # templates/ as strictly as before.
    gaps: list[str] = []
    if texts is None:
        profile = load_profile(source, llm_set_names)
    else:
        profile, gaps = set_at_the_start(source.load(), llm_set_names)
    # The door of the AI clients (O-2, the form of 4.6 section 9): its
    # rights and roles with the option, and the option with them.
    door = settings.oauth_enabled == "true"
    oauth_problem = _oauth_option_problem(profile, door)
    if oauth_problem is not None:
        raise ProfileError(oauth_problem, (oauth_problem,))
    if texts is not None:
        coverage = texts_coverage_problems(
            profile.templates, settings.language_codes,
            frame=profile.email_frame,
            frame_strings=profile.email_frame_strings,
            oauth_texts=profile.oauth_texts if door else None,
            scopes=profile.oauth.scopes if door and profile.oauth else None,
        )
        gaps += coverage
    elif door and profile.oauth is not None:
        # The page in every language from the profile's templates/ too:
        # the same rule as a set's (texts_coverage_problems).
        coverage = oauth_texts_problems(
            profile.oauth_texts, settings.language_codes,
            profile.oauth.scopes, profile.templates_label,
        )
        if coverage:
            raise ProfileError(
                f"the texts of the profile ({profile.templates_label}) do not "
                f"cover the instance's languages:\n  " + "\n  ".join(coverage),
                tuple(coverage),
            )
    unsent: list[str] = []
    if settings.login_email_enabled == "true":
        # The sign-in's letter (A-3): checked on the templates in effect
        # -- the profile's, or the set of texts (D). A set without its
        # subject or body in the default language starts all the same:
        # the start of a sign-in by e-mail in a language whose chain has
        # none is refused as with the option off (app/engine/login_letter.py
        # letter_ready) -- the line is an error, no code goes unseen. In
        # another language the chain falls to the default, as for any
        # type (the coverage above names the sheet missing).
        if texts is None:
            problems = login_letter_problems(profile, settings.language_codes)
        else:
            problems = _login_record_problems(profile)
            if not problems:
                unsent = login_text_problems(
                    profile, [settings.default_language],
                )
        if problems:
            raise ProfileError(
                "the profile cannot carry the letter of the sign-in by "
                "a code (LOGIN_EMAIL_ENABLED=true):\n  "
                + "\n  ".join(problems),
                tuple(problems),
            )
    _log_gaps(gaps)
    for line in unsent:
        logger.error("profile_texts_gap", problem=line)
    install_profile(profile)
    return True
