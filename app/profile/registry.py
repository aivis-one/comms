# =============================================================================
# COMMS Service -- Profile Registry (notification types + templates)
# =============================================================================
#
# The de-domainization seam. Both donors hardcoded a NotificationType
# enum and shipped template YAML inside the package -- pure domain
# vocabulary that cannot live in a product-agnostic core.
#
# Instead, the per-deploy PRODUCT PROFILE registers:
#   - the dictionary of notification type keys it emits,
#   - the templates for rendering them, per locale.
#
# In Phase 1 the profile was a stub that tests configured directly.
# Phase 2 adds real profile loading from disk (app/profile/loader.py)
# and per-type preference categories for mute gating.
#
# F1.1 adds the TYPE RECORD: the closed, typed set of fields a profile
# may declare per notification type (app/profile/loader.py owns the
# schema). The registry stores, for every field of every type, the
# VALUE and the LAYER that decided it -- the profile, or the comms
# default -- so "why did this type go there" has an answer that code
# can ask for (explain), not only a line in the startup log.
#
# TEMPLATE STRUCTURE (same shape as cbshome YAML, held in memory):
#   {locale: {type: {channel: {field: leaf}}}}
#   e.g. templates["en"]["unit_event"]["telegram"]["body"]
#
#   Since Phase 3a (item 1) the sheet owns PRESENTATION, not only
#   text: a leaf is either a template STRING (title / body / subject /
#   button_text / ...) or a presentation FLAG (bool: disable_preview /
#   silent). The two kinds are read through separate, type-disciplined
#   accessors (get_template / get_flag) so a bool can never leak into
#   a rendered message as "True".
#
# TEXT LAYERS (PO-1): a template text comes from the base profile or
# from the TEXT OVERLAY (TEMPLATES_OVERLAY_DIR, app/profile/loader.py)
# -- a second directory of the same shape that replaces single texts of
# the base. The registry keeps, for every text leaf, the layer and the
# file it came from, so "where did this wording come from" has an answer
# code can ask for (app/engine/template_engine.py explain_texts) -- the
# twin of explain() for the type record.
#
# THREADING:
#   Registration happens at startup / test setup, before the worker or
#   API serve traffic; reads are lock-free dict lookups.
# =============================================================================

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

import structlog

from app.profile.oauth import OAuthDoor

logger = structlog.get_logger()

# Nested template mapping: {type: {channel: {field: leaf}}}; a leaf
# is a template string or a presentation flag (Phase 3a item 1).
TemplateTree = dict[str, dict[str, dict[str, str | bool]]]


class Layer(StrEnum):
    """Which layer decided a value.

    For a type record: the profile, or the comms default. For a value
    of an accepted request that the envelope may set over the profile
    (the expiry, F1.2): the envelope as well.
    """

    # The request's own envelope carried the value (F1.2).
    ENVELOPE = "envelope"
    # The product profile declared the field for this type.
    PROFILE = "profile"
    # The profile left the field out; comms supplied the value.
    DEFAULT = "default"


class TextLayer(StrEnum):
    """Which layer a template TEXT came from (PO-1).

    A separate enum from Layer on purpose: Layer answers for the fields
    of a type record, where an overlay can never decide anything -- the
    overlay replaces texts only (app/profile/loader.py parse_overlay).
    """

    # The base profile's templates/{locale}.yaml.
    PROFILE = "profile"
    # The text overlay's {locale}.yaml (TEMPLATES_OVERLAY_DIR).
    OVERLAY = "overlay"


class RecipientSchedule(StrEnum):
    """Whether a type's deliveries wait for the recipient's schedule --
    the allowed periods (app/audience/schedule.py): the values of the
    profile field `recipient_schedule`, default first
    (app/profile/loader.py RECIPIENT_SCHEDULE). A job keeps the value
    it was accepted with (notifications.recipient_schedule); the one
    gate that reads it is app/engine/service.py deliver_notification.
    Only the schedule: mutes are the category's, and this never touches
    them.
    """

    # Wait for the recipient's next allowed period (the default).
    RESPECT = "respect"
    # Deliver at any hour -- a code someone is waiting for right now.
    BYPASS = "bypass"


class Delivery(StrEnum):
    """Which of a type's channels a recipient is delivered through (B):
    the values of the profile field `delivery`, default first
    (app/profile/loader.py DELIVERY). A job keeps the value it was
    accepted with -- a row of first_with_address_jobs, absent for
    `every`; the one reader is app/engine/service.py
    resolve_notification. A rule of comms over the recipient's
    addresses, never a condition over the letter.
    """

    # Every channel of the type, as before the field existed (default).
    EVERY = "every"
    # in_app when listed, plus the first external channel of the list
    # that is on for the instance and has the recipient's address.
    FIRST_WITH_ADDRESS = "first_with_address"


class PushOn(StrEnum):
    """What a type pushes back to the product (spec §7.4): the values of
    the profile field `push_on`, in the order the schema publishes them
    (app/profile/loader.py PUSH_ON). A job keeps the value it was
    accepted with (notifications.push_on); which transition each value
    pushes is decided in one place, app/engine/journal.py push_due.
    """

    # The job's outcome only (a terminal status).
    OUTCOME = "outcome"
    # The outcome, and every transition that puts the job or one of its
    # deliveries behind a timed gate (a journal row with wait_until).
    OUTCOME_AND_DEFERRAL = "outcome_and_deferral"
    # Nothing: the product reads (the default).
    NONE = "none"


@dataclass(frozen=True)
class Decided:
    """One field of one type: the value and who decided it.

    `source` says WHERE the value came from, in words an operator can
    follow: the profile file for the profile layer; for the default
    layer, either "comms default" or the setting the default is read
    from (the retry defaults are a reference to settings, not a copy).
    """

    value: Any
    layer: Layer
    source: str


@dataclass(frozen=True)
class TextDecided:
    """One template text as a channel would read it, and its origin.

    `locale` is the locale the text was found in -- the requested one,
    or the deploy default the chain fell back to; `source` names the
    file (or says the text was registered without one).
    """

    template: str
    layer: TextLayer
    source: str
    locale: str


@dataclass(frozen=True)
class TypeRecord:
    """Every field of one notification type, each with its layer.

    Built by the profile loader, which guarantees that EVERY field of
    the schema is present -- a field is either declared or defaulted,
    never missing.
    """

    fields: Mapping[str, Decided]

    def value(self, field: str) -> Any:
        """The effective value of a field (KeyError if not a field)."""
        return self.fields[field].value


class ProfileRegistry:
    """Holds the product profile's notification types and templates."""

    def __init__(self) -> None:
        self._types: set[str] = set()
        self._templates: dict[str, TemplateTree] = {}
        # type_key -> preference category (Phase 2). Categories are
        # domain vocabulary too: the profile declares them per type
        # (family granularity -- e.g. reminder_24h/1h/10min all map
        # to "reminder"). A type without a category is exempt from
        # mute gating.
        self._categories: dict[str, str] = {}
        # type_key -> the full type record with layers (F1.1). Only a
        # type installed from a profile has one: tests that register a
        # bare key directly get no record, and explain() says so.
        self._records: dict[str, TypeRecord] = {}
        # (locale, type, channel, field) -> (layer, source) of every
        # leaf (PO-1). Kept beside the tree rather than inside it, so
        # the leaves stay what get_template / get_flag read.
        self._origins: dict[tuple[str, str, str, str], tuple[TextLayer, str]] = {}
        # The frame of a letter and its strings by locale (M-1, M-2):
        # installed with the profile's texts, never by the overlay.
        self._frame: str | None = None
        self._frame_strings: dict[str, dict[str, str]] = {}
        # The door of the AI clients (O-2): the rights and roles, the texts
        # of the page, its frame -- None, no door (app/profile/oauth.py).
        self._oauth: OAuthDoor | None = None

    # -- Types --

    def register_type(
        self,
        key: str,
        *,
        category: str | None = None,
        record: TypeRecord | None = None,
    ) -> None:
        """Register a single notification type key.

        `category` (optional) links the type to a preference category
        for mute gating; the profile's type dictionary supplies it.
        `record` (optional) is the type's full record with layers, as
        the profile loader built it.
        """
        if not key:
            raise ValueError("Notification type key must be non-empty")
        self._types.add(key)
        if record is not None:
            self._records[key] = record
        if category is not None:
            if not category:
                raise ValueError(
                    f"Category for type {key!r} must be non-empty"
                )
            self._categories[key] = category

    def register_types(self, keys: Iterable[str]) -> None:
        """Register multiple notification type keys (no categories)."""
        for key in keys:
            self.register_type(key)

    def is_registered(self, key: str) -> bool:
        """True if the type key was registered by the profile."""
        return key in self._types

    def registered_types(self) -> frozenset[str]:
        """Snapshot of all registered type keys."""
        return frozenset(self._types)

    # -- Categories --

    def category_of(self, type_key: str) -> str | None:
        """Preference category for a type; None if the type has none."""
        return self._categories.get(type_key)

    def registered_categories(self) -> frozenset[str]:
        """Snapshot of all categories declared by the profile.

        The source of truth for preference validation: a mute may only
        be set for a category the profile actually declares.
        """
        return frozenset(self._categories.values())

    # -- Type records (F1.1) --

    def record_of(self, type_key: str) -> TypeRecord | None:
        """The type's record; None if it was not installed from a
        profile (unknown type, or a bare key registered directly)."""
        return self._records.get(type_key)

    def explain(self, type_key: str, field: str) -> Decided:
        """Why a field of a type has its value: value, layer, source.

        Raises LookupError naming what is missing -- an unknown type or
        field must never read as "decided by default".
        """
        record = self._records.get(type_key)
        if record is None:
            raise LookupError(
                f"type {type_key!r} has no profile record: it is not "
                f"declared in the installed profile"
            )
        if field not in record.fields:
            raise LookupError(
                f"{field!r} is not a field of the type record; fields: "
                f"{', '.join(sorted(record.fields))}"
            )
        return record.fields[field]

    # -- Templates --

    def register_templates(
        self,
        locale: str,
        tree: TemplateTree,
        *,
        layer: TextLayer = TextLayer.PROFILE,
        source: str = "registered without a file",
    ) -> None:
        """Merge a template tree for a locale into the registry.

        Later registrations override earlier ones at the field level,
        so a profile can be assembled from several fragments -- and the
        text overlay replaces single texts of the base the same way
        (PO-1). Every leaf records the layer and source that put it
        there, the last registration winning like the leaf itself.
        """
        bucket = self._templates.setdefault(locale, {})
        for type_key, channels in tree.items():
            type_bucket = bucket.setdefault(type_key, {})
            for channel, fields in channels.items():
                channel_bucket = type_bucket.setdefault(channel, {})
                channel_bucket.update(fields)
                for field in fields:
                    self._origins[(locale, type_key, channel, field)] = (
                        layer, source,
                    )
        logger.info(
            "templates_registered",
            locale=locale,
            layer=layer.value,
            types=sorted(tree.keys()),
        )

    def get_template(
        self,
        locale: str,
        type_key: str,
        channel: str,
        field: str,
    ) -> str | None:
        """Look up a template string; None if missing or not a string.

        Presentation FLAGS (bool leaves, Phase 3a item 1) are
        deliberately invisible here: the old str() cast would turn
        True into the rendered text "True". Flags go through
        get_flag().
        """
        value = self._get_leaf(locale, type_key, channel, field)
        return value if isinstance(value, str) else None

    def get_flag(
        self,
        locale: str,
        type_key: str,
        channel: str,
        field: str,
    ) -> bool | None:
        """Look up a presentation flag; None if missing or not a bool.

        Mirror of get_template's type discipline (Phase 3a item 1).
        The profile validator enforces bool for flag fields at load
        time; anything registered past it that is not a bool resolves
        to None here, and the channel default applies.
        """
        value = self._get_leaf(locale, type_key, channel, field)
        return value if isinstance(value, bool) else None

    def text_origin(
        self,
        locale: str,
        type_key: str,
        channel: str,
        field: str,
    ) -> TextDecided | None:
        """The text at exactly this locale and where it came from; None
        when that locale holds no text there (a flag is not a text)."""
        template = self.get_template(locale, type_key, channel, field)
        if template is None:
            return None
        layer, source = self._origins[(locale, type_key, channel, field)]
        return TextDecided(
            template=template, layer=layer, source=source, locale=locale,
        )

    def text_fields(
        self, locale: str, type_key: str, channel: str,
    ) -> frozenset[str]:
        """Names of the TEXT fields one sheet holds in one locale."""
        sheet = self._templates.get(locale, {}).get(type_key, {}).get(
            channel, {},
        )
        return frozenset(
            name for name, leaf in sheet.items() if isinstance(leaf, str)
        )

    def _get_leaf(
        self,
        locale: str,
        type_key: str,
        channel: str,
        field: str,
    ) -> str | bool | None:
        """Raw leaf lookup shared by the typed accessors."""
        return (
            self._templates.get(locale, {})
            .get(type_key, {})
            .get(channel, {})
            .get(field)
        )

    # -- The frame of a letter (M-2) --

    def register_frame(
        self, frame: str | None, strings: Mapping[str, Mapping[str, str]],
    ) -> None:
        """Hold the frame of a letter and its strings (locale -> name ->
        string), replacing what was held: the texts carry one frame or
        none (app/profile/email_html.py)."""
        self._frame = frame
        self._frame_strings = {
            locale: dict(named) for locale, named in strings.items()
        }

    def email_frame(self) -> str | None:
        """The frame of a letter; None when the texts carry none."""
        return self._frame

    def frame_string(self, locale: str, name: str) -> str | None:
        """The string `name` of the frame at exactly this locale; None
        when that locale has none."""
        return self._frame_strings.get(locale, {}).get(name)

    # -- Lifecycle --

    def register_oauth(self, door: OAuthDoor | None) -> None:
        """Hold the door of the AI clients the profile declares (O-2) --
        its rights and roles, the texts of its page by locale, the frame
        of the page --, replacing what was held; None: the profile
        declares no door."""
        self._oauth = door

    def oauth_door(self) -> OAuthDoor | None:
        """The door of the installed profile, or None (register_oauth)."""
        return self._oauth

    def reset(self) -> None:
        """Clear all registrations (tests / profile reload)."""
        self._types.clear()
        self._templates.clear()
        self._categories.clear()
        self._records.clear()
        self._origins.clear()
        self._frame = None
        self._frame_strings.clear()
        self._oauth = None
        logger.info("profile_registry_reset")


# Module-level singleton -- the per-deploy profile registers into it.
registry = ProfileRegistry()
