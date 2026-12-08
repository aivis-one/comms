# =============================================================================
# COMMS Service -- Recipient Preferences (Phase 2)
# =============================================================================
#
# Read/write API for per-recipient notification preferences:
#   - category mutes (CategoryMute rows; presence = muted),
#   - the delivery schedule (allowed periods on the Recipient row),
#   - outside channels switched off (ChannelOptOut rows; presence =
#     switched off, G1) -- app/core/channels.py OUTSIDE_CHANNELS; the
#     inbox is not one and cannot be switched off.
#
# TIMEZONE IS NOT A PREFERENCE (Phase 2.1): it is product-owned
# identity synced via user_upserted (a re-sync would silently clobber
# anything written here, so there is deliberately NO set_timezone).
# "The user changed their timezone" is a PRODUCT feature: the product
# updates its own user record and syncs. RecipientPreferences exposes
# the synced value read-only for display.
#
# Categories are PROFILE vocabulary: the type dictionary maps each
# type to a category (family granularity -- reminder_24h/1h/10min all
# map to "reminder"), and writes here validate against
# registry.registered_categories(). No hardcoded category list exists
# in comms.
#
# GATING CONSUMERS:
#   - service.resolve_notification calls muted_recipient_ids() to drop
#     muted recipients before deliveries are created, and
#     switched_off_channels() to leave out the channels each switched off;
#   - service.deliver_notification calls both again right before a send
#     (a mute or a switch-off set since resolve closes the delivery
#     SUPPRESSED), and schedule.recipient_deferred_until to defer a send
#     that falls outside the allowed periods.
#
# A FORGOTTEN RECIPIENT TAKES NO PREFERENCES (API-2). A read of one
# (get_preferences) answers the defaults -- forgetting deleted its mutes
# and switch-offs and cleared its schedule, so there is nothing else to
# show. Every write here --
# a mute, an unmute, a schedule set or cleared -- TAKES the recipient's
# row first and refuses a tombstone (deleted_at set) with
# RecipientDeletedError: 409 `recipient_deleted`, the answer every other
# write naming a forgotten person gets (deploy/INTEGRATION.md). Before,
# a schedule on a tombstone met CHECK ck_recipients_tombstone (a 500),
# and a mute was STORED -- data about a person the product told comms to
# forget.
#
# THE ORDER OF ROW LOCKS (recipients, category_mutes, channel_opt_outs,
# recipient_roles).
# A write takes the recipient's row FOR NO KEY UPDATE, then writes its
# category_mutes or channel_opt_outs rows or its schedule column -- the
# order forgetting keeps (app/forgetting.py: the tombstone takes the row
# FOR UPDATE, then the mutes and the switch-offs are deleted). So the
# two queue on the recipient row: forgetting first -> the write waits
# and finds the tombstone; the write first -> forgetting waits and then
# deletes the mutes and the switch-offs and clears the schedule. ONE
# strength for every write, though a mute alone would need only KEY
# SHARE: one PATCH writes mutes, switch-offs AND the schedule in one
# transaction, and a KEY SHARE raised to
# NO KEY UPDATE behind a queued FOR UPDATE (the tombstone) is the
# upgrade that deadlocks. The price: two PATCHes of one recipient
# run one after the other. A read (get_preferences) takes nothing.
# The roles of a snapshot (recipient_roles, O-3) keep the same order: the
# snapshot takes the recipient's row FOR NO KEY UPDATE, then replaces
# them (app/audience/sync.py _replace_roles); forgetting deletes them
# after the tombstone's FOR UPDATE.
# =============================================================================

from dataclasses import dataclass
from uuid import UUID

import structlog
from sqlalchemy import any_, bindparam, select
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.types import Uuid

from app.audience.models import CategoryMute, ChannelOptOut, Recipient
from app.audience.schedule import MINUTES_PER_DAY
from app.core.channels import OUTSIDE_CHANNELS
from app.core.exceptions import (
    NotFoundError,
    RecipientDeletedError,
    ValidationError,
)
from app.profile.registry import registry

logger = structlog.get_logger()


@dataclass(frozen=True)
class RecipientPreferences:
    """Snapshot of one recipient's preferences.

    `timezone` is read-only here: sync-owned (see module docstring),
    included for display alongside the schedule it governs -- the
    periods are local wall-clock, so they mean nothing without it.
    """

    recipient_id: UUID
    muted_categories: frozenset[str]
    timezone: str | None
    allowed_windows: tuple[dict[str, int], ...] | None
    # The outside channels this recipient switched off (G1).
    switched_off_channels: frozenset[str]


async def _get_recipient(
    session: AsyncSession,
    recipient_id: UUID,
) -> Recipient:
    """Load a recipient or raise NotFoundError. For reads."""
    recipient = await session.get(Recipient, recipient_id)
    if recipient is None:
        raise NotFoundError(f"Recipient {recipient_id} does not exist")
    return recipient


async def _take_live_recipient(
    session: AsyncSession,
    recipient_id: UUID,
) -> Recipient:
    """The recipient's row for a write: TAKEN, FOR NO KEY UPDATE, and
    refreshed -- or NotFoundError, or RecipientDeletedError for a
    tombstone (module header, A FORGOTTEN RECIPIENT and THE ORDER OF ROW
    LOCKS)."""
    recipient = await session.get(
        Recipient,
        recipient_id,
        with_for_update={"key_share": True},
        populate_existing=True,
    )
    if recipient is None:
        raise NotFoundError(f"Recipient {recipient_id} does not exist")
    if recipient.deleted_at is not None:
        raise RecipientDeletedError(
            f"recipient {recipient_id} was deleted; it has no preferences"
        )
    return recipient


def _validate_category(category: str) -> None:
    """Reject categories the profile does not declare."""
    known = registry.registered_categories()
    if category not in known:
        raise ValidationError(
            f"Unknown preference category: {category!r}. "
            f"Profile declares: {', '.join(sorted(known)) or '(none)'}"
        )


async def _mute_of(
    session: AsyncSession, recipient_id: UUID, category: str,
) -> CategoryMute | None:
    mute: CategoryMute | None = await session.scalar(
        select(CategoryMute).where(
            CategoryMute.recipient_id == recipient_id,
            CategoryMute.category == category,
        )
    )
    return mute


async def set_category_muted(
    session: AsyncSession,
    recipient_id: UUID,
    category: str,
    muted: bool,
) -> None:
    """Mute or unmute one category for one recipient. Idempotent.

    TWO MUTES OF ONE CATEGORY NO LONGER RACE ON THE INSERT (API-2). The
    recipient's row is taken first (_take_live_recipient, FOR NO KEY
    UPDATE), so two writes of one recipient run one after the other: the
    second reads the mute AFTER the first committed -- a new statement in
    READ COMMITTED -- finds its row and inserts nothing. This is the only
    writer that inserts category_mutes, so no insert of the same key can
    meet this one. Before API-2 the two read "not muted" side by side and
    both inserted; the loser went through the insert-race rule
    (app/core/database.py once_more_on_insert_race, D1-3), which was then
    right and is now unreachable -- so it is gone, not kept as a branch
    nobody can take (tests/test_insert_race.py TestTheCategoryMuteRace
    holds the order instead).
    """
    _validate_category(category)
    await _take_live_recipient(session, recipient_id)

    if muted:
        if await _mute_of(session, recipient_id, category) is not None:
            return
        session.add(CategoryMute(recipient_id=recipient_id, category=category))
        await session.flush()
        logger.info(
            "category_muted",
            recipient_id=str(recipient_id),
            category=category,
        )
        return

    existing = await _mute_of(session, recipient_id, category)
    if existing is None:
        return
    await session.delete(existing)
    await session.flush()
    logger.info(
        "category_unmuted",
        recipient_id=str(recipient_id),
        category=category,
    )


def _validate_channel(channel: str) -> None:
    """Refuse what is not an outside channel -- the inbox included."""
    if channel not in OUTSIDE_CHANNELS:
        raise ValidationError(
            f"Unknown channel to switch: {channel!r}. "
            f"Valid: {', '.join(OUTSIDE_CHANNELS)} (the inbox, in_app, "
            f"cannot be switched off)"
        )


async def set_channel_switched(
    session: AsyncSession,
    recipient_id: UUID,
    channel: str,
    *,
    on: bool,
) -> None:
    """Switch one outside channel on or off for one recipient (G1).
    Idempotent.

    As set_category_muted: the recipient's row is taken first
    (_take_live_recipient, FOR NO KEY UPDATE), so two writes of one
    recipient run one after the other and the second reads the row the
    first committed -- no insert of the same key meets this one; this is
    the only writer that inserts channel_opt_outs.
    """
    _validate_channel(channel)
    await _take_live_recipient(session, recipient_id)
    existing: ChannelOptOut | None = await session.get(
        ChannelOptOut, (recipient_id, channel),
    )
    if not on:
        if existing is not None:
            return
        session.add(ChannelOptOut(recipient_id=recipient_id, channel=channel))
        await session.flush()
        logger.info(
            "channel_switched_off",
            recipient_id=str(recipient_id),
            channel=channel,
        )
        return
    if existing is None:
        return
    await session.delete(existing)
    await session.flush()
    logger.info(
        "channel_switched_on",
        recipient_id=str(recipient_id),
        channel=channel,
    )


async def set_schedule(
    session: AsyncSession,
    recipient_id: UUID,
    *,
    windows: list[dict[str, int]] | None,
) -> None:
    """Replace the recipient's delivery schedule, or clear it.

    THE PERIODS WHEN DELIVERY IS ALLOWED, each owned by the weekday it
    falls in, none crossing midnight. See app/audience/schedule.py for
    why the polarity and the day ownership are what they are.

    None clears the schedule: no restriction, deliver at any time.

    EVERY REFUSAL BELOW EXISTS SO THAT ONE SCHEDULE HAS ONE SPELLING.
    Overlapping and touching periods are the same stretch written
    twice; accepting either would let two different stored values mean
    one thing, which is the class of defect that produced this
    release. The normalization is a REFUSAL, not a silent merge: a
    merge would change what the person entered, and the caller would
    never learn its input was ambiguous.
    """
    recipient = await _take_live_recipient(session, recipient_id)

    if windows is None:
        recipient.allowed_windows = None
        await session.flush()
        logger.info("schedule_cleared", recipient_id=str(recipient_id))
        return

    if not windows:
        # "Never" is not a schedule: the deliveries would defer until
        # they expire, which reads as a silent black hole. Muting a
        # category is how "do not send me this" is said.
        raise ValidationError(
            "Schedule must contain at least one period; send null to "
            "clear it instead"
        )

    normalized = sorted(
        (
            {
                "day": _validated_day(window),
                "from": _validated_minute(window, "from", MINUTES_PER_DAY - 1),
                "to": _validated_minute(window, "to", MINUTES_PER_DAY),
            }
            for window in windows
        ),
        key=lambda window: (window["day"], window["from"]),
    )

    for window in normalized:
        if window["from"] >= window["to"]:
            raise ValidationError(
                f"A period must end after it starts, got "
                f"{window['from']}..{window['to']} on day {window['day']}"
            )

    previous: dict[str, int] | None = None
    for window in normalized:
        if (
            previous is not None
            and previous["day"] == window["day"]
            and window["from"] <= previous["to"]
        ):
            raise ValidationError(
                f"Periods on day {window['day']} overlap or touch "
                f"({previous['from']}..{previous['to']} and "
                f"{window['from']}..{window['to']}); one stretch is "
                f"one period"
            )
        previous = window

    recipient.allowed_windows = normalized
    await session.flush()
    logger.info(
        "schedule_set",
        recipient_id=str(recipient_id),
        periods=len(normalized),
    )


def _validated_day(window: dict[str, int]) -> int:
    day = window.get("day")
    if not isinstance(day, int) or isinstance(day, bool):
        raise ValidationError(f"Period day must be an integer, got {day!r}")
    if not 1 <= day <= 7:
        raise ValidationError(
            f"Period day must be an ISO weekday 1..7, got {day}"
        )
    return day


def _validated_minute(
    window: dict[str, int], field: str, maximum: int
) -> int:
    value = window.get(field)
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValidationError(
            f"Period {field!r} must be minutes from midnight, got {value!r}"
        )
    if not 0 <= value <= maximum:
        raise ValidationError(
            f"Period {field!r} must be 0..{maximum} minutes, got {value}"
        )
    return value


async def get_preferences(
    session: AsyncSession,
    recipient_id: UUID,
) -> RecipientPreferences:
    """Read one recipient's full preference snapshot."""
    recipient = await _get_recipient(session, recipient_id)
    muted = await session.scalars(
        select(CategoryMute.category).where(
            CategoryMute.recipient_id == recipient_id
        )
    )
    switched_off = await session.scalars(
        select(ChannelOptOut.channel).where(
            ChannelOptOut.recipient_id == recipient_id
        )
    )
    return RecipientPreferences(
        recipient_id=recipient_id,
        muted_categories=frozenset(muted),
        switched_off_channels=frozenset(switched_off),
        timezone=recipient.timezone,
        allowed_windows=(
            tuple(recipient.allowed_windows)
            if recipient.allowed_windows is not None
            else None
        ),
    )


async def muted_recipient_ids(
    session: AsyncSession,
    category: str,
    recipient_ids: list[UUID],
) -> set[UUID]:
    """Which of the given recipients muted the given category.

    The resolver-side gating probe: called with a concrete resolved
    audience, returns the subset to drop. Point lookups over the
    (recipient_id, category) PK.

    KNOWN CEILING (acknowledged by design, do not "fix" ad hoc):
    the expanding IN materializes one bind parameter per recipient,
    and the Postgres wire protocol caps a statement at 32767
    parameters (int16) -- a single-notification audience past that
    crashes the query. Dispositioned to the "broadcast hardening"
    backlog (trigger: audience of ONE notification approaching ~10k,
    OR a real broadcast/digest planned in the product). The agreed
    fix shape when reopened: set-based resolve with an anti-join
    (this probe disappears from the hot path) or an unnest(:ids)
    join (array travels as ONE parameter, planner nested-loops into
    the existing PK). Do NOT invert the probe into a bare
    `WHERE category = :cat` scan: it cannot enter the
    (recipient_id, category) PK -- deliberately ordered for THIS
    lookup, see migration 0003 -- and degrades with mute-table
    growth.
    """
    if not recipient_ids:
        return set()
    rows = await session.scalars(
        select(CategoryMute.recipient_id).where(
            CategoryMute.category == category,
            CategoryMute.recipient_id.in_(recipient_ids),
        )
    )
    return set(rows)


async def switched_off_channels(
    session: AsyncSession,
    recipient_ids: list[UUID],
) -> dict[UUID, frozenset[str]]:
    """The outside channels each of the given recipients switched off
    (G1); a recipient with none is absent from the answer.

    The resolver's and the late gate's probe: ONE statement for the
    whole list, the ids as ONE array parameter -- no query per
    recipient, and none of muted_recipient_ids' KNOWN CEILING (a bind
    parameter per recipient). A plain read, no row lock: a switch-off
    committed after it is the late gate's (app/engine/service.py).
    """
    if not recipient_ids:
        return {}
    rows = await session.execute(
        select(ChannelOptOut.recipient_id, ChannelOptOut.channel).where(
            ChannelOptOut.recipient_id == any_(
                bindparam("recipient_ids", recipient_ids, ARRAY(Uuid)),
            ),
        )
    )
    found: dict[UUID, set[str]] = {}
    for recipient_id, channel in rows:
        found.setdefault(recipient_id, set()).add(channel)
    return {recipient_id: frozenset(off) for recipient_id, off in found.items()}
