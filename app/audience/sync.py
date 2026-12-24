# =============================================================================
# COMMS Service -- Sync Receivers (audience projection, Phase 2)
# =============================================================================
#
# Service-level receivers that keep the audience projection
# (recipients / group_memberships) in step with the product. The
# product emits `user_upserted` and `group_changed` events; a
# transport (HTTP / Redis Streams, Phase 3) will call these functions.
# Until then they are the contract -- tests call them directly.
#
# EVENT CONTRACT (what the transport must deliver):
#   user_upserted: {recipient_id, telegram_id, email, locale,
#                   timezone?, active}
#     -- full snapshot of the SIX sync-owned identity fields; the
#        product is the source of truth for them and every event
#        carries all of them (no partial patches). `timezone` is
#        optional in the payload: a product that does not track it
#        maps the absence to None, and comms falls back to
#        DEFAULT_TIMEZONE at quiet-hours computation time.
#   group_changed: {group_key, recipient_id, member}
#     -- member=True adds the pair, member=False removes it.
#
# IDEMPOTENCY: both receivers are safe to replay (at-least-once
# transports re-deliver). Re-applying the same event is a no-op.
#
# THE ROLES (O-3, the form of 4.6 section 4): a snapshot may carry
# `roles`, the person's roles of the AI clients' door -- the one field it
# may leave out, and leaving it out (or []) is no role: the snapshot is
# whole, so an applied one REPLACES the stored roles (recipient_roles,
# under the recipient's row lock, the order of app/audience/prefs.py). A
# role is kept as sent, by the form of a name alone (roles_of_snapshot):
# one the profile's door does not know gives no right
# (app/profile/oauth.py rights_of) and is said in one line of the log --
# the product may have taken it out of its profile while its people
# still have it, and refusing the snapshot would lose with the role the
# person's address and their `active: false`. As an unknown timezone is
# kept (THE POISON-PILL RULE, below).
#
# OWNERSHIP BOUNDARY: user_upserted writes ONLY the six identity
# fields above (and the roles). Snapshot semantics apply to all of them: timezone=None
# in the event OVERWRITES a previously synced value with NULL ("None
# means keep" would be a partial patch smuggled into a snapshot
# contract). The comms-owned preference fields on Recipient
# (quiet_from / quiet_to / quiet_days) are never touched -- a re-sync
# must not wipe a recipient's settings. That is why this is a
# field-by-field upsert and not a session.merge.
#
# POISON-PILL RULE: a bad event never JAMS the stream -- it is refused
# and acknowledged (a malformed one is dropped, a stale or deleted one
# is logged with its class). What is refused since F1.4: a blank string
# or a zero standing for "no value" (THE SNAPSHOT RULE below). An
# unknown but non-blank timezone -- a directory of the zone database
# too, "America" (R-2) -- is still stored as-is with a loud warning here
# (early signal), on both paths alike, and degrades to DEFAULT_TIMEZONE
# at computation time (app/audience/schedule.py).
#
# THE RECIPIENT'S ROW AND A FIRST ATTEMPT (W6-2a). A job's first attempt
# inserts its deliveries; their foreign key takes FOR KEY SHARE on each
# recipient's row until the attempt commits -- through the channel's
# call. The two writers here take the row by what they write (the lock
# rule of app/engine/processor.py, the strength by the write):
#   - a snapshot writes no key: FOR NO KEY UPDATE, which KEY SHARE does
#     not block -- it passes at once, the attempt standing. Two snapshots
#     of one person, and a snapshot and a tombstone, still queue on the
#     row (NO KEY UPDATE conflicts with itself and with FOR UPDATE);
#   - a tombstone takes the row FOR UPDATE, which KEY SHARE blocks: the
#     order forgetting stands on (app/forgetting.py WHAT HOLDS THE WINDOW).
#     It WAITS for the attempt as a wait for a job's row does, as long as
#     the attempt's hold (app/core/database.py wait_for_attempts) -- under
#     the role's own lock_timeout it failed, 55P03: the API's DELETE 500,
#     the consumer's user_deleted held (review of 4.0.0, A2).
# =============================================================================

import hashlib
import json
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import structlog
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience.models import GroupMembership, Recipient, RecipientRole
from app.audience.schedule import open_zone
from app.core.config import settings
from app.core.constants import MAX_OAUTH_NAME_LEN, MAX_RECIPIENT_ROLES
from app.core.contract import number, the
from app.core.database import once_more_on_insert_race, wait_for_attempts
from app.core.exceptions import (
    NotFoundError,
    RecipientDeletedError,
    SnapshotConflictError,
    StaleSnapshotError,
    ValidationError,
)
from app.core.languages import LANGUAGE_CODE
from app.profile.oauth import is_name
from app.profile.registry import registry

logger = structlog.get_logger()


def _warn_if_unknown_timezone(
    recipient_id: UUID,
    timezone: str | None,
) -> None:
    """Early signal for an unresolvable synced timezone -- a name that
    opens no zone (app/audience/schedule.py open_zone), a directory of
    the zone database among them (R-2).

    Never rejects (poison-pill rule): the value is stored as-is and
    quiet-hours math degrades to DEFAULT_TIMEZONE with its own warning
    at computation time. This one fires at intake so the problem shows
    up in logs when the sync happens, not when a delivery is due.
    """
    if timezone is None:
        return
    if open_zone(timezone) is None:
        logger.warning(
            "invalid_timezone_synced",
            recipient_id=str(recipient_id),
            timezone=timezone,
            fallback=settings.default_timezone,
        )


# -----------------------------------------------------------------------------
# The snapshot rule (F1.4, spec §10.1-10.2) -- ONE place, both write paths
# -----------------------------------------------------------------------------
#
# PUT /api/v1/recipients/{id} and the user_upserted event both land here,
# and so do their deletions (forget, app/forgetting.py). The rule:
#
#   recipient deleted             -> RecipientDeletedError, any version
#                                    (the tombstone is terminal);
#   version <  stored             -> StaleSnapshotError (a late event
#                                    must not roll the book back);
#   version == stored, same bytes -> a replay: nothing is written;
#   version == stored, other bytes-> SnapshotConflictError;
#   version >  stored             -> applied;
#   no row yet                    -> created with this version.
#
# ONE RULE FOR "NO VALUE": telegram_id, email, locale and timezone are a
# value or an explicit None. A blank string (or a telegram id of 0) is
# refused here, for both paths, because before F1.4 it was a second way
# to say "no value" -- accepted on one path, refused on the other, read
# as absence by the renderers. The database holds the same rule
# (CHECK ck_recipients_*_not_blank / _telegram_id_not_zero, 0014).
#
# A LOCALE IS A LANGUAGE CODE (app/core/languages.py LANGUAGE_CODE, the
# form of LANGUAGES): `ru`, never `ru-RU` or `RU` -- another form refuses
# the snapshot, here, for both paths; nothing of it is kept or corrected.
# A code that is no language of the instance (`uk` of `en,ru`) is kept as
# sent and gets the default language's texts (app/engine/template_engine.py
# _locale_chain).


def snapshot_fingerprint(
    *,
    telegram_id: int | None,
    email: str | None,
    locale: str | None,
    timezone: str | None,
    active: bool,
    roles: Sequence[str] = (),
) -> str:
    """Digest of the snapshot's fields, canonically encoded. The roles
    (O-3) only when there are any, sorted: a snapshot with no role digests
    as every snapshot before roles did, so a replay of one stored before
    them is a replay still, never a conflict -- and no role is the digest's
    default, the one of every row written before O-3."""
    fields: dict[str, Any] = {
        "telegram_id": telegram_id,
        "email": email,
        "locale": locale,
        "timezone": timezone,
        "active": active,
    }
    if roles:
        fields["roles"] = sorted(roles)
    encoded = json.dumps(
        fields,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


# The shortest name of a role, for the refusal's text (is_name holds it).
_MIN_ROLE_LEN = number(the("roleName"), "minLength")
# "No value" is null, never a blank string: the contract's form of a
# value with something besides whitespace in it (`notBlank`), searched.
_NOT_BLANK = re.compile(the("notBlank")["pattern"])


def roles_of_snapshot(value: Any, where: str) -> tuple[str, ...]:
    """`roles` of a recipient's snapshot (O-3) -- the event's and PUT
    /api/v1/recipients/{id}'s alike: a list of at most MAX_RECIPIENT_ROLES
    names of the AI clients' door (app/profile/oauth.py is_name), each once.
    The set, sorted. Whether the profile knows a role is not asked here:
    a role is kept as sent, and one the door does not know gives no
    right (THE ROLES, the header)."""
    if not isinstance(value, list):
        raise ValidationError(f"{where}: field 'roles' must be a list")
    if len(value) > MAX_RECIPIENT_ROLES:
        raise ValidationError(
            f"{where}: field 'roles' holds more than {MAX_RECIPIENT_ROLES} roles"
        )
    for role in value:
        if not is_name(role):
            raise ValidationError(
                f"{where}: field 'roles[]' is no name of a role -- lower-case "
                f"letters, digits and _ . : -, "
                f"{_MIN_ROLE_LEN}..{MAX_OAUTH_NAME_LEN}"
            )
    if len(set(value)) != len(value):
        raise ValidationError(f"{where}: field 'roles' names a role twice")
    return tuple(sorted(value))


def _refuse_sentinels(
    telegram_id: int | None,
    email: str | None,
    locale: str | None,
    timezone: str | None,
) -> None:
    if telegram_id == 0:
        raise ValidationError(
            "telegram_id 0 is not a Telegram chat: send null for no chat"
        )
    for name, value in (("email", email), ("locale", locale),
                        ("timezone", timezone)):
        if value is not None and not _NOT_BLANK.search(value):
            raise ValidationError(
                f"{name} is blank: send null for no {name}"
            )
    if locale is not None and not LANGUAGE_CODE.fullmatch(locale):
        raise ValidationError(
            "locale is not a language code: two or three lower-case letters, "
            "the form of LANGUAGES -- `ru`, never a region or another case"
        )


def _order(recipient: Recipient, version: int, fingerprint: str) -> bool:
    """Where an incoming version stands against the stored row.

    Returns True when the incoming write must be APPLIED, False when it
    is a replay of the stored snapshot; raises for everything else.
    """
    if recipient.deleted_at is not None:
        raise RecipientDeletedError(
            f"recipient {recipient.id} was deleted; a returning person "
            f"gets a new id in the product"
        )
    if version < recipient.version:
        raise StaleSnapshotError(
            f"recipient {recipient.id}: version {version} is older than "
            f"the stored {recipient.version}"
        )
    if version == recipient.version:
        if fingerprint == recipient.snapshot_fingerprint:
            return False
        raise SnapshotConflictError(
            f"recipient {recipient.id}: version {version} is stored with "
            f"other content; a new snapshot needs a new version"
        )
    return True


async def _apply_snapshot_once(
    session: AsyncSession,
    *,
    recipient_id: UUID,
    version: int,
    telegram_id: int | None,
    email: str | None,
    locale: str | None,
    timezone: str | None,
    active: bool,
    roles: tuple[str, ...],
) -> Recipient:
    """Apply one recipient snapshot by THE SNAPSHOT RULE (above).

    recipient_id is the PRODUCT user id (shared id-space, Model B).
    Writes only the sync-owned identity fields; the comms-owned delivery
    schedule survives re-syncs untouched. Every field is a required
    parameter on purpose: the transport maps "absent" to None
    explicitly (snapshot discipline), never through a default.

    The row is TAKEN FOR NO KEY UPDATE, so two writers of one recipient
    (the PUT route and the consumer) compare against the same stored
    version one after the other, never both against the old one -- and a
    first attempt's KEY SHARE on the row does not hold it (THE
    RECIPIENT'S ROW AND A FIRST ATTEMPT, the module header).
    """
    if type(version) is not int or version < 1:
        raise ValidationError(
            f"version must be an integer >= 1, got {version!r}"
        )
    _refuse_sentinels(telegram_id, email, locale, timezone)
    _warn_if_unknown_timezone(recipient_id, timezone)
    fingerprint = snapshot_fingerprint(
        telegram_id=telegram_id, email=email, locale=locale,
        timezone=timezone, active=active, roles=roles,
    )

    recipient = await session.get(
        Recipient, recipient_id, with_for_update={"key_share": True},
    )
    if recipient is None:
        recipient = Recipient(
            id=recipient_id,
            version=version,
            snapshot_fingerprint=fingerprint,
            telegram_id=telegram_id,
            email=email,
            locale=locale,
            timezone=timezone,
            active=active,
        )
        session.add(recipient)
        await session.flush()
        await _replace_roles(session, recipient_id, roles, created=True)
        logger.info(
            "recipient_created",
            recipient_id=str(recipient_id),
            version=version,
            active=active,
        )
        return recipient

    if not _order(recipient, version, fingerprint):
        logger.info(
            "recipient_snapshot_replayed",
            recipient_id=str(recipient_id),
            version=version,
        )
        return recipient

    # Field-by-field on purpose: ONLY the product-owned identity
    # fields; the delivery schedule stays untouched.
    recipient.version = version
    recipient.snapshot_fingerprint = fingerprint
    recipient.telegram_id = telegram_id
    recipient.email = email
    recipient.locale = locale
    recipient.timezone = timezone
    recipient.active = active
    await session.flush()
    await _replace_roles(session, recipient_id, roles, created=False)
    logger.info(
        "recipient_updated",
        recipient_id=str(recipient_id),
        version=version,
        active=active,
    )
    return recipient


async def _replace_roles(
    session: AsyncSession,
    recipient_id: UUID,
    roles: tuple[str, ...],
    *,
    created: bool,
) -> None:
    """The recipient's roles become the snapshot's (THE ROLES, the header):
    under the recipient's row, which the caller holds -- created by it, or
    taken FOR NO KEY UPDATE. A role the profile's door does not know is
    kept, and said in one line, with no right (app/profile/oauth.py
    rights_of); with no door nothing is asked."""
    if not created:
        await session.execute(
            delete(RecipientRole).where(RecipientRole.recipient_id == recipient_id),
        )
    session.add_all(
        RecipientRole(recipient_id=recipient_id, role=role) for role in roles
    )
    await session.flush()
    door = registry.oauth_door()
    unknown = [role for role in roles if door and role not in door.grants.roles]
    if unknown:
        logger.warning(
            "recipient_role_unknown",
            recipient_id=str(recipient_id),
            roles=unknown,
        )


async def recipient_roles(
    session: AsyncSession, recipient_id: UUID,
) -> tuple[str, ...]:
    """The roles the stored snapshot names, sorted; () for none, an
    unknown recipient and a tombstone. A read: it takes no lock."""
    found = await session.scalars(
        select(RecipientRole.role).where(RecipientRole.recipient_id == recipient_id),
    )
    # Sorted here, not by the database: its collation is not Python's.
    return tuple(sorted(found))


async def _tombstone_once(
    session: AsyncSession, *, recipient_id: UUID, version: int,
) -> tuple[Recipient, bool, int | None]:
    """Turn the recipient into a tombstone by the snapshot rule's order.

    Returns (recipient, forgotten_now, the telegram_id erased here -- what
    else is kept by it is forgotten by it, app/inbound/feed.py). A
    recipient comms never heard of becomes a tombstone too --
    otherwise a snapshot still on its way would create, after the deletion,
    a person the product no longer has. A repeated deletion is not an
    error: (row, False, None).

    Only the recipient row is touched here; what else is forgotten (the
    audience rows, the messaging rows, the deliveries) is orchestrated
    in app/forgetting.py, which may import every layer.
    """
    if type(version) is not int or version < 1:
        raise ValidationError(
            f"version must be an integer >= 1, got {version!r}"
        )
    recipient = await session.get(Recipient, recipient_id, with_for_update=True)
    now = datetime.now(UTC)
    if recipient is None:
        recipient = Recipient(
            id=recipient_id, version=version,
            snapshot_fingerprint=_TOMBSTONE_FINGERPRINT,
            telegram_id=None, email=None, locale=None, timezone=None,
            active=False, deleted_at=now,
        )
        session.add(recipient)
        await session.flush()
        return recipient, True, None
    if recipient.deleted_at is not None:
        return recipient, False, None
    if version < recipient.version:
        raise StaleSnapshotError(
            f"recipient {recipient.id}: deletion version {version} is "
            f"older than the stored {recipient.version}"
        )
    if version == recipient.version:
        raise SnapshotConflictError(
            f"recipient {recipient.id}: version {version} is stored with "
            f"a snapshot; a deletion needs a new version"
        )
    recipient.version = version
    recipient.snapshot_fingerprint = _TOMBSTONE_FINGERPRINT
    telegram_id, recipient.telegram_id = recipient.telegram_id, None
    recipient.email = None
    recipient.locale = None
    recipient.timezone = None
    recipient.allowed_windows = None
    recipient.active = False
    recipient.deleted_at = now
    await session.flush()
    return recipient, True, telegram_id


# The fingerprint a tombstone carries: never equal to a snapshot's.
_TOMBSTONE_FINGERPRINT = "tombstone".ljust(64, "-")


async def _group_changed_once(
    session: AsyncSession,
    *,
    group_key: str,
    recipient_id: UUID,
    member: bool,
) -> None:
    """Apply a `group_changed` sync event (add/remove membership).

    member=True ensures the (group_key, recipient_id) pair exists;
    member=False ensures it does not. Idempotent both ways. The
    recipient must have been synced first (user_upserted precedes
    group_changed in the product's event order); an unknown recipient
    is a sync-ordering bug and raises NotFoundError rather than
    silently creating a half-empty row.
    """
    if member:
        recipient = await session.get(Recipient, recipient_id)
        if recipient is None:
            raise NotFoundError(
                f"Cannot add unknown recipient {recipient_id} to group "
                f"{group_key!r}: user_upserted must precede group_changed"
            )
        if recipient.deleted_at is not None:
            # A late membership must not re-attach a forgotten person.
            raise RecipientDeletedError(
                f"recipient {recipient_id} was deleted; it joins no group"
            )
        existing = await session.scalar(
            select(GroupMembership).where(
                GroupMembership.group_key == group_key,
                GroupMembership.recipient_id == recipient_id,
            )
        )
        if existing is not None:
            return
        session.add(
            GroupMembership(group_key=group_key, recipient_id=recipient_id)
        )
        await session.flush()
        logger.info(
            "group_member_added",
            group_key=group_key,
            recipient_id=str(recipient_id),
        )
        return

    existing = await session.scalar(
        select(GroupMembership).where(
            GroupMembership.group_key == group_key,
            GroupMembership.recipient_id == recipient_id,
        )
    )
    if existing is None:
        return
    await session.delete(existing)
    await session.flush()
    logger.info(
        "group_member_removed",
        group_key=group_key,
        recipient_id=str(recipient_id),
    )


# -- The insert race (D1 / R2) ------------------------------------------------
#
# Each of the three writes below reads the row, finds nothing and
# inserts it. Two writers on a brand-new id -- the PUT route and the
# stream, two product replicas, two events of one burst -- can both find
# nothing; the loser's INSERT then fails on the primary key. Before D1
# only the PUT route survived that (it held its own SAVEPOINT); on the
# stream the IntegrityError reached the consumer's catch-all and the
# event went to the dead-letter stream. The rule lives once, for every
# caller -- and for every write that inserts a key two writers can
# reach, not only a new recipient id: the category mute of
# app/audience/prefs.py is the fourth (D1-3), the sections and their
# rosters of app/messaging the fifth and sixth (G1). It sits in
# app/core/database.py, below both packages: messaging never imports
# app.audience (app/messaging/__init__.py, the package DAG).


async def apply_snapshot(
    session: AsyncSession,
    *,
    recipient_id: UUID,
    version: int,
    telegram_id: int | None,
    email: str | None,
    locale: str | None,
    timezone: str | None,
    active: bool,
    roles: tuple[str, ...],
) -> Recipient:
    """Apply one recipient snapshot (_apply_snapshot_once), surviving
    the insert race -- its roles with it, in the same SAVEPOINT."""
    return await once_more_on_insert_race(
        session,
        lambda: _apply_snapshot_once(
            session,
            recipient_id=recipient_id,
            version=version,
            telegram_id=telegram_id,
            email=email,
            locale=locale,
            timezone=timezone,
            active=active,
            roles=roles,
        ),
        # The event name the PUT route logged before D1: kept, it is an
        # operational contract.
        event="recipient_upsert_raced",
        recipient_id=str(recipient_id),
    )


async def tombstone(
    session: AsyncSession, *, recipient_id: UUID, version: int,
) -> tuple[Recipient, bool, int | None]:
    """Tombstone a recipient (_tombstone_once), surviving the insert
    race -- a deletion of an id comms never saw inserts its tombstone.

    The row's FOR UPDATE waits for a first attempt in flight, as long as
    its hold (THE RECIPIENT'S ROW AND A FIRST ATTEMPT, the module header):
    lifted here, before the SAVEPOINT, for the transaction."""
    await wait_for_attempts(session)
    return await once_more_on_insert_race(
        session,
        lambda: _tombstone_once(
            session, recipient_id=recipient_id, version=version,
        ),
        event="recipient_tombstone_raced",
        recipient_id=str(recipient_id),
    )


async def group_changed(
    session: AsyncSession,
    *,
    group_key: str,
    recipient_id: UUID,
    member: bool,
) -> None:
    """Apply a membership change (_group_changed_once), surviving the
    insert race of two `member: true` for one pair."""
    await once_more_on_insert_race(
        session,
        lambda: _group_changed_once(
            session, group_key=group_key, recipient_id=recipient_id,
            member=member,
        ),
        event="group_member_add_raced",
        group_key=group_key,
        recipient_id=str(recipient_id),
    )

