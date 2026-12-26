# =============================================================================
# COMMS Service -- Recipient sync API (synchronous upsert)
# =============================================================================
#
# WHY THIS ROUTE EXISTS. Recipients are addressed by the product's own
# user id: a message to a recipient comms has never heard of resolves
# to NOTHING. The path is worth naming precisely, because a
# post-mortem looks in the wrong place otherwise:
# engine/resolver.py::_resolve_user selects the recipient by id and
# active, an unknown id yields an empty list, and
# engine/service.py::resolve_notification then marks the notification
# NO_RECIPIENTS with `notification_no_targets` -- terminal, with NO delivery
# row created at all and no retry anywhere. A message that overtakes
# the asynchronous identity sync is therefore lost silently and for
# good. (Contrast group_changed, whose unknown recipient raises
# NotFoundError and is classified retryable -- transport/handlers.py.)
#
# The event stream cannot close that window on its own: it is
# asynchronous by construction, its ordering guarantee is per-pass
# rather than absolute, and more than one consumer may share the
# group. So the product gets a SYNCHRONOUS door: create the recipient,
# wait for the answer, then send.
#
# WHAT THIS ROUTE IS NOT. It is not a second addressing model -- comms
# still delivers only to known recipients, and this route is how they
# become known. It carries no product vocabulary: the body is the same
# six identity fields the wire contract already defines, and the
# service function underneath is the same one the Redis consumer
# calls (app/forgetting.py take_snapshot: the snapshot by
# app/audience/sync.py apply_snapshot, called AS-IS, and the AI clients'
# connections of a person no longer active revoked, O-9).
#
# SNAPSHOT DISCIPLINE (inherited from that contract, not invented
# here): all six fields are REQUIRED in the body. A null is a value --
# `timezone: null` overwrites a previously synced zone with NULL --
# while an ABSENT key is a 422, because "absent" would otherwise be
# silently read as "keep what you had", which is a partial patch
# wearing a snapshot's clothes. extra="forbid" makes a typo a 422 for
# the same reason. One field may be left out: `roles` (O-3), the person's
# roles of the AI clients' door -- absent is no role, as [] is, and the
# snapshot is whole all the same: an applied one replaces the stored
# roles.
#
# THE LISTING (P2-4, spec §10.5): GET /api/v1/recipients pages through
# the book as comms holds it -- id, version, active, deleted, no address
# -- so the product can reconcile. It writes nothing; what the product
# does about a difference goes back through PUT and DELETE here
# (app/audience/book.py).
#
# IDEMPOTENCY: a repeat call with identical data is a no-op update, so
# the product may retry freely, and the same event arriving later
# through the stream changes nothing. The comms-owned preference
# fields (quiet_from / quiet_to / quiet_days) are never touched by the
# upsert -- see the ownership boundary in audience/sync.py.
# =============================================================================

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Query
from pydantic import BaseModel, ConfigDict, Field, WithJsonSchema, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.deps import DbSession
from app.api.paging import (
    Page,
    decode_cursor,
    page,
    page_limit_query,
)
from app.audience import sync
from app.audience.book import list_book
from app.audience.models import Recipient
from app.core.constants import (
    MAX_EMAIL_LEN,
    MAX_SNAPSHOT_VERSION,
    MAX_TELEGRAM_ID,
    MAX_TIMEZONE_LEN,
    MIN_TELEGRAM_ID,
)
from app.core.contract import ITEMS, number, prop, the
from app.core.database import get_db_reader
from app.core.exceptions import ValidationError as ServiceValidationError
from app.core.sanitize import exception_text
from app.forgetting import forget_recipient, take_snapshot

# The floor of a snapshot's version, the contract's (snapshotVersion).
_MIN_VERSION = number(the("snapshotVersion"), "minimum")

# The schema of `roles` is the contract's own node, user_upserted's, with
# its item (roleName) written in place: the rule it says is the one
# sync.roles_of_snapshot holds, read from the same node.
_ROLES_SCHEMA = {
    **prop("user_upserted", "roles"),
    "items": prop("user_upserted", "roles", ITEMS),
}

router = APIRouter(
    route_class=ContractRoute,
    prefix="/api/v1/recipients",
    tags=["recipients"],
)


class RecipientSnapshot(BaseModel):
    """PUT body: the product's VERSIONED snapshot of one recipient.

    Every field is required -- see the module header on why an absent
    key must not degrade into a default. extra="forbid" turns a
    misspelled field into a 422 instead of a silently ignored one.

    EVERY BOUND IS THE CONTRACT'S, the column's own constant (R-2 item 1,
    CT-1): the body is the contract's recipient_put, the bounds of
    user_upserted (deploy/contract/events.schema.json). The VALUE
    rules -- a blank string or a telegram id of 0 is not a way to say
    "no value", null is -- live in ONE place for this route and the
    user_upserted event: audience/sync.py apply_snapshot (F1.4; before,
    this model accepted an empty locale that the event refused).
    """

    model_config = ConfigDict(extra="forbid")

    version: int = Field(ge=_MIN_VERSION, le=MAX_SNAPSHOT_VERSION, strict=True)
    # STRICT, as the stream's user_upserted is (REV-3): lax mode read
    # `true` as telegram id 1 and "no" as inactive -- a silent change of
    # what the product sent.
    telegram_id: int | None = Field(
        ge=MIN_TELEGRAM_ID, le=MAX_TELEGRAM_ID, strict=True,
    )
    email: str | None = Field(max_length=MAX_EMAIL_LEN)
    # Bounded by its form, not by a length: a language code, refused in
    # the rule of both paths (app/audience/sync.py apply_snapshot).
    locale: str | None
    timezone: str | None = Field(max_length=MAX_TIMEZONE_LEN)
    active: bool = Field(strict=True)
    # The person's roles of the AI clients' door (O-3): the one field the
    # snapshot may leave out -- absent or [] is no role, and an applied
    # snapshot replaces the stored ones, as the event's does. Held by the
    # rule of both paths, app/audience/sync.py roles_of_snapshot.
    roles: Annotated[tuple[str, ...], WithJsonSchema(_ROLES_SCHEMA)] = ()

    @field_validator("roles", mode="before")
    @classmethod
    def _the_roles(cls, value: Any) -> tuple[str, ...]:
        try:
            return sync.roles_of_snapshot(value, "PUT /api/v1/recipients")
        except ServiceValidationError as refused:
            raise ValueError(exception_text(refused)) from None


class RecipientDeletion(BaseModel):
    """DELETE body: the version of the deletion, ordered against the
    snapshots by the same rule (audience/sync.py)."""

    model_config = ConfigDict(extra="forbid")

    version: int = Field(ge=_MIN_VERSION, le=MAX_SNAPSHOT_VERSION, strict=True)


def _wire(recipient: Recipient) -> dict[str, Any]:
    """The stored snapshot as comms holds it.

    Returned rather than a bare 204 so the caller can verify what
    landed -- and deliberately WITHOUT a created/updated flag: the
    whole point of an idempotent upsert is that the caller does not
    have to care which one happened.
    """
    return {
        "recipient_id": str(recipient.id),
        "version": recipient.version,
        "telegram_id": recipient.telegram_id,
        "email": recipient.email,
        "locale": recipient.locale,
        "timezone": recipient.timezone,
        "active": recipient.active,
        "deleted": recipient.deleted_at is not None,
    }


class BookItem(BaseModel):
    """A recipient as comms holds it -- never an address."""

    recipient_id: str = Field(description="The product's user id.")
    version: int = Field(
        description="The version of the snapshot comms holds; 0 -- written "
        "before snapshots had versions.",
    )
    active: bool = Field(description="As the snapshot set it; false once deleted.")
    deleted: bool = Field(
        description="Forgotten: a tombstone, nothing reaches the person.",
    )


class BookPage(Page[BookItem]):
    """A page of the address book, oldest first."""


class RecipientState(BaseModel):
    """The recipient as stored after the call."""

    recipient_id: str
    version: int
    telegram_id: int | None
    email: str | None
    locale: str | None
    timezone: str | None
    active: bool
    deleted: bool


_SNAPSHOT_RULES = (
    "Both write paths of the address book -- this route and the event "
    "user_upserted / user_deleted -- follow one rule (the event contract, "
    "deploy/contract/events.schema.json): a snapshot or a deletion is "
    "applied only when its version is higher than the stored one -- older "
    "is 409 `stale_snapshot`, the stored version with other content 409 "
    "`conflict`, so a repeat is safe and needs no key; a person deleted is "
    "409 `recipient_deleted` to every later snapshot -- a person who "
    "returns gets a new id. Answered after the commit."
)


@router.get("", response_model=BookPage, description=(
    "The address book as comms holds it, to compare with the product's "
    "own: every recipient comms ever heard of, tombstones included, oldest "
    "first, no address for anyone -- an equal version IS an equal snapshot, "
    "compare versions. Reads only: comms acts on no difference, the product "
    "does (a version behind -- PUT again; a person missing -- PUT; a "
    "deletion not seen -- DELETE). A row that changes after its page was "
    "read shows its old state: reconcile periodically. Groups and section "
    "rosters are not listed."
))
async def list_recipients(
    limit: int = page_limit_query(),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db_reader),
) -> dict[str, Any]:
    """The address book as comms holds it, a page at a time, for the
    product to compare with its own (app/audience/book.py). Reads only:
    comms acts on no difference -- the product does, through PUT and
    DELETE below."""
    items, next_cursor = await list_book(
        session, limit=limit, cursor=decode_cursor(cursor),
    )
    return page(items, next_cursor, dict)


@router.put("/{recipient_id}", response_model=RecipientState, description=(
    "Create or update one recipient synchronously -- before the first "
    "message to a new user, so that it has somewhere to land. A snapshot "
    "with `active: false` revokes every connection of an AI client to the "
    "person in the same transaction; 503 `unavailable` also when another "
    "transaction holds those connections -- nothing was changed then, the "
    "snapshot neither; repeat the request after `Retry-After`. "
    + _SNAPSHOT_RULES
))
async def upsert_recipient(
    session: DbSession,
    recipient_id: UUID,
    snapshot: RecipientSnapshot = Body(...),
) -> dict[str, Any]:
    """Create or update one recipient, synchronously, by version.

    The product calls this before its first message to a new user, so
    that the message has somewhere to land. A snapshot older than the
    stored one is a 409 `stale_snapshot`; the stored version with other
    content a 409 `conflict`; a deleted recipient a 409
    `recipient_deleted` (app/api/errors.py).
    """

    # The insert race of a brand-new id (this route against the stream,
    # or two product replicas) is survived inside the snapshot rule
    # itself -- app/core/database.py, once_more_on_insert_race -- for
    # every caller, not here (D1 / R2).
    recipient = await take_snapshot(
        session,
        recipient_id=recipient_id,
        version=snapshot.version,
        telegram_id=snapshot.telegram_id,
        email=snapshot.email,
        locale=snapshot.locale,
        timezone=snapshot.timezone,
        active=snapshot.active,
        roles=snapshot.roles,
    )

    return _wire(recipient)


@router.delete("/{recipient_id}", response_model=RecipientState, description=(
    "Forget one recipient: every way to reach them -- chat, address, "
    "language, zone, schedule, groups, mutes, sections, read pointers -- "
    "and their waiting deliveries close as `recipient_inactive`; every "
    "connection of an AI client to them is erased, and what they sent the "
    "Telegram bot (GET /api/v1/inbound) with the references of their files, "
    "by the telegram_id comms holds -- unless another recipient has the same "
    "telegram_id: then all of it stays and lives its time (events 7 days, "
    "files 30). The row "
    "stays a tombstone with the id alone (their threads and messages stay; "
    "deleting a thread is the product's call). Forgetting twice is "
    "forgetting once; an id comms never heard of becomes a tombstone too. "
    "503 `unavailable` also when another transaction holds what the "
    "forgetting deletes -- nothing was changed then; repeat the request after "
    "`Retry-After`. "
    + _SNAPSHOT_RULES
))
async def delete_recipient(
    session: DbSession,
    recipient_id: UUID,
    deletion: RecipientDeletion = Body(...),
) -> dict[str, Any]:
    """Forget one recipient (app/forgetting.py). A repeat is not an
    error; an id comms never heard of becomes a tombstone too, so a
    snapshot still on its way cannot create the person afterwards."""
    await forget_recipient(
        session, recipient_id=recipient_id, version=deletion.version,
    )
    # The row is there by construction: the tombstone above took it, or
    # inserted it, in this transaction. scalar_one, not an assert (gone
    # under `python -O`) -- REV-3.
    recipient = (await session.execute(
        select(Recipient).where(Recipient.id == recipient_id)
    )).scalar_one()
    return _wire(recipient)
