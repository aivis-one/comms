# =============================================================================
# COMMS Service -- Inbox API (the in-app "bell") -- FROZEN CONTRACT
# =============================================================================
#
# Phase 3b item 2. The recipient's inbox IS their in_app delivery rows
# (the cbshome read_at pattern): each item is a NotificationDelivery
# with channel=in_app and status=sent, enriched with title / body /
# navigational action_data from the parent Notification -- the title and
# body of a type with an in_app sheet being the ones rendered for the
# recipient at the send (E, in_app_texts). Reading YOUR
# OWN delivery rows -- never the notification's audience -- keeps the
# BL-1 door open (set-based resolve stays a local change). A delivery
# whose job's expiry_at has passed is no longer in the inbox: not on the
# page, not in any `unread`, 404 to `read`, unmarked by `read-all`
# (R-5, app/engine/service.py _job_not_expired; deploy/INTEGRATION.md
# section 3a) -- the job stays readable by its key until retention.
#
# CONTRACT (Phase 6 product proxy consumes as-is):
#
#   GET  /api/v1/recipients/{rid}/inbox?limit=&cursor=
#     -> 200 {
#          "items": [
#            {
#              "id": "<delivery uuid>",
#              "type": "<notification type key>",
#              "title": "...", "body": "...",
#              "action_data": {"action": "...", "params": {...}} | null,
#              "sent_at": "<iso8601>",
#              "read_at": "<iso8601>" | null,
#              "created_at": "<iso8601>"
#            }, ...                      # newest-first
#          ],
#          "next_cursor": "<opaque>" | null,
#          "unread": <int>              # badge in the same round-trip
#        }
#     - limit / cursor: the one paging scheme (app/api/paging.py) --
#       out of 1..100 or a malformed cursor -> 422 `validation`;
#     - action_data is the NAVIGATIONAL INTENT ONLY (amendment A):
#       template variables never leave the service.
#
#   GET  /api/v1/recipients/{rid}/inbox/unread-count
#     -> 200 {"unread": <int>}          # cheap badge polling
#
#   POST /api/v1/recipients/{rid}/inbox/{delivery_id}/read
#     -> 200 {"unread": <int>}          # idempotent; 404 if the
#                                       # delivery is absent, not
#                                       # this recipient's, or its
#                                       # job's expiry_at has passed
#   POST /api/v1/recipients/{rid}/inbox/read-all
#     -> 200 {"unread": <int>}          # always 0, returned anyway so
#                                       # every mutation answers with
#                                       # the fresh badge
#
# Mark-read responses compute the counter IN THE SAME transaction as
# the read_at write (Master-chat, part C): under a race (two tabs) the
# returned badge must reflect this request's own write, not a stale
# snapshot.
#
# The recipient itself is NOT existence-checked here: an unknown
# recipient_id simply has an empty inbox and a zero badge. The proxy
# only ever asks for users it has authorized, and "empty" is the
# honest answer for a recipient comms has not (yet) synced.
#
# TRUST MODEL (part of the frozen contract, review 3b): comms does NOT
# verify that recipient_id belongs to the calling end user -- there is
# no per-recipient authorization here at all. The shared service token
# authenticates the PRODUCT (arch decision 14), and the product proxy
# is the sole owner of the "user X may only read/mark user X's inbox"
# check. Phase 6 MUST substitute the recipient_id server-side from its
# own authenticated session, never accept it from the client.
# =============================================================================

from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.deps import DbSession
from app.api.paging import (
    PAGE_LIMIT_DEFAULT,
    Page,
    decode_cursor,
    page,
    page_limit,
)
from app.core.database import get_db_reader
from app.engine.constants import DeliveryChannel
from app.engine.service import (
    get_unread_count,
    list_recipient_deliveries,
    mark_all_read,
    mark_delivery_read,
)

router = APIRouter(
    route_class=ContractRoute,
    prefix="/api/v1/recipients/{recipient_id}/inbox",
    tags=["inbox"],
)


# ---------------------------------------------------------------------------
# Cursor codec
# ---------------------------------------------------------------------------
class InboxItem(BaseModel):
    """One letter of the bell (the in_app channel)."""

    id: str = Field(description="The delivery: mark it read by this id.")
    type: str
    title: str
    body: str
    action_data: dict[str, Any] | None = Field(
        description="The request's action_data, as it came.",
    )
    sent_at: str
    read_at: str | None
    created_at: str


class InboxPage(Page[InboxItem]):
    """A page of the bell, newest first, with its badge."""

    unread: int = Field(description="The recipient's unread letters.")


class Unread(BaseModel):
    """The badge."""

    unread: int = Field(description="The recipient's unread letters.")


def _serialize_item(item: dict[str, Any]) -> dict[str, Any]:
    """Wire form of one inbox item (see header). `priority` left the
    item in F1.4: after F1.2 it was always 5 and meant nothing."""
    return {
        "id": str(item["id"]),
        "type": item["type"],
        "title": item["title"],
        "body": item["body"],
        "action_data": item["action_data"],
        "sent_at": item["sent_at"].isoformat(),
        "read_at": (
            item["read_at"].isoformat()
            if item["read_at"] is not None
            else None
        ),
        "created_at": item["created_at"].isoformat(),
    }


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@router.get("", response_model=InboxPage, description=(
    "The bell of a recipient: the letters of the in_app channel, newest "
    "first, a page at a time, and the badge. A letter whose job's expiry "
    "has passed is not listed. 422 `validation`: a limit out of its bounds "
    "or a malformed cursor."
))
async def get_inbox(
    recipient_id: UUID,
    limit: int = Query(default=PAGE_LIMIT_DEFAULT),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db_reader),
) -> dict[str, Any]:
    """The bell feed: newest-first, plus the badge (app/api/paging.py)."""
    items, next_cursor = await list_recipient_deliveries(
        session,
        recipient_id,
        limit=page_limit(limit),
        cursor=decode_cursor(cursor),
        channel_filter=DeliveryChannel.IN_APP,
    )
    unread = await get_unread_count(
        session, recipient_id, channel=DeliveryChannel.IN_APP
    )
    return {**page(items, next_cursor, _serialize_item), "unread": unread}


@router.get("/unread-count", response_model=Unread, description=(
    "The badge alone, for polling."
))
async def unread_count(
    recipient_id: UUID,
    session: AsyncSession = Depends(get_db_reader),
) -> dict[str, int]:
    """Cheap badge polling: the unread counter alone."""
    unread = await get_unread_count(
        session, recipient_id, channel=DeliveryChannel.IN_APP
    )
    return {"unread": unread}


@router.post("/read-all", response_model=Unread, description=(
    "Mark every unread letter of the bell read; the fresh badge. Safe to "
    "repeat."
))
async def read_all(
    session: DbSession,
    recipient_id: UUID,
) -> dict[str, int]:
    """Mark every unread in_app delivery read; returns the fresh badge."""
    await mark_all_read(
        session, recipient_id, channel=DeliveryChannel.IN_APP
    )
    unread = await get_unread_count(
        session, recipient_id, channel=DeliveryChannel.IN_APP
    )
    return {"unread": unread}


@router.post("/{delivery_id}/read", response_model=Unread, description=(
    "Mark one letter read -- idempotent; the fresh badge, counted with this "
    "request's own effect. 404 `not_found`: no such delivery, another "
    "recipient's, or its job's expiry has passed -- not told apart."
))
async def read_one(
    session: DbSession,
    recipient_id: UUID,
    delivery_id: UUID,
) -> dict[str, int]:
    """Mark one delivery read (idempotent); returns the fresh badge.

    404 when the delivery does not exist, belongs to another recipient
    or its job's expiry_at has passed (the service layer does not
    distinguish, deliberately).
    The badge is computed in the SAME transaction/session as the
    read_at write, so it reflects this request's own effect.
    """
    await mark_delivery_read(session, recipient_id, delivery_id)
    unread = await get_unread_count(
        session, recipient_id, channel=DeliveryChannel.IN_APP
    )
    return {"unread": unread}
