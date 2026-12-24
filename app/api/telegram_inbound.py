# =============================================================================
# COMMS Service -- what people send the Telegram bot (TI-2, v4.7)
# =============================================================================
#
#   GET /api/v1/inbound?limit=<1..100, default 20>&cursor=...
#
# The events of the bot's private chats, in the order they came. The
# mechanics -- the order, the cursor's time, who the person is -- are
# app/inbound/feed.py; what the product relies on is the route's description
# below (deploy/contract/openapi.json). The router exists only with the
# option `telegram_inbound` on (app/main.py OPTION_ROUTERS).
#
# READ ONLY, ONE SNAPSHOT, as the changes feed (app/api/changes.py).
# =============================================================================

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.jobs import read_only_snapshot
from app.api.paging import (
    FeedCursor,
    decode_feed_cursor,
    encode_feed_cursor,
    page_limit_query,
)
from app.inbound.feed import list_events

router = APIRouter(
    route_class=ContractRoute,
    prefix="/api/v1/inbound",
    tags=["inbound"],
)


class InboundEventBase(BaseModel):
    """What every event says."""

    event_id: UUID = Field(
        description="The event's own id: an event read twice is one event.",
    )
    at: datetime = Field(description="Telegram's time of the message, UTC.")
    telegram_id: int = Field(description="The person's id in Telegram.")
    recipient_id: UUID | None = Field(
        description="The recipient with this telegram_id in comms' address "
        "book at the moment of the read; null when there is none, or more "
        "than one.",
    )
    name: str = Field(
        description="First and last name as Telegram gives them. Written by "
        "the person: escape it where you show it.",
    )
    language: str | None = Field(
        description="Telegram's language_code, as it is.",
    )


class StartEvent(InboundEventBase):
    """/start."""

    kind: Literal["start"]
    code: str | None = Field(
        description="The parameter of /start -- of a link `?start=<code>` -- "
        "1 to 64 characters of A-Z a-z 0-9 _ -; null without one.",
    )


class TextEvent(InboundEventBase):
    """A text."""

    kind: Literal["text"]
    text: str = Field(
        description="As the person sent it; escape it where you show it. "
        "/start with something that is no code is a text.",
    )


class FileEvent(InboundEventBase):
    """An audio or a document. What Telegram did not say is null."""

    kind: Literal["file"]
    file: str = Field(
        description="comms' reference to the file: opaque, kept 30 days -- "
        "longer than the event.",
    )
    file_unique: str = Field(
        description="The same for one file whoever sends it.",
    )
    sent_as: Literal["audio", "document"] = Field(alias="as")
    size: int | None = Field(description="In bytes.")
    mime_type: str | None
    file_name: str | None
    title: str | None
    performer: str | None
    duration: int | None = Field(description="In seconds.")


class OtherEvent(InboundEventBase):
    """Anything else in the private chat: a voice, a photo, a GIF, a sticker."""

    kind: Literal["other"]


InboundItem = Annotated[
    StartEvent | TextEvent | FileEvent | OtherEvent, Field(discriminator="kind"),
]


class InboundPage(BaseModel):
    """A page of the events."""

    items: list[InboundItem]
    next_cursor: str = Field(
        description="Opaque, and NEVER null: an empty page still says where "
        "to continue. Keep it with your own state after acting on the page.",
    )


_INBOUND = (
    "What people sent the instance's Telegram bot in private chats, in the "
    "order it came: a person's `start` is before their `file`. Without a "
    "cursor the feed starts at the beginning of what comms keeps -- 7 days; "
    "the same cursor answers the same events. Read on until `items` is empty; "
    "then follow the stream `comms:events:inbound` "
    "(deploy/contract/inbound-push.schema.json) or ask again later. 410 "
    "`cursor_expired`: the cursor was read almost 7 days ago or more, and "
    "some events after it may be deleted -- start again without a cursor "
    "(every read, an empty one too, refreshes the cursor). 422 `validation`: "
    "a limit out of its bounds, or a cursor malformed, of another listing or "
    "from the future. Over 30 events of one person in one minute the rest are "
    "not in the feed. A deleted recipient's events are gone with them. Be "
    "ready for a `kind` you do not know: pass over it. The route exists only "
    "with the option `telegram_inbound` on. Reads only."
)


@router.get("", response_model=InboundPage, description=_INBOUND)
async def read_inbound(
    limit: int = page_limit_query(),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """A page of the events after the cursor; reads only."""
    given = decode_feed_cursor(cursor)
    found = await list_events(
        session,
        limit=limit,
        position=given.ident if given else None,
        read_at=given.read_at if given else None,
    )
    return {
        "items": [
            {
                **event.payload,
                "event_id": event.event_id,
                "kind": event.kind,
                "at": event.at,
                "telegram_id": event.telegram_id,
                "recipient_id": event.recipient_id,
            }
            for event in found.events
        ],
        "next_cursor": encode_feed_cursor(
            FeedCursor(found.position, found.read_at),
        ),
    }
