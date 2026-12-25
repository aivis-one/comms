# =============================================================================
# COMMS Service -- what people send the Telegram bot (TI-2, v4.7)
# =============================================================================
#
#   GET  /api/v1/inbound?limit=<1..100, default 20>&cursor=...
#   POST /api/v1/inbound/files          a person's file into the storage
#   GET  /api/v1/inbound/files?key=...  how that ended
#
# The events of the bot's private chats, in the order they came. The
# mechanics -- the order, the cursor's time, who the person is -- are
# app/inbound/feed.py; what the product relies on is the route's description
# below (deploy/contract/openapi.json). The router exists only with the
# option `telegram_inbound` and the channel `telegram` on (app/main.py
# options_on).
#
# The files' are app/inbound/copies.py (the request) and
# app/inbound/transfer.py (the worker's part).
#
# THE READS: read only, one snapshot, as the changes feed
# (app/api/changes.py).
# =============================================================================

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.deps import DbSession
from app.api.jobs import read_only_snapshot
from app.api.paging import (
    FeedCursor,
    decode_feed_cursor,
    encode_feed_cursor,
    page_limit_query,
)
from app.core.channels import body_link_allowed
from app.core.config import settings
from app.core.constants import MAX_IDEMPOTENCY_KEY_LEN, MAX_LINK_LEN
from app.core.exceptions import NotFoundError, ValidationError
from app.inbound.copies import CopyFailure, accept_copy, find_copy
from app.inbound.feed import list_events
from app.inbound.models import InboundCopy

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
    caption: str | None = Field(
        description="What the person wrote under the file, plain text, whole "
        "as Telegram gives it -- longer than 1024 characters from a Premium "
        "account; escape it where you show it. /start here is a caption, not "
        "a `start`. Kept as a `text` is.",
    )


class PressEvent(InboundEventBase):
    """A press of a button of your message."""

    kind: Literal["press"]
    at: datetime = Field(
        description="When comms took the press, UTC: Telegram gives a press no "
        "time of its own.",
    )
    data: str = Field(
        description="The `data` of the button, as the request's "
        "`telegram.buttons` gave it. Only a button of the message pressed: "
        "anything else is dropped.",
    )
    message: str = Field(
        description="comms' reference to the message: opaque, kept as long as "
        "the job that sent it.",
    )


class OtherEvent(InboundEventBase):
    """Anything else in the private chat: a voice, a photo, a GIF, a sticker."""

    kind: Literal["other"]


_CLASS = (
    "Why, when `failed`; else null. `too_large`: over 20 MB, the most Telegram "
    "gives a bot; `gone`: Telegram does not give the file; `storage_refused`: "
    "your storage refused the link -- one that expired while the copy waited "
    "too: ask with a new key and a new link; `unavailable`: Telegram or the "
    "storage did not answer in six tries."
)
_SIZE = "The bytes put, when `stored`; else null."


class FileResultEvent(BaseModel):
    """The end of a copy asked for by POST /api/v1/inbound/files."""

    event_id: UUID = Field(
        description="The event's own id: an event read twice is one event.",
    )
    kind: Literal["file_result"]
    at: datetime = Field(description="When it ended, UTC.")
    idempotency_key: str = Field(description="The key it was asked for by.")
    outcome: Literal["stored", "failed"]
    failure: CopyFailure | None = Field(alias="class", description=_CLASS)
    size: int | None = Field(description=_SIZE)


InboundItem = Annotated[
    StartEvent | TextEvent | FileEvent | PressEvent | OtherEvent | FileResultEvent,
    Field(discriminator="kind"),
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
    "not in the feed; a press counts as an event, by the minute comms took "
    "it, and a `file_result` -- the end of a copy you asked for -- is not "
    "counted. A press after the first of a message sent with `one_shot` is no "
    "event. A deleted recipient's events are gone with them, unless "
    "another recipient has the same `telegram_id`. Be "
    "ready for a `kind` you do not know: pass over it. The route exists only "
    "with the options `telegram_inbound` and `telegram` both on. Reads only."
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


# -----------------------------------------------------------------------------
# A person's file into the product's storage (TI-3)
# -----------------------------------------------------------------------------


class FileCopyIn(BaseModel):
    """What to copy and where."""

    model_config = ConfigDict(extra="forbid")

    file: str = Field(
        min_length=1, max_length=200, description="The `file` of an event.",
    )
    put_url: str = Field(
        min_length=1, max_length=MAX_LINK_LEN, repr=False,
        description="A signed link to PUT one object by, on this instance's "
        "INBOUND_STORAGE_ADDRESS: scheme http, that host and port exactly, "
        "then the path. Used as it is -- Host with the port it is written "
        "with --, written in no log, erased "
        "when the copy ends.",
    )
    idempotency_key: str = Field(
        min_length=1, max_length=MAX_IDEMPOTENCY_KEY_LEN,
        description="Names the request. Not all whitespace.",
    )


class FileCopyState(BaseModel):
    """A copy as it is now."""

    idempotency_key: str
    outcome: Literal["pending", "stored", "failed"]
    failure: CopyFailure | None = Field(alias="class", description=_CLASS)
    size: int | None = Field(description=_SIZE)


def _state(copy: InboundCopy) -> dict[str, Any]:
    return {
        "idempotency_key": copy.idempotency_key,
        "outcome": copy.outcome,
        "class": copy.failure,
        "size": copy.size,
    }


@router.post(
    "/files", status_code=202, response_model=FileCopyState,
    description=(
        "Copy a person's file from Telegram into your storage: comms PUTs it "
        "by your link, with Content-Length and Content-Type (the event's "
        "`mime_type`, or application/octet-stream) and no other header. 202: "
        "taken; the end comes as one `file_result` in the feed and stands "
        "under the key for 30 days (GET /api/v1/inbound/files). A failure "
        "that may pass is tried six times over about ten minutes, longer when "
        "the servers are slow to answer: let the link live at least 15, and "
        "let it take the same object twice -- a worker restarted in the "
        "middle PUTs it again.\n\n"
        "The same key with the same `file` and `put_url` is the same request: "
        "its state now, nothing copied twice. With another file or another "
        "link -- one signed anew included -- 409 `conflict`: repeat a request "
        "with the very same body, and take a new key for a new link. 404 "
        "`not_found`: comms does not know the file -- its 30 days are over, "
        "or its person was deleted and no other recipient has their "
        "`telegram_id`. 422 `validation`: the link is not on "
        "INBOUND_STORAGE_ADDRESS, or a field is not in its bounds."
    ),
)
async def copy_file(session: DbSession, request: FileCopyIn) -> dict[str, Any]:
    """Take a request to copy a file (app/inbound/copies.py accept_copy)."""
    if not request.idempotency_key.strip():
        raise ValidationError("idempotency_key must not be all whitespace")
    if not body_link_allowed(request.put_url, settings.inbound_link_prefix):
        # Names neither the link, which is signed, nor any part of it.
        raise ValidationError(
            "put_url is not on this deploy's storage (scheme http, the host "
            "and port of INBOUND_STORAGE_ADDRESS exactly, then the path)"
        )
    return _state(await accept_copy(
        session, key=request.idempotency_key, file=request.file,
        put_url=request.put_url,
    ))


@router.get("/files", response_model=FileCopyState, description=(
    "How the copy asked for under the key stands. The key is a query "
    "parameter, percent-encoded. 404 `not_found`: no such key, or its 30 days "
    "are over, or the file's person was deleted and no other recipient has "
    "their `telegram_id`. Reads only."
))
async def read_file_copy(
    key: str = Query(min_length=1, max_length=MAX_IDEMPOTENCY_KEY_LEN),
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """The state of a copy by its key; reads only."""
    copy = await find_copy(session, key)
    if copy is None:
        raise NotFoundError("no file was asked for under this key")
    return _state(copy)
