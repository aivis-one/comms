# =============================================================================
# COMMS Service -- What changed since a cursor (P2-3, spec §7.5)
# =============================================================================
#
#   GET /api/v1/notifications/changes?limit=<1..100, default 20>&cursor=...
#
# The keys of the jobs that changed after the cursor, oldest change
# first; the product reads each by its key (app/api/jobs.py). The
# mechanics -- the order, what is held back, the cursor's read time --
# are app/engine/changes.py; what the product relies on is the route's
# description below (deploy/contract/openapi.json).
#
# READ ONLY, ONE SNAPSHOT: the route runs in the read-only REPEATABLE
# READ session of the job reads -- nothing here can write, and a page's
# rows and the keys looked up for them come from one snapshot.
# =============================================================================

from typing import Any

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.jobs import read_only_snapshot
from app.api.paging import (
    PAGE_LIMIT_DEFAULT,
    ChangesCursor,
    decode_changes_cursor,
    encode_changes_cursor,
    page_limit,
)
from app.engine.changes import Position, list_changes

router = APIRouter(
    route_class=ContractRoute,
    prefix="/api/v1/notifications",
    tags=["jobs"],
)

class ChangeItem(BaseModel):
    """A job that changed: its key, and nothing else."""

    idempotency_key: str = Field(
        description="The key the product sent: read the job by it.",
    )


class ChangesPage(BaseModel):
    """A page of the changes feed."""

    items: list[ChangeItem]
    next_cursor: str = Field(
        description="Opaque, and NEVER null: an empty page still says where "
        "to continue. Keep it with your own state after acting on the page.",
    )


_CHANGES = (
    "The keys of the jobs that changed after the cursor, oldest change "
    "first: no status, no channel, never the letter -- read each job by its "
    "key. Without a cursor the feed starts at the beginning of what comms "
    "keeps; starting over repeats keys, and reading a key twice is harmless. "
    "A key appears once on a page, and again only when its job changed "
    "again (or wrote more than a page of steps at once). The same cursor "
    "answers the same items. The feed is late, never lossy: a change shows "
    "up once nothing written before it can still appear -- it may lag by "
    "the longest open transaction of comms (a delivery attempt, up to its "
    "channel's timeout). 410 `cursor_expired`: the cursor is older than "
    "the retention period -- read every key you hold as unfinished by key, "
    "then start again without a cursor (every read, an empty one too, "
    "refreshes the cursor). 422 `validation`: a limit out of its bounds, or "
    "a cursor malformed, of another listing or from the future. A request "
    "refused at intake is no job and is not in the feed. Reads only."
)


@router.get("/changes", response_model=ChangesPage, description=_CHANGES)
async def read_changes(
    limit: int = Query(default=PAGE_LIMIT_DEFAULT),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """A page of the jobs that changed after the cursor; reads only.
    next_cursor is never null."""
    size = page_limit(limit)
    given = decode_changes_cursor(cursor)
    found = await list_changes(
        session,
        limit=size,
        position=Position(given.xact, given.ident) if given else None,
        read_at=given.read_at if given else None,
    )
    return {
        "items": [{"idempotency_key": key} for key in found.keys],
        "next_cursor": encode_changes_cursor(ChangesCursor(
            found.position.xact, found.position.ident, found.read_at,
        )),
    }
