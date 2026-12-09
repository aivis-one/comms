# =============================================================================
# COMMS Service -- Lane depth API (H8, spec §8.8)
# =============================================================================
#
#   GET /api/v1/lanes/depth
#
# How many jobs wait in each lane, read from the job rows now
# (app/engine/depth.py). Behind the service token like every /api/v1
# route; READ ONLY, one snapshot (app/api/jobs.py read_only_snapshot).
# Not in /health, which reads nothing from the database (P2-4, W3-1); not
# beside the channel health either: that one counts the journal over a
# window, this one the queue at an instant. The contract is the route's
# model and description (deploy/contract/openapi.json).
# =============================================================================

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.jobs import read_only_snapshot
from app.core.lanes import Lane
from app.engine.depth import lane_depth

router = APIRouter(
    route_class=ContractRoute,
    prefix="/api/v1/lanes",
    tags=["lanes"],
)


class LaneDepth(BaseModel):
    """How many jobs wait in one lane right now."""

    ready: int = Field(
        description="Jobs the lane's next pass would take now.",
    )
    waiting: int = Field(
        description="Jobs under way but not ready yet: scheduled later, "
        "waiting out a retry, behind a pipeline failure's backoff.",
    )
    oldest_ready_seconds: float | None = Field(
        description="How long the oldest ready job has been due; null when "
        "none is ready.",
    )


class LanesDepth(BaseModel):
    """Every lane, each with every key -- zeros included."""

    lanes: dict[Lane, LaneDepth]


@router.get("/depth", response_model=LanesDepth, description=(
    "Every lane's backlog right now -- a lane no worker takes grows here and "
    "nowhere else. A job past its expiry not closed yet is in neither "
    "count. Reads only, one snapshot."
))
async def get_lane_depth(
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """Every lane's queue depth; reads only."""
    return await lane_depth(session)
