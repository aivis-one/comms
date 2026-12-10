# =============================================================================
# COMMS Service -- Channel health API (P2-4, spec §6.7)
# =============================================================================
#
#   GET /api/v1/channels/health?window_minutes=<1..1440, default 60>
#
# What each channel answered over the window, with its state from the
# same channel map /health carries under `details` (app/engine/health.py). Behind the
# service token like every /api/v1 route.
#
# WHY NOT IN /health: /health is unauthenticated on purpose and says only
# what a deploy has. Counts of what the channels did are operational data
# and belong behind the token; and /health is the deploy machine's
# document (protocol 9.1, app/api/report.py), its `details` read from
# memory, never from the database. The contract is the route's model
# and description (deploy/contract/openapi.json).
# =============================================================================

from typing import Any

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.core.channels import ChannelState
from app.core.constants import (
    HEALTH_WINDOW_DEFAULT_MINUTES,
    HEALTH_WINDOW_MAX_MINUTES,
)
from app.core.database import get_db_reader
from app.engine.constants import ChannelAnswer, DeliveryChannel, FailureClass
from app.engine.health import channel_health

router = APIRouter(
    route_class=ContractRoute,
    prefix="/api/v1/channels",
    tags=["channels"],
)


class Window(BaseModel):
    """The window, by comms' database clock, closed at both ends."""

    minutes: int
    from_: str = Field(alias="from")
    to: str


class ChannelHealth(BaseModel):
    """What one channel answered over the window."""

    state: ChannelState = Field(
        description="What the deploy has: `live` -- the channel is on; "
        "`not_configured` -- off on this instance; `not_implemented` -- "
        "comms has no such channel. Not the same as working.",
    )
    answers: int = Field(
        description="Every answer the channel gave -- one per call, so the "
        "retries of one letter count each.",
    )
    by_outcome: dict[ChannelAnswer, int] = Field(
        description="The answers by what the channel said; every key, zeros "
        "included.",
    )
    refused_by_class: dict[FailureClass, int] = Field(
        description="The refusals by class: `configuration` -- the channel "
        "is dead on this deploy, fix the deploy; `message_rejected` -- this "
        "letter will not arrive, others go.",
    )
    configuration_share: float | None = Field(
        description="Refusals of class `configuration` / answers -- the "
        "headline; null when there were no answers.",
    )


class ChannelsHealth(BaseModel):
    """Every channel of the service, each with every key."""

    window: Window
    channels: dict[DeliveryChannel, ChannelHealth]


@router.get("/health", response_model=ChannelsHealth, description=(
    "What each channel answered over a recent window -- a channel `live` "
    "whose provider refuses its keys shows a configuration_share near 1. "
    "`window_minutes` out of its bounds is 422 `validation`, not clamped. "
    "Counted from comms' own record: a recipient without an address, a "
    "suppressed one, a scheduled wait are no channel answers. Reads only; "
    "comms acts on none of it."
))
async def get_channel_health(
    window_minutes: int = Query(
        default=HEALTH_WINDOW_DEFAULT_MINUTES, ge=1, le=HEALTH_WINDOW_MAX_MINUTES,
    ),
    session: AsyncSession = Depends(get_db_reader),
) -> dict[str, Any]:
    """Every channel's answers over the window; reads only."""
    return await channel_health(session, window_minutes)
