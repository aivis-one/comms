# =============================================================================
# COMMS Service -- the relay of "something came" (TI-2, v4.7)
# =============================================================================
#
# An event of the inbound's feed (app/inbound/feed.py add_event) owes the
# product a hint; this relay XADDs one entry per event into the stream
# settings.inbound_stream of comms' own redis, then deletes the debt. The
# entry says nothing but its version (deploy/contract/
# inbound-push.schema.json): the feed is the truth.
#
# The mechanics are the push relay's (app/transport/push_relay.py): committed
# rows alone, XADD then DELETE and never the reverse, no transaction open
# while redis is called, SKIP LOCKED on both sides, a failed tick said once.
# A loop of its own beside it in the consumer process, started only while the
# instance receives messages (app/consumer.py): what one owes never waits for
# the other.
# =============================================================================

from redis.asyncio import Redis
from redis.typing import EncodableT, FieldT
from sqlalchemy import delete, select

from app.core import liveness
from app.core.config import settings
from app.core.constants import INBOUND_STREAM_MAXLEN, PUSH_RELAY_BATCH
from app.core.contract import CONTRACT_PATH, ContractError, load_contract
from app.core.database import get_session_factory
from app.inbound.models import InboundOutbox
from app.transport.connection import redis_client
from app.transport.push_relay import relay_step_bound, run_relay

_CONTRACT = load_contract(
    CONTRACT_PATH.with_name("inbound-push.schema.json"), "inbound push",
)
_ENTRY: dict[FieldT, EncodableT] = {"v": _CONTRACT["properties"]["v"]["const"]}
# As the push relay's: an entry of other fields refuses the start.
if list(_ENTRY) != list(_CONTRACT["properties"]):
    raise ContractError(
        f"the inbound push contract names the fields "
        f"{list(_CONTRACT['properties'])}; comms writes {list(_ENTRY)}"
    )


async def relay_once(redis: Redis) -> int:
    """Publish one batch of committed debts, then delete them; how many were
    published AND deleted (app/transport/push_relay.py relay_once)."""
    factory = get_session_factory()
    async with factory() as session:
        owed = (
            await session.scalars(
                select(InboundOutbox.event)
                .order_by(InboundOutbox.event)
                .limit(PUSH_RELAY_BATCH)
                .with_for_update(skip_locked=True)
            )
        ).all()
        await session.rollback()
    if not owed:
        return 0
    for _ in owed:
        await redis.xadd(
            settings.inbound_stream, _ENTRY,
            maxlen=INBOUND_STREAM_MAXLEN, approximate=True,
        )
    lockable = (
        select(InboundOutbox.event)
        .where(InboundOutbox.event.in_(owed))
        .with_for_update(skip_locked=True)
    )
    async with factory() as session:
        result = await session.execute(
            delete(InboundOutbox).where(InboundOutbox.event.in_(lockable)),
        )
        await session.commit()
    deleted: int = result.rowcount  # type: ignore[attr-defined]
    return deleted


async def run_inbound_relay_loop() -> None:
    """The relay's own redis client, until cancelled."""
    redis: Redis = redis_client()
    try:
        with liveness.watched("inbound_relay", relay_step_bound()):
            await run_relay(lambda: relay_once(redis), "inbound_relay")
    finally:
        await redis.aclose()
