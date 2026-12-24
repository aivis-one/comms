# =============================================================================
# COMMS Service -- Consumer Entrypoint (Phase 3c item 1)
# =============================================================================
#
# Separate consumer process: same Docker image, different command --
# the third sibling next to the API and the worker:
#
#   API:      uvicorn app.main:app --host 0.0.0.0 --port 8000
#   Worker:   python -m app.worker
#   Consumer: python -m app.consumer
#
# Startup validation lives HERE, not in Settings: the consumer is the
# only process that works with Redis (the API only checks that it
# answers, for /health and /ready -- W3-1, app/main.py; the worker is
# DB-only), so an empty REDIS_URL must kill the CONSUMER at boot -- and
# only it.
#
# TWO LOOPS, ONE PROCESS (P3-1): the stream consumer reads the product's
# events; the push relay (app/transport/push_relay.py) publishes the
# pushes comms owes the product into comms' own redis. The relay lives
# here because this is the process that already holds redis. It never
# ends on its own -- a failed tick is retried -- so a loop that ends
# is the consumer's: its exception, as before, ends the process (the
# container restarts it), and the relay is cancelled with it. A third loop
# beside them while the instance receives what people send its bot (TI-2):
# the relay of that feed's hints (app/transport/inbound_relay.py).
#
# The profile is installed at startup: ingest validates notification
# types against the registry (via create_notification), so a consumer
# without a profile could accept no request.
#
# LIVENESS (W3-1, app/core/liveness.py): both loops are watched (their
# bounds: app/transport/consumer.py consumer_step_bound,
# app/transport/push_relay.py relay_step_bound, of both relays), and _main
# keeps the pulse file the compose healthcheck reads.
#
# THE SCHEMA (W6-2b): _main starts neither loop on a schema that is not
# the head of the image's migrations -- it ends the process naming both
# (app/core/schema.py refuse_foreign_schema).
#
# Handles SIGTERM/SIGINT by cancelling both loop tasks. An entry caught
# mid-flight rolls back UNACKED (cancellation interrupts inner
# awaits); the next start's pending drain replays it -- at-least-once
# holds by replay, not by graceful completion (review 3c.1).
# =============================================================================

import asyncio
import signal

import structlog

from app.core import liveness
from app.core.config import settings
from app.core.database import (
    ProcessRole,
    dispose_engine,
    set_attempt_hold,
    set_process_role,
)
from app.core.logging import setup_logging
from app.core.sanitize import sanitized_traceback
from app.core.schema import refuse_foreign_schema
from app.engine.service import longest_attempt_hold
from app.profile.loader import install_profile_from_settings
from app.transport.consumer import run_consumer_loop
from app.transport.inbound_relay import run_inbound_relay_loop
from app.transport.push_relay import run_push_relay_loop

logger = structlog.get_logger()


async def _main() -> None:
    """Run the consumer loop and the relays with graceful shutdown
    on signals; the first loop to end ends all, and its exception is
    raised once the others are cancelled and the engine disposed.

    First of all, before either loop, a signal or the pulse: a schema
    that is not the code's head refuses the start (app/core/schema.py,
    W6-2b)."""
    try:
        await refuse_foreign_schema()
    except BaseException:
        await dispose_engine()
        raise
    loop = asyncio.get_running_loop()
    loops = {
        "consumer": run_consumer_loop(),
        "push_relay": run_push_relay_loop(),
    }
    if settings.telegram_inbound_on:
        loops["inbound_relay"] = run_inbound_relay_loop()
    tasks = tuple(asyncio.ensure_future(each) for each in loops.values())
    pulse = asyncio.ensure_future(
        liveness.keep_alive(liveness.pulse_path("consumer")),
    )

    def _request_shutdown() -> None:
        logger.info("consumer_shutdown_requested")
        for task in tasks:
            task.cancel()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _request_shutdown)

    await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for task in (*tasks, pulse):
        task.cancel()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    await asyncio.gather(pulse, return_exceptions=True)

    await dispose_engine()
    for name, result in zip(loops, results, strict=True):
        if isinstance(result, BaseException) and not isinstance(
            result, asyncio.CancelledError,
        ):
            # The one line the container log keeps for "why did it
            # stop" -- a redis gone silent past the socket timeout
            # (app/transport/connection.py) or refusing; the restart
            # policy brings the process back (H1).
            logger.error(
                "consumer_loop_failed",
                loop=name,
                exception=sanitized_traceback(result),
            )
            raise result


def main() -> None:
    """Console entrypoint: `python -m app.consumer`."""
    setup_logging()
    set_process_role(ProcessRole.CONSUMER)
    if not settings.redis_url:
        # Fail-at-startup, same philosophy as the startup config
        # validation (app/core/config.py): a consumer without Redis is
        # a no-op pretending to be a process.
        raise RuntimeError(
            "REDIS_URL is required to run the consumer: it reads the "
            "product's event stream."
        )
    install_profile_from_settings()
    # The database's limits wait for an attempt as long as it may hold
    # its job's row -- read off the profile, so after it (W5-3).
    set_attempt_hold(longest_attempt_hold())
    asyncio.run(_main())


if __name__ == "__main__":
    main()
