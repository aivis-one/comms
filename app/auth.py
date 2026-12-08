# =============================================================================
# COMMS Service -- comms-auth: the door of the AI clients (v4.6, O-1)
# =============================================================================
#
# The process the internet will reach: the authorization server of the AI
# clients (the option `oauth`), on `auth.<domain>` of the instance. The
# same image as the API, a command of its own (deploy/docker-compose.yml
# comms-auth): `uvicorn app.auth:app` on its own port, no port published --
# the machine's route leads to it (DM-264).
#
# AN APPLICATION OF ITS OWN, NOT THE API WITH A FLAG: the comms API is
# internal (arch decision 14) and none of it is here -- no router of
# app/api, no service token, no /health or /ready (the machine reads those
# of comms-app). Its addresses exist only with the option on; off, every
# path, every method is 404, as before its first address. The compose
# healthcheck counts a 404 on `/` as alive -- a process that answers; the
# internet sees no release or commit of comms.
#
# ITS FIRST ADDRESS (O-4): GET /.well-known/jwks.json, the public signing
# keys (app/oauth/keys.py public_jwks) -- the `jwks_uri` of the form's
# section 2.
#
# ITS KEYS (O-4), with the option on only: before it answers, the schema
# must be the code's head (app/core/schema.py refuse_foreign_schema) and
# ensure_keys makes the keys the instance lacks; then it runs ensure_keys
# every CHECK_INTERVAL_SECONDS -- a change of the current key at its age,
# the deletion of a previous one after its time. A failed run is logged by
# its class and place and the next one comes. With the option off it opens
# no database and makes no key: its keys are not read.
#
# ITS OWN KEYS (O-1b): compose starts it with COMMS_PROCESS=auth and its
# keys alone (deploy/docker-compose.yml) -- the option `oauth`, whether
# each sign-in is on and the database (app/core/config.py PROCESS_KEYS);
# the settings, built at import, refuse a key of another process given to
# it, naming it. And it refuses to serve in another role (the lifespan
# below): with the shared keys it would hold every secret of the instance.
# Its pool is its role's (app/core/database.py POOLS, ProcessRole.AUTH).
# =============================================================================

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import structlog
from fastapi import FastAPI

from app.core.config import AUTH_PROCESS, settings
from app.core.database import (
    ProcessRole,
    dispose_engine,
    get_session_factory,
    set_process_role,
)
from app.core.logging import setup_logging
from app.core.sanitize import pipeline_error_of
from app.core.schema import refuse_foreign_schema
from app.oauth.keys import CHECK_INTERVAL_SECONDS, ensure_keys, public_jwks

logger = structlog.get_logger()


async def keep_the_keys() -> None:
    """ensure_keys every CHECK_INTERVAL_SECONDS, for as long as the process
    serves; a failure is logged and the next run comes."""
    while True:
        await asyncio.sleep(CHECK_INTERVAL_SECONDS)
        try:
            await ensure_keys()
        except Exception as exc:
            logger.error("oauth_keys_pass_error", error=pipeline_error_of(exc))


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Its role first: comms-auth starts on its own keys alone (O-1b), so
    in any other role it refuses -- before a line is written. Then logging
    -- every line in the machine's form, with the release (without
    PRIMER_RELEASE the process refuses to start, as every process of
    comms); with the option on, the schema and the keys (the header); a
    line at the start and at the stop."""
    if settings.comms_process != AUTH_PROCESS:
        raise SystemExit(
            f"comms: startup refused -- comms-auth starts with "
            f"COMMS_PROCESS={AUTH_PROCESS}, on its own keys alone; this "
            f"process is {settings.comms_process!r}."
        )
    setup_logging()
    keeper: asyncio.Task[None] | None = None
    if settings.oauth_enabled == "true":
        set_process_role(ProcessRole.AUTH)
        await refuse_foreign_schema()
        await ensure_keys()
        keeper = asyncio.create_task(keep_the_keys())
    logger.info("comms_auth_started", oauth=settings.oauth_enabled)
    yield
    if keeper is not None:
        keeper.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await keeper
        await dispose_engine()
    logger.info("comms_auth_stopped")


# No schema endpoints (app/main.py says why).
app = FastAPI(
    title="COMMS auth",
    lifespan=lifespan,
    openapi_url=None,
    docs_url=None,
    redoc_url=None,
)


async def jwks() -> dict[str, Any]:
    """The public signing keys (the form, section 2: `jwks_uri`)."""
    async with get_session_factory()() as session:
        published = await public_jwks(session)
        await session.rollback()
    return published


# Its addresses exist only with the option on (the header).
if settings.oauth_enabled == "true":
    app.add_api_route("/.well-known/jwks.json", jwks, methods=["GET"])
