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
# of comms-app). Until the first address of the door comes, it has no
# route at all: every path, every method, the option on or off, is 404.
# The compose healthcheck counts that 404 as alive -- a process that
# answers; the internet sees the same 404 everywhere, and no release or
# commit of comms.
#
# ITS OWN KEYS (O-1b): compose starts it with COMMS_PROCESS=auth and its
# keys alone (deploy/docker-compose.yml) -- the option `oauth` and whether
# each sign-in is on (app/core/config.py PROCESS_KEYS); the settings, built
# at import, refuse a key of another process given to it, naming it. And
# it refuses to serve in another role (the lifespan below): with the
# shared keys it would hold every secret of the instance. It opens no
# database: no process role, no engine (tests/test_connection_budget.py).
# =============================================================================

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI

from app.core.config import AUTH_PROCESS, settings
from app.core.logging import setup_logging

logger = structlog.get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Its role first: comms-auth starts on its own keys alone (O-1b), so
    in any other role it refuses -- before a line is written. Then logging
    -- every line in the machine's form, with the release (without
    PRIMER_RELEASE the process refuses to start, as every process of
    comms); a line at the start and at the stop."""
    if settings.comms_process != AUTH_PROCESS:
        raise SystemExit(
            f"comms: startup refused -- comms-auth starts with "
            f"COMMS_PROCESS={AUTH_PROCESS}, on its own keys alone; this "
            f"process is {settings.comms_process!r}."
        )
    setup_logging()
    logger.info("comms_auth_started", oauth=settings.oauth_enabled)
    yield
    logger.info("comms_auth_stopped")


# No schema endpoints (app/main.py says why), and no route.
app = FastAPI(
    title="COMMS auth",
    lifespan=lifespan,
    openapi_url=None,
    docs_url=None,
    redoc_url=None,
)
