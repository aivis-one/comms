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
# The settings are imported here as in every process of comms: a
# configuration the start refuses (app/core/config.py) refuses this
# process too, alike. It opens no database: no process role, no engine
# (tests/test_connection_budget.py).
# =============================================================================

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI

from app.core.config import settings
from app.core.logging import setup_logging

logger = structlog.get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Logging on startup -- every line in the machine's form, with the
    release (without PRIMER_RELEASE the process refuses to start, as every
    process of comms); a line at the start and at the stop."""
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
