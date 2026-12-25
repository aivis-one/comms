# =============================================================================
# COMMS Service -- Application Entry Point
# =============================================================================
#
# FastAPI application: /health and /ready of protocol 9 (unversioned,
# UNAUTHENTICATED -- the deploy machine and docker hold no secret; their
# form and rules are app/api/report.py, what they measure is wired here)
# plus the internal product-facing API under /api/v1 (app/api/), every
# router guarded by the service-to-service bearer token (Phase 3b). The
# routers are create_app's -- that function is the list; the schema of
# the API is deploy/contract/openapi.json, made from it (CT-2).
#
# The notification worker does NOT run inside this process (unlike the
# donors, which ticked daemons in the API lifespan). It is a separate
# process from the same image: `python -m app.worker`.
#
# HEALTH vs READY (W3-1, protocol 9.1, 9.2, 9.5):
#   /health -- always 200, the machine's document: checks `db` and
#              `redis`, the seams, the release and the commit of the
#              image, the channel map under `details`;
#   /ready  -- 503 while a check is not ok.
# The `db` check reads the database's revision (alembic_version) -- one
# query, also `alembic_head` -- and is ok only when it is the head of the
# image's migrations (app/core/schema.py, W6-2b): the API serves on a
# foreign schema, not ready. The `redis` check is a
# PING of comms' own Redis (REDIS_URL, which compose gives comms-app for
# this alone): the client is built on the first check and closed with the
# process. An empty REDIS_URL -- the suite -- is `redis: error`, not a
# refused start.
# =============================================================================

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import structlog
from fastapi import APIRouter, Depends, FastAPI
from pydantic import JsonValue
from redis.asyncio import Redis

from app.api.body_limit import LimitRequestBody
from app.api.changes import router as changes_router
from app.api.channels import router as channels_router
from app.api.contract import API_DESCRIPTION, API_TITLE, REFUSAL
from app.api.deps import (
    refuse_repeated_query,
    refuse_unstorable_body,
    refuse_unstorable_query,
)
from app.api.errors import register_error_handlers
from app.api.inbox import router as inbox_router
from app.api.jobs import router as jobs_router
from app.api.lanes import router as lanes_router
from app.api.login import router as login_router
from app.api.login_email import router as login_email_router
from app.api.messaging import participants_router, sections_router
from app.api.messaging import router as messaging_router
from app.api.oauth import router as oauth_router
from app.api.prefs import router as prefs_router
from app.api.recipients import router as recipients_router
from app.api.report import REDIS, Report, commit_from_environment
from app.api.request_id import RequestId
from app.api.service_auth import RequireServiceToken
from app.api.telegram_inbound import router as telegram_inbound_router
from app.core.config import settings
from app.core.database import (
    ProcessRole,
    dispose_engine,
    set_attempt_hold,
    set_process_role,
)
from app.core.logging import setup_logging
from app.core.modules import module_spec
from app.core.schema import code_head, read_revision
from app.core.version import VERSION
from app.engine.formatters import channel_map, close_formatters, llm_set_map
from app.engine.service import longest_attempt_hold
from app.inbound.warnings import inbound_warnings
from app.profile.loader import install_profile_from_settings
from app.transport.connection import redis_client

logger = structlog.get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Application lifespan: logging + profile on startup, cleanup on stop.

    A broken profile raises ProfileError here and the process dies
    before serving traffic -- by design (fail at startup, not on the
    delivery path).

    Each uvicorn worker is its own process and runs this before it
    serves: the role sizes its pool (app/core/database.py POOLS).
    """
    setup_logging()
    # The commit /health names: without it the API refuses to start, as
    # without its release (setup_logging) -- W3-1.
    commit_from_environment()
    # The head the `db` check compares with: migrations that hold no one
    # head refuse the start here, not on the first request (W6-2b).
    code_head()
    set_process_role(ProcessRole.API)
    install_profile_from_settings()
    # The database's limits wait for an attempt as long as it may hold
    # its job's row -- read off the profile, so after it (W5-3).
    set_attempt_hold(longest_attempt_hold())
    # The channel map is the operator's view of the channel rule
    # (app/core/channels.py): live / not_configured / not_implemented.
    logger.info(
        "comms_started",
        channels=channel_map(settings),
        llm_sets=llm_set_map(settings),
    )
    yield
    await close_formatters()
    await close_redis()
    await dispose_engine()
    logger.info("comms_stopped")


# THE INTERACTIVE SCHEMA IS NOT SERVED. FastAPI would serve /docs, /redoc
# and /openapi.json as routes of their own; comms serves none of them, ever
# (LEG-1: comms has one mode) -- openapi_url=None also removes /docs and
# /redoc, and the explicit Nones say so to the next reader. The schema of
# the API is a file of the contract, deploy/contract/openapi.json, made
# from create_app by scripts/openapi.py (CT-2) with every option on and
# without a docstring: what it says is the routes, their models and the
# descriptions written for the product (app/api/contract.py).
#
# The options whose routes the application has (app/core/modules.py): the
# sign-in through Telegram (`login`), the sign-in by a code sent by e-mail
# (`login_email`), the public signing keys of the door of the AI clients
# (`oauth`), what people send the bot (`telegram_inbound`) -- each router
# exists only with its option on (options_on; tests/test_options_off.py).
OPTION_ROUTERS: tuple[tuple[str, APIRouter], ...] = (
    ("login", login_router),
    ("login_email", login_email_router),
    ("oauth", oauth_router),
    ("telegram_inbound", telegram_inbound_router),
)


def create_app(options: frozenset[str]) -> FastAPI:
    """The application with the routers of `options` (names of
    OPTION_ROUTERS) -- the deploy's options at the import below, every
    option for the contract's schema (scripts/openapi.py)."""
    application = FastAPI(
        title=API_TITLE,
        # The version of comms, from its one place (app/core/version.py):
        # the contract's info.version.
        version=VERSION,
        description=API_DESCRIPTION,
        lifespan=lifespan,
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        # Every refusal of every route is one form (app/api/errors.py):
        # said once, as the response of every status a route does not
        # name (app/api/contract.py REFUSAL).
        responses={"default": REFUSAL},
        # Before every route: a key given twice is refused, not read as
        # its last value; a query or body string the database cannot
        # store is a 422, not the driver's 500 (app/api/deps.py).
        dependencies=[
            Depends(refuse_repeated_query),
            Depends(refuse_unstorable_query),
            Depends(refuse_unstorable_body),
        ],
    )
    register_error_handlers(application)
    # Every request's body bounded at MAX_REQUEST_BODY_BYTES, refused 413
    # before a byte past it is read or parsed (app/api/body_limit.py,
    # PERF-3).
    application.add_middleware(LimitRequestBody)
    # The service token, asked before routing and before the body is
    # read, counted, parsed or checked; /health and /ready alone are open
    # (app/api/service_auth.py, REV-3). Outside the body limit.
    application.add_middleware(RequireServiceToken)
    # The request id (protocol 9.6), before anything else of comms looks
    # at the request: the 401 and the 413 carry it too
    # (app/api/request_id.py). Added last, the outermost.
    application.add_middleware(RequestId)
    for router in (
        inbox_router,
        jobs_router,
        changes_router,
        prefs_router,
        messaging_router,
        sections_router,
        participants_router,
        recipients_router,
        channels_router,
        lanes_router,
    ):
        application.include_router(router)
    for option, router in OPTION_ROUTERS:
        if option in options:
            application.include_router(router)
    # /health and /ready are the machine's, read by its own model of the
    # report (protocol 9) -- not the product's contract: out of the schema.
    application.include_router(report.router, include_in_schema=False)
    return application

_redis: Redis | None = None


async def redis_answers() -> bool:
    """The `redis` check: comms' own Redis answers a PING. Raises when
    REDIS_URL is empty (the header)."""
    global _redis
    if not settings.redis_url:
        raise LookupError("REDIS_URL is not set")
    if _redis is None:
        _redis = redis_client()
    return bool(await _redis.ping())


async def close_redis() -> None:
    """Close the check's client, if a check built one."""
    global _redis
    if _redis is not None:
        client, _redis = _redis, None
        await client.aclose()


def details() -> dict[str, JsonValue]:
    """The free object of /health: the channel map -- the same map as the
    startup log (comms_started), so confirming what a deploy has needs a
    request rather than a grep. STATES ONLY, never a key's value: the
    route is unauthenticated."""
    channels: dict[str, JsonValue] = dict(channel_map(settings))
    return {"channels": channels}


# Each callable looked up when it runs, so a test replaces it by name here.
report = Report(
    db=lambda: read_revision(),
    head=lambda: code_head(),
    checks={REDIS: lambda: redis_answers()},
    details=lambda: details(),
    warnings=lambda: inbound_warnings(),
)


def options_on() -> frozenset[str]:
    """The options of OPTION_ROUTERS this deploy has on, each by the flag of
    its own spec: an option with a router is never left out of the
    application the image runs. The inbound needs the channel telegram too
    (Settings.telegram_inbound_on): without it no worker copies a file, and
    one asked for would stay pending for ever."""
    on = {
        option for option, _ in OPTION_ROUTERS
        if getattr(settings, module_spec(option).flag.lower()) == "true"
    }
    if not settings.telegram_inbound_on:
        on.discard("telegram_inbound")
    return frozenset(on)


app = create_app(options_on())
