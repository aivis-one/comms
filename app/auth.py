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
# ITS METADATA AND THE START OF A REQUEST (O-6): GET
# /.well-known/oauth-authorization-server (RFC 8414, the form's section 2):
# `issuer` -- OAUTH_ISSUER without its trailing `/` -- and the addresses
# under it; /token and /revoke are named before they answer (O-8): RFC
# 8414 requires the token endpoint, and the option is off until the
# release. No `authorization_response_iss_parameter_supported`: comms
# gives no `iss` in the answer of /authorize in 4.6 (the form, edition 7).
# GET /authorize (app/oauth/authorize.py): its refusals before the client
# is known are a page of comms, in the browser's language
# (app/oauth/page.py); after it, a redirect to the client; a good request
# is kept and the person sent to the sign-in (O-6b). Every call of it is
# first held to the limit by the client's address (app/oauth/limits.py):
# one too many is 429, a page, with Retry-After.
#
# ITS PROFILE (O-6): with the option on it is installed at the start as
# the shared processes install it (app/profile/loader.py
# install_profile_from_settings) -- the pages are drawn from its texts and
# frame; a profile the loader refuses refuses the start. Off, it is not
# read.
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
# each sign-in is on, the database, the profile, its texts and the
# languages (app/core/config.py PROCESS_KEYS);
# the settings, built at import, refuse a key of another process given to
# it, naming it. And it refuses to serve in another role (the lifespan
# below): with the shared keys it would hold every secret of the instance.
# Its pool is its role's (app/core/database.py POOLS, ProcessRole.AUTH).
# =============================================================================

import asyncio
import contextlib
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response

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
from app.oauth.authorize import (
    SERVER_ERROR,
    AuthorizePage,
    AuthorizeRedirect,
    Door,
    RequestNotKept,
    authorize,
)
from app.oauth.keys import CHECK_INTERVAL_SECONDS, ensure_keys, public_jwks
from app.oauth.limits import AddressLimit
from app.oauth.page import PAGE_HEADERS, draw_page, error_content, page_language
from app.profile.loader import install_profile_from_settings
from app.profile.oauth import OAuthDoor
from app.profile.registry import registry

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
        install_profile_from_settings()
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


def _issuer() -> str:
    """comms' public address, the `iss` of its tokens: OAUTH_ISSUER without
    its trailing `/` (the seam comes with one, the form's section 9)."""
    return settings.oauth_issuer.removesuffix("/")


def _door() -> OAuthDoor:
    """The door the profile installed at the start (the lifespan): with
    the option on, there is one, or the process did not start."""
    door = registry.oauth_door()
    if door is None:
        raise RuntimeError("comms-auth serves with the option on and no door")
    return door


async def metadata() -> dict[str, Any]:
    """The metadata of the authorization server (the header)."""
    issuer = _issuer()
    return {
        "issuer": issuer,
        "authorization_endpoint": f"{issuer}/authorize",
        "token_endpoint": f"{issuer}/token",
        "revocation_endpoint": f"{issuer}/revoke",
        "jwks_uri": f"{issuer}/.well-known/jwks.json",
        "scopes_supported": list(_door().grants.scopes),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none"],
        "client_id_metadata_document_supported": True,
    }


# The limit of /authorize, of this process (app/oauth/limits.py).
LIMIT = AddressLimit()


def _page(
    request: Request, door: OAuthDoor, status: int, error: str, client: str,
    headers: dict[str, str] | None = None,
) -> HTMLResponse:
    """comms' error page, in the browser's language."""
    language = page_language(
        request.headers.get("accept-language"),
        settings.languages.split(","), settings.default_language,
    )
    body = draw_page(door, language, error_content(door, language, error, client))
    return HTMLResponse(
        body, status_code=status, headers={**PAGE_HEADERS, **(headers or {})},
    )


def _redirect(location: str) -> RedirectResponse:
    return RedirectResponse(
        location, status_code=302,
        headers={
            key: PAGE_HEADERS[key] for key in ("Cache-Control", "Referrer-Policy")
        },
    )


async def authorize_route(request: Request) -> Response:
    """GET /authorize (the header): the limit, then the request."""
    door = _door()
    host = request.client.host if request.client is not None else None
    wait = LIMIT.call(host, time.monotonic())
    if wait is not None:
        return _page(
            request, door, 429, "temporarily_unavailable", "",
            {"Retry-After": str(wait)},
        )
    checked = Door(
        issuer=_issuer(), resource=settings.oauth_resource_url,
        scopes=door.grants.scopes,
        hosts=settings.oauth_client_hosts.split(","),
    )
    try:
        outcome = await authorize(list(request.query_params.multi_items()), checked)
    except RequestNotKept as failed:
        cause = failed.__cause__ or failed
        logger.error("oauth_authorize_error", error=pipeline_error_of(cause))
        return _redirect(failed.redirect.location)
    except Exception as exc:
        logger.error("oauth_authorize_error", error=pipeline_error_of(exc))
        return _page(request, door, 500, SERVER_ERROR, "")
    if isinstance(outcome, AuthorizePage):
        return _page(request, door, 400, outcome.error, outcome.client)
    assert isinstance(outcome, AuthorizeRedirect)
    return _redirect(outcome.location)


# Its addresses exist only with the option on (the header).
if settings.oauth_enabled == "true":
    app.add_api_route("/.well-known/jwks.json", jwks, methods=["GET"])
    app.add_api_route(
        "/.well-known/oauth-authorization-server", metadata, methods=["GET"],
    )
    app.add_api_route("/authorize", authorize_route, methods=["GET"])
