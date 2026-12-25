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
# under it, /token and /revoke among them (O-8); the revocation, as the
# token endpoint, takes no client authentication (`none`: without the
# field RFC 8414 would mean client_secret_basic). No
# `authorization_response_iss_parameter_supported`: comms
# gives no `iss` in the answer of /authorize in 4.6 (the form, edition 7).
# GET /authorize (app/oauth/authorize.py): its refusals before the client
# is known are a page of comms, in the browser's language
# (app/oauth/page.py); after it, a redirect to the client; a good request
# is kept and the person sent to the sign-in (O-6b). Every call of it is
# first held to the limit by the client's address (app/oauth/limits.py):
# one too many is 429, a page, with Retry-After.
#
# THE SIGN-IN (O-6b, app/oauth/signin.py): GET /signin?request=<token>
# -- the request alive, the sign-ins the instance has on --; POST
# /signin/telegram and GET /signin/telegram/return (`login`), POST
# /signin/email and /signin/email/code with GET /signin/go
# (`login_email`), each route only with its module on. The forms of the
# e-mail are answered by a page with nothing to press that leads to
# /signin/go, what was entered in the cookie: the letter is sent and the
# code checked there, once, however often the button is pressed (TWO STEPS
# below). Each step is held to the sign-in's limit by the
# client's address (app/oauth/limits.py SIGNIN_STEPS); each form to the
# form token of its browser. The person found -- one, active -- gets the
# session's cookie and is sent to /consent (O-7); not found, a page, no
# session. The functions of the sign-ins are comms-app's, called as they
# are -- a code's start on the door's own surface (app/login/codes.py
# Surface.DOOR: its windows and lock apart from the product's, R-A); the
# letter of a code is a job the worker sends (no key of the mail here).
#
# THE CONSENT (O-7, app/oauth/consent.py): GET /consent -- the session
# alive, its request alive, the person active -- shows the client by its
# document's name and logo and the rights to grant, in the person's
# language; none, the brand's word that there is nothing, and Deny. POST
# /consent, held to the session's form token, decides nothing: it answers
# with a page that sends the browser on to GET /consent/go, the decision,
# the rights shown and the form token in its address. That one, held to the
# token again, decides in one transaction: the request taken once, the
# session ended, and a code of authorization with the rights granted -- or
# access_denied -- to the client's redirect_uri. TWO STEPS, because a
# button may be pressed twice: a browser drops the way it is on for the
# second press for as long as the page of the buttons is there, and what
# was decided on that way is lost with it. The page between has nothing to
# press, and the decision is taken only from it. (A redirect in its place
# leaves the buttons there until the client's page comes.) And the buttons
# of the consent come a second after their page (app/oauth/page.py _WAIT):
# the second press of the sign-in's button falls on none of them.
#
# FINISHED ALREADY, OR PAST ITS TIME: a step of the sign-in or of the
# consent whose cookie, request, session, code or attempt is gone is 410,
# the brand's word to try again (_again) -- never the first answer again:
# of a code only its SHA-256 is kept. So is, with a status of its own,
# every other refusal that says nothing of the client: a form that is not
# one, or is another browser's or an earlier sign-in's (400), a limit
# (429), a client whose server was not reached or Telegram's trouble
# (502). The word that the client is not recognized (_page) is of a client
# or its request alone. Each step is held to the sign-in's limit.
#
# NO TEXTS OF THE CONSENT, NO PAGES: when the brand's texts lack one of the
# consent's in the default language (app/profile/oauth.py
# consent_texts_missing), /authorize, /signin and /consent with all under
# them are 404, as with the option off, and the start says it, one line of
# an error. The metadata, the keys, /token and /revoke show no page and
# serve on: the connections given before live.
#
# THE TOKENS (O-8, app/oauth/tokens.py): POST /token exchanges a code
# (authorization_code) or refreshes a connection (refresh_token); POST
# /revoke revokes a connection by its refresh token (RFC 7009). The client
# is public: its client_id in the form, and no other authentication -- an
# Authorization header, a client_secret or a client_assertion is
# invalid_client, 401, as a form without a client_id; to the Authorization
# header with WWW-Authenticate of the scheme the client used and comms'
# issuer as the realm (RFC 6749 section 5.2: MUST). The forms are
# urlencoded, each field once (RFC 6749 section 3.2); the answers JSON,
# never kept (no-store); the refusals the words of RFC 6749 section 5.2
# and invalid_target (RFC 8707). Both are held to one limit by the
# client's address of their own (app/oauth/limits.py TOKEN_CALLS); one too
# many is 429 with Retry-After. An exception is the one handler's 500 (the
# next paragraph), as everywhere here.
#
# THE BODIES OF ITS POSTS (R-C, _body_within): each is read to its limit
# and no further -- a Content-Length past it is refused before a byte is
# taken, a body without one is taken as it streams and the first chunk
# past the limit ends the reading; the refusal is the route's own, 400.
# The limits: a form of the sign-in _FORM_MAX_BYTES, of
# the tokens _TOKEN_FORM_MAX_BYTES, the consent's from the profile -- n + 2
# fields and _CONSENT_FIXED_BYTES + n x _CONSENT_RIGHT_BYTES for its n
# rights, what its page can draw. What a client sends past the limit
# uvicorn reads and discards, holding at most its own high-water mark.
#
# ONE HANDLER OF ITS ERRORS (O-6b): every exception of any address is
# logged by its class and place and answered by FALLBACK_PAGE, 500 -- a
# constant, no text of the brand's, nothing that can fail to be drawn.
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
# each sign-in is on, the database, the profile, its texts, the
# languages and the keys of the sign-ins (app/core/config.py PROCESS_KEYS);
# the settings, built at import, refuse a key of another process given to
# it, naming it. And it refuses to serve in another role (the lifespan
# below): with the shared keys it would hold every secret of the instance.
# Its pool is its role's (app/core/database.py POOLS, ProcessRole.AUTH).
# Its role of the DATABASE is its own too (R-F, app/core/auth_role.py):
# comms_auth, not the database's owner -- the rights of what the door
# does, and no letter's text, no journal, no DDL (migration 0058).
# =============================================================================

import asyncio
import contextlib
import ipaddress
import re
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    Response,
)
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.core.config import AUTH_PROCESS, settings
from app.core.constants import MAX_OAUTH_NAME_LEN
from app.core.database import (
    ProcessRole,
    dispose_engine,
    get_session_factory,
    set_process_role,
)
from app.core.email_address import EmailFlaw, email_address
from app.core.languages import is_instance_language
from app.core.logging import setup_logging
from app.core.sanitize import pipeline_error_of
from app.core.schema import refuse_foreign_schema
from app.engine.login_letter import letter_ready, start_code_with_letter
from app.login.attempts import start_attempt
from app.login.codes import (
    CodeAccepted,
    CodeRefused,
    CodeWrong,
    Purpose,
    RateLimited,
    check_code,
)
from app.login.complete import Refusal, SignInRefused, complete_sign_in
from app.login.models import Surface
from app.oauth.authorize import (
    NOT_REACHED,
    AuthorizeLater,
    AuthorizePage,
    AuthorizeRedirect,
    Door,
    RequestNotKept,
    authorize,
)
from app.oauth.cimd import Client, NotAClient
from app.oauth.consent import (
    LiveSession,
    asked,
    decide,
    form_token,
    holds_form,
    live_session,
    person_rights,
    to_grant,
)
from app.oauth.copies import client_of
from app.oauth.keys import (
    ACCESS_TOKEN_LIFETIME,
    CHECK_INTERVAL_SECONDS,
    ensure_keys,
    public_jwks,
)
from app.oauth.limits import SIGNIN_STEPS, TOKEN_CALLS, AddressLimit
from app.oauth.page import (
    ALLOW,
    CONSENT_PAGE_HEADERS,
    DECISION_FIELD,
    DENY,
    FORM_FIELD,
    FORM_PAGE_HEADERS,
    PAGE_HEADERS,
    RIGHT_FIELD,
    choose_content,
    code_content,
    consent_content,
    draw_page,
    error_content,
    page_language,
    text_content,
    way_content,
)
from app.oauth.signin import (
    ADDRESS,
    CODE,
    CONSENT_GO_PATH,
    CONSENT_PATH,
    SESSION_COOKIE,
    SESSION_LIFETIME,
    SIGNIN_COOKIE,
    SIGNIN_COOKIE_SECONDS,
    SIGNIN_GO_PATH,
    TELEGRAM_RETURN_PATH,
    NoPerson,
    Person,
    SignInCookie,
    fingerprint,
    live_request,
    new_token,
    open_session,
    person_by_email,
    person_by_telegram,
)
from app.oauth.tokens import INVALID_SCOPE, Issued, exchange, refresh, revoke
from app.profile.loader import install_profile_from_settings
from app.profile.oauth import OAuthDoor, consent_texts_missing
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
        set_process_role(ProcessRole.AUTH)
        install_profile_from_settings()
        missing = consent_texts_missing(_door(), settings.default_language)
        if missing:
            logger.error(
                "oauth_pages_closed", language=settings.default_language,
                missing=missing,
            )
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
    # A path with a slash too many is 404 (R-I): Starlette's redirect of
    # it went to the request's own Host, the query with it -- a door's
    # code and state sent to whatever host the request named.
    redirect_slashes=False,
)

# The page of an error of comms-auth's own (the header): a constant, in no
# language of the brand's -- it is drawn when drawing failed.
FALLBACK_PAGE = (
    b'<!DOCTYPE html>\n<html>\n<head>\n<meta charset="utf-8">\n'
    b"<title>500</title>\n</head>\n<body>\n<p>500</p>\n</body>\n</html>\n"
)


@app.middleware("http")
async def one_handler_of_errors(
    request: Request, call_next: Callable[[Request], Awaitable[Response]],
) -> Response:
    """Every exception of every address: one line, FALLBACK_PAGE, 500."""
    try:
        return await call_next(request)
    except Exception as exc:
        logger.error("comms_auth_error", error=pipeline_error_of(exc))
        return Response(
            FALLBACK_PAGE, status_code=500, media_type="text/html; charset=utf-8",
            headers=dict(PAGE_HEADERS),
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


def _door_of_pages() -> OAuthDoor:
    """The door, for an address that shows a page or leads to one: the path
    unknown, as with the option off, when the consent lacks its texts (the
    header)."""
    door = _door()
    if consent_texts_missing(door, settings.default_language):
        raise StarletteHTTPException(status_code=404)
    return door


async def metadata() -> dict[str, Any]:
    """The metadata of the authorization server (the header)."""
    issuer = _issuer()
    return {
        "issuer": issuer,
        "authorization_endpoint": f"{issuer}/authorize",
        "token_endpoint": f"{issuer}/token",
        "revocation_endpoint": f"{issuer}/revoke",
        "revocation_endpoint_auth_methods_supported": ["none"],
        "jwks_uri": f"{issuer}/.well-known/jwks.json",
        "scopes_supported": list(_door().grants.scopes),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none"],
        "client_id_metadata_document_supported": True,
    }


# The limits of this process (app/oauth/limits.py): of /authorize, of
# the steps of the sign-in, of /token and /revoke together.
LIMIT = AddressLimit()
SIGNIN_LIMIT = AddressLimit(requests=SIGNIN_STEPS)
TOKEN_LIMIT = AddressLimit(requests=TOKEN_CALLS)


def _language(request: Request) -> str:
    """The language of a page before the person is known: the browser's."""
    return page_language(
        request.headers.get("accept-language"),
        settings.language_codes, settings.default_language,
    )


def _drawn(
    door: OAuthDoor, language: str, status: int, content: str,
    headers: Mapping[str, str] = PAGE_HEADERS,
    extra: Mapping[str, str] | None = None,
) -> HTMLResponse:
    return HTMLResponse(
        draw_page(door, language, content), status_code=status,
        headers={**headers, **(extra or {})},
    )


def _page(
    request: Request, door: OAuthDoor, error: str, client: str,
) -> HTMLResponse:
    """comms' page of a client not recognized, 400, in the browser's
    language."""
    language = _language(request)
    return _drawn(door, language, 400, error_content(door, language, error, client))


def _again(
    door: OAuthDoor, language: str, status: int = 410,
    headers: dict[str, str] | None = None,
) -> HTMLResponse:
    """The page of a step to begin or to try again (the header): the
    brand's word for it."""
    return _drawn(
        door, language, status, text_content(door, language, "signin_retry"),
        extra=headers,
    )


def _too_many(request: Request, door: OAuthDoor, wait: int) -> HTMLResponse:
    """A limit reached: 429 with Retry-After."""
    return _again(door, _language(request), 429, {"Retry-After": str(wait)})


def _redirect(location: str) -> RedirectResponse:
    return RedirectResponse(
        location, status_code=302,
        headers={
            key: PAGE_HEADERS[key] for key in ("Cache-Control", "Referrer-Policy")
        },
    )


async def authorize_route(request: Request) -> Response:
    """GET /authorize (the header): the limit, then the request."""
    door = _door_of_pages()
    host = request.client.host if request.client is not None else None
    wait = LIMIT.call(host, time.monotonic())
    if wait is not None:
        return _too_many(request, door, wait)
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
    if isinstance(outcome, AuthorizeLater):
        return _again(door, _language(request), 502)
    if isinstance(outcome, AuthorizePage):
        return _page(request, door, outcome.error, outcome.client)
    assert isinstance(outcome, AuthorizeRedirect)
    return _redirect(outcome.location)


# ---------------------------------------------------------------------------
# the sign-in (O-6b, the header; app/oauth/signin.py)
# ---------------------------------------------------------------------------

# The body of a form of the sign-in, at most: a form token, an address, a
# code -- and its fields.
_FORM_MAX_BYTES = 4096
_FORM_MAX_FIELDS = 8
# The form of the consent holds what its page draws for the profile's n
# rights, at most: the form token and the decision -- n + 2 fields -- in
# _CONSENT_FIXED_BYTES and a field `right` for each right, the longest
# name of one (MAX_OAUTH_NAME_LEN) every character percent-encoded (`:`
# is), with its `&right=`: 512 + n x 199 bytes.
_CONSENT_FIXED_BYTES = 512
_CONSENT_RIGHT_BYTES = len(f"&{RIGHT_FIELD}=") + 3 * MAX_OAUTH_NAME_LEN
_CODE = re.compile(r"[0-9]{6}")
_STATUS_OF = {
    Refusal.PROVIDER_UNAVAILABLE: 502,
    Refusal.ID_TOKEN_INVALID: 502,
}


def _cookie(response: Response, name: str, value: str, seconds: int) -> None:
    response.set_cookie(
        name, value, max_age=seconds, path="/", secure=True, httponly=True,
        samesite="lax",
    )


def _no_cookie(response: Response, name: str) -> None:
    response.delete_cookie(name, path="/", secure=True, httponly=True, samesite="lax")


def _client_host(request: Request) -> str | None:
    return request.client.host if request.client is not None else None


def _client_ip(request: Request) -> str | None:
    """The client's address for the code's limit by IP, when it is one."""
    host = _client_host(request)
    try:
        ipaddress.ip_address(host or "")
    except ValueError:
        return None
    return host


def _single(values: list[tuple[str, str]], name: str) -> str | None:
    found = [value for key, value in values if key == name]
    return found[0] if len(found) == 1 else None


async def _body_within(request: Request, limit: int) -> bytes | None:
    """The body of a POST, at most `limit` bytes -- else None, and the
    rest never read: a Content-Length past it refuses before a byte is
    taken; else the body is taken as it streams, and the first chunk past
    the limit ends the reading. What the client still sends, uvicorn
    discards (the header)."""
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > limit:
        return None
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > limit:
            return None
    return bytes(body)


async def _form_fields(
    request: Request, *, max_bytes: int = _FORM_MAX_BYTES,
    max_fields: int = _FORM_MAX_FIELDS,
) -> list[tuple[str, str]] | None:
    """A form's fields: urlencoded, UTF-8, at most `max_bytes` and
    `max_fields` -- else None (a refusal)."""
    kind = request.headers.get("content-type", "").split(";")[0].strip()
    if kind != "application/x-www-form-urlencoded":
        return None
    body = await _body_within(request, max_bytes)
    if body is None:
        return None
    try:
        return parse_qsl(
            body.decode("utf-8"), keep_blank_values=True, max_num_fields=max_fields,
        )
    except (UnicodeDecodeError, ValueError):
        return None


def _held(request: Request, door: OAuthDoor) -> Response | None:
    """The sign-in's limit by the client's address: a step too many is
    429 with Retry-After."""
    wait = SIGNIN_LIMIT.call(_client_host(request), time.monotonic())
    if wait is None:
        return None
    return _too_many(request, door, wait)


async def _form_step(
    request: Request, door: OAuthDoor,
) -> tuple[SignInCookie, list[tuple[str, str]]] | Response:
    """A form of the sign-in: the limit, the browser's cookie, the form's
    token -- the cookie's, else refused --, the request alive. No cookie
    -- the sign-in finished takes it away -- or the request gone: over
    (_again)."""
    held = _held(request, door)
    if held is not None:
        return held
    fields = await _form_fields(request)
    if fields is None:
        return _again(door, _language(request), 400)
    cookie = SignInCookie.read(request.cookies.get(SIGNIN_COOKIE))
    if cookie is None:
        return _again(door, _language(request))
    if not cookie.holds_form(_single(fields, FORM_FIELD)):
        return _again(door, _language(request), 400)
    if await live_request(cookie.request) is None:
        return _again(door, _language(request))
    return cookie, fields


async def signin_route(request: Request) -> Response:
    """GET /signin?request=<token>: the sign-ins on, for a request alive."""
    door = _door_of_pages()
    held = _held(request, door)
    if held is not None:
        return held
    token = _single(list(request.query_params.multi_items()), "request")
    if await live_request(token) is None:
        return _again(door, _language(request))
    assert token is not None
    cookie = SignInCookie(request=token, form=new_token())
    language = _language(request)
    answer = _drawn(door, language, 200, choose_content(
        door, language, cookie.form,
        telegram=settings.login_enabled == "true",
        # The e-mail's form only where its letter has a text (a set of
        # texts without it, app/engine/login_letter.py letter_ready).
        email=settings.login_email_enabled == "true" and letter_ready(language),
    ), FORM_PAGE_HEADERS)
    _cookie(answer, SIGNIN_COOKIE, cookie.value(), SIGNIN_COOKIE_SECONDS)
    return answer


async def _signed_in(
    request: Request, door: OAuthDoor, cookie: SignInCookie,
    found: Person | NoPerson, provider: str,
) -> Response:
    """The person proven: one, active -- the session and /consent; else
    the page that they are not in the product, no session."""
    if isinstance(found, NoPerson):
        if found.found > 1:
            logger.warning(
                "oauth_signin_ambiguous", provider=provider, found=found.found,
            )
        logger.info("oauth_signin_refused", provider=provider, reason="no_person")
        language = _language(request)
        answer = _drawn(
            door, language, 403, text_content(door, language, "not_in_product"),
        )
        _no_cookie(answer, SIGNIN_COOKIE)
        return answer
    language = (
        found.locale
        if found.locale is not None
        and is_instance_language(found.locale, settings.language_codes)
        else settings.default_language
    )
    key = await live_request(cookie.request)
    token = None if key is None else await open_session(
        recipient_id=found.recipient_id, request_key_hash=key, language=language,
    )
    if token is None:
        logger.info("oauth_signin_refused", provider=provider, reason="request_dead")
        return _again(door, language)
    logger.info("oauth_signin_completed", provider=provider)
    sent = _redirect(f"{_issuer()}{CONSENT_PATH}")
    # Its cookie stays, with nothing entered in it, until the page of the
    # consent takes it: the page of the button is there until that one
    # comes, and Telegram's button pressed again begins a new attempt.
    _cookie(
        sent, SIGNIN_COOKIE, replace(cookie, given="").value(),
        SIGNIN_COOKIE_SECONDS,
    )
    _cookie(sent, SESSION_COOKIE, token, int(SESSION_LIFETIME.total_seconds()))
    return sent


async def signin_telegram_route(request: Request) -> Response:
    """POST /signin/telegram: an attempt of Telegram's sign-in, the browser
    sent to Telegram with its state in the cookie."""
    door = _door_of_pages()
    step = await _form_step(request, door)
    if isinstance(step, Response):
        return step
    cookie, _ = step
    async with get_session_factory()() as session:
        started = await start_attempt(
            session, surface=Surface.DOOR,
            redirect_uri=f"{_issuer()}{TELEGRAM_RETURN_PATH}",
            bot_access=False, client_id=settings.telegram_bot_id,
        )
        await session.commit()
    answer = _redirect(started.authorize_url)
    _cookie(
        answer, SIGNIN_COOKIE,
        SignInCookie(cookie.request, cookie.form, started.state).value(),
        SIGNIN_COOKIE_SECONDS,
    )
    return answer


async def signin_telegram_return_route(request: Request) -> Response:
    """GET /signin/telegram/return: Telegram's code for the cookie's
    state -- the sign-in completed as comms-app completes it. No cookie
    (finished already), no code (the person refused at Telegram) or a
    sign-in not completed: the word to try again (_again), the class of the
    refusal in the log; a state not the cookie's is refused as a forged
    one."""
    door = _door_of_pages()
    held = _held(request, door)
    if held is not None:
        return held
    query = list(request.query_params.multi_items())
    state, code = _single(query, "state"), _single(query, "code")
    cookie = SignInCookie.read(request.cookies.get(SIGNIN_COOKIE))
    if cookie is None or not cookie.holds_attempt(state) or not code:
        logger.info("oauth_signin_refused", provider="telegram", reason="not_bound")
        if cookie is not None and not cookie.holds_attempt(state):
            return _again(door, _language(request), 400)
        return _again(door, _language(request))
    assert state is not None
    outcome = await complete_sign_in(
        state, code, surface=Surface.DOOR, client_id=settings.telegram_bot_id,
        client_secret=settings.telegram_login_client_secret,
    )
    if isinstance(outcome, SignInRefused):
        logger.info(
            "oauth_signin_refused", provider="telegram",
            reason=outcome.refusal.value, telegram_status=outcome.telegram_status,
        )
        return _again(
            door, _language(request), _STATUS_OF.get(outcome.refusal, 410),
        )
    found = await person_by_telegram(outcome.identity.telegram_id)
    return await _signed_in(request, door, cookie, found, "telegram")


def _entered(
    request: Request, door: OAuthDoor, cookie: SignInCookie, kind: str, value: str,
) -> Response:
    """The answer to a good form of the e-mail's sign-in: the page between,
    what was entered in the cookie; nothing is sent or checked, so a second
    press is answered alike (the header)."""
    language = _language(request)
    answer = _drawn(door, language, 200, way_content(
        door, language, heading="signin_heading", address=SIGNIN_GO_PATH,
    ))
    _cookie(
        answer, SIGNIN_COOKIE, cookie.entering(kind, value).value(),
        SIGNIN_COOKIE_SECONDS,
    )
    return answer


def _address_refused(
    request: Request, door: OAuthDoor, cookie: SignInCookie, address: str | None,
) -> Response | None:
    """The one rule of an address given to the sign-in, asked of the form
    (signin_email_route) and of the cookie (signin_go_route): the cookie is
    the client's to write, so what it holds was not necessarily a form's.
    None -- one address by the strict rule (app/core/email_address.py); else
    the first page with the word to try again, 400. A language whose letter
    has no text (letter_ready) is the path unknown, as with the option off:
    no page offers it (signin_route), no code is started."""
    language = _language(request)
    if not letter_ready(language):
        raise StarletteHTTPException(status_code=404)
    if not isinstance(email_address(address), EmailFlaw):
        return None
    return _drawn(door, language, 400, choose_content(
        door, language, cookie.form,
        telegram=settings.login_enabled == "true", email=True, retry=True,
    ), FORM_PAGE_HEADERS)


async def signin_email_route(request: Request) -> Response:
    """POST /signin/email: an address, taken on to GET /signin/go."""
    door = _door_of_pages()
    step = await _form_step(request, door)
    if isinstance(step, Response):
        return step
    cookie, fields = step
    address = _single(fields, "address")
    refused = _address_refused(request, door, cookie, address)
    if refused is not None:
        return refused
    assert address is not None
    return _entered(request, door, cookie, ADDRESS, address)


def _code_refused(
    request: Request, door: OAuthDoor, cookie: SignInCookie, code: str | None,
) -> Response | None:
    """The one rule of a code given to the sign-in, asked of the form
    (signin_code_route) and of the cookie (signin_go_route), as
    _address_refused is of an address: None -- six digits; else the form of
    the code with the word to try again, 400, and no wrong code counted."""
    if code is not None and _CODE.fullmatch(code):
        return None
    return _code_page(request, door, cookie, 400)


async def signin_code_route(request: Request) -> Response:
    """POST /signin/email/code: six digits, taken on to GET /signin/go."""
    door = _door_of_pages()
    step = await _form_step(request, door)
    if isinstance(step, Response):
        return step
    cookie, fields = step
    code = _single(fields, "code")
    if not cookie.attempt:
        return _again(door, _language(request), 400)
    refused = _code_refused(request, door, cookie, code)
    if refused is not None:
        return refused
    assert code is not None
    return _entered(request, door, cookie, CODE, code)


async def signin_go_route(request: Request) -> Response:
    """GET /signin/go: what the form left in the cookie, taken once -- the
    letter of a code sent to the address, or the code checked. Nothing left
    to take -- the page opened again -- is the form of the code, and no
    second letter. An address of another site that leads here does nothing
    the person did not ask: it cannot write the cookie. The browser's owner
    can, so what it holds is held to the form's rule again
    (_address_refused, _code_refused), and what is refused leaves the
    cookie."""
    door = _door_of_pages()
    held = _held(request, door)
    if held is not None:
        return held
    cookie = SignInCookie.read(request.cookies.get(SIGNIN_COOKIE))
    if cookie is None or await live_request(cookie.request) is None:
        return _again(door, _language(request))
    entered = cookie.entered()
    cookie = replace(cookie, given="")
    if entered is None:
        if not cookie.attempt:
            return _again(door, _language(request))
        return _code_page(request, door, cookie, 200)
    kind, value = entered
    if kind == ADDRESS:
        refused = _address_refused(request, door, cookie, value)
        if refused is not None:
            _cookie(refused, SIGNIN_COOKIE, cookie.value(), SIGNIN_COOKIE_SECONDS)
            return refused
        return await _letter_sent(request, door, cookie, value)
    if not cookie.attempt:
        return _again(door, _language(request))
    refused = _code_refused(request, door, cookie, value)
    if refused is not None:
        return refused
    return await _code_checked(request, door, cookie, value)


def _code_page(
    request: Request, door: OAuthDoor, cookie: SignInCookie, status: int,
) -> Response:
    """The form of the code -- 400: after a wrong one --, the cookie as it
    is now."""
    language = _language(request)
    answer = _drawn(door, language, status, code_content(
        door, language, cookie.form, retry=status == 400,
    ), FORM_PAGE_HEADERS)
    _cookie(answer, SIGNIN_COOKIE, cookie.value(), SIGNIN_COOKIE_SECONDS)
    return answer


async def _letter_sent(
    request: Request, door: OAuthDoor, cookie: SignInCookie, address: str,
) -> Response:
    """A code sent to the address (_address_refused passed it), its letter
    a job of the worker's; the form of the code."""
    started = await start_code_with_letter(
        surface=Surface.DOOR, purpose=Purpose.SIGN_IN, address=address,
        client_ip=_client_ip(request), language=_language(request),
    )
    if isinstance(started, RateLimited):
        answer = _too_many(request, door, started.retry_after)
        _cookie(answer, SIGNIN_COOKIE, cookie.value(), SIGNIN_COOKIE_SECONDS)
        return answer
    return _code_page(
        request, door, replace(cookie, attempt=started.attempt), 200,
    )


async def _code_checked(
    request: Request, door: OAuthDoor, cookie: SignInCookie, code: str,
) -> Response:
    """The code checked as comms-app checks it."""
    outcome = await check_code(cookie.attempt, code, surface=Surface.DOOR)
    if isinstance(outcome, CodeWrong):
        return _code_page(request, door, cookie, 400)
    if isinstance(outcome, CodeRefused) or outcome.purpose is not Purpose.SIGN_IN:
        reason = outcome.value if isinstance(outcome, CodeRefused) else "purpose"
        logger.info("oauth_signin_refused", provider="email", reason=reason)
        return _again(door, _language(request))
    assert isinstance(outcome, CodeAccepted)
    found = await person_by_email(outcome.subject)
    return await _signed_in(request, door, cookie, found, "email")


# ---------------------------------------------------------------------------
# the consent (O-7, the header; app/oauth/consent.py)
# ---------------------------------------------------------------------------


def _client_name(client: Client | NotAClient, client_id: str) -> str:
    """What a page calls the client: its document's name, else its host."""
    name = client.client_name if isinstance(client, Client) else None
    return name or urlsplit(client_id).hostname or ""


async def consent_route(request: Request) -> Response:
    """GET /consent: the client and the rights to grant, or a page. It takes
    the cookie of the sign-in it came of."""
    door = _door_of_pages()
    held = _held(request, door)
    if held is not None:
        return held
    token = request.cookies.get(SESSION_COOKIE)
    live = await live_session(token)
    request_asked = None if live is None else await asked(live.request_key_hash)
    if live is None or request_asked is None:
        return _again(door, _language(request) if live is None else live.language)
    assert token is not None
    rights = await person_rights(live.recipient_id, door)
    if rights is None:
        return _drawn(
            door, live.language, 403,
            text_content(door, live.language, "not_in_product"),
        )
    client = await client_of(
        request_asked.client_id, settings.oauth_client_hosts.split(","),
    )
    if client in NOT_REACHED:
        return _again(door, live.language, 502)
    if not isinstance(client, Client):
        return _drawn(
            door, live.language, 400,
            error_content(door, live.language, "invalid_client", ""),
        )
    granted = to_grant(request_asked.scopes, rights)
    answer = _drawn(door, live.language, 200 if granted else 403, consent_content(
        door, live.language, form_token(token),
        client=_client_name(client, client.client_id),
        logo=client.logo_uri, rights=granted,
    ), CONSENT_PAGE_HEADERS)
    # The sign-in is behind: its cookie goes -- its own, not that of
    # another sign-in begun since in this browser.
    signin = SignInCookie.read(request.cookies.get(SIGNIN_COOKIE))
    if signin is not None and fingerprint(signin.request) == live.request_key_hash:
        _no_cookie(answer, SIGNIN_COOKIE)
    return answer


async def _decision(
    request: Request, door: OAuthDoor, fields: list[tuple[str, str]] | None,
) -> tuple[LiveSession, str, list[str]] | Response:
    """The decision `fields` carry -- of the form, or of the address the
    page between gave --: the session alive, the decision, the rights
    shown. Fields that are no decision are 400; so is one whose token is
    not the cookie's. The session gone, it is over (_again) -- and so with no
    cookie at all: the answer that decided takes it away."""
    decision = None if fields is None else _single(fields, DECISION_FIELD)
    if fields is None or decision not in (ALLOW, DENY):
        return _again(door, _language(request), 400)
    token = request.cookies.get(SESSION_COOKIE)
    if not token:
        return _again(door, _language(request))
    if not holds_form(token, _single(fields, FORM_FIELD)):
        return _again(door, _language(request), 400)
    live = await live_session(token)
    if live is None:
        return _again(door, _language(request))
    return live, decision, [value for key, value in fields if key == RIGHT_FIELD]


async def consent_decided_route(request: Request) -> Response:
    """POST /consent: the form of the consent, answered by the page that
    sends the browser to the decision (the header); nothing is decided
    here, so a second press is answered alike."""
    door = _door_of_pages()
    held = _held(request, door)
    if held is not None:
        return held
    rights = len(door.grants.scopes)
    fields = await _form_fields(
        request, max_bytes=_CONSENT_FIXED_BYTES + rights * _CONSENT_RIGHT_BYTES,
        max_fields=rights + 2,
    )
    step = await _decision(request, door, fields)
    if isinstance(step, Response):
        return step
    live, decision, shown = step
    request_asked = await asked(live.request_key_hash)
    if request_asked is None:
        return _again(door, live.language)
    client = await client_of(
        request_asked.client_id, settings.oauth_client_hosts.split(","),
    )
    # KNOWN CEILING: the rights shown travel in an address, which a proxy
    # before comms-auth bounds (nginx: 8 KB a line by default) -- some 40
    # rights of the longest names, hundreds of plain ones.
    address = f"{CONSENT_GO_PATH}?" + urlencode([
        (FORM_FIELD, form_token(request.cookies[SESSION_COOKIE])),
        (DECISION_FIELD, decision), *[(RIGHT_FIELD, right) for right in shown],
    ])
    return _drawn(door, live.language, 200, way_content(
        door, live.language, heading="consent_heading", address=address,
        client=_client_name(client, request_asked.client_id),
    ))


async def consent_go_route(request: Request) -> Response:
    """GET /consent/go: the decision, in one transaction -- the code or
    access_denied to the client. Its address is the page's between
    (consent_decided_route), held to the session's form token as the form
    is: a link of another site cannot make one."""
    door = _door_of_pages()
    held = _held(request, door)
    if held is not None:
        return held
    step = await _decision(
        request, door, list(request.query_params.multi_items()),
    )
    if isinstance(step, Response):
        return step
    live, decision, shown = step
    decided = await decide(live, allow=decision == ALLOW, shown=shown, door=door)
    if decided is None:
        logger.info("oauth_consent_refused", reason="request_taken")
        return _again(door, live.language)
    logger.info("oauth_consent_decided", granted=decided.granted)
    sent = _redirect(decided.location)
    _no_cookie(sent, SESSION_COOKIE)
    return sent


# ---------------------------------------------------------------------------
# the tokens (O-8, the header; app/oauth/tokens.py)
# ---------------------------------------------------------------------------

# The body of a form of /token or /revoke, at most: a client_id and a
# redirect_uri of 2048 characters each, a resource, a code and its
# verifier, percent-encoded.
_TOKEN_FORM_MAX_BYTES = 16384
_TOKEN_FORM_MAX_FIELDS = 12
# What a public client never sends: another way of its authentication.
_CLIENT_SECRETS = ("client_secret", "client_assertion", "client_assertion_type")
# Never kept by anyone between the client and comms (RFC 6749 section 5.1).
_NOT_KEPT = {"Cache-Control": "no-store", "Pragma": "no-cache"}


def _answer(status: int, body: Mapping[str, Any] | None, **headers: str) -> Response:
    if body is None:
        return Response(status_code=status, headers={**_NOT_KEPT, **headers})
    return JSONResponse(
        dict(body), status_code=status, headers={**_NOT_KEPT, **headers},
    )


def _refusal(error: str, status: int = 400) -> Response:
    return _answer(status, {"error": error})


async def _token_form(request: Request) -> dict[str, str] | Response:
    """The fields of a form of /token or /revoke, each once, and the client
    public -- else the refusal."""
    wait = TOKEN_LIMIT.call(_client_host(request), time.monotonic())
    if wait is not None:
        return _answer(
            429, {"error": "temporarily_unavailable"}, **{"Retry-After": str(wait)},
        )
    kind = request.headers.get("content-type", "").split(";")[0].strip()
    if kind != "application/x-www-form-urlencoded":
        return _refusal("invalid_request")
    body = await _body_within(request, _TOKEN_FORM_MAX_BYTES)
    if body is None:
        return _refusal("invalid_request")
    try:
        pairs = parse_qsl(
            body.decode("utf-8"), keep_blank_values=True,
            max_num_fields=_TOKEN_FORM_MAX_FIELDS,
        )
    except (UnicodeDecodeError, ValueError):
        return _refusal("invalid_request")
    fields = dict(pairs)
    if len(fields) != len(pairs):
        return _refusal("invalid_request")
    authorization = request.headers.get("authorization")
    if authorization is not None:
        return _answer(401, {"error": "invalid_client"}, **{
            "WWW-Authenticate": _challenge(authorization),
        })
    if any(name in fields for name in _CLIENT_SECRETS) or not fields.get("client_id"):
        return _refusal("invalid_client", 401)
    return fields


# A scheme of HTTP authentication (RFC 9110 section 11.1: a token).
_SCHEME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")


def _challenge(authorization: str) -> str:
    """The WWW-Authenticate of an invalid_client to a client that tried the
    Authorization header: the scheme it used (RFC 6749 section 5.2) --
    Basic when what it sent names none -- and comms' issuer as the realm."""
    scheme = authorization.split(" ", 1)[0]
    if not _SCHEME.fullmatch(scheme):
        scheme = "Basic"
    return f'{scheme} realm="{_issuer()}"'


def _issued(issued: Issued) -> Response:
    return _answer(200, {
        "access_token": issued.access_token, "token_type": "Bearer",
        "expires_in": int(ACCESS_TOKEN_LIFETIME.total_seconds()),
        "refresh_token": issued.refresh_token, "scope": " ".join(issued.scopes),
    })


async def token_route(request: Request) -> Response:
    """POST /token: a code exchanged, or a connection refreshed."""
    fields = await _token_form(request)
    if isinstance(fields, Response):
        return fields
    grant = fields.get("grant_type")
    door, issuer = _door(), _issuer()
    if grant == "authorization_code":
        code, verifier = fields.get("code"), fields.get("code_verifier")
        redirect_uri = fields.get("redirect_uri")
        if not code or not verifier or not redirect_uri:
            return _refusal("invalid_request")
        outcome = await exchange(
            code=code, verifier=verifier, client_id=fields["client_id"],
            redirect_uri=redirect_uri, resource=fields.get("resource"),
            door=door, issuer=issuer,
        )
    elif grant == "refresh_token":
        token = fields.get("refresh_token")
        if not token:
            return _refusal("invalid_request")
        scope = None if "scope" not in fields else fields["scope"].split(" ")
        if scope is not None and ("" in scope or len(set(scope)) != len(scope)):
            return _refusal(INVALID_SCOPE)
        outcome = await refresh(
            token=token, client_id=fields["client_id"], scope=scope,
            resource=fields.get("resource"), door=door, issuer=issuer,
            resource_url=settings.oauth_resource_url,
        )
    else:
        return _refusal("unsupported_grant_type" if grant else "invalid_request")
    if isinstance(outcome, Issued):
        logger.info("oauth_token_issued", grant=grant)
        return _issued(outcome)
    logger.info("oauth_token_refused", grant=grant, error=outcome.error)
    return _refusal(outcome.error)


async def revoke_route(request: Request) -> Response:
    """POST /revoke (RFC 7009): 200 whatever the token, once the form is
    good."""
    fields = await _token_form(request)
    if isinstance(fields, Response):
        return fields
    token = fields.get("token")
    if not token:
        return _refusal("invalid_request")
    await revoke(token=token, client_id=fields["client_id"])
    return _answer(200, None)


# Its addresses exist only with the option on (the header).
if settings.oauth_enabled == "true":
    app.add_api_route("/.well-known/jwks.json", jwks, methods=["GET"])
    app.add_api_route(
        "/.well-known/oauth-authorization-server", metadata, methods=["GET"],
    )
    app.add_api_route("/authorize", authorize_route, methods=["GET"])
    app.add_api_route("/signin", signin_route, methods=["GET"])
    app.add_api_route(CONSENT_PATH, consent_route, methods=["GET"])
    app.add_api_route(CONSENT_PATH, consent_decided_route, methods=["POST"])
    app.add_api_route(CONSENT_GO_PATH, consent_go_route, methods=["GET"])
    app.add_api_route("/token", token_route, methods=["POST"])
    app.add_api_route("/revoke", revoke_route, methods=["POST"])
    if settings.login_enabled == "true":
        app.add_api_route("/signin/telegram", signin_telegram_route, methods=["POST"])
        app.add_api_route(
            TELEGRAM_RETURN_PATH, signin_telegram_return_route, methods=["GET"],
        )
    if settings.login_email_enabled == "true":
        app.add_api_route("/signin/email", signin_email_route, methods=["POST"])
        app.add_api_route("/signin/email/code", signin_code_route, methods=["POST"])
        app.add_api_route(SIGNIN_GO_PATH, signin_go_route, methods=["GET"])
