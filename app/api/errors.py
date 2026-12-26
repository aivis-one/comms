# =============================================================================
# COMMS Service -- API Error Mapping: ONE form of refusal (F1.4)
# =============================================================================
#
# Every error response of every route has ONE body (spec §10.10):
#
#     {"error": {"class": "<ErrorClass>", "message": "<text>",
#                "fields": [{"loc": [...], "message": "..."}]}}
#
# `class` is an enumeration a program reads -- like a delivery's failure
# class, never a text to parse. `fields` appears only on request
# validation, naming the offending inputs. The mapping:
#
#   ValidationError, request validation  -> 422  validation
#   the service token                     -> 401  unauthorized
#     (app/api/service_auth.py: answered through error_response by the
#     outermost middleware, before routing -- so before 404 / 405 too)
#   AuthorizationError                   -> 403  forbidden
#   NotFoundError, an unknown route      -> 404  not_found
#   a known route, another method        -> 405  method_not_allowed
#   ConflictError (by subclass)          -> 409  conflict | stale_snapshot
#                                                | recipient_deleted
#   CursorExpiredError                   -> 410  cursor_expired
#   a refused sign-in (app/api/login.py complete, answered there)
#                                        -> 404 login_unknown | 410
#                                           login_expired | 409
#                                           login_replayed | 422
#                                           provider_refused | 503
#                                           provider_unavailable | 502
#                                           id_token_invalid
#   any other 4xx of the framework       -> its status, bad_request
#     (today a 400: a body it cannot read as JSON) -- the caller's
#     request, never `internal` (API-2)
#   DBAPIError                           -> 500  internal
#   a TRANSIENT failure of the database  -> 503  unavailable
#     (is_transient_db_error: a deadlock, a lost or refused connection,
#     a restart, an overload), Retry-After: 1 -- and on a write the
#     outcome is unknown: the commit may have landed (TX-1)
#   LockHeldError                        -> 503  unavailable
#     (a lock not had in the brief wait for it: the forgetting,
#     app/forgetting.py), Retry-After: 1 -- nothing was written
#   anything else no handler takes       -> 500  internal
#     (UnhandledErrorMiddleware: the class and the place to the log,
#     nothing of the exception to the caller)
#
# Starlette's own HTTPException (the router's 404 / 405) is mapped here
# too, so no response leaves the service in the framework's default
# {"detail": ...} shape.
#
# The messages of the service exceptions are returned verbatim. That is
# safe because of WHERE they are written: every one is raised by our own
# code with a text built from the request's input and entity ids --
# never from settings, and never from a provider's or a driver's error
# (the cursor refusal quotes the decode error of the caller's own
# cursor). Channel failures never reach this module: they end in the
# delivery record, and the redaction of their text in the record and
# the logs (app/core/sanitize.py, sanitize_text) is unrelated to
# what this module returns. The database's messages are NOT safe, which
# is exactly why the internal handler does not pass its own through.
# =============================================================================

from enum import StrEnum
from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy.exc import DBAPIError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.database import is_transient_db_error
from app.core.exceptions import (
    AuthorizationError,
    ConflictError,
    CursorExpiredError,
    LockHeldError,
    NotFoundError,
    ValidationError,
    conflict_class,
)
from app.core.sanitize import pipeline_error_of, sanitized_traceback

logger = structlog.get_logger()

# What the caller is told when a database error reaches this level.
# FIXED TEXT, carrying nothing from the exception: a DBAPIError's
# string is the failed SQL plus its bound parameters -- table and
# column names, and whatever the caller sent us. /api is internal, but
# "internal" is a network fact, not a reason to hand a product our
# schema and its own payload back in an error body.
_DB_FAILURE_DETAIL = (
    "The service could not complete the request. "
    "The failure has been logged."
)


class ErrorClass(StrEnum):
    """The class of a refusal -- what a program branches on."""

    VALIDATION = "validation"
    UNAUTHORIZED = "unauthorized"
    FORBIDDEN = "forbidden"
    NOT_FOUND = "not_found"
    METHOD_NOT_ALLOWED = "method_not_allowed"
    CONFLICT = "conflict"
    STALE_SNAPSHOT = "stale_snapshot"
    RECIPIENT_DELETED = "recipient_deleted"
    # A changes cursor older than the retention period (P2-3).
    CURSOR_EXPIRED = "cursor_expired"
    INTERNAL = "internal"
    # A transient failure of the database (TX-1): repeat the request.
    UNAVAILABLE = "unavailable"
    # A 4xx the framework raised that no class above names (API-2): the
    # request could not be read; fix it, do not repeat it.
    BAD_REQUEST = "bad_request"
    # The sign-in (the option `login`, app/api/login.py complete): the
    # attempt's take, Telegram's answers, the id_token (L-3b).
    LOGIN_UNKNOWN = "login_unknown"
    LOGIN_EXPIRED = "login_expired"
    LOGIN_REPLAYED = "login_replayed"
    PROVIDER_REFUSED = "provider_refused"
    PROVIDER_UNAVAILABLE = "provider_unavailable"
    ID_TOKEN_INVALID = "id_token_invalid"
    # The sign-in by a code sent by e-mail (the option `login_email`,
    # app/api/login_email.py): a wrong code -- the error carries
    # `attempts_left` --, the fifth wrong one, a start over a limit
    # (with Retry-After) (A-4). login_unknown, login_expired and
    # login_replayed above are its too.
    CODE_WRONG = "code_wrong"
    CODE_EXHAUSTED = "code_exhausted"
    RATE_LIMITED = "rate_limited"


# What the caller is told on a TRANSIENT database failure (TX-1). Fixed
# text, like the internal one. On a write the outcome is UNKNOWN: a
# connection lost on the COMMIT itself may have taken the commit with it
# or not -- so the answer says to repeat with the same key, which every
# write is safe to repeat by (app/api/contract.py API_DESCRIPTION).
_UNAVAILABLE_DETAIL = (
    "The service could not complete the request now; its outcome is "
    "unknown. Repeat the same request -- with the same key, where the "
    "call takes one."
)
_RETRY_AFTER = {"Retry-After": "1"}


def unavailable_response() -> JSONResponse:
    """THE answer to a transient failure: 503, `unavailable`."""
    return refusal(
        ErrorClass.UNAVAILABLE, _UNAVAILABLE_DETAIL, headers=_RETRY_AFTER,
    )


# THE STATUS OF EVERY CLASS -- the one table: every refusal of comms is
# answered with its class's status from here (refusal below), and the
# contract's schema says it from here (app/api/contract.py). Not here:
# bad_request, whose status is the framework's refusal's own.
ERROR_STATUS: dict[ErrorClass, int] = {
    ErrorClass.VALIDATION: 422,
    ErrorClass.UNAUTHORIZED: 401,
    ErrorClass.FORBIDDEN: 403,
    ErrorClass.NOT_FOUND: 404,
    ErrorClass.METHOD_NOT_ALLOWED: 405,
    ErrorClass.CONFLICT: 409,
    ErrorClass.STALE_SNAPSHOT: 409,
    ErrorClass.RECIPIENT_DELETED: 409,
    ErrorClass.CURSOR_EXPIRED: 410,
    ErrorClass.INTERNAL: 500,
    ErrorClass.UNAVAILABLE: 503,
    ErrorClass.LOGIN_UNKNOWN: 404,
    ErrorClass.LOGIN_EXPIRED: 410,
    ErrorClass.LOGIN_REPLAYED: 409,
    ErrorClass.PROVIDER_REFUSED: 422,
    ErrorClass.PROVIDER_UNAVAILABLE: 503,
    ErrorClass.ID_TOKEN_INVALID: 502,
    ErrorClass.CODE_WRONG: 422,
    ErrorClass.CODE_EXHAUSTED: 410,
    ErrorClass.RATE_LIMITED: 429,
}
# The statuses of bad_request: a body that cannot be read as JSON, a
# body past the limit (app/api/body_limit.py).
BODY_NOT_JSON_STATUS = 400
BAD_REQUEST_STATUSES = (BODY_NOT_JSON_STATUS, 413)

# The framework's own refusals (the router's 401 / 403 / 404 / 405, a
# request's form): their class by their status.
_HTTP_CLASSES = {
    ERROR_STATUS[error_class]: error_class
    for error_class in (
        ErrorClass.UNAUTHORIZED,
        ErrorClass.FORBIDDEN,
        ErrorClass.NOT_FOUND,
        ErrorClass.METHOD_NOT_ALLOWED,
        ErrorClass.VALIDATION,
    )
}


class RefusalField(BaseModel):
    """An input a request's form refused."""

    loc: list[str | int] = Field(
        description="Where the input is: `body`, `query`, `path` or "
        "`header`, then its keys.",
    )
    message: str


class RefusalError(BaseModel):
    """The refusal."""

    error_class: ErrorClass = Field(
        alias="class", description="What a program branches on.",
    )
    message: str = Field(description="For a person; never parsed.")
    fields: list[RefusalField] | None = Field(
        default=None,
        description="Only on `validation` of the request's form: each "
        "input refused.",
    )
    attempts_left: int | None = Field(
        default=None,
        description="Only on `code_wrong`: the wrong codes the sign-in "
        "still takes.",
    )


class RefusalBody(BaseModel):
    """THE error body (the schema's Refusal)."""

    error: RefusalError


def refusal(
    error_class: ErrorClass,
    message: str,
    *,
    headers: dict[str, str] | None = None,
    attempts_left: int | None = None,
) -> JSONResponse:
    """The refusal of `error_class`, at its status (ERROR_STATUS)."""
    return error_response(
        ERROR_STATUS[error_class], error_class, message,
        headers=headers, attempts_left=attempts_left,
    )


def error_response(
    status_code: int,
    error_class: str,
    message: str,
    *,
    fields: list[dict[str, Any]] | None = None,
    headers: dict[str, str] | None = None,
    attempts_left: int | None = None,
) -> JSONResponse:
    """THE error body. Every handler below returns through here.
    `fields` -- validation's inputs; `attempts_left` -- code_wrong's
    count of wrong codes the attempt still takes (A-4), beside the class
    and never in `fields`."""
    error: dict[str, Any] = {"class": error_class, "message": message}
    if fields is not None:
        error["fields"] = fields
    if attempts_left is not None:
        error["attempts_left"] = attempts_left
    return JSONResponse(
        status_code=status_code, content={"error": error}, headers=headers,
    )


def _body_not_json(error: dict[str, Any]) -> bool:
    """The framework's refusal of a body it could not parse as JSON: at
    ("body", <offset>), never a field's."""
    if error.get("type") != "json_invalid":
        return False
    match tuple(error.get("loc", ())):
        case ("body", int()):
            return True
        case _:
            return False


def register_error_handlers(app: FastAPI) -> None:
    """Attach every refusal source to the one error body."""

    @app.exception_handler(NotFoundError)
    async def _not_found(request: Request, exc: NotFoundError) -> JSONResponse:
        return refusal(ErrorClass.NOT_FOUND, str(exc))

    @app.exception_handler(AuthorizationError)
    async def _forbidden(
        request: Request, exc: AuthorizationError
    ) -> JSONResponse:
        return refusal(ErrorClass.FORBIDDEN, str(exc))

    @app.exception_handler(ValidationError)
    async def _validation(
        request: Request, exc: ValidationError
    ) -> JSONResponse:
        return refusal(ErrorClass.VALIDATION, str(exc))

    @app.exception_handler(ConflictError)
    async def _conflict(request: Request, exc: ConflictError) -> JSONResponse:
        return refusal(ErrorClass(conflict_class(exc)), str(exc))

    @app.exception_handler(CursorExpiredError)
    async def _cursor_expired(
        request: Request, exc: CursorExpiredError
    ) -> JSONResponse:
        return refusal(ErrorClass.CURSOR_EXPIRED, str(exc))

    @app.exception_handler(LockHeldError)
    async def _lock_held(request: Request, exc: LockHeldError) -> JSONResponse:
        """Another transaction's moment, not our defect: a warning, and the
        answer that says to repeat."""
        logger.warning(
            "lock_held_at_api_edge",
            path=request.url.path,
            method=request.method,
            error=pipeline_error_of(exc),
        )
        return unavailable_response()

    @app.exception_handler(RequestValidationError)
    async def _request_validation(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        """The request did not match its model: name each input. A body
        that is not JSON has no input to name: the framework's refusal of
        the body as a whole is `bad_request`, as a body it cannot decode
        is."""
        if any(_body_not_json(err) for err in exc.errors()):
            return error_response(
                BODY_NOT_JSON_STATUS, ErrorClass.BAD_REQUEST,
                "the body is not JSON",
            )
        fields = [
            {"loc": list(err.get("loc", ())), "message": str(err.get("msg", ""))}
            for err in exc.errors()
        ]
        return error_response(
            ERROR_STATUS[ErrorClass.VALIDATION], ErrorClass.VALIDATION,
            "the request is invalid", fields=fields,
        )

    @app.exception_handler(StarletteHTTPException)
    async def _http(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        """The router's 404 / 405 -- and any
        other client status the framework raises (a 400 for a body it
        cannot read): `bad_request`, never `internal`, which says the
        failure is ours (API-2)."""
        error_class = _HTTP_CLASSES.get(exc.status_code)
        if error_class is None:
            error_class = (
                ErrorClass.BAD_REQUEST
                if 400 <= exc.status_code < 500
                else ErrorClass.INTERNAL
            )
        return error_response(
            exc.status_code, error_class, str(exc.detail),
            headers=getattr(exc, "headers", None),
        )

    @app.exception_handler(DBAPIError)
    async def _database_failure(
        request: Request, exc: DBAPIError
    ) -> JSONResponse:
        """A database error that reached the edge: 500, and loud.

        A TRANSIENT ONE IS A 503 (TX-1): the same request may succeed
        when repeated (is_transient_db_error) -- and on a write its
        outcome is unknown. Logged with its class and SQLSTATE, a warning:
        it is the database's moment, not our defect.

        A SAFETY NET, NOT A SUBSTITUTE FOR BOUNDS. Every input this
        release could name is bounded in its model, where an oversized
        value is a 422 the caller can act on. Whatever still arrives
        here is by definition something we did not foresee, so it is
        OUR defect, not the caller's -- which is why it is a 500 and
        not a 422: a 422 would send a product to fix input that may be
        perfectly correct.

        AND IT IS LOGGED WITH THE TRACEBACK. A net that swallows
        quietly is worse than no net: the response would be clean, the
        service would look healthy, and the defect would be invisible
        until someone happened to reproduce it. The traceback carries
        the original error -- SQL, parameters and all -- to the one place
        that is ours, while the body carries none of it. Redacted
        (sanitized_traceback): a driver error can print the connection
        URL, password included.
        """
        if is_transient_db_error(exc):
            logger.warning(
                "database_unavailable_at_api_edge",
                path=request.url.path,
                method=request.method,
                error=pipeline_error_of(exc),
                sqlstate=getattr(exc.orig, "pgcode", None),
            )
            return unavailable_response()
        logger.error(
            "database_error_at_api_edge",
            path=request.url.path,
            method=request.method,
            error_type=type(exc).__name__,
            exception=sanitized_traceback(exc),
        )
        return refusal(ErrorClass.INTERNAL, _DB_FAILURE_DETAIL)


    app.add_middleware(UnhandledErrorMiddleware)


class UnhandledErrorMiddleware:
    """Whatever no handler above takes still answers in the ONE form
    (TX-1). Before, a RuntimeError of a route -- or a connection refused
    when the session opened (a bare ConnectionRefusedError, which
    SQLAlchemy does not wrap) -- left the app and Starlette answered a
    plain-text 500 outside this body.

    A transient failure (is_transient_db_error: the connection refused or
    timed out, the pool's timeout) is a 503 `unavailable`; anything else
    a 500 `internal`. The log gets the class and the place
    (pipeline_error_of), never the exception's text -- it may quote what
    the route was given; the caller gets neither. An exception after the
    response has started cannot be answered any more, and is raised on.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = False

        async def tracked(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, receive, tracked)
        except Exception as exc:
            if started:
                raise
            transient = is_transient_db_error(exc)
            logger.error(
                "unhandled_error_at_api_edge",
                path=scope.get("path"),
                method=scope.get("method"),
                error=pipeline_error_of(exc),
                transient=transient,
            )
            response = (
                unavailable_response() if transient
                else refusal(ErrorClass.INTERNAL, _DB_FAILURE_DETAIL)
            )
            await response(scope, receive, send)
