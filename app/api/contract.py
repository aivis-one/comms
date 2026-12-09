# =============================================================================
# COMMS Service -- the API's schema for the product (CT-2)
# =============================================================================
#
# deploy/contract/openapi.json is the contract of comms' HTTP API with the
# product: every route of comms-app with every option on, its parameters,
# its bodies, its answers and its refusals. It is MADE, not written:
# scripts/openapi.py builds the application (app/main.py create_app) and
# calls openapi_document below; CI makes it again on every commit and is
# red when the file differs (`--check`).
#
# NOTHING OF IT COMES FROM A DOCSTRING OR A COMMENT -- the company's
# certification deletes both. The generator runs under `python -OO`
# (every __doc__ is None), so what the schema says is the code's: the
# routes, their models and the descriptions written for the product --
# `description=` of a route, `Field(description=)` of a field, and the
# texts of this module.
#
# What a route answers is its response_model, the very model the route's
# answer is validated against: the schema cannot say other keys than the
# route returns. A refusal is one form for every route (app/api/errors.py):
# its schema, the table of its classes and their statuses are said once,
# under `components`, and every route points at them as its `default`.
# =============================================================================

from collections.abc import Callable
from typing import Any

from fastapi import FastAPI
from fastapi.datastructures import DefaultPlaceholder
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute

from app.api.errors import BAD_REQUEST_STATUSES, ERROR_STATUS, RefusalBody
from app.api.request_id import REQUEST_ID_HEADER
from app.core.constants import MAX_REQUEST_BODY_BYTES
from app.core.logging import REQUEST_ID_FORM

API_TITLE = "COMMS Service"

API_DESCRIPTION = (
    "The internal API of comms, for the product's backend alone.\n\n"
    "EVERY ROUTE TAKES THE SERVICE TOKEN, `Authorization: Bearer "
    "<COMMS_SERVICE_TOKEN>` (the next token, COMMS_SERVICE_TOKEN_NEXT, is "
    "taken beside it while they are rotated). Without it: 401 "
    "`unauthorized`, before anything else of the request is read -- an "
    "unknown path or method included.\n\n"
    "WHAT COMMS TAKES ON TRUST. comms checks the token and nothing else: "
    "every actor a request names -- `participant`, `operator`, `client`, "
    "`sender`, `is_supervisor` -- is taken on faith. Deriving them from the "
    "signed-in user is the product's proxy's job: a proxy that forwards an "
    "actor from its client lets a user read or write someone else's "
    "conversation. comms enforces what a role in a thread allows, never who "
    "the caller is.\n\n"
    f"THE REQUEST ID. `{REQUEST_ID_HEADER}` names the request in every "
    "line comms logs for it and comes back on every answer, a refusal "
    f"included. One that is absent or not of the form `{REQUEST_ID_FORM.pattern}` "
    "is replaced by one comms mints (of several, the last is judged alone); "
    "it is never a reason to refuse.\n\n"
    "A WRITE IS ANSWERED AFTER ITS COMMIT: a 2xx means the row is there. A "
    "503 `unavailable` is a transient failure of comms' database, and on a "
    "write its outcome is unknown: repeat the same request after "
    "Retry-After. Every write is safe to repeat -- by its Idempotency-Key "
    "where the route takes one, by construction everywhere else (each "
    "route's description says how).\n\n"
    "ONE WAY TO PAGE. A listing takes `limit` and `cursor` (the previous "
    "page's next_cursor, opaque) and answers `items` and `next_cursor`. A "
    "limit out of its bounds or a cursor comms did not hand out -- of "
    "another listing included -- is 422 `validation`, never clamped.\n\n"
    f"A BODY is at most {MAX_REQUEST_BODY_BYTES} bytes: past it, 413 "
    "`bad_request`, before a byte past it is read. A query key given twice "
    "is refused, never read as its last value. A string comms cannot store "
    "(a NUL character, a lone surrogate) in a query or a body is 422 "
    "`validation`, naming the field and never its value. A boolean or an "
    "integer takes that JSON type only (`\"1\"` is no integer, `0` no "
    "boolean).\n\n"
    "EVERY REFUSAL IS ONE FORM -- components.responses.Refusal: a program "
    "branches on `error.class`, never on the message."
)

# The answer of every status a route does not name: the one refusal.
REFUSAL: dict[str, Any] = {
    "$ref": "#/components/responses/Refusal",
    "description": "A refusal (components.responses.Refusal).",
}



class ContractRoute(APIRoute):
    """The route of every router of the API: its answer is validated
    against its response_model -- the form the schema states -- and then
    rendered as it always was, by JSONResponse (json.dumps), not by
    pydantic's own JSON writer. The two differ where it matters to a
    reader of bytes: a float (5e-06 against 5e-6). The answers stay byte
    for byte what they were before the models (CT-2)."""

    def __init__(
        self,
        path: str,
        endpoint: Callable[..., Any],
        *,
        response_class: Any = JSONResponse,
        **kwargs: Any,
    ) -> None:
        if isinstance(response_class, DefaultPlaceholder):
            response_class = JSONResponse
        super().__init__(path, endpoint, response_class=response_class, **kwargs)


_SCHEMAS = "#/components/schemas/{model}"
_SECURITY_SCHEME = "service_token"


def _refusal_description() -> str:
    statuses: dict[int, list[str]] = {}
    for error_class, status in ERROR_STATUS.items():
        statuses.setdefault(status, []).append(f"`{error_class.value}`")
    rows = "\n".join(
        f"- {status}: {', '.join(classes)}"
        for status, classes in sorted(statuses.items())
    )
    bad_request = ", ".join(str(status) for status in BAD_REQUEST_STATUSES)
    return (
        "The one form of every refusal of every route: `error.class` is "
        "what a program branches on; `error.message` is for a person; "
        "`error.fields` -- only on `validation` of the request's form -- "
        "names each input; `error.attempts_left` -- only on `code_wrong`. "
        "The classes and their statuses:\n"
        f"{rows}\n"
        f"- {bad_request}: `bad_request` -- a request comms could not read "
        "(a body that is not JSON; a body past the limit): fix it, do not "
        "repeat it.\n"
        "A route says which of them it gives in its own description; any "
        "route may give 401, 413, 422 `validation`, 500 `internal` and 503 "
        "`unavailable`."
    )


def openapi_document(app: FastAPI) -> dict[str, Any]:
    """The schema of `app` for the product: FastAPI's, with the refusal,
    the service token and the request id said once under `components`."""
    document = get_openapi(
        title=app.title,
        version=app.version,
        openapi_version=app.openapi_version,
        description=app.description,
        routes=app.routes,
    )
    components = document.setdefault("components", {})
    schemas = components.setdefault("schemas", {})
    refusal = RefusalBody.model_json_schema(ref_template=_SCHEMAS)
    schemas.update(refusal.pop("$defs", {}))
    schemas["Refusal"] = refusal
    components["responses"] = {
        "Refusal": {
            "description": _refusal_description(),
            "headers": {
                REQUEST_ID_HEADER: {
                    "description": "The id of the request.",
                    "schema": {"type": "string"},
                },
                "Retry-After": {
                    "description": (
                        "Seconds to wait: on 503 `unavailable` and 429 "
                        "`rate_limited` only."
                    ),
                    "schema": {"type": "integer"},
                },
            },
            "content": {
                "application/json": {"schema": {"$ref": _SCHEMAS.format(
                    model="Refusal",
                )}},
            },
        },
    }
    components["securitySchemes"] = {
        _SECURITY_SCHEME: {
            "type": "http",
            "scheme": "bearer",
            "description": "COMMS_SERVICE_TOKEN (or COMMS_SERVICE_TOKEN_NEXT).",
        },
    }
    document["security"] = [{_SECURITY_SCHEME: []}]
    return document
