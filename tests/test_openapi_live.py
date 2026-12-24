# =============================================================================
# COMMS Service -- openapi.json against the live application (R-E1)
# =============================================================================
# The file is the product's contract: what it admits for an input is what
# the route takes, and what it refuses is what the route refuses. Each
# probe below sends one value of one named input to the application the
# suite runs and asks both: does deploy/contract/openapi.json admit the
# value, does the route take it (no 422 naming the input). The two must
# agree -- a bound the code holds and the file does not name is a
# mismatch, and so is a bound the file names and the code does not hold.
#
# The inputs are the review's (4.6, 2.2) and those of the same kind:
#   1. `limit` of every listing, `window_minutes`, `locale` of the reads;
#   2. the Idempotency-Key header -- required, 1..200, not all whitespace;
#   3. the integer bounds of the bodies, written as integers, exactly;
#   4. `roles` of the PUT body -- count, each once, the form of a name;
#   5. a body that is not JSON -- 400 `bad_request`, as the file says;
# and "not all whitespace" of a message's body and a variant's body and
# job key, which the file says in words.
# =============================================================================

import json
import re
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.routing import APIRoute
from httpx import AsyncClient, Response
from pydantic import BaseModel, Field

from app.api.contract import BoundError, openapi_document
from app.core.constants import (
    HEALTH_WINDOW_MAX_MINUTES,
    MAX_IDEMPOTENCY_KEY_LEN,
    MAX_RECIPIENT_ROLES,
    PAGE_LIMIT_MAX,
)
from app.main import OPTION_ROUTERS, app

_FILE = Path(__file__).resolve().parents[1] / "deploy" / "contract" / "openapi.json"
DOCUMENT: dict[str, Any] = json.loads(_FILE.read_text(encoding="utf-8"))
SCHEMAS: dict[str, Any] = DOCUMENT["components"]["schemas"]

# How the file says "not all whitespace": in words, a field's description.
NOT_BLANK = "Not all whitespace"

_TYPES: dict[str, Any] = {
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "string": lambda v: isinstance(v, str),
    "array": lambda v: isinstance(v, list),
    "null": lambda v: v is None,
    "boolean": lambda v: isinstance(v, bool),
    "object": lambda v: isinstance(v, dict),
}


def admits(schema: dict[str, Any], value: Any) -> bool:
    """Whether the file's schema takes `value`: the keywords the file uses
    for the inputs below, and the words of NOT_BLANK."""
    if (
        isinstance(value, str)
        and NOT_BLANK in schema.get("description", "")
        and not value.strip()
    ):
        return False
    if "anyOf" in schema:
        return any(admits(option, value) for option in schema["anyOf"])
    kind = schema.get("type")
    if kind is not None and not _TYPES[kind](value):
        return False
    checks = (
        ("minimum", lambda b: value >= b),
        ("maximum", lambda b: value <= b),
        ("minLength", lambda b: len(value) >= b),
        ("maxLength", lambda b: len(value) <= b),
        ("pattern", lambda b: re.search(b, value) is not None),
        ("maxItems", lambda b: len(value) <= b),
        ("uniqueItems", lambda b: not b or len(set(value)) == len(value)),
        ("enum", lambda b: value in b),
    )
    if not all(check(schema[key]) for key, check in checks if key in schema):
        return False
    items = schema.get("items")
    return items is None or all(admits(items, item) for item in value)


def operation(method: str, path: str) -> dict[str, Any]:
    op: dict[str, Any] = DOCUMENT["paths"][path][method.lower()]
    return op


def parameter(method: str, path: str, name: str) -> dict[str, Any]:
    (found,) = [
        p for p in operation(method, path).get("parameters", [])
        if p["name"] == name
    ]
    return found


def parameter_admits(method: str, path: str, name: str, value: Any) -> bool:
    """Whether the file takes the parameter with `value`; None is absent."""
    spec = parameter(method, path, name)
    if value is None:
        return not spec.get("required", False)
    return admits(spec["schema"], value)


def field(model: str, name: str) -> dict[str, Any]:
    node: dict[str, Any] = SCHEMAS[model]["properties"][name]
    return node


def names(response: Response, where: str, name: str) -> bool:
    """Whether the answer is a 422 refusing the input `name` (in `where`:
    query, header, body)."""
    if response.status_code != 422:
        return False
    error = response.json()["error"]
    assert error["class"] == "validation", response.text
    fields = error.get("fields")
    if fields is not None:
        return any(f["loc"][:1] == [where] and name in f["loc"] for f in fields)
    return name in error["message"]


def agrees(file_takes: bool, response: Response, where: str, name: str) -> None:
    taken = not names(response, where, name)
    assert file_takes == taken, (
        f"{where} {name}: the file {'admits' if file_takes else 'refuses'}, "
        f"the route answers {response.status_code} {response.text[:300]}"
    )


@pytest.fixture(autouse=True)
def every_route() -> Any:
    """The suite's application with the routes of every option, as the file
    is made (scripts/openapi.py); taken back after."""
    routes = app.router.routes
    before = list(routes)
    present = {r.path for r in before if isinstance(r, APIRoute)}
    for _option, router in OPTION_ROUTERS:
        if not {r.path for r in router.routes if isinstance(r, APIRoute)} <= present:
            app.include_router(router)
    yield
    routes[:] = before


def _key() -> dict[str, str]:
    return {"Idempotency-Key": f"oa:{uuid4()}"}


def _url(path: str) -> str:
    return re.sub(r"\{[a-z_]+\}", lambda _: str(uuid4()), path)


# -----------------------------------------------------------------------------
# 1. limit, window_minutes, locale
# -----------------------------------------------------------------------------

# What each listing needs beside `limit` to be a request it can take.
_LISTING_QUERY: dict[str, dict[str, Any]] = {
    "/api/v1/notifications/by-key/deliveries": {"key": "oa"},
    "/api/v1/notifications/by-key/path": {"key": "oa"},
    "/api/v1/inbound": {},
    "/api/v1/notifications/changes": {},
    "/api/v1/oauth/connections": {"recipient_id": str(uuid4())},
    "/api/v1/recipients": {},
    "/api/v1/recipients/{recipient_id}/inbox": {},
    "/api/v1/threads": {"operator": str(uuid4())},
    "/api/v1/threads/{thread_id}/messages": {},
}
LISTINGS = sorted(_LISTING_QUERY)


class TestLimit:
    @pytest.mark.parametrize("path", LISTINGS)
    @pytest.mark.parametrize(
        "value", [0, 1, PAGE_LIMIT_MAX, PAGE_LIMIT_MAX + 1, 10**6, -1],
    )
    async def test_the_file_says_what_the_route_takes(
        self, bare_client: AsyncClient, path: str, value: int,
    ) -> None:
        response = await bare_client.get(
            _url(path), params={**_LISTING_QUERY[path], "limit": value},
        )
        agrees(
            parameter_admits("GET", path, "limit", value),
            response, "query", "limit",
        )


class TestWindowMinutes:
    PATH = "/api/v1/channels/health"

    @pytest.mark.parametrize(
        "value",
        [0, 1, HEALTH_WINDOW_MAX_MINUTES, HEALTH_WINDOW_MAX_MINUTES + 1, -1],
    )
    async def test_the_file_says_what_the_route_takes(
        self, bare_client: AsyncClient, value: int,
    ) -> None:
        response = await bare_client.get(
            self.PATH, params={"window_minutes": value},
        )
        agrees(
            parameter_admits("GET", self.PATH, "window_minutes", value),
            response, "query", "window_minutes",
        )


class TestLocaleOfTheReads:
    READS = {
        "/api/v1/threads": {"operator": str(uuid4()), "with_last_message": "true"},
        "/api/v1/threads/{thread_id}/messages": {},
    }

    @pytest.mark.parametrize("path", sorted(READS))
    @pytest.mark.parametrize(
        "value", ["en", "pt-BR", "a" * 8, "a" * 9, "a b", "é", ""],
    )
    async def test_the_file_says_what_the_route_takes(
        self, bare_client: AsyncClient, path: str, value: str,
    ) -> None:
        response = await bare_client.get(
            _url(path), params={**self.READS[path], "locale": value},
        )
        agrees(
            parameter_admits("GET", path, "locale", value),
            response, "query", "locale",
        )


# -----------------------------------------------------------------------------
# 2. the Idempotency-Key header
# -----------------------------------------------------------------------------

# Each keyed call with a body it can take; the thread and the message it
# names do not exist, so a taken request ends in 404, never in a row.
_KEYED: dict[str, dict[str, Any]] = {
    "/api/v1/threads": {
        "client": str(uuid4()), "operator_kind": "user",
        "operator_value": str(uuid4()), "kind": "dm",
    },
    "/api/v1/threads/{thread_id}/messages": {"sender": str(uuid4()), "body": "x"},
    "/api/v1/threads/{thread_id}/messages/{message_id}/variant-requests": {
        "locale": "en", "job_key": "oa",
    },
    "/api/v1/threads/{thread_id}/messages/{message_id}/variants": {
        "locale": "en", "job_key": "oa", "source_locale": "ru", "body": "x",
    },
}
KEYED = sorted(_KEYED)


class TestIdempotencyKey:
    @pytest.mark.parametrize("path", KEYED)
    @pytest.mark.parametrize(
        "value",
        [None, "", " ", "   ", "k", "k" * MAX_IDEMPOTENCY_KEY_LEN,
         "k" * (MAX_IDEMPOTENCY_KEY_LEN + 1)],
    )
    async def test_the_file_says_what_the_route_takes(
        self, bare_client: AsyncClient, path: str, value: str | None,
    ) -> None:
        headers = {} if value is None else {"Idempotency-Key": value}
        response = await bare_client.post(
            _url(path), json=_KEYED[path], headers=headers,
        )
        agrees(
            parameter_admits("POST", path, "Idempotency-Key", value),
            response, "header", "Idempotency-Key",
        )


# -----------------------------------------------------------------------------
# 3. the integer bounds of the bodies
# -----------------------------------------------------------------------------

_INT63 = 2**63
_INT31 = 2**31


def _snapshot(**fields: Any) -> dict[str, Any]:
    return {
        "version": 1, "telegram_id": None, "email": None, "locale": None,
        "timezone": None, "active": True, **fields,
    }


class TestIntegerBounds:
    @pytest.mark.parametrize(
        ("model", "name"),
        [
            ("RecipientSnapshot", "version"),
            ("RecipientSnapshot", "telegram_id"),
            ("RecipientDeletion", "version"),
            ("ThreadCreateIn", "priority"),
        ],
    )
    def test_written_as_integers(self, model: str, name: str) -> None:
        node = field(model, name)
        bounded = [node, *node.get("anyOf", [])]
        bounds = [
            option[key] for option in bounded
            for key in ("minimum", "maximum") if key in option
        ]
        assert bounds
        assert all(type(bound) is int for bound in bounds), bounds

    def test_one_no_model_of_comms_holds_stops_the_generator(self) -> None:
        """A bound past 2**53 whose model is no model of comms' code has
        no integer to be written back from: the file is not made."""

        class Elsewhere(BaseModel):
            n: int = Field(le=_INT63 - 1)

        probe = FastAPI()

        @probe.post("/probe")
        async def _probe(body: Elsewhere) -> None:
            return None

        with pytest.raises(BoundError, match="maximum"):
            openapi_document(probe)

    def test_one_below_2_53_is_written_whole(self) -> None:
        class Small(BaseModel):
            n: int = Field(ge=1, le=2**53 - 1)

        probe = FastAPI()

        @probe.post("/probe")
        async def _probe(body: Small) -> None:
            return None

        node = openapi_document(probe)["components"]["schemas"]["Small"]
        bounds = node["properties"]["n"]
        assert (bounds["minimum"], bounds["maximum"]) == (1, 2**53 - 1)
        assert type(bounds["minimum"]) is int
        assert type(bounds["maximum"]) is int

    @pytest.mark.parametrize("value", [0, 1, _INT63 - 1, _INT63])
    async def test_version_of_a_snapshot(
        self, bare_client: AsyncClient, value: int,
    ) -> None:
        response = await bare_client.put(
            _url("/api/v1/recipients/{recipient_id}"),
            json=_snapshot(version=value),
        )
        agrees(
            admits(field("RecipientSnapshot", "version"), value),
            response, "body", "version",
        )

    @pytest.mark.parametrize(
        "value", [-_INT63 - 1, -_INT63, _INT63 - 1, _INT63],
    )
    async def test_telegram_id_of_a_snapshot(
        self, bare_client: AsyncClient, value: int,
    ) -> None:
        response = await bare_client.put(
            _url("/api/v1/recipients/{recipient_id}"),
            json=_snapshot(telegram_id=value),
        )
        agrees(
            admits(field("RecipientSnapshot", "telegram_id"), value),
            response, "body", "telegram_id",
        )

    @pytest.mark.parametrize("value", [0, 1, _INT63 - 1, _INT63])
    async def test_version_of_a_deletion(
        self, bare_client: AsyncClient, value: int,
    ) -> None:
        response = await bare_client.request(
            "DELETE", _url("/api/v1/recipients/{recipient_id}"),
            json={"version": value},
        )
        agrees(
            admits(field("RecipientDeletion", "version"), value),
            response, "body", "version",
        )

    @pytest.mark.parametrize(
        "value", [-_INT31 - 1, -_INT31, _INT31 - 1, _INT31],
    )
    async def test_priority_of_a_thread(
        self, bare_client: AsyncClient, value: int,
    ) -> None:
        response = await bare_client.post(
            "/api/v1/threads",
            json={**_KEYED["/api/v1/threads"], "priority": value},
            headers=_key(),
        )
        agrees(
            admits(field("ThreadCreateIn", "priority"), value),
            response, "body", "priority",
        )


# -----------------------------------------------------------------------------
# 4. roles of the PUT body
# -----------------------------------------------------------------------------


class TestRoles:
    @pytest.mark.parametrize(
        "value",
        [
            [],
            [f"r{i}" for i in range(MAX_RECIPIENT_ROLES)],
            [f"r{i}" for i in range(MAX_RECIPIENT_ROLES + 1)],
            ["a", "a"],
            ["A"],
            [""],
            ["x" * 64],
            ["x" * 65],
            ["client.read:all-1"],
        ],
    )
    async def test_the_file_says_what_the_route_takes(
        self, bare_client: AsyncClient, value: list[str],
    ) -> None:
        response = await bare_client.put(
            _url("/api/v1/recipients/{recipient_id}"),
            json=_snapshot(roles=value),
        )
        agrees(
            admits(field("RecipientSnapshot", "roles"), value),
            response, "body", "roles",
        )


# -----------------------------------------------------------------------------
# 5. a body that is not JSON
# -----------------------------------------------------------------------------


def _statuses_of(error_class: str) -> set[int]:
    """The statuses the file's refusal table gives a class."""
    table = DOCUMENT["components"]["responses"]["Refusal"]["description"]
    found: set[int] = set()
    for line in table.splitlines():
        match = re.match(r"- ([0-9, ]+): (.*)$", line)
        if match and f"`{error_class}`" in match.group(2).split(" -- ")[0]:
            found |= {int(s) for s in match.group(1).split(",")}
    return found


class TestBodyNotJson:
    @pytest.mark.parametrize(
        ("method", "path"),
        [
            ("PUT", "/api/v1/recipients/{recipient_id}"),
            ("POST", "/api/v1/threads"),
            ("POST", "/api/v1/threads/{thread_id}/messages"),
        ],
    )
    @pytest.mark.parametrize("body", [b"{", b"{bad", b'{"version": 1,}', b"nul"])
    async def test_is_the_files_bad_request(
        self, bare_client: AsyncClient, method: str, path: str, body: bytes,
    ) -> None:
        response = await bare_client.request(
            method, _url(path), content=body,
            headers={"Content-Type": "application/json", **_key()},
        )
        assert response.status_code in _statuses_of("bad_request"), response.text
        assert response.status_code == 400
        error = response.json()["error"]
        assert error["class"] == "bad_request"
        assert "fields" not in error


# -----------------------------------------------------------------------------
# Not all whitespace: said in words, held by the route
# -----------------------------------------------------------------------------


class TestNotAllWhitespace:
    CASES = [
        ("MessageIn", "body", "/api/v1/threads/{thread_id}/messages"),
        (
            "VariantIn", "body",
            "/api/v1/threads/{thread_id}/messages/{message_id}/variants",
        ),
        (
            "VariantIn", "job_key",
            "/api/v1/threads/{thread_id}/messages/{message_id}/variants",
        ),
        (
            "VariantRequestIn", "job_key",
            "/api/v1/threads/{thread_id}/messages/{message_id}/variant-requests",
        ),
    ]

    @pytest.mark.parametrize(("model", "name", "path"), CASES)
    @pytest.mark.parametrize("value", ["   ", "\t", "x", " x "])
    async def test_the_file_says_what_the_route_takes(
        self, bare_client: AsyncClient, model: str, name: str, path: str,
        value: str,
    ) -> None:
        response = await bare_client.post(
            _url(path), json={**_KEYED[path], name: value}, headers=_key(),
        )
        agrees(admits(field(model, name), value), response, "body", name)
