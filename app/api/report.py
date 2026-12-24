# =============================================================================
# COMMS Service -- what comms shows the deploy machine (protocol 9, W3-1)
# =============================================================================
#
# GET /health -- always 200, the document of protocol 9.1, from a healthy
#   and from a degraded comms alike: the machine reads it after `up`
#   (its conformance of the stack, and `seams_verify`); `status` is `ok`
#   only when every check is.
# GET /ready  -- 200 {status: ready, failing: []} when every check is ok,
#   else 503 {status: not_ready, failing: [names]} (protocol 9.2). The
#   compose healthcheck of comms-app reads it.
# Both are open: the machine and docker hold no token
# (app/api/service_auth.py OPEN_PATHS). The contract is the machine's
# (protocol 9.1, 9.2, 9.5): tests/fixtures/health.json is the form CI hands
# to its own check (scripts/check_primer_yaml.py). No product reads them.
#
# THE MODEL is primer-blank's primer_report/health.py (754f856), written
# here rather than taken: it is a directory of that repository, not a
# package; a git dependency carries no hash, and comms installs every
# package --require-hashes; and it brings a request id and a log
# formatter of its own, where comms has its own (W3-2). What holds the
# form to the machine's is one file, tests/fixtures/health.json: the suite
# holds a live answer to it by key and type (tests/test_report.py), and
# CI hands it to the machine's own check_health and _seams
# (scripts/check_primer_yaml.py, job `machine`).
#
# THE RULES OF THE MODEL, on comms:
#   - every request measures anew; the checks run AT ONCE, each under
#     CHECK_TIMEOUT_S, and one that raises or does not answer in time is
#     `error` while the others are still measured (protocol 9.5);
#   - `checks` hold what comms does not work without: the database and
#     Redis. The database check IS the read of its revision -- one query,
#     whose answer is also `alembic_head`; no revision read, `db: error`;
#     a revision that is not the code's head (app/core/schema.py, W6-2b)
#     is `db: error` too, its `alembic_head` the database's still -- the
#     machine's `migrate` compares that with the image's head;
#   - the last revision read is kept between requests: a database that
#     falls after it was measured reports `db: error` with that revision;
#     before the first read `alembic_head` is null;
#   - a check that turns to `error` is logged once (`health_check_failed`:
#     the check, and the class and place of what stopped it -- a database
#     error's SQLSTATE too, never a text; a foreign schema, the database's
#     revision and the code's head), and again only after it was `ok` in
#     between;
#   - `details` is built from memory on every /health; one that is not a
#     JSON object or is over DETAILS_LIMIT bytes is left out of the answer
#     and named in the log (`health_details_refused`).
#   - `warnings` (protocol 1.19) are lines for the server's administrator:
#     what comms does not do as the owner of the instance meant while it
#     works -- at most WARNINGS_MOST of WARNING_LONGEST characters, no
#     control character. They touch neither `status` nor `checks` nor
#     /ready. Nothing to say -- no key: the answer is the one without them.
#     Read beside the checks, under the same timeout; lines not read, or
#     not in their form, are left out and logged once per turn
#     (`health_warnings_refused`).
#
# KNOWN CEILING (`warnings` and an old machine):
#   1. Mechanics: a machine older than v0.1.30 takes the key for a field
#      too many (health-field, extra): the rollout of an instance is red
#      while there is a line to say -- only with telegram_inbound on.
#   2. Status: acknowledged by design (the dispatcher, 24.12): primer.yaml
#      does not raise its machine, which would close 4.7 to instances that
#      receive nothing.
#   3. Promotion trigger: a red `seams_verify` or conformance naming
#      `warnings` on a box with telegram_inbound on.
#   4. Agreed fix: the box's machine updated to v0.1.30 or newer.
#   5. Rejected: the line under `details` -- the Panel does not show it.
# Which callables measure what is app/main.py's: the redis client is the
# transport's (app/transport/connection.py), a rank this package does not
# import (app/__init__.py).
# =============================================================================

import asyncio
import json
import os
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Annotated, Literal

import structlog
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StringConstraints,
    TypeAdapter,
    ValidationError,
    field_validator,
)

from app.core.config import settings
from app.core.constants import MAX_REQUEST_BODY_BYTES
from app.core.logging import RELEASE_VARIABLE
from app.core.sanitize import db_error_summary, pipeline_error_of
from app.core.schema import ForeignSchemaError

logger = structlog.get_logger()

CheckState = Literal["ok", "error"]

SERVICE = "comms"
"""The stack's name: `name` of primer.yaml, which the machine compares
`service` with (tests/test_report.py holds the two)."""

EDITION = "core"
"""A service has no editions in contract 3 -- its passport chooses none and
the machine passes no PRIMER_EDITION to a service -- and protocol 9.1 asks
for a non-empty one: comms has the one edition, as primer-blank names it."""

MODULES: tuple[str, ...] = ()
"""The modules of that edition: none. The channels a deploy has are in
`details` (its channel map)."""

PROVIDES: tuple[str, ...] = (
    "COMMS_API_URL",
    "COMMS_SERVICE_TOKEN",
    "COMMS_EVENTS_ADDRESS",
    "COMMS_EVENTS_PASSWORD",
    "TELEGRAM_BOT_URL",
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_BOT_ID",
)
"""`provides` of primer.yaml, in its order: what the machine checks every
seam of the product from comms against (`seams_verify`). The runtime image
does not carry primer.yaml; tests/test_report.py holds the two equal."""

REQUIRES: tuple[str, ...] = (
    "PRODUCT_STORAGE_ADDRESS",
    "OAUTH_ISSUER",
    "OAUTH_RESOURCE_URL",
    "INBOUND_STORAGE_ADDRESS",
)
"""`requires` of primer.yaml: the seams comms takes from the product -- the
product's storage (W4-2), under `when: llm` (S-1), and comms' public address
and the address of the product's MCP, under `when: oauth` (O-1), and the
product's storage again, for the files people send the bot, under
`when: telegram_inbound` (TI-1).
`requires_satisfied` is _requires_satisfied below; tests/test_report.py
holds this list to the file."""

MIB = 1024 * 1024
MAX_UPLOAD_MB = MAX_REQUEST_BODY_BYTES // MIB
"""The largest body comms takes, in the unit of `limits` (MiB, protocol
9.1): MAX_REQUEST_BODY_BYTES is a whole number of them (tests/test_report.py)."""

DB = "db"
REDIS = "redis"

CHECK_TIMEOUT_S = 2.0
"""How long one check may take before it is `error` (protocol 9.5: 1--2 s)."""

DETAILS_LIMIT = 8192
"""The most `details` may take: bytes of its compact JSON in UTF-8 -- the
measure the deploy machine checks it with (protocol 9.1)."""

COMMIT_VARIABLE = "PRIMER_COMMIT"
"""The commit the image was built from (W1-1), the `commit` of /health."""

_DETAILS: TypeAdapter[dict[str, JsonValue]] = TypeAdapter(dict[str, JsonValue])

WARNINGS = "warnings"
WARNINGS_MOST = 10
WARNING_LONGEST = 300
"""The form of `warnings`, the machine's (protocol 1.19)."""
_CONTROL = "\x00-\x1f\x7f"
WarningLines = Annotated[
    list[Annotated[
        str,
        StringConstraints(
            min_length=1,
            max_length=WARNING_LONGEST,
            pattern=f"^[^{_CONTROL}]*[^\\s{_CONTROL}][^{_CONTROL}]*$",
        ),
    ]],
    Field(max_length=WARNINGS_MOST),
]
_WARNINGS: TypeAdapter[list[str]] = TypeAdapter(WarningLines)


def free_size(value: JsonValue) -> int:
    """The bytes of `value` as compact JSON in UTF-8."""
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return len(text.encode("utf-8"))


def commit_from_environment() -> str:
    """PRIMER_COMMIT, or the API refuses to start naming it (app/main.py
    lifespan) -- the form of app/core/logging.py release_from_environment:
    /health names the commit, and a default would say something false.
    Empty is absent."""
    commit = os.environ.get(COMMIT_VARIABLE, "")
    if not commit:
        raise SystemExit(
            f"comms: startup refused -- {COMMIT_VARIABLE} is not set: /health "
            f"names the commit (protocol 9.1). The image carries it from its "
            f"build argument (Dockerfile); a process started outside the "
            f"image sets it itself."
        )
    return commit


class _Closed(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Seams(_Closed):
    """What comms provides to others and whether its requires are met."""

    provides: list[str]
    requires_satisfied: bool


class Limits(_Closed):
    """Limits of the live application the machine compares host knobs with."""

    max_upload_mb: int = Field(ge=0)


class Health(_Closed):
    """The /health document of protocol 9.1; `details` and `warnings` are
    optional (an answer without one leaves its key out)."""

    service: str = Field(min_length=1)
    release: str = Field(min_length=1)
    commit: str = Field(min_length=1)
    alembic_head: str | None
    uptime_s: int = Field(ge=0, strict=True)
    status: Literal["ok", "degraded"]
    checks: dict[str, CheckState] = Field(min_length=1)
    seams: Seams
    limits: Limits
    edition: str = Field(min_length=1)
    modules: list[str]
    details: dict[str, JsonValue] = Field(default_factory=dict)
    warnings: WarningLines = Field(default_factory=list)

    @field_validator("details")
    @classmethod
    def _bounded(cls, value: dict[str, JsonValue]) -> dict[str, JsonValue]:
        size = free_size(value)
        if size > DETAILS_LIMIT:
            raise ValueError(f"details takes {size} bytes, over {DETAILS_LIMIT}")
        return value


class Ready(_Closed):
    """The /ready document: ready, or the names of the failing checks."""

    status: Literal["ready", "not_ready"]
    failing: list[str]


async def _within[T](call: Callable[[], Awaitable[T]]) -> T | Exception:
    """The result of `call`, or what stopped it -- a timeout is one."""
    try:
        return await asyncio.wait_for(call(), CHECK_TIMEOUT_S)
    except Exception as error:  # every failure of a check is its `error`
        return error


def _requires_satisfied() -> bool:
    """The seams of the options switched on are given (S-1, the machine's
    DM-122). The product's storage is the llm channel's: with the channel
    off it is not required, and the answer is true whatever the seam holds
    -- the machine's literal. With the channel on it is given and reads as
    an address: off the validated settings, where a malformed one refused
    startup -- so a seam that is written is one comms builds its body
    links on (Settings.body_link_prefix), and an empty one is not
    satisfied. The two seams of `oauth` (O-1) ask nothing here: off, they
    are not required; on, a start without either of them, or with one not
    an https address, is refused (app/core/modules.py) -- a comms that
    answers has them. The storage for the files people send the bot (TI-1)
    is as the llm channel's: asked for while the inbound is on, given when
    it is not empty."""
    llm = settings.llm_enabled != "true" or settings.body_link_prefix is not None
    inbound = (
        not settings.telegram_inbound_on or settings.inbound_storage_address != ""
    )
    return llm and inbound


def _seams() -> Seams:
    return Seams(
        provides=list(PROVIDES),
        requires_satisfied=_requires_satisfied(),
    )


class Report:
    """The two routes of protocol 9 over comms' checks.

    `db` reads the database's revision in one query and raises when there
    is none to read; `head` is the code's head, which that revision must
    be for `db` to be ok; `checks` are the other checks, each a coroutine
    answering True when its dependency answers. `details` builds the free
    object of /health from memory -- no database, no network; `warnings`
    reads the lines for the administrator. A check is a
    coroutine that can be cancelled: one that blocks the event loop is not
    held by the timeout.
    """

    def __init__(
        self,
        *,
        db: Callable[[], Awaitable[str]],
        head: Callable[[], str],
        checks: Mapping[str, Callable[[], Awaitable[bool]]],
        details: Callable[[], Mapping[str, JsonValue]],
        warnings: Callable[[], Awaitable[Sequence[str]]],
    ) -> None:
        if DB in checks:
            raise ValueError(f"{DB!r} is the revision's check, not another")
        self._db = db
        self._head = head
        self._checks = dict(checks)
        self._details = details
        self._warnings = warnings
        self._last_head: str | None = None
        self._failed: set[str] = set()
        self._started = time.monotonic()
        # A wrong fixed field fails the import, not every request.
        Health.model_validate(
            {
                **self._fixed(),
                "release": "-",
                "commit": "-",
                "alembic_head": None,
                "uptime_s": 0,
                "status": "ok",
                "checks": dict.fromkeys([DB, *self._checks], "ok"),
            }
        )
        self.router = APIRouter()
        self.router.add_api_route("/health", self.health, methods=["GET"])
        self.router.add_api_route("/ready", self.ready, methods=["GET"])

    @staticmethod
    def _fixed() -> dict[str, object]:
        return {
            "service": SERVICE,
            "edition": EDITION,
            "modules": list(MODULES),
            "limits": Limits(max_upload_mb=MAX_UPLOAD_MB),
            "seams": _seams(),
        }

    def reset_turns(self) -> None:
        """Forget which checks were `error` (tests): the next failure of
        each is a turn again, and logged."""
        self._failed.clear()

    async def _measure(self) -> dict[str, CheckState]:
        """Every check once, at the same time; the revision read is kept."""
        revision, *outcomes = await asyncio.gather(
            _within(self._db), *(_within(check) for check in self._checks.values())
        )
        results: dict[str, bool | Exception | None] = {}
        if isinstance(revision, str) and revision:
            self._last_head = revision
            head = self._head()
            results[DB] = (
                True if revision == head else ForeignSchemaError(revision, head)
            )
        else:
            results[DB] = revision if isinstance(revision, Exception) else None
        for name, outcome in zip(self._checks, outcomes, strict=True):
            results[name] = (
                outcome if isinstance(outcome, Exception) else outcome is True or None
            )
        return {name: self._state(name, outcome) for name, outcome in results.items()}

    def _state(self, name: str, outcome: bool | Exception | None) -> CheckState:
        """`ok` for True; anything else is `error`, logged on the turn."""
        if outcome is True:
            self._failed.discard(name)
            return "ok"
        if name not in self._failed:
            self._failed.add(name)
            schema = (
                {"schema": outcome.revision, "expects": outcome.head}
                if isinstance(outcome, ForeignSchemaError)
                else {}
            )
            logger.warning(
                "health_check_failed",
                check=name,
                error=(
                    (db_error_summary(outcome) or pipeline_error_of(outcome))
                    if isinstance(outcome, Exception)
                    else None
                ),
                **schema,
            )
        return "error"

    def _free(self) -> dict[str, JsonValue] | None:
        """`details` for this answer, or None when there is none to send."""
        try:
            built = self._details()
        except Exception as error:  # a failing builder leaves details out
            logger.warning(
                "health_details_refused", reason="error", error=pipeline_error_of(error)
            )
            return None
        try:
            value = _DETAILS.validate_python(built, strict=True)
            size = free_size(value)
        except (ValidationError, TypeError, ValueError, RecursionError):
            logger.warning("health_details_refused", reason="type")
            return None
        if size > DETAILS_LIMIT:
            logger.warning("health_details_refused", reason="size", size=size)
            return None
        return value

    async def _said(self) -> list[str]:
        """`warnings` for this answer; empty -- nothing to say, or nothing
        that can be said (logged on the turn)."""
        found = await _within(self._warnings)
        try:
            if isinstance(found, Exception):
                raise found
            lines = _WARNINGS.validate_python(list(found), strict=True)
        except Exception as error:  # never the answer's failure
            if WARNINGS not in self._failed:
                self._failed.add(WARNINGS)
                logger.warning(
                    "health_warnings_refused", error=pipeline_error_of(error)
                )
            return []
        self._failed.discard(WARNINGS)
        return lines

    async def health(self) -> JSONResponse:
        """The full document; 200 whatever the state."""
        checks, warnings = await asyncio.gather(self._measure(), self._said())
        document: dict[str, object] = {
            **self._fixed(),
            "release": os.environ.get(RELEASE_VARIABLE, ""),
            "commit": os.environ.get(COMMIT_VARIABLE, ""),
            "alembic_head": self._last_head,
            "uptime_s": int(time.monotonic() - self._started),
            "status": "ok" if all(s == "ok" for s in checks.values()) else "degraded",
            "checks": checks,
        }
        details = self._free()
        if details is not None:
            document["details"] = details
        if warnings:
            document[WARNINGS] = warnings
        body = Health.model_validate(document).model_dump(exclude_unset=True)
        return JSONResponse(body, status_code=200)

    async def ready(self) -> JSONResponse:
        """200 when every check passes, else 503 with the failing names."""
        checks = await self._measure()
        failing = sorted(name for name, state in checks.items() if state != "ok")
        body = Ready(status="not_ready" if failing else "ready", failing=failing)
        return JSONResponse(body.model_dump(), status_code=503 if failing else 200)
