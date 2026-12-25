# =============================================================================
# COMMS Service -- the sign-in by a code sent by e-mail: start and complete
# (the option `login_email`, A-4)
# =============================================================================
#
#   POST /api/v1/login/email/start
#   POST /api/v1/login/email/complete
#
# Included in the application ONLY with LOGIN_EMAIL_ENABLED true
# (app/main.py); off, both paths are unknown ones, 404 not_found, as in
# v4.0.1. A router of its own: the sign-in through Telegram is behind its
# own flag (app/api/login.py). Behind the service token like every
# /api/v1 route (app/api/service_auth.py). Neither route takes a session:
# the start and the check open their own and commit before they return
# (app/login/codes.py) -- no connection is held across the other.
#
# START. The body, refused as a 422 `validation` naming the field when it
# is not this -- nothing is kept of a refused start, nothing is corrected:
#   purpose     sign_in, verify, reset or link;
#   address     one address by the strict rule (R-1,
#               app/core/email_address.py): exactly one @, no whitespace,
#               nothing unprintable, none of < > ( ) " \ : , ; [ ], a
#               domain of labels none empty -- the letter goes to it as
#               entered --, at most MAX_EMAIL_LEN;
#   link_label  a link's, and only a link's: at most LINK_LABEL_MAX;
#   link_key    likewise, at most LINK_KEY_MAX;
#   client_ip   optional, an IP address (any spelling: the limit reads one);
#   language    optional, one of the instance's LANGUAGES.
# The refusal names the rule, never the value. The answer is 202 with the
# attempt and its term -- THE SAME for every address, a locked one too:
# the lock is silent (the letter not sent) and so is this route. A start
# over a limit is 429 `rate_limited` with Retry-After, whole seconds.
#
# COMPLETE takes {attempt, code}: the attempt in the form start gives (43
# characters of base64url, the pattern of app/api/login.py STATE_PATTERN),
# the code six digits -- a code of another form is a 422 `validation`
# and is not counted as a wrong one. The answer is the proven address
# (the subject in lower case, the address as it was entered, the purpose,
# a link's label) or a refusal of the class the contract names, with its
# class's status (app/api/errors.py ERROR_STATUS); code_wrong carries
# `attempts_left`.
#
# THE LOG. One line per outcome the product receives, written after its
# answer is built (R-6): `login_completed` or `login_refused`, the
# provider `email`, the class, the purpose -- never the attempt, the
# code, the address, the IP, the label or the language. A 202 of a start
# has no line, as Telegram's start: the line would be the same for a
# locked address. A refusal of the API's own -- validation, unauthorized,
# unavailable -- is answered and logged by the API's common paths.
# =============================================================================

import ipaddress
from typing import Any, Literal

import structlog
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictStr,
    ValidationInfo,
    field_validator,
)
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.api.contract import ContractRoute
from app.api.errors import ErrorClass, refusal
from app.api.login import STATE_PATTERN
from app.core.config import settings
from app.core.constants import MAX_EMAIL_LEN
from app.core.email_address import EmailFlaw, email_address
from app.core.languages import is_instance_language
from app.engine.login_letter import letter_ready, start_code_with_letter
from app.login.codes import (
    ADDRESS_STARTS,
    ADDRESS_WINDOW,
    CODE_DIGITS,
    CODE_KEEP,
    CODE_LIFETIME,
    IP_STARTS,
    IP_WINDOW,
    LINK_ADDRESSES,
    LINK_KEY_MAX,
    LINK_LABEL_MAX,
    LINK_WINDOW,
    LOCK_DEATHS,
    LOCK_SPAN,
    LOCK_TIME,
    MAX_WRONG_CODES,
    CodeAccepted,
    CodeRefused,
    CodeWrong,
    Purpose,
    RateLimited,
    check_code,
)
from app.login.models import Surface

logger = structlog.get_logger()

router = APIRouter(
    prefix="/api/v1/login/email", tags=["login"], route_class=ContractRoute,
)

PROVIDER_EMAIL = "email"
# The form of a code: the six digits a letter carries (app/login/codes.py
# CODE_DIGITS).
CODE_PATTERN = r"^[0-9]{6}$"


class EmailStartIn(BaseModel):
    """The body of a start."""

    model_config = ConfigDict(extra="forbid")

    purpose: Literal["sign_in", "verify", "reset", "link"]
    address: StrictStr = Field(min_length=1, max_length=MAX_EMAIL_LEN)
    # validate_default: the rule of a link's fields is asked when they
    # are absent too -- a link without them is refused naming them.
    link_label: StrictStr | None = Field(
        default=None, min_length=1, max_length=LINK_LABEL_MAX,
        validate_default=True,
    )
    link_key: StrictStr | None = Field(
        default=None, min_length=1, max_length=LINK_KEY_MAX,
        validate_default=True,
    )
    client_ip: StrictStr | None = None
    language: StrictStr | None = None

    @field_validator("address")
    @classmethod
    def _an_address_of_the_channel(cls, value: str) -> str:
        # The strict rule (R-1, app/core/email_address.py): the code goes
        # to this address and it is what is proved -- one address, read
        # alike by all.
        found = email_address(value)
        if isinstance(found, EmailFlaw):
            raise ValueError(f"must be one email address: {found.rule}")
        return value

    @field_validator("link_label", "link_key")
    @classmethod
    def _a_links_only(cls, value: str | None, info: ValidationInfo) -> str | None:
        purpose = info.data.get("purpose")
        if purpose is None:
            return value  # the purpose is refused on its own
        if purpose == Purpose.LINK and value is None:
            raise ValueError("is required for the purpose link")
        if purpose != Purpose.LINK and value is not None:
            raise ValueError("is taken for the purpose link only")
        return value

    @field_validator("client_ip")
    @classmethod
    def _an_ip(cls, value: str | None) -> str | None:
        if value is not None:
            try:
                ipaddress.ip_address(value)
            except ValueError:
                raise ValueError("must be an IP address") from None
        return value

    @field_validator("language")
    @classmethod
    def _a_language_of_the_instance(cls, value: str | None) -> str | None:
        if value is not None and not is_instance_language(
            value, settings.language_codes,
        ):
            raise ValueError("must be one of the instance's languages")
        return value


class EmailStarted(BaseModel):
    """A started sign-in -- the same answer for every address."""

    attempt: str = Field(
        description="The attempt, 43 characters of [A-Za-z0-9_-]: bind it to "
        "the browser's session (a cookie of yours, HttpOnly, Secure) and give "
        "it back to complete with the session's code only.",
    )
    expires_at: str = Field(
        description="When the attempt expires: ISO 8601 in UTC with +00:00.",
    )


class EmailAddress(BaseModel):
    """The address, as the product sent it."""

    address: str


class EmailCompleted(BaseModel):
    """The proven mailbox."""

    provider: Literal["email"]
    subject: str = Field(
        description="The address in lower case: compare it as a string.",
    )
    verified_at: str
    email: EmailAddress
    purpose: Purpose = Field(
        description="Check it against the step you are in: an attempt "
        "started as `verify` must not open a `reset`.",
    )
    link_label: str | None = Field(
        default=None, description="For the purpose `link` alone: absent else.",
    )


def _numbers() -> str:
    hours = int(ADDRESS_WINDOW.total_seconds() // 3600)
    ip_hours = int(IP_WINDOW.total_seconds() // 3600)
    link_hours = int(LINK_WINDOW.total_seconds() // 3600)
    return (
        f"A code is {CODE_DIGITS} digits; an attempt lives "
        f"{int(CODE_LIFETIME.total_seconds() // 60)} minutes and is kept "
        f"{int(CODE_KEEP.total_seconds() // 3600)} hours; the attempt closes "
        f"at the {MAX_WRONG_CODES}th wrong code. A start is limited -- "
        f"{ADDRESS_STARTS} of one address in {hours} h (every purpose "
        f"together), {IP_STARTS} of one client_ip in {ip_hours} h (an IPv6 "
        f"address by its /64), {LINK_ADDRESSES} distinct addresses of one "
        f"link_key in {link_hours} h. {LOCK_DEATHS} attempts of an address "
        f"closed by wrong codes within "
        f"{int(LOCK_SPAN.total_seconds() // 3600)} h lock it for "
        f"{int(LOCK_TIME.total_seconds() // 3600)} h -- SILENTLY: its start is "
        f"answered as any other, no letter goes, every code is a wrong one; "
        f"an attempt started under the lock does not count to it. One "
        f"mailbox is one address to the limits and the lock whatever its "
        f"spelling (case, Unicode forms, the domain's IDNA form); the subject "
        f"is the address in lower case. The starts and the lock of comms' "
        f"own sign-in page (the option `oauth`) are counted apart from "
        f"these. The limits are not silent: 429 with Retry-After."
    )


_PROVES = (
    "The sign-in by a code sent by e-mail, only with the option "
    "`login_email` on: comms proves that a person holds a mailbox -- whom "
    "to let in is the product's decision. The code goes by a job of comms' "
    "own of the type `login.email_code` that the product's profile "
    "declares, under the key `login.email_code:` + the SHA-256 of the "
    "attempt in lower-case hex: readable by key and in the changes feed, "
    "pushed by its push_on -- keep what it shows (a locked address has no "
    "job) from the person. "
)


@router.post(
    "/start",
    status_code=202,
    response_model=None,
    responses={
        202: {"model": EmailStarted, "description": "The attempt and its term."},
    },
    description=(
        _PROVES + "START sends the code to the address. The answer is THE "
        "SAME for every address, a locked one too. Send the browser's IP as "
        "client_ip on every start: without it there is no limit by IP. A "
        "field refused is 422 `validation`, naming it and never its value; "
        "nothing is kept of a refused start. 429 `rate_limited` with "
        "Retry-After, whole seconds: nothing was started. 404 `not_found`, "
        "as with the option off: the brand's texts give the letter no "
        "subject or body in the start's language (nor in the default) -- "
        "nothing was started. " + _numbers()
    ),
)
async def start(body: EmailStartIn) -> dict[str, Any] | JSONResponse:
    """Start a sign-in by a code for an address; the attempt and its term
    -- the same answer for every address."""
    if not letter_ready(body.language):
        # The letter has no text in this language (a set of texts without
        # it, app/engine/login_letter.py): as with the option off -- the
        # path unknown; nothing is started.
        raise StarletteHTTPException(status_code=404)
    started = await start_code_with_letter(
        surface=Surface.PRODUCT,
        purpose=Purpose(body.purpose),
        address=body.address,
        link_label=body.link_label,
        link_key=body.link_key,
        client_ip=body.client_ip,
        language=body.language,
    )
    if isinstance(started, RateLimited):
        answer = refusal(
            ErrorClass.RATE_LIMITED,
            "too many sign-ins started; begin again after Retry-After",
            headers={"Retry-After": str(started.retry_after)},
        )
        logger.info(
            "login_refused",
            provider=PROVIDER_EMAIL,
            error_class=ErrorClass.RATE_LIMITED.value,
            retry_after=started.retry_after,
        )
        return answer
    return EmailStarted(
        attempt=started.attempt, expires_at=started.expires_at.isoformat(),
    ).model_dump(mode="json")


class EmailCompleteIn(BaseModel):
    """The body of a complete."""

    model_config = ConfigDict(extra="forbid")

    attempt: StrictStr = Field(pattern=STATE_PATTERN)
    code: StrictStr = Field(pattern=CODE_PATTERN)


# The class of each refusal (its status is the class's, app/api/errors.py
# ERROR_STATUS) and its fixed message.
_REFUSALS: dict[CodeRefused, tuple[ErrorClass, str]] = {
    CodeRefused.UNKNOWN: (
        ErrorClass.LOGIN_UNKNOWN, "the sign-in is not known; begin it again",
    ),
    CodeRefused.EXPIRED: (
        ErrorClass.LOGIN_EXPIRED, "the sign-in has expired; begin it again",
    ),
    CodeRefused.REPLAYED: (
        ErrorClass.LOGIN_REPLAYED,
        "the sign-in was completed already; begin it again",
    ),
    CodeRefused.EXHAUSTED: (
        ErrorClass.CODE_EXHAUSTED,
        "too many wrong codes: the sign-in is closed; begin it again",
    ),
}
_CODE_WRONG = "the code is wrong; try again"


@router.post(
    "/complete",
    response_model=None,
    responses={200: {"model": EmailCompleted, "description": "The mailbox."}},
    description=(
        _PROVES + "COMPLETE checks the code of the session's attempt. A code "
        "of another form is 422 `validation` and is not counted. 422 "
        "`code_wrong` with `attempts_left`: let the person try again; 410 "
        "`code_exhausted`: closed; 404 `login_unknown`, 410 `login_expired`, "
        "409 `login_replayed`: begin again with start."
    ),
)
async def complete(body: EmailCompleteIn) -> JSONResponse:
    """Complete a sign-in: the proven address, or the refusal of the
    contract."""
    outcome = await check_code(
        body.attempt, body.code, surface=Surface.PRODUCT,
    )
    if isinstance(outcome, CodeWrong):
        answer = refusal(
            ErrorClass.CODE_WRONG, _CODE_WRONG, attempts_left=outcome.remaining,
        )
        logger.info(
            "login_refused",
            provider=PROVIDER_EMAIL,
            error_class=ErrorClass.CODE_WRONG.value,
            attempts_left=outcome.remaining,
        )
        return answer
    if isinstance(outcome, CodeRefused):
        error_class, message = _REFUSALS[outcome]
        answer = refusal(error_class, message)
        logger.info(
            "login_refused",
            provider=PROVIDER_EMAIL,
            error_class=error_class.value,
        )
        return answer
    return _accepted(outcome)


def _accepted(outcome: CodeAccepted) -> JSONResponse:
    """The proven address; encoded HERE, before the line that says the
    product got it (R-6)."""
    person: dict[str, Any] = {
        "provider": PROVIDER_EMAIL,
        "subject": outcome.subject,
        "verified_at": outcome.verified_at.isoformat(),
        "email": {"address": outcome.address},
        "purpose": outcome.purpose.value,
    }
    if outcome.purpose is Purpose.LINK:
        person["link_label"] = outcome.link_label
    # Through its model, the form the schema states (CT-2); link_label
    # stays absent but for a link.
    answer = JSONResponse(
        EmailCompleted.model_validate(person).model_dump(
            mode="json", exclude_unset=True,
        ),
    )
    logger.info(
        "login_completed",
        provider=PROVIDER_EMAIL,
        purpose=outcome.purpose.value,
    )
    return answer
