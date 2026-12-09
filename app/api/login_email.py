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
# a link's label) or a refusal of the class the contract names, with the
# status of its row (deploy/INTEGRATION.md, section 5); code_wrong
# carries `attempts_left`.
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

from app.api.errors import ErrorClass, error_response
from app.api.login import STATE_PATTERN
from app.core.config import settings
from app.core.constants import MAX_EMAIL_LEN
from app.core.email_address import EmailFlaw, email_address
from app.core.languages import is_instance_language
from app.engine.login_letter import start_code_with_letter
from app.login.codes import (
    LINK_KEY_MAX,
    LINK_LABEL_MAX,
    CodeAccepted,
    CodeRefused,
    CodeWrong,
    Purpose,
    RateLimited,
    check_code,
)

logger = structlog.get_logger()

router = APIRouter(prefix="/api/v1/login/email", tags=["login"])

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


@router.post("/start", status_code=202, response_model=None)
async def start(body: EmailStartIn) -> dict[str, Any] | JSONResponse:
    """Start a sign-in by a code for an address; the attempt and its term
    -- the same answer for every address."""
    started = await start_code_with_letter(
        purpose=Purpose(body.purpose),
        address=body.address,
        link_label=body.link_label,
        link_key=body.link_key,
        client_ip=body.client_ip,
        language=body.language,
    )
    if isinstance(started, RateLimited):
        answer = error_response(
            429, ErrorClass.RATE_LIMITED,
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
    return {
        "attempt": started.attempt,
        "expires_at": started.expires_at.isoformat(),
    }


class EmailCompleteIn(BaseModel):
    """The body of a complete."""

    model_config = ConfigDict(extra="forbid")

    attempt: StrictStr = Field(pattern=STATE_PATTERN)
    code: StrictStr = Field(pattern=CODE_PATTERN)


# The status of each refusal: its row of the contract's table
# (deploy/INTEGRATION.md, section 5), and its fixed message.
_REFUSALS: dict[CodeRefused, tuple[int, ErrorClass, str]] = {
    CodeRefused.UNKNOWN: (
        404, ErrorClass.LOGIN_UNKNOWN, "the sign-in is not known; begin it again",
    ),
    CodeRefused.EXPIRED: (
        410, ErrorClass.LOGIN_EXPIRED, "the sign-in has expired; begin it again",
    ),
    CodeRefused.REPLAYED: (
        409, ErrorClass.LOGIN_REPLAYED,
        "the sign-in was completed already; begin it again",
    ),
    CodeRefused.EXHAUSTED: (
        410, ErrorClass.CODE_EXHAUSTED,
        "too many wrong codes: the sign-in is closed; begin it again",
    ),
}
_CODE_WRONG = "the code is wrong; try again"


@router.post("/complete", response_model=None)
async def complete(body: EmailCompleteIn) -> JSONResponse:
    """Complete a sign-in: the proven address, or the refusal of the
    contract."""
    outcome = await check_code(body.attempt, body.code)
    if isinstance(outcome, CodeWrong):
        answer = error_response(
            422, ErrorClass.CODE_WRONG, _CODE_WRONG,
            attempts_left=outcome.remaining,
        )
        logger.info(
            "login_refused",
            provider=PROVIDER_EMAIL,
            error_class=ErrorClass.CODE_WRONG.value,
            attempts_left=outcome.remaining,
        )
        return answer
    if isinstance(outcome, CodeRefused):
        status, error_class, message = _REFUSALS[outcome]
        answer = error_response(status, error_class, message)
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
    answer = JSONResponse(person)
    logger.info(
        "login_completed",
        provider=PROVIDER_EMAIL,
        purpose=outcome.purpose.value,
    )
    return answer
