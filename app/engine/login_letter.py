# =============================================================================
# COMMS Service -- the letter of a sign-in by a code (A-3)
# =============================================================================
#
# A sign-in by a code (app/login/codes.py start_code) ends in a letter to
# the address it was started for: a job of the type LOGIN_LETTER_TYPE
# (app/core/constants.py), on the email channel, in the interactive lane,
# to the target "address" (app/engine/constants.py ADDRESS_TARGET) --
# no recipient row is made. The letter goes through the pipeline like any
# job: retries, the journal, the channel's health. Its texts are the
# product's: the profile's templates of the type (the start refuses a
# profile without them, app/profile/loader.py login_letter_problems).
#
# NO TEXT, NO LETTER (TX-1). A set of texts (TEMPLATES_TEXTS_DIR) is read
# tolerantly: one without the letter's subject or body in the default
# language starts all the same, an error in the log. The job's own title
# and body are empty, so such a letter would carry no code: a start whose
# language's chain (the language, then the default) finds no subject or
# body is refused before it starts (letter_ready, asked by both routes
# that start one) as with the option off -- the path unknown, 404
# (app/api/login_email.py, app/auth.py). Nothing is started, nothing
# kept.
#
# ONE TRANSACTION. The job is written by the start's hook (OnStarted),
# with the start's session, before its commit: the attempt and its
# letter are both kept or neither. A locked address runs no hook -- no
# job (app/login/codes.py). The lane is woken at that commit
# (app/engine/wake.py signal_lane). The database asks it too: a job of the
# type whose transaction ends without its row of login_letters, or with one
# of no address, is refused at the commit, whoever writes it (the trigger
# login_letter_there, migration 0068) -- the job is inserted first, its row
# points at it.
#
# WHAT THE JOB KEEPS, AND FOR HOW LONG.
#   notifications: the type, the target "address" with the address's
#     keyed fingerprint as its value -- never the address --, an empty
#     title and body (the texts are the templates'), action_data
#     {purpose, expires_minutes}, the attempt's term as expiry_at. Kept
#     as any job, until retention.
#   login_letters: the address as it was entered, the code MASKED with
#     the pepper and the job's id (app/login/codes.py mask_code), a
#     link's label, the language. The address, the code and the label
#     are cleared at the job's outcome (app/engine/service.py
#     forget_login_letter); unmasked only in memory, for an attempt to
#     send (app/engine/service.py _address_letter).
# The code is in no other row, no log, no repr.
#
# THE KEY. One job per attempt: the idempotency key is the type and the
# attempt's fingerprint -- the attempt is unique, so the key is never
# met twice; its fingerprint is of what the job is, the code not in it.
# =============================================================================

from datetime import UTC
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.constants import LOGIN_LETTER_TYPE
from app.engine.constants import ADDRESS_TARGET
from app.engine.models import LoginLetter
from app.engine.service import canonical_fingerprint, create_notification
from app.engine.template_engine import has_template
from app.engine.wake import signal_lane
from app.login.codes import (
    CODE_LIFETIME,
    CodeStarted,
    LetterOrder,
    Purpose,
    RateLimited,
    mask_code,
    start_code,
)
from app.login.models import Surface


async def enqueue_login_letter(session: AsyncSession, order: LetterOrder) -> None:
    """The start's hook: the job of the letter and its row, in the
    start's transaction (the header)."""
    fields: dict[str, Any] = {
        "type": LOGIN_LETTER_TYPE,
        "target_type": ADDRESS_TARGET,
        "target_value": order.address_key,
        "purpose": order.purpose.value,
        "expires_at": order.expires_at.astimezone(UTC).isoformat(),
    }
    notification = await create_notification(
        session,
        type=LOGIN_LETTER_TYPE,
        title="",
        body="",
        target_type=ADDRESS_TARGET,
        target_value=order.address_key,
        idempotency_key=f"{LOGIN_LETTER_TYPE}:{order.attempt_hash}",
        fingerprint=canonical_fingerprint(fields),
        action_data={
            "purpose": order.purpose.value,
            "expires_minutes": int(CODE_LIFETIME.total_seconds()) // 60,
        },
        # The database's now() of the start, not this process's clock: the
        # door's role may write no other (migration 0067).
        scheduled_at=order.expires_at - CODE_LIFETIME,
        expiry_at=order.expires_at,
        address_target=True,
    )
    session.add(LoginLetter(
        notification_id=notification.id,
        address=order.address,
        code=mask_code(order.code, str(notification.id)),
        link_label=order.link_label,
        language=(
            order.language if order.language is not None
            else settings.default_language
        ),
    ))
    await session.flush()
    await signal_lane(session, notification.lane)


# The fields the letter's texts are made of (app/profile/loader.py
# _LOGIN_LETTER_FIELDS): without either it would go with the job's own
# text, which is empty.
_LETTER_FIELDS = ("subject", "body")


def letter_ready(language: str | None) -> bool:
    """Whether the letter of a sign-in in `language` (None -- the
    default) has a subject and a body by the chain of the texts
    (app/engine/template_engine.py has_template)."""
    return all(
        has_template(LOGIN_LETTER_TYPE, "email", field, language)
        for field in _LETTER_FIELDS
    )


async def start_code_with_letter(
    *,
    surface: Surface,
    purpose: Purpose,
    address: str,
    link_label: str | None = None,
    link_key: str | None = None,
    client_ip: str | None = None,
    language: str | None = None,
) -> CodeStarted | RateLimited:
    """A sign-in by a code with its letter: app/login/codes.py start_code
    with the letter's hook -- what the route calls (A-4). `language` is
    one of the instance's LANGUAGES, checked by the caller; None -- the
    instance's default. `surface` -- whose windows and lock the start
    counts in (app/login/codes.py). The caller has asked letter_ready."""
    return await start_code(
        surface=surface,
        purpose=purpose,
        address=address,
        link_label=link_label,
        link_key=link_key,
        client_ip=client_ip,
        language=language,
        on_started=enqueue_login_letter,
    )
