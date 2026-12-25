# =============================================================================
# COMMS Service -- Reading a job by its key (P2-2, spec §6.2 / §6.6 / §7.1)
# =============================================================================
#
# The product's last link: its own record -> the idempotency key -> the
# job in comms -> the steps. Reading is the source of truth (§7.1); a
# later push only says "go read".
#
#   GET /api/v1/notifications/by-key?key=...             -- the summary
#   GET /api/v1/notifications/by-key/deliveries?key=...  -- a page
#   GET /api/v1/notifications/by-key/path?key=...        -- a page
#
# THE KEY IS A QUERY PARAMETER, not a path segment: a product chooses
# its keys (up to 200 characters, any characters), and a path segment
# does not survive proxies and clients -- "a//b" is merged, "a/../b" is
# normalized, "%2F" is decoded differently by each hop. A query
# parameter carries any key under standard percent-encoding; the one
# trap -- an unencoded "+" reads as a space -- is the encoder's to
# avoid, and the routes' descriptions say so.
#
# READ ONLY. Every route runs in a read-only REPEATABLE READ
# transaction: nothing here can write, and the summary's queries see
# one snapshot. A fixed number of queries per read, not one per
# delivery.
#
# THE WIRE FORM IS A CLOSED FIELD SET per form -- the models below, each
# a route's response_model, so the contract's schema
# (deploy/contract/openapi.json) is the answer's form. NEVER the letter: no title,
# body, action_data, error_message. A provider's words
# come from the journal only -- sanitized, and cleared by forgetting.
#
# Adding a field is not a break (unknown fields are ignored by
# contract): phase 5 added the model's answer to `job` that way (P5-1,
# `answer` -- null on a job for people).
# =============================================================================

from collections.abc import AsyncGenerator
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.paging import (
    Page,
    decode_cursor,
    decode_seq_cursor,
    page,
    page_by_seq,
    page_limit_query,
)
from app.core.constants import MAX_IDEMPOTENCY_KEY_LEN
from app.core.database import get_session_factory
from app.engine.constants import (
    ADDRESS_TARGET,
    DeliveryStatus,
    FailureClass,
    IntakeOutcomeClass,
    JobWaitReason,
    JournalStep,
    JournalSubject,
    NotificationStatus,
    PipelineStep,
    TargetType,
    WaitReason,
)
from app.engine.models import (
    IntakeOutcome,
    LLMAnswer,
    LLMCall,
    Notification,
    NotificationDelivery,
    NotificationTransition,
)
from app.engine.service import (
    job_id_by_key,
    list_job_deliveries,
    list_job_path,
    read_job_by_key,
    telegram_messages_of,
)

router = APIRouter(
    route_class=ContractRoute,
    prefix="/api/v1/notifications/by-key",
    tags=["jobs"],
)

# -----------------------------------------------------------------------------
# The forms of the answers -- each a closed field set, in its order
# -----------------------------------------------------------------------------
#
# The models are the routes' response_model: every answer is validated
# against its form, so the contract's schema (deploy/contract/openapi.json)
# names exactly the keys a route returns. Times are ISO 8601 with a zone.


class IntakeItem(BaseModel):
    """One outcome of the key's intake."""

    outcome: IntakeOutcomeClass
    reason: str | None = Field(
        description="Why a request under the key was refused or conflicted, "
        "naming a field of the contract -- never a value nor a key of the "
        "product's; null on `accepted`.",
    )
    received_at: str | None
    notification_id: str | None = Field(
        description="The job the request made; null unless `accepted`.",
    )


class Pipeline(BaseModel):
    """Where the job is in comms' own pipeline."""

    attempts: int
    step: PipelineStep | None
    error: str | None = Field(
        description="The class of the pipeline's last failure, never a text.",
    )
    retry_at: str | None


class DeliveryCount(BaseModel):
    """The job's deliveries of one channel in one status."""

    channel: str
    status: DeliveryStatus
    count: int


class AnswerState(StrEnum):
    """The state of the model's answer."""

    NONE = "none"
    KEPT = "kept"
    PURGED = "purged"


class AnsweredBy(BaseModel):
    """Who answered: the key set, the provider, the model."""

    set: str
    provider: str | None
    model: str | None


class Answer(BaseModel):
    """The model's answer on a job of the llm kind (P5-1)."""

    state: AnswerState = Field(
        description="`none` -- no answer: the job is active, or ended "
        "without one (its status says which); `kept` -- the body is here; "
        "`purged` -- past keep_until: the body is gone, who answered and "
        "the letter's hash stay.",
    )
    letter_hash: str = Field(description="The hash of the letter asked.")
    audio_hash: str | None = Field(
        description="The hash of the audio body, once it was fetched and "
        "answered.",
    )
    answered_by: AnsweredBy | None
    answered_at: str | None
    keep_until: str | None
    body: str | None = Field(
        description="The model's raw answer while it is kept.",
    )


class Job(BaseModel):
    """The job: its envelope, its pipeline, its deliveries counted -- never
    its letter."""

    id: str
    type: str
    category: str | None
    target_type: str | None = Field(
        json_schema_extra={"enum": [*(t.value for t in TargetType), ADDRESS_TARGET]},
    )
    target_value: str | None
    correlation: str | None
    status: NotificationStatus
    created_at: str | None
    scheduled_at: str | None
    expiry_at: str | None
    pipeline: Pipeline
    deliveries: list[DeliveryCount]
    answer: Answer | None = Field(
        description="The model's answer: null on a job for people.",
    )


class Summary(BaseModel):
    """What comms knows of a key."""

    idempotency_key: str
    intake: list[IntakeItem]
    job: Job | None = Field(
        description="The job under the key; null when no request under it "
        "was accepted (or retention removed it).",
    )


class DeliveryItem(BaseModel):
    """One delivery of the job."""

    recipient_id: str | None = Field(
        description="null on the llm channel's delivery: it has no recipient.",
    )
    channel: str
    status: DeliveryStatus
    attempts: int
    failure_class: FailureClass | None
    wait_reason: WaitReason | None
    next_retry_at: str | None
    sent_at: str | None
    telegram_message: str | None = Field(
        description="comms' reference to the message in Telegram, opaque: "
        "what `telegram.edit_of` takes and a `press` names. On an edit -- "
        "the message it edits. null on another channel, until the message is "
        "sent, and once comms no longer remembers it (kept as long as the "
        "job that sent it).",
    )
    read_at: str | None
    created_at: str | None


class PathItem(BaseModel):
    """One step of the job's path through the journal."""

    at: str | None
    subject: JournalSubject
    step: JournalStep
    outcome: str | None = Field(
        description="The step's outcome -- a channel's answer among them.",
    )
    recipient_id: str | None
    channel: str | None
    attempt: int | None
    wait_reason: WaitReason | JobWaitReason | None = Field(
        description="A delivery's wait, or the job's own behind the "
        "pipeline's gate (`pipeline_retry`).",
    )
    wait_until: str | None = Field(
        description="Until when, as it stood when the wait began. An edit "
        "waiting for its Telegram message (`message_queue`) has one row for "
        "the whole wait; the time of now is the delivery's `next_retry_at`.",
    )
    failure_class: FailureClass | None
    category: str | None
    error: str | None
    provider_text: str | None = Field(
        description="The provider's words, sanitized; cleared by forgetting.",
    )
    template_unresolved: list[str] | None = Field(
        description="The template's paths that did not resolve in the "
        "letter the channel took.",
    )


class DeliveryPage(Page[DeliveryItem]):
    """A page of the job's deliveries, oldest first."""


class PathPage(Page[PathItem]):
    """A page of the job's path, in order."""


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _str(value: UUID | None) -> str | None:
    return str(value) if value is not None else None


def _intake_item(row: IntakeOutcome) -> dict[str, Any]:
    return {
        "outcome": row.outcome,
        "reason": row.reason,
        "received_at": _iso(row.received_at),
        "notification_id": _str(row.notification_id),
    }


def _answer(call: LLMCall, answer: LLMAnswer | None) -> dict[str, Any]:
    """The model's answer as the product reads it: the raw body while it
    is kept, and always who answered and to which letter."""
    if answer is None:
        state = AnswerState.NONE
    elif answer.body is None:
        state = AnswerState.PURGED
    else:
        state = AnswerState.KEPT
    return {
        "state": state,
        "letter_hash": call.letter_hash,
        # The audio body's hash (P5-2): the body is part of the question
        # (spec §14.11). Known once the body was fetched and answered.
        "audio_hash": None if answer is None else answer.audio_hash,
        "answered_by": (
            None if answer is None else {
                "set": answer.answered_set,
                "provider": answer.answered_provider,
                "model": answer.answered_model,
            }
        ),
        "answered_at": None if answer is None else _iso(answer.answered_at),
        "keep_until": None if answer is None else _iso(answer.keep_until),
        "body": None if answer is None else answer.body,
    }


def _job(
    job: Notification,
    counts: list[tuple[str, str, int]],
    call: LLMCall | None = None,
    answer: LLMAnswer | None = None,
) -> dict[str, Any]:
    return {
        "id": str(job.id),
        "type": job.type,
        "category": job.category,
        "target_type": job.target_type,
        "target_value": job.target_value,
        "correlation": job.correlation,
        "status": job.status,
        "created_at": _iso(job.created_at),
        "scheduled_at": _iso(job.scheduled_at),
        "expiry_at": _iso(job.expiry_at),
        "pipeline": {
            "attempts": job.pipeline_attempts,
            "step": job.pipeline_step,
            "error": job.pipeline_error,
            "retry_at": _iso(job.pipeline_retry_at),
        },
        "deliveries": [
            {"channel": channel, "status": status, "count": count}
            for channel, status, count in counts
        ],
        "answer": None if call is None else _answer(call, answer),
    }


def _delivery_item(
    row: NotificationDelivery, messages: dict[UUID, str],
) -> dict[str, Any]:
    return {
        # null on the llm channel's delivery (P5-1): it has no recipient.
        "recipient_id": _str(row.recipient_id),
        "channel": row.channel,
        "status": row.status,
        "attempts": row.attempts,
        "failure_class": row.failure_class,
        "wait_reason": row.wait_reason,
        "next_retry_at": _iso(row.next_retry_at),
        "sent_at": _iso(row.sent_at),
        "telegram_message": messages.get(row.id),
        "read_at": _iso(row.read_at),
        "created_at": _iso(row.created_at),
    }


def _path_item(row: NotificationTransition) -> dict[str, Any]:
    return {
        "at": _iso(row.at),
        "subject": row.subject,
        "step": row.step,
        "outcome": row.outcome,
        "recipient_id": _str(row.recipient_id),
        "channel": row.channel,
        "attempt": row.attempt,
        "wait_reason": row.wait_reason,
        "wait_until": _iso(row.wait_until),
        "failure_class": row.failure_class,
        "category": row.category,
        "error": row.error,
        "provider_text": row.provider_text,
        # TPL-1: the template's paths that did not resolve in the letter
        # the channel took -- a list, or null.
        "template_unresolved": (
            None if row.template_unresolved is None
            else list(row.template_unresolved)
        ),
    }


# -----------------------------------------------------------------------------
# The session: read only, one snapshot
# -----------------------------------------------------------------------------


async def read_only_snapshot() -> AsyncGenerator[AsyncSession, None]:
    """A session whose transaction is READ ONLY and REPEATABLE READ; it
    is always rolled back. The options are the transaction's, not the
    pooled connection's: the next session gets the defaults back."""
    session = get_session_factory()()
    try:
        await session.connection(execution_options={
            "postgresql_readonly": True,
            "isolation_level": "REPEATABLE READ",
        })
        yield session
    finally:
        await session.rollback()
        await session.close()


def _key_param() -> Any:
    return Query(min_length=1, max_length=MAX_IDEMPOTENCY_KEY_LEN)


# -----------------------------------------------------------------------------
# Routes
# -----------------------------------------------------------------------------


_KEY_RULES = (
    "The key is a query parameter, percent-encoded (an unencoded `+` reads "
    "as a space). Read only: one snapshot of comms. Never the letter."
)


@router.get("", response_model=Summary, description=(
    "What comms knows of a key: every outcome of its intake, its job (or "
    "null), the job's deliveries counted by channel and status. The read "
    "is the truth; a push only says \"go read\". 404 `not_found` when the "
    "key answers nothing at all. " + _KEY_RULES
))
async def read_by_key(
    key: str = _key_param(),
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """The summary: the key's intake outcomes, its job (or null), the
    job's deliveries counted by channel and status. 404 when the key
    answers nothing at all."""
    read = await read_job_by_key(session, key)
    return {
        "idempotency_key": key,
        "intake": [_intake_item(row) for row in read.intake],
        "job": (
            _job(read.job, read.delivery_counts, read.llm_call, read.llm_answer)
            if read.job is not None else None
        ),
    }


@router.get("/deliveries", response_model=DeliveryPage, description=(
    "A page of the job's deliveries, oldest first. 404 `not_found` when the "
    "key has no job. " + _KEY_RULES
))
async def read_deliveries(
    key: str = _key_param(),
    limit: int = page_limit_query(),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """A page of the job's deliveries, oldest first."""
    position = decode_cursor(cursor)
    notification_id = await job_id_by_key(session, key)
    rows, next_cursor = await list_job_deliveries(
        session, notification_id, limit=limit, cursor=position,
    )
    messages = await telegram_messages_of(session, rows)
    return page(rows, next_cursor, lambda row: _delivery_item(row, messages))


@router.get("/path", response_model=PathPage, description=(
    "A page of the job's path through the journal, in order. 404 "
    "`not_found` when the key has no job. " + _KEY_RULES
))
async def read_path(
    key: str = _key_param(),
    limit: int = page_limit_query(),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """A page of the job's path through the journal, in order."""
    position = decode_seq_cursor(cursor)
    notification_id = await job_id_by_key(session, key)
    rows, next_position = await list_job_path(
        session, notification_id, limit=limit, cursor=position,
    )
    return page_by_seq(rows, next_position, _path_item)

