# =============================================================================
# COMMS Service -- Event Handlers (Phase 3c)
# =============================================================================
#
# The bridge from parsed events to the EXISTING service layer -- no
# business logic of its own:
#
#   NotificationRequest -> engine.accept_notification (F1.2): accepted,
#                          or a duplicate (same key, same bytes), or a
#                          conflict (same key, other bytes) recorded
#                          under the key
#   RejectedNotificationRequest / a request create_notification cannot
#                          accept -> recorded under its key as
#                          rejected_at_intake
#   UserUpserted        -> forgetting.take_snapshot: the snapshot by
#                          audience.sync.apply_snapshot (versioned,
#                          F1.4 -- one rule with the PUT route), the
#                          AI clients' connections of a person no
#                          longer active revoked (O-9)
#   UserDeleted         -> forgetting.forget_recipient    (F1.4)
#   GroupChanged        -> audience.sync.group_changed   (item 4)
#   ReminderCancel      -> engine.reminders.cancel_reminders: jobs
#                          matched by envelope correlation take the
#                          outcome CANCELLED (F1.3); naturally
#                          idempotent -- a replay or a no-match set is
#                          a zero-row update, never an error
#
# The Phase 2 sync functions are called AS-IS (the handoff's explicit
# rule: wire them, do not rewrite them).
#
# Error classification (consumed by consumer.py):
#   HandleResult.REJECTED / CONFLICT -- a notification request that was
#                      not accepted and IS recorded under its key: the
#                      product's side of the line (spec §5.4). ACK --
#                      the record is the one copy of the fact.
#   ValidationError -- the other events' malformation: the event will
#                      never succeed -> dropped, one log line, ACK.
#   ConflictError   -- a sync event that is late or repeated rather than
#                      broken (a stale or conflicting snapshot, a
#                      deleted recipient, F1.4): refused, its CLASS in
#                      the log, ACK. There is no record under a
#                      key -- sync events carry none -- so the log line
#                      is the one programmatic trace.
#   NotFoundError   -- retryable: group_changed arrived before its
#                      user_upserted (momentary sync lag) -> bounded
#                      backoff, then dropped: a person comms was never
#                      told about.
#   HandleResult.DUPLICATE -- not an error: an at-least-once replay
#                      of the same bytes -> ACK.
#
# Each event is handled inside ITS OWN session/transaction (the
# consumer opens it): a failed event rolls back completely and never
# poisons its neighbors in the batch.
# =============================================================================

import enum

import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience import sync
from app.core.exceptions import ValidationError
from app.core.sanitize import exception_text
from app.engine.constants import ADDRESS_TARGET, IntakeOutcomeClass
from app.engine.reminders import cancel_reminders
from app.engine.service import (
    Intake,
    accept_notification,
    record_intake_outcome,
)
from app.forgetting import forget_recipient, take_snapshot
from app.messaging.membership import set_membership
from app.transport.events import (
    GroupChanged,
    NotificationRequest,
    ParsedEvent,
    RejectedNotificationRequest,
    ReminderCancel,
    SectionMembershipChanged,
    UserDeleted,
    UserUpserted,
)

logger = structlog.get_logger()


class HandleResult(enum.StrEnum):
    PROCESSED = "processed"
    DUPLICATE = "duplicate"
    # Not accepted, recorded under the key (intake_outcomes).
    REJECTED = "rejected"
    CONFLICT = "conflict"


async def handle_event(
    session: AsyncSession, event: ParsedEvent
) -> HandleResult:
    """Apply one parsed event to the database.

    The caller owns the session lifecycle (commit on return, rollback
    on raise). Raises ValidationError (dropped) or NotFoundError
    (retryable) -- see the module header for the classification.
    """
    if isinstance(event, NotificationRequest):
        return await _handle_notification_request(session, event)
    if isinstance(event, RejectedNotificationRequest):
        return await _reject(
            session, event.idempotency_key, event.fingerprint, event.reason,
        )
    if isinstance(event, UserUpserted):
        await take_snapshot(
            session,
            recipient_id=event.recipient_id,
            version=event.version,
            telegram_id=event.telegram_id,
            email=event.email,
            locale=event.locale,
            timezone=event.timezone,
            active=event.active,
            roles=event.roles,
        )
        return HandleResult.PROCESSED
    if isinstance(event, UserDeleted):
        await forget_recipient(
            session, recipient_id=event.recipient_id, version=event.version,
        )
        return HandleResult.PROCESSED
    if isinstance(event, GroupChanged):
        # May raise NotFoundError when the recipient has not been
        # synced yet (user_upserted lagging) -- classified RETRYABLE
        # by the consumer.
        await sync.group_changed(
            session,
            group_key=event.group_key,
            recipient_id=event.recipient_id,
            member=event.member,
        )
        return HandleResult.PROCESSED
    if isinstance(event, SectionMembershipChanged):
        # The section is created if absent (a roster may be declared
        # before anyone writes in). Adding an operator (member: true)
        # checks the person BEFORE any insert (set_membership,
        # recipient_exists): one comms has not been told about yet is a
        # NotFoundError, which the consumer classifies RETRYABLE -- the
        # same lag group_changed has; a forgotten one is a
        # RecipientDeletedError, a ConflictError the consumer refuses by
        # class and acknowledges. No foreign key is reached.
        await set_membership(
            session,
            section_key=event.section_key,
            section_label=event.section_label,
            operator_id=event.operator_id,
            member=event.member,
        )
        return HandleResult.PROCESSED
    # ReminderCancel. cancel_reminders closes ACTIVE matches only --
    # replays and no-match sets are zero-row updates, so at-least-once
    # delivery needs no dedup here.
    assert isinstance(event, ReminderCancel)
    cancelled = await cancel_reminders(
        session,
        types=set(event.types),
        correlation=event.correlation,
        target_type=event.target_type,
        target_value=event.target_value,
    )
    logger.info(
        "reminder_cancel_handled",
        correlation=event.correlation,
        cancelled_count=cancelled,
    )
    return HandleResult.PROCESSED


async def _handle_notification_request(
    session: AsyncSession, event: NotificationRequest
) -> HandleResult:
    """Accept a notification request, or record why it was not.

    The DATABASE is the arbiter of "same key" (accept_notification);
    this function only maps its answer onto the stream's vocabulary and
    records what the product must be able to find under its key.
    """
    try:
        acceptance = await accept_notification(
            session,
            idempotency_key=event.idempotency_key,
            fingerprint=event.fingerprint,
            type=event.type,
            title=event.title,
            body=event.body,
            target_type=event.target_type,
            target_value=event.target_value,
            action_data=event.action_data,
            llm=event.llm,
            email=event.email,
            llm_audio=event.llm_audio,
            scheduled_at=event.scheduled_at,
            expiry_at=event.expiry_at,
            correlation=event.correlation,
            language=event.language,
            content_html=event.content_html,
        )
    except ValidationError as exc:
        # The request cannot be accepted (undeclared type, an expiry
        # already passed, ...): the product's responsibility, recorded.
        return await _reject(
            session, event.idempotency_key, event.fingerprint, exception_text(exc),
        )

    notification = acceptance.notification
    if acceptance.outcome is Intake.CONFLICT:
        await record_intake_outcome(
            session,
            idempotency_key=event.idempotency_key,
            fingerprint=event.fingerprint,
            outcome=IntakeOutcomeClass.CONFLICT,
            reason=(
                f"idempotency key {event.idempotency_key!r} is taken by "
                f"notification {notification.id} with different content; "
                f"a new request needs a new key"
            ),
            notification_id=notification.id,
        )
        logger.warning(
            "notification_request_conflict",
            idempotency_key=event.idempotency_key,
            notification_id=str(notification.id),
        )
        return HandleResult.CONFLICT
    if acceptance.outcome is Intake.DUPLICATE:
        logger.info(
            "notification_request_duplicate",
            idempotency_key=event.idempotency_key,
            notification_id=str(notification.id),
        )
        return HandleResult.DUPLICATE

    logger.info(
        "notification_request_materialized",
        notification_id=str(notification.id),
        idempotency_key=event.idempotency_key,
        type=event.type,
        # A job to an address (G2) logs its kind alone: the address is a
        # person's, kept only to send and cleared at the outcome.
        target=(
            ADDRESS_TARGET if event.target_type == ADDRESS_TARGET
            else f"{event.target_type}:{event.target_value}"
        ),
    )
    return HandleResult.PROCESSED


async def _reject(
    session: AsyncSession, idempotency_key: str, fingerprint: str, reason: str,
) -> HandleResult:
    await record_intake_outcome(
        session,
        idempotency_key=idempotency_key,
        fingerprint=fingerprint,
        outcome=IntakeOutcomeClass.REJECTED_AT_INTAKE,
        reason=reason,
    )
    logger.warning(
        "notification_request_rejected",
        idempotency_key=idempotency_key,
        reason=reason,
    )
    return HandleResult.REJECTED
