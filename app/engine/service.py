# =============================================================================
# COMMS Service -- Notification Service
# =============================================================================
#
# Ported from the cbshome notification service (canonical base),
# de-domainized:
#   - type validated against the profile registry (not a hardcoded enum)
#   - deliveries reference recipients (sync projection), not Users
#   - formatter credentials/locale come from Recipient columns
#
# FUNCTIONS (intake, F1.2):
#   accept_notification()   -- THE intake: create under a key, or answer
#                              duplicate / conflict by fingerprint
#   stream_fingerprint(), canonical_fingerprint() -- the two ways a
#                              request's bytes are fingerprinted
#   record_intake_outcome(), intake_outcomes_for() -- requests that
#                              were NOT accepted, under their key
#   expiry_of()             -- the expiry of a job and the layer that
#                              decided it
#
# FUNCTIONS (pipeline):
#   create_notification()   -- create a Notification record (validated)
#   resolve_notification()  -- expand targets into NotificationDelivery rows
#   deliver_notification()  -- call formatters for pending deliveries
#   take_model_call(), ask_model(), settle_model_call() -- the same for a
#                              model's job, no session open while it is asked
#   rollup_notification()   -- update Notification.status from deliveries
#
# FUNCTIONS (in-app inbox, cbshome Sprint 8.3 -- service level only;
# the HTTP surface for the product is Phase 3 transport work):
#   list_recipient_deliveries() -- paginated sent deliveries + parent data
#   get_unread_count()          -- badge counter
#   mark_delivery_read()        -- mark single delivery as read (idempotent)
#   mark_all_read()             -- mark all sent deliveries as read
#
# RELIABILITY (cbshome Sprint 8.2):
#   - asyncio.wait_for timeout on formatter.deliver(), the job's lane's
#     (P4-3, settings.lane_deliver_timeout)
#   - concurrent delivery via gather + semaphore
#   - PermanentDeliveryError -> immediate FAILED, no attempts increment
#   - error messages sanitized to prevent credential leaks
#
# COMMIT RULE (P-01):
#   Service never commits. Caller manages the transaction.
# =============================================================================

import asyncio
import hashlib
import json
import random
import time
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, cast
from uuid import UUID

import structlog
from sqlalchemy import (
    ColumnElement,
    Select,
    and_,
    any_,
    bindparam,
    case,
    delete,
    exists,
    false,
    func,
    or_,
    select,
    tuple_,
    update,
)
from sqlalchemy import cast as sql_cast
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.types import Uuid

from app.audience.models import Recipient
from app.audience.prefs import muted_recipient_ids, switched_off_channels
from app.audience.schedule import recipient_deferred_until
from app.core import liveness
from app.core.channels import (
    LLM_BODY_DOWNLOAD_TIMEOUT,
    ChannelState,
    body_link_allowed,
)
from app.core.config import settings
from app.core.constants import LOGIN_LETTER_TYPE, MAX_LLM_LETTER_CHARS
from app.core.database import is_unique_violation_of, wait_for_attempts
from app.core.exceptions import LockHeldError, NotFoundError, ValidationError
from app.core.lanes import LANE_CONCURRENCY, LANE_JOBS, Lane
from app.core.languages import is_instance_language
from app.core.sanitize import exception_text, sanitize_text, sanitized_traceback
from app.engine import journal
from app.engine.constants import (
    ACTIVE_STATUSES,
    ADDRESS_TARGET,
    ChannelAnswer,
    DeliveryChannel,
    DeliveryStatus,
    FailureClass,
    IntakeOutcomeClass,
    JournalStep,
    NotificationStatus,
    TargetType,
    WaitReason,
)
from app.engine.formatters import (
    AddressChannel,
    AddressLetter,
    ChannelFormatter,
    ConfigurationError,
    ContentChannel,
    InAppLetter,
    LLMReply,
    MessageChannel,
    MessageGoneError,
    MessageRejectedError,
    ModelChannel,
    NoAddressError,
    PermanentDeliveryError,
    RateLimitedError,
    Sent,
    TelegramSent,
    get_formatter,
    get_model_channel,
    has_address,
    render_in_app,
)
from app.engine.models import (
    EmailContent,
    FirstWithAddressJob,
    InAppText,
    IntakeOutcome,
    LLMAnswer,
    LLMCall,
    LoginLetter,
    Notification,
    NotificationDelivery,
    NotificationTransition,
    ProductAddressLetter,
    PushOutbox,
)
from app.engine.resolver import resolve_targets
from app.engine.wake import signal_lane
from app.login.codes import unmask_code
from app.profile.loader import (
    MAX_DURATION_DAYS,
    is_llm_route,
    longest_llm_list,
    models_alone,
)
from app.profile.registry import (
    Decided,
    Delivery,
    Layer,
    RecipientSchedule,
    registry,
)
from app.telegram.messages import (
    Claim,
    EditEnd,
    NoEdit,
    accept_edit,
    claim_edit,
    remembered,
)
from app.telegram.models import InboundFile, TelegramMessage

logger = structlog.get_logger()

# Valid infrastructure enum values for input validation.
_VALID_TARGET_TYPES = frozenset(e.value for e in TargetType)

# The one unique index that means "this key is taken" (migration 0012).
IDEMPOTENCY_INDEX_NAME = "uq_notifications_idempotency_key"

# Phase 3a item 7: 429 jitter as a FRACTION of the honored wait
# (uniform(0, fraction) x honored, one-sided -- see the deferral
# block in _process_single_notification and fix D note in config.py).
# 0.5 spreads one burst's herd over half its own wait window: wide
# enough to decorrelate, still the same order as the server's ask.
_RATE_LIMIT_JITTER_MAX_FRACTION = 0.5

# What a lane has in a worker process: comms' own numbers (app/core/lanes.py
# LANE_JOBS, LANE_CONCURRENCY) or the profile's (RS1, types.yaml `lanes`).


def lane_jobs(lane: Lane) -> int:
    """The lane's PLACES in effect: jobs attempted at once."""
    given = registry.places_of(lane)
    return LANE_JOBS[lane] if given is None else given.jobs


def lane_concurrency(lane: Lane) -> int:
    """The lane's SLOTS in effect: channel calls at once."""
    given = registry.places_of(lane)
    return LANE_CONCURRENCY[lane] if given is None else given.concurrency


def lane_batch(lane: Lane) -> int:
    """The jobs one pass of the lane selects: the deploy's number -- and not
    less than the places a profile gives the lane, or a pass would fill a
    part of them and the rest stand empty for the poll's interval."""
    batch = settings.lane_batch_size(lane)
    given = registry.places_of(lane)
    return batch if given is None else max(batch, given.jobs)


def widened(lane: Lane) -> bool:
    """Whether the profile gives the lane more places than comms' connections
    do: a lane of models alone, whose calls hold none (app/profile/loader.py
    _check_lane_bounds). A LETTER met in such a lane -- accepted under a
    former profile -- goes apart from them, one at a time, one call at a time
    (app/engine/processor.py LaneJobs): it holds a connection."""
    return lane_jobs(lane) > LANE_JOBS[lane] and models_alone(lane.value)


def delivery_portion(lane: Lane) -> int:
    """The deliveries one attempt of a `lane` job takes (H7): one round
    of the lane's slots.

    An attempt holds its job's row and a pooled connection, and keeps
    the change feed's xmin, for as long as it runs (app/engine/changes.py
    KNOWN CEILING P2-3) -- and expiry, cancellation and forgetting of the
    job wait for it. Over every due delivery of a job at once that is
    ceil(N / slots) channel calls end to end: a bulk send to a thousand
    people, one slot, was a thousand calls in one transaction. Over one
    round it is one round of calls -- but the slots are the lane's, not
    the job's (P5-L): the lane's other jobs in work call in the same
    slots, so a portion's calls may wait for theirs, at most a round for
    each of the lane's places (lane_jobs). The rest of the job goes in
    the lane's next passes, each its own attempt; an attempt whose
    portion was full wakes its own loop (app/worker.py), so there is no
    sleep between portions. The number is the slots, not one of its
    own: a round fills them once, and a larger portion would only
    lengthen the transaction again. In a widened lane -- comms' own number:
    its slots are the models' (widened).
    """
    return LANE_CONCURRENCY[lane] if widened(lane) else lane_concurrency(lane)


def model_call_seconds(sets: int, audio: bool) -> float:
    """The bound of one call to a model: LLM_DELIVER_TIMEOUT_SECONDS for each
    set of its list, and the body's download once, before the first (P5-2)."""
    seconds = float(settings.llm_deliver_timeout_seconds * sets)
    return seconds + LLM_BODY_DOWNLOAD_TIMEOUT if audio else seconds


def _longest_call(lane: Lane) -> float:
    """The longest call of a `lane` job: the lane's deliver timeout, or a
    model's of the longest list an llm type of the lane names -- taken
    whether the llm channel is on or off, which only makes it longer. Read
    off the installed profile: called after it."""
    call = float(settings.lane_deliver_timeout(lane))
    sets = longest_llm_list(lane.value)
    return max(call, model_call_seconds(sets, audio=True)) if sets else call


def attempt_hold(lane: Lane) -> float:
    """The longest an attempt of a `lane` job holds its row: a letter's, whose
    transaction is open through one round of the lane's slots, and whose
    calls may wait for those of the lane's other jobs -- a round for each of
    its places (delivery_portion). An attempt of a model's job holds its row
    for no call (app/engine/processor.py THE CALL OF A MODEL), but where a
    lane has both kinds a letter waits for a slot behind a model.

    A lane of models alone has letters only of a former profile: their own
    calls are counted, one round for each of comms' own places. One that
    waits longer, behind the models of a lane not widened, outlasts whoever
    waits for its row: 55P03, and the consumer's event is tried again.

    The database's limits are derived from the longest of the lanes
    (longest_attempt_hold)."""
    if models_alone(lane.value):
        return LANE_JOBS[lane] * float(settings.lane_deliver_timeout(lane))
    return lane_jobs(lane) * _longest_call(lane)


def longest_place(lane: Lane) -> float:
    """The longest a place of `lane` may be taken -- what a pass waits for one
    (app/worker.py lane_step_bound). A round of the slots for each place; in
    a widened lane the longest call alone, the letters' round if that is
    longer: no model waits there for a slot, there is one for each place."""
    if widened(lane):
        return max(_longest_call(lane), attempt_hold(lane))
    return lane_jobs(lane) * _longest_call(lane)


def longest_attempt_hold() -> float:
    """The longest any attempt holds its job's row, over EVERY lane: a
    wait for a job's row (app/core/database.py wait_for_attempts) may
    meet an attempt of any lane -- the API and the consumer take none and
    wait for all. What each entry point names to the database
    (app/core/database.py set_attempt_hold), after its profile."""
    return max(attempt_hold(lane) for lane in Lane)


# -----------------------------------------------------------------------------
# Intake (F1.2)
# -----------------------------------------------------------------------------
#
# TWO WAYS TO FINGERPRINT, ONE PER KIND OF PRODUCER, and why two. The
# fingerprint answers one question -- "are these the same bytes under
# this key?" -- and it must be answered WITHOUT reading the request.
#
#   stream_fingerprint     -- a product's request arrives as bytes on
#                             the wire (the `data` field of the stream
#                             entry). The digest is taken over exactly
#                             those bytes, before any parsing: nothing
#                             is normalised, so nothing is interpreted.
#                             A product that re-serialises the same
#                             meaning differently gets a conflict --
#                             loud, which is the right side to err on.
#   canonical_fingerprint  -- comms' own producers (the chat notifier)
#                             never had wire bytes; their request is a
#                             set of arguments. The digest is taken over
#                             a canonical JSON of those arguments
#                             (sorted keys, fixed separators), so the
#                             same call always yields the same digest.
#
# The two never have to agree: a product key and an internal key live
# in one index, and if they ever coincide the digests differ by
# construction, so the collision surfaces as a conflict instead of as a
# silent duplicate.


def stream_fingerprint(data: bytes) -> str:
    """Digest of a stream request's `data` bytes, as they arrived."""
    return hashlib.sha256(data).hexdigest()


def canonical_fingerprint(fields: Mapping[str, Any]) -> str:
    """Digest of an internal producer's arguments, canonically encoded."""
    encoded = json.dumps(
        fields,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


class Intake(StrEnum):
    """What accept_notification did with a request."""

    ACCEPTED = "accepted"
    # Same key, same bytes: the existing job, nothing new created.
    DUPLICATE = "duplicate"
    # Same key, other bytes: nothing created, the existing job untouched.
    CONFLICT = "conflict"


@dataclass(frozen=True)
class Acceptance:
    """The outcome of one intake and the job it concerns.

    `notification` is the created job for ACCEPTED, and the job that
    already holds the key for DUPLICATE and CONFLICT.
    """

    outcome: Intake
    notification: Notification


async def accept_notification(
    session: AsyncSession,
    *,
    idempotency_key: str,
    fingerprint: str,
    **fields: Any,
) -> Acceptance:
    """Accept one request under its key -- the single intake.

    The DATABASE decides "is this key taken": the insert runs inside a
    SAVEPOINT, and the unique index turns a second insert into an
    IntegrityError. No pre-flight SELECT -- a check-then-insert races
    with itself; the constraint does not. Two concurrent intakes of one
    key therefore produce ONE job: the second insert waits for the
    first transaction and then fails, and only then is the holder read
    and its fingerprint compared -- equal bytes answer DUPLICATE, other
    bytes CONFLICT. Never two jobs.

    The comparison is of digests only (spec §5.8): the request is not
    parsed, decoded or interpreted for it.

    ValidationError from create_notification (a request that cannot be
    accepted) propagates -- the savepoint is rolled back, and the
    caller records the rejection.

    An ACCEPTED job wakes the loops of its lane when the caller's
    transaction commits (app/engine/wake.py, spec §8.4); DUPLICATE and
    CONFLICT created nothing and wake nothing.

    THE HOLDER GONE IS THE KEY FREE (A2). A failed insert does not lock
    the holder, and the read after it takes a new snapshot (READ
    COMMITTED): retention can remove the holder between the two. By the
    contract the key is then released (deploy/INTEGRATION.md section 7)
    -- so the request is inserted ONCE more, in a new savepoint, and is
    ACCEPTED; a writer that took the key again in that moment is read
    and answered by, DUPLICATE or CONFLICT. Once, as
    app/core/database.py once_more_on_insert_race: the holder of the
    second collision is a job of this very moment, and retention -- the
    one deleter of jobs -- takes only finished jobs older than its
    period, so nothing of comms removes it; gone again, it is raised
    (scalar_one), not chased. Until A2 the first read was scalar_one(),
    and the window raised NoResultFound instead of an answer: the stream
    held the entry and its subjects to the next pass over the pending
    list, a message ping answered 500, a close notice waited a pass.
    """
    async def insert() -> Notification | None:
        """The job, under a savepoint; None when the key is taken."""
        try:
            async with session.begin_nested():
                return await create_notification(
                    session,
                    idempotency_key=idempotency_key,
                    fingerprint=fingerprint,
                    **fields,
                )
        except IntegrityError as exc:
            # Only OUR index means "key taken"; any other violation is a
            # real bug and must not be swallowed as a replay. By the
            # driver's SQLSTATE and constraint name, never by the text:
            # the text carries the failing row, our key included
            # (app/core/database.py is_unique_violation_of).
            if not is_unique_violation_of(exc, IDEMPOTENCY_INDEX_NAME):
                raise
            return None

    holder_of_the_key = select(Notification).where(
        Notification.idempotency_key == idempotency_key,
    )
    notification = await insert()
    if notification is None:
        holder = (await session.execute(holder_of_the_key)).scalar_one_or_none()
        if holder is None:
            # The fingerprint, the row's too -- never the key (R-L).
            logger.info("intake_key_released", fingerprint=fingerprint)
            notification = await insert()
            if notification is None:
                holder = (await session.execute(holder_of_the_key)).scalar_one()
                return _answered_by(holder, fingerprint)
        else:
            return _answered_by(holder, fingerprint)
    await signal_lane(session, notification.lane)
    return Acceptance(outcome=Intake.ACCEPTED, notification=notification)


def _answered_by(holder: Notification, fingerprint: str) -> Acceptance:
    """The answer of a taken key: the same bytes are the holder again,
    other bytes a conflict with it."""
    outcome = (
        Intake.DUPLICATE if holder.fingerprint == fingerprint else Intake.CONFLICT
    )
    return Acceptance(outcome=outcome, notification=holder)


async def record_intake_outcome(
    session: AsyncSession,
    *,
    idempotency_key: str,
    fingerprint: str,
    outcome: IntakeOutcomeClass,
    reason: str,
    notification_id: UUID | None = None,
) -> None:
    """Record a request that was not accepted, under its key.

    The reason names a field, never its value (a refusal's text) -- a
    conflict's names the field of the key and the job holding it, never
    the key (R-L). It is redacted all the same: this row outlives the
    event. A replay of the
    same bytes with the same outcome records nothing new (unique index,
    migration 0012).
    """
    statement = (
        pg_insert(IntakeOutcome)
        .values(
            idempotency_key=idempotency_key,
            fingerprint=fingerprint,
            outcome=outcome.value,
            reason=sanitize_text(reason)[:2000],
            notification_id=notification_id,
        )
        .on_conflict_do_nothing(
            index_elements=["idempotency_key", "fingerprint", "outcome"],
        )
    )
    await session.execute(statement)


async def intake_outcomes_for(
    session: AsyncSession, idempotency_key: str,
) -> list[IntakeOutcome]:
    """Every recorded non-acceptance under a key, oldest first -- the
    `intake` of reading by key (read_job_by_key, P2-2)."""
    rows = await session.execute(
        select(IntakeOutcome)
        .where(IntakeOutcome.idempotency_key == idempotency_key)
        .order_by(IntakeOutcome.received_at, IntakeOutcome.id)
    )
    return list(rows.scalars().all())


# -----------------------------------------------------------------------------
# Reading a job by its key (P2-2, spec §6.2 / §6.6 / §7.1)
# -----------------------------------------------------------------------------
#
# The product's last link: its own record -> the key -> the job in comms
# -> the steps. READ ONLY: app/api/jobs.py runs every reader below in a
# read-only REPEATABLE READ transaction, so the summary's three queries
# see one snapshot and nothing here can write. A fixed number of
# queries per read -- never one per delivery.
#
# NEVER the letter: these return ORM rows, and the wire form
# (app/api/jobs.py) is a closed field set that names no title, body,
# action_data or error_message (the last can carry the
# text of a comms exception -- service._deliver_single).


@dataclass(frozen=True)
class JobRead:
    """What a key answers: its non-acceptances, its job, the job's
    deliveries counted by (channel, status) -- and, for a job of the llm
    kind (P5-1), its call and its answer (None while there is none)."""

    intake: list[IntakeOutcome]
    job: Notification | None
    delivery_counts: list[tuple[str, str, int]]
    llm_call: LLMCall | None = None
    llm_answer: LLMAnswer | None = None


async def _job_by_key(
    session: AsyncSession, idempotency_key: str,
) -> Notification | None:
    return (
        await session.execute(
            select(Notification).where(
                Notification.idempotency_key == idempotency_key,
            )
        )
    ).scalar_one_or_none()


async def read_job_by_key(
    session: AsyncSession, idempotency_key: str,
) -> JobRead:
    """The summary under a key. NotFoundError when the key answers
    nothing at all -- never received, or past retention (the two are
    not told apart: telling them apart would need a write at cleanup)."""
    job = await _job_by_key(session, idempotency_key)
    intake = await intake_outcomes_for(session, idempotency_key)
    if job is None and not intake:
        raise NotFoundError("no job and no intake outcome under this key")
    counts: list[tuple[str, str, int]] = []
    if job is not None:
        rows = await session.execute(
            select(
                NotificationDelivery.channel,
                NotificationDelivery.status,
                func.count(),
            )
            .where(NotificationDelivery.notification_id == job.id)
            .group_by(NotificationDelivery.channel, NotificationDelivery.status)
            .order_by(NotificationDelivery.channel, NotificationDelivery.status)
        )
        counts = [(channel, status, int(n)) for channel, status, n in rows.all()]
    llm_call: LLMCall | None = None
    llm_answer: LLMAnswer | None = None
    if job is not None and is_llm_route(job.channels):
        # Two reads by primary key -- a fixed number per read.
        llm_call = await session.get(LLMCall, job.id)
        llm_answer = await session.get(LLMAnswer, job.id)
    return JobRead(
        intake=intake,
        job=job,
        delivery_counts=counts,
        llm_call=llm_call,
        llm_answer=llm_answer,
    )


async def job_id_by_key(session: AsyncSession, idempotency_key: str) -> UUID:
    """The accepted job under a key, or NotFoundError -- a key with only
    intake outcomes has no deliveries and no path."""
    job = await _job_by_key(session, idempotency_key)
    if job is None:
        raise NotFoundError("no accepted job under this key")
    return job.id


async def list_job_deliveries(
    session: AsyncSession,
    notification_id: UUID,
    *,
    limit: int,
    cursor: tuple[datetime, UUID] | None,
) -> tuple[list[NotificationDelivery], tuple[datetime, UUID] | None]:
    """One page of a job's deliveries, oldest first, keyset
    (created_at, id).

    KNOWN CEILING (acknowledged by design -- P2-2, delivery page cost):
      1. Mechanics: a page is found through the notification_id index
         and a top-N sort of ALL of the job's deliveries: the cost of
         one page grows with the size of the job (measured: 0.47 ms at
         1 000 deliveries, 5.1 ms at 10 000; reading every page of a
         job is quadratic in its size).
      2. Status: acknowledged by design.
      3. Backlog ref: none -- at the measured sizes a page is cheap and
         reading by key is a diagnostic call, not a feed.
      4. Promotion trigger (observable): a group job whose deliveries
         page takes longer than 50 ms, or the product paging a job's
         deliveries as a routine (not diagnostic) read.
      5. Agreed fix: an index (notification_id, created_at, id) in a new
         migration -- the page becomes an index range scan.
      6. Rejected: ordering by id alone (a uuid: no meaningful order,
         and the (timestamp, uuid) codec is the deliveries' kind of
         key); adding the index now -- every delivery insert of every
         job would pay for a diagnostic read, and the measurement says
         it is not needed yet.
    """
    statement = select(NotificationDelivery).where(
        NotificationDelivery.notification_id == notification_id,
    )
    if cursor is not None:
        statement = statement.where(
            tuple_(NotificationDelivery.created_at, NotificationDelivery.id)
            > cursor
        )
    rows = list(
        (
            await session.execute(
                statement.order_by(
                    NotificationDelivery.created_at, NotificationDelivery.id,
                ).limit(limit + 1)
            )
        ).scalars()
    )
    if len(rows) <= limit:
        return rows, None
    last = rows[limit - 1]
    return rows[:limit], (last.created_at, last.id)


async def telegram_messages_of(
    session: AsyncSession, rows: Sequence[NotificationDelivery],
) -> dict[UUID, str]:
    """The references to the Telegram messages of a page of ONE job's
    deliveries, by the delivery's id: the message a delivery sent, or the
    one it edits; absent -- comms remembers none. One query, and none for a
    page without a delivery in Telegram."""
    people = {
        row.recipient_id: row for row in rows
        if row.channel == DeliveryChannel.TELEGRAM
    }
    if not people:
        return {}
    job = rows[0].notification_id
    edited = (
        select(sql_cast(Notification.telegram["edit_of"].astext, Uuid))
        .where(Notification.id == job)
        .scalar_subquery()
    )
    found = await session.execute(
        select(TelegramMessage.recipient_id, TelegramMessage.ref).where(
            or_(
                TelegramMessage.notification_id == job,
                TelegramMessage.ref == edited,
            ),
            TelegramMessage.recipient_id.in_(people),
        )
    )
    return {people[person].id: str(ref) for person, ref in found.all()}


async def list_job_path(
    session: AsyncSession,
    notification_id: UUID,
    *,
    limit: int,
    cursor: int | None,
) -> tuple[list[NotificationTransition], int | None]:
    """One page of a job's journal, in order (the journal's identity;
    ix_transitions_path). A job accepted before the journal existed
    (migration 0017) has a partial or empty path."""
    statement = select(NotificationTransition).where(
        NotificationTransition.notification_id == notification_id,
    )
    if cursor is not None:
        statement = statement.where(NotificationTransition.id > cursor)
    rows = list(
        (
            await session.execute(
                statement.order_by(NotificationTransition.id).limit(limit + 1)
            )
        ).scalars()
    )
    if len(rows) <= limit:
        return rows, None
    return rows[:limit], rows[limit - 1].id


async def delete_intake_outcomes_before(
    session: AsyncSession, *, cutoff: datetime,
) -> int:
    """Retention for intake_outcomes: rows received before `cutoff`."""
    result = await session.execute(
        delete(IntakeOutcome).where(IntakeOutcome.received_at < cutoff)
    )
    return int(result.rowcount or 0)  # type: ignore[attr-defined]


def expiry_of(notification: Notification) -> Decided:
    """The job's expiry and the layer that decided it."""
    layer = Layer(notification.expiry_layer)
    source = {
        Layer.ENVELOPE: "envelope: expiry_at",
        Layer.PROFILE: (
            f"profile: expires_after of {notification.type!r}, "
            f"counted from scheduled_at"
        ),
        Layer.DEFAULT: "comms default: no expiry declared",
    }[layer]
    return Decided(value=notification.expiry_at, layer=layer, source=source)


def _letter_by_kind(
    type: str,
    record: Any,
    *,
    title: str | None,
    body: str | None,
    target_type: str | None,
    target_value: str | None,
    action_data: dict[str, Any] | None,
    llm: dict[str, Any] | None,
    llm_audio: dict[str, Any] | None = None,
    email: dict[str, str] | None = None,
) -> None:
    """Refuse a request whose fields do not match its TYPE's kind (P5-1).

    A type for people takes an address and a letter for people -- target
    and title and body, of which a field its templates give in every
    channel may be left out (E, _closed_by_templates) -- and no model's
    letter. A type of the llm kind
    (channels exactly [llm], app/profile/loader.py) takes the model's
    letter and nothing a person would need: it has no audience. Each
    refusal names the fields, never a value.
    """
    if is_llm_route(record.value("channels")):
        if llm is None:
            raise ValidationError(
                f"type {type} asks a model: the request needs the field "
                f"'llm' (its letter)"
            )
        present = [
            name for name, value in (
                ("target_type", target_type),
                ("target_value", target_value),
                ("title", title),
                ("body", body),
                ("action_data", action_data),
            )
            if value is not None
        ]
        if present:
            raise ValidationError(
                f"type {type} asks a model and has no audience: the "
                f"request may not carry {', '.join(present)}"
            )
        return
    if llm is not None or llm_audio is not None:
        raise ValidationError(
            f"type {type} is not an llm type: the request may not carry "
            f"{'llm' if llm is not None else 'llm_audio'!r}"
        )
    closed = _closed_by_templates(
        type, record.value("channels"), email_block=email is not None,
    )
    missing = [
        name for name, value in (
            ("target_type", target_type),
            ("target_value", target_value),
            ("title", title),
            ("body", body),
        )
        if value is None and name not in closed
    ]
    if missing:
        raise ValidationError(
            f"type {type} is delivered to people: the request needs "
            f"{', '.join(missing)}"
        )


# THE TEXT A TEMPLATE CLOSES (E). The request's title and body are the
# text of every channel whose template lacks the field; where every
# channel of the type has it, the request need not carry it. Which field
# of each channel stands for which: the inbox's and Telegram's title and
# body, the e-mail's subject and body.
_TEMPLATE_FIELD_OF: dict[str, dict[str, str]] = {
    DeliveryChannel.IN_APP: {"title": "title", "body": "body"},
    DeliveryChannel.TELEGRAM: {"title": "title", "body": "body"},
    DeliveryChannel.EMAIL: {"title": "subject", "body": "body"},
}


def _closed_by_templates(
    type: str, channels: Any, *, email_block: bool,
) -> set[str]:
    """Of the request's `title` and `body`, the ones the type's templates
    give in EVERY channel of the type, in the instance's default language
    (E). The default is enough: a field is looked up in the recipient's
    language, then in the default, field by field (app/engine/
    template_engine.py _locale_chain), so the default's field reaches
    every recipient. A channel of no template field -- none of a person's
    -- closes nothing; nor does the email channel of a request that
    carries its own email block (EM-1): that letter renders no template,
    so title and body stay required with it (deploy/INTEGRATION.md,
    "stay required with an email block")."""
    default = settings.default_language
    closed: set[str] = set()
    for request_field in ("title", "body"):
        if all(
            channel in _TEMPLATE_FIELD_OF
            and not (email_block and channel == DeliveryChannel.EMAIL)
            and registry.get_template(
                default, type, channel,
                _TEMPLATE_FIELD_OF[channel][request_field],
            ) is not None
            for channel in channels
        ):
            closed.add(request_field)
    return closed


def _check_body_link(url: str) -> None:
    """Refuse a body link this deploy may not fetch (P5-2, W4-2): the
    deploy has no product storage, or the link is not on it
    (app/core/channels.py body_link_allowed). Names neither the link,
    which is signed, nor any part of it: a link that fails the prefix
    has no host comms could name truthfully."""
    prefix = settings.body_link_prefix
    if prefix is None:
        raise ValidationError(
            "llm_audio: this deploy has no product storage "
            "(PRODUCT_STORAGE_ADDRESS is empty)"
        )
    if not body_link_allowed(url, prefix):
        raise ValidationError(
            "llm_audio: the link is not on this deploy's product storage "
            "(scheme http, the host and port of PRODUCT_STORAGE_ADDRESS "
            "exactly, then the path)"
        )


def llm_letter_encoding(letter: Mapping[str, Any]) -> str:
    """The canonical JSON of an llm letter -- what its size is measured
    on and its hash taken over (the encoding of canonical_fingerprint)."""
    return json.dumps(
        letter,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )


async def create_notification(
    session: AsyncSession,
    *,
    type: str,
    title: str | None,
    body: str | None,
    target_type: str | None,
    target_value: str | None,
    idempotency_key: str,
    fingerprint: str,
    action_data: dict[str, Any] | None = None,
    llm: dict[str, Any] | None = None,
    email: dict[str, str] | None = None,
    llm_audio: dict[str, Any] | None = None,
    scheduled_at: datetime | None = None,
    expiry_at: datetime | None = None,
    correlation: str | None = None,
    address_target: bool = False,
    language: str | None = None,
    content_html: str | None = None,
    telegram: dict[str, Any] | None = None,
) -> Notification:
    """Create a new Notification record.

    Intake goes through accept_notification, which adds the
    duplicate / conflict decision; this function is the insert under
    it and never decides anything about the key.

    Args:
        session: Active DB session (caller commits).
        type: A notification type key declared by the product profile.
            The type's CHANNELS come from its profile record and are
            snapshotted onto the row -- the caller never names one; so
            are its category, its push_on (what it pushes back), its
            recipient_schedule (whether it waits for the allowed
            periods), its lane (which of the worker's loops picks it,
            with whose budget) and its transport retry
            (retry_max_attempts, retry_backoff_seconds).
        title: Stored fallback title (the letter). None exactly for a
            type of the llm kind (P5-1), like body and the target.
        body: Stored fallback body (the letter).
        target_type: TargetType value (user, group, all).
        target_value: Bare target specifier ("<uuid>", "<group_key>", "*").
        idempotency_key: The request's key -- required on every path.
        fingerprint: Digest of the request's bytes (see above).
        action_data: Optional JSONB letter (deep-link intent + template
            variables).
        llm: The model's letter -- required for a type of the llm kind
            and refused for any other (P5-1). Kept in llm_calls until the
            job's outcome, with its hash and the type's key sets.
        email: The product's own email (EM-1), its form checked at the
            stream boundary. Only for a type with email among its
            channels: a block that could never leave is refused. title
            and body stay required for a type delivered to people --
            they are the letter of the other channels, not of this one.
        llm_audio: The link to the letter's audio body (P5-2) -- an llm
            type only; it must be on the product's storage
            (PRODUCT_STORAGE_ADDRESS). Kept with the letter, cleared
            with it.
        scheduled_at: "Not before" -- when the job becomes deliverable.
            Defaults to now; at most MAX_DURATION_DAYS ahead.
        expiry_at: The envelope's expiry. Wins over the profile's
            expires_after, which counts from scheduled_at.
        correlation: The product's own reference, stored untouched.
        address_target: The sign-in's letter (A-3): the job goes to an
            address outside the address book, its target_type
            ADDRESS_TARGET and its row in login_letters written by the
            caller (app/engine/login_letter.py). A PRODUCT's request to
            the target address (G2) comes without it: its type must
            declare `address_target: true`, and the address goes to
            address_letters here -- the job keeps none.
        language: The language of a product's letter to an address (G2),
            one of LANGUAGES; DEFAULT_LANGUAGE without it. Only with the
            target address.
        content_html: The HTML of the letter's content (M-3), its form
            checked at the stream boundary (beside the body, never with
            `email`). Only for a type with email among its channels, with
            the frame of a letter in the installed texts, and never to the
            target address; kept in email_contents beside the job.
        telegram: What the Telegram message has besides its text (TI-4,
            TI-5), its form checked at the stream boundary: buttons, a
            file, or the message it edits. Only for a type with telegram
            among its channels, and only with the option
            `telegram_inbound` on: a press nobody hears is a dead button,
            and a file and an edit go with it. What it refers to is
            _telegram_references'.

    Returns:
        The created Notification (flushed, not committed).

    Raises:
        ValidationError: The request cannot be accepted -- undeclared
            type, a body longer than the type's max_body_chars, invalid
            target_type, a scheduled_at past its ceiling, an expiry
            already passed or not after scheduled_at.
    """
    # -- The profile record IS the registration (every installed type
    # has one; a type without a record is not declared). --
    record = registry.record_of(type)
    if record is None:
        raise ValidationError(
            f"Unregistered notification type: field 'type' names none of "
            f"them. Registered: "
            f"{', '.join(sorted(registry.registered_types()))}"
        )

    _letter_by_kind(
        type, record,
        title=title, body=body,
        target_type=target_type, target_value=target_value,
        action_data=action_data, llm=llm, llm_audio=llm_audio, email=email,
    )
    # A body link is checked only with the llm channel on: switched off,
    # the job is taken like any other into a switched-off channel -- its
    # delivery ends in the outcome "channel unavailable", the body never
    # fetched (owner's decision 05.11: an outcome, not a refusal at
    # intake).
    if llm_audio is not None and settings.llm_enabled == "true":
        _check_body_link(llm_audio["url"])
    if email is not None and DeliveryChannel.EMAIL not in record.value(
        "channels"
    ):
        # A block that would never be sent is the product's mistake, said
        # at once -- an llm type included (its channels are [llm]). A
        # recipient who muted the type's category, or has no address, is
        # not this: the block is simply not sent to that one.
        raise ValidationError(
            f"type {type} has no email channel: the request may not "
            f"carry 'email'"
        )
    if telegram is not None:
        if DeliveryChannel.TELEGRAM not in record.value("channels"):
            raise ValidationError(
                f"type {type} has no telegram channel: the request may not "
                f"carry 'telegram'"
            )
        # The option, not telegram_inbound_on: with the channel telegram off
        # the job is taken and ends in its outcome, as any other.
        if settings.telegram_inbound_enabled != "true":
            raise ValidationError(
                "the option telegram_inbound is off: the request may not "
                "carry 'telegram'"
            )
        telegram = await _telegram_references(
            session, type, telegram, channels=record.value("channels"),
            target_type=target_type,
        )
    if content_html is not None:
        # The HTML of the content goes only into the brand's frame (M-3):
        # by the type's channels and the texts in effect now, as the
        # block above -- a request that could never be sent so is refused.
        if DeliveryChannel.EMAIL not in record.value("channels"):
            raise ValidationError(
                f"type {type} has no email channel: the request may not "
                f"carry 'content_html'"
            )
        if registry.email_frame() is None:
            raise ValidationError(
                "the installed texts have no frame of a letter: the request "
                "may not carry 'content_html', which goes only into the "
                "frame"
            )

    # -- The size limit (H1, spec §5.9): its LENGTH, never its content.
    # Refused here, not at delivery: comms does not accept a job it
    # already knows it will not deliver. The product reads the refusal
    # and its reason under the key (intake_outcomes). A letter for
    # people by its type's max_body_chars; a model's letter by the one
    # ceiling of comms (P5-1). --
    llm_encoded: str | None = None
    if llm is not None:
        llm_encoded = llm_letter_encoding(llm)
        if len(llm_encoded) > MAX_LLM_LETTER_CHARS:
            raise ValidationError(
                f"llm letter has {len(llm_encoded)} characters (canonical "
                f"JSON); the limit is {MAX_LLM_LETTER_CHARS}"
            )
    elif body is not None:
        max_body_chars: int = record.value("max_body_chars")
        if len(body) > max_body_chars:
            raise ValidationError(
                f"body has {len(body)} characters; type {type} allows at "
                f"most {max_body_chars} (max_body_chars)"
            )

    product_address: str | None = None
    if type == LOGIN_LETTER_TYPE and not address_target:
        # The letter of the sign-in is comms' own (R-1; review 2.5): a
        # product's request of its type is refused, whatever its target.
        raise ValidationError(
            f"type {LOGIN_LETTER_TYPE} is written by the sign-in alone: a "
            f"product's request of it is refused"
        )
    if address_target:
        # The sign-in's letter: the target is comms' own (A-3).
        assert target_type == ADDRESS_TARGET
    elif target_type == ADDRESS_TARGET:
        # A product's letter to an address (G2): its type allows it, the
        # letter is the templates' (no email of its own), and the
        # address leaves the job for address_letters.
        if not record.value("address_target"):
            raise ValidationError(
                f"type {type} does not take the target {ADDRESS_TARGET}: "
                f"its profile does not declare address_target"
            )
        if email is not None:
            raise ValidationError(
                f"the request may not carry 'email' with the target "
                f"{ADDRESS_TARGET}: that letter is composed from the "
                f"type's templates"
            )
        if content_html is not None:
            raise ValidationError(
                f"the request may not carry 'content_html' with the target "
                f"{ADDRESS_TARGET}: that letter is composed from the "
                f"type's templates"
            )
        languages = settings.language_codes
        if language is not None and not is_instance_language(language, languages):
            raise ValidationError(
                f"field 'language' must be one of the instance's "
                f"languages: {', '.join(languages)}"
            )
        product_address = target_value
        target_value = ""
    elif target_type is not None and target_type not in _VALID_TARGET_TYPES:
        raise ValidationError(
            f"Invalid target_type: field 'target_type' names none of them. "
            f"Valid: {', '.join(sorted(_VALID_TARGET_TYPES))}"
        )

    now = datetime.now(UTC)
    if scheduled_at is None:
        scheduled_at = now

    # -- A schedule has a ceiling (REV-8): at most MAX_DURATION_DAYS
    # ahead, the ceiling of the profile's durations. Checked first, before
    # either expiry: the profile's expiry is scheduled_at + expires_after,
    # and at the year 9999 that sum was an OverflowError -- the event a
    # dead letter instead of a refusal under its key. --
    if scheduled_at > now + timedelta(days=MAX_DURATION_DAYS):
        raise ValidationError(
            f"scheduled_at is more than {MAX_DURATION_DAYS} days ahead "
            f"(now {now.isoformat()}): a job is scheduled at most "
            f"{MAX_DURATION_DAYS} days ahead"
        )

    # -- Expiry: the envelope over the profile, the layer kept. --
    if expiry_at is not None:
        if expiry_at <= now:
            raise ValidationError(
                f"expiry_at has already passed (now {now.isoformat()}): "
                f"the request could never be delivered in time"
            )
        if expiry_at <= scheduled_at:
            raise ValidationError(
                "expiry_at is not after scheduled_at: the request "
                "would expire before it becomes deliverable"
            )
        expiry_layer = Layer.ENVELOPE
    else:
        expires_after: timedelta | None = record.value("expires_after")
        if expires_after is not None:
            expiry_at = scheduled_at + expires_after
            expiry_layer = Layer.PROFILE
        else:
            expiry_layer = Layer.DEFAULT

    channels = list(record.value("channels"))
    category = record.value("category")
    push_on = record.value("push_on")
    recipient_schedule = record.value("recipient_schedule")
    lane = record.value("lane")
    retry_max_attempts = record.value("retry_max_attempts")
    retry_backoff_seconds = record.value("retry_backoff_seconds")

    notification = Notification(
        type=type,
        # A field the templates close (E) and the request left out is
        # kept empty, as the sign-in's letter (A-3): every channel of the
        # type renders it from its template; the column is NOT NULL for a
        # job for people (ck_notifications_letter_by_kind). An llm job
        # keeps both NULL.
        title=title if title is not None or llm is not None else "",
        body=body if body is not None or llm is not None else "",
        target_type=target_type,
        target_value=target_value,
        action_data=action_data,
        email=email,
        telegram=telegram,
        channels=channels,
        category=category,
        push_on=push_on,
        recipient_schedule=recipient_schedule,
        lane=lane,
        retry_max_attempts=retry_max_attempts,
        retry_backoff_seconds=retry_backoff_seconds,
        correlation=correlation,
        scheduled_at=scheduled_at,
        expiry_at=expiry_at,
        expiry_layer=expiry_layer.value,
        idempotency_key=idempotency_key,
        fingerprint=fingerprint,
        status=NotificationStatus.PENDING,
    )
    session.add(notification)
    await session.flush()
    if telegram is not None and "edit_of" in telegram:
        # AFTER the insert: a key taken already is answered by its holder,
        # and leaves the message's last edit as it is.
        person = _uuid(target_value)
        if person is None or not await accept_edit(
            session, UUID(telegram["edit_of"]), recipient_id=person,
            job=notification.id,
        ):
            raise ValidationError(
                "telegram.edit_of names no message comms remembers having "
                "sent to this recipient"
            )
    if product_address is not None:
        session.add(ProductAddressLetter(
            notification_id=notification.id,
            address=product_address,
            language=language or settings.default_language,
        ))
        await session.flush()
    if content_html is not None:
        # The HTML of the letter's content (M-3), as it came.
        session.add(EmailContent(
            notification_id=notification.id, html=content_html,
        ))
        await session.flush()
    if record.value("delivery") == Delivery.FIRST_WITH_ADDRESS:
        # The type's rule AT INTAKE (B): a snapshot like `channels`; no
        # row is `every`. The loader refuses the field on an llm type.
        session.add(FirstWithAddressJob(notification_id=notification.id))
        await session.flush()
    if llm is not None and llm_encoded is not None:
        # The letter, its hash and the type's key sets and answer term,
        # AT INTAKE (P5-1): a snapshot like `channels`.
        session.add(LLMCall(
            notification_id=notification.id,
            sets=list(record.value("llm_sets")),
            letter=llm,
            letter_hash=hashlib.sha256(
                llm_encoded.encode("utf-8"),
            ).hexdigest(),
            answer_keep_seconds=int(
                record.value("answer_keep").total_seconds(),
            ),
            # The link, its format, and the type's limit AT INTAKE -- a
            # snapshot like the sets (P5-2).
            audio=(
                None if llm_audio is None else {
                    "url": llm_audio["url"],
                    "format": llm_audio["format"],
                    "max_bytes": record.value("max_audio_bytes"),
                }
            ),
        ))
        await session.flush()
    # The birth of the job (null -> pending) is its first transition;
    # inside accept_notification's savepoint, so a key collision leaves
    # no row.
    journal.record_job(session, notification, JournalStep.INTAKE)

    logger.info(
        "notification_created",
        notification_id=str(notification.id),
        type=type,
        # The target's kind alone: an address job's value is the
        # address's fingerprint (DB-1: nothing derived from an address), a
        # group key the product's free text (R-L).
        target=target_type,
        channels=channels,
        lane=lane,
        scheduled_at=scheduled_at.isoformat(),
        expiry_layer=expiry_layer.value,
    )

    return notification


def _uuid(value: str | None) -> UUID | None:
    try:
        return UUID(value or "")
    except ValueError:
        return None


async def _telegram_references(
    session: AsyncSession,
    type: str,
    telegram: dict[str, Any],
    *,
    channels: Sequence[str],
    target_type: str | None,
) -> dict[str, Any]:
    """The request's `telegram`, what it refers to checked and written in
    one form (TI-5): a file comms keeps; an edit for one person, of a type
    that goes nowhere else -- another channel would get a new letter. Whose
    message the edit is of, the intake asks after its insert (accept_edit)."""
    if "file" in telegram:
        ref = _uuid(telegram["file"])
        if ref is None or await session.get(InboundFile, ref) is None:
            raise ValidationError("telegram.file names no file comms keeps")
        return {**telegram, "file": str(ref)}
    if "edit_of" not in telegram:
        return telegram
    if list(channels) != [DeliveryChannel.TELEGRAM]:
        raise ValidationError(
            f"type {type} has another channel than telegram: the request may "
            f"not carry 'telegram.edit_of'"
        )
    if target_type != TargetType.USER:
        raise ValidationError(
            "telegram.edit_of needs target_type 'user': a message is one "
            "person's"
        )
    ref = _uuid(telegram["edit_of"])
    if ref is None:
        raise ValidationError(
            "telegram.edit_of names no message comms remembers having sent "
            "to this recipient"
        )
    return {**telegram, "edit_of": str(ref)}


async def resolve_notification(
    session: AsyncSession,
    notification: Notification,
) -> list[NotificationDelivery]:
    """Expand notification targets into NotificationDelivery rows.

    Idempotent: if deliveries already exist (PROCESSING retry), skips
    resolve and returns an empty list -- one EXISTS over the job's
    deliveries, none of them loaded. Every attempt of a job calls this,
    and a job in portions takes thousands of attempts: a load of all its
    deliveries here cost each of them seconds at 50 000 recipients, the
    job's row and a connection held meanwhile.

    MUTE GATING (Phase 2): recipients who muted the notification
    type's category are dropped HERE, before deliveries exist -- no
    dead rows, honest delivery metrics, and "everyone muted" is
    decided in one place. Types without a category bypass gating.

    CHANNEL SWITCH-OFFS (G1): an outside channel a recipient switched
    off gets no delivery of theirs -- `every` leaves it out,
    first_with_address passes it over; a recipient left with none of the
    job's channels is a gate row without a category.

    Transitions notification status: pending -> processing.
    Nobody resolved -> NO_RECIPIENTS (fix the sync); everyone muted, or
    left with no channel by their switch-offs -> SUPPRESSED (the
    recipients' decision). Neither is a failure (F1.3:
    the two were one SKIPPED, which made a product look for a defect
    where there was a choice, and miss one where there was a defect).

    Args:
        session: Active DB session (caller commits).
        notification: The notification to resolve.

    Returns:
        The NotificationDelivery objects this call created; none when the
        job was resolved already.
    """
    # -- Idempotency: resolved already? One probe of the job's deliveries
    # (ix_notification_deliveries_notification_id), not a count of them. --
    resolved = await session.scalar(
        select(
            exists().where(
                NotificationDelivery.notification_id == notification.id,
            ),
        ),
    )
    if resolved:
        return []

    # -- A job of the llm kind (P5-1) has no audience: ONE delivery, on
    # its one channel, without a recipient -- no resolve over the sync
    # projection and no mute gate, which ask about people. --
    if is_llm_route(notification.channels):
        delivery = NotificationDelivery(
            notification_id=notification.id,
            recipient_id=None,
            channel=DeliveryChannel.LLM,
            status=DeliveryStatus.PENDING,
        )
        session.add(delivery)
        journal.record_delivery(
            session, notification, delivery, JournalStep.RESOLVE,
        )
        notification.status = NotificationStatus.PROCESSING
        journal.record_job(session, notification, JournalStep.RESOLVE)
        await session.flush()
        logger.info(
            "notification_resolved",
            notification_id=str(notification.id),
            recipients=0,
            channels=1,
            deliveries=1,
        )
        return [delivery]

    # -- A job of the target "address" (A-3): ONE delivery, on the email
    # channel, without a recipient -- the address is the job's letter's
    # (login_letters), not the address book's: no resolve, no mute gate,
    # which ask about people. --
    if notification.target_type == ADDRESS_TARGET:
        delivery = NotificationDelivery(
            notification_id=notification.id,
            recipient_id=None,
            channel=DeliveryChannel.EMAIL,
            status=DeliveryStatus.PENDING,
        )
        session.add(delivery)
        journal.record_delivery(
            session, notification, delivery, JournalStep.RESOLVE,
        )
        notification.status = NotificationStatus.PROCESSING
        journal.record_job(session, notification, JournalStep.RESOLVE)
        await session.flush()
        logger.info(
            "notification_resolved",
            notification_id=str(notification.id),
            recipients=0,
            channels=1,
            deliveries=1,
        )
        return [delivery]

    # -- Resolve target recipients over the sync projection --
    # A job for people has its address (ck_notifications_letter_by_kind).
    assert notification.target_type is not None
    assert notification.target_value is not None
    # The job's id and its key go with every line the resolver writes
    # (DB-1): the target's value never does, and by these two the product
    # finds the job on its side.
    with structlog.contextvars.bound_contextvars(
        notification_id=str(notification.id),
        idempotency_key=notification.idempotency_key,
    ):
        recipient_ids = await resolve_targets(
            session,
            notification.target_type,
            notification.target_value,
        )

    if not recipient_ids:
        # Nobody to deliver to: the product's sync, not comms, is what
        # to look at -- and not the recipients' choice either.
        notification.status = NotificationStatus.NO_RECIPIENTS
        journal.record_job(session, notification, JournalStep.RESOLVE)
        logger.warning(
            "notification_no_targets",
            notification_id=str(notification.id),
        )
        return []

    # -- Mute gate: drop recipients who muted this type's category --
    # Evaluated at resolve time; for reminders that is the moment the
    # notification comes due, so the mute state is current as of send.
    # A mute set AFTER deliveries exist is caught by the second line
    # at deliver time (late-mute re-check -> DeliveryStatus.SUPPRESSED).
    # The category is the one snapshotted at intake (F1.3): a type
    # removed from the profile since is still gated.
    category = notification.category
    if category is not None:
        muted = await muted_recipient_ids(session, category, recipient_ids)
        if muted:
            # Each dropped recipient is a gate row (spec §6.4: "suppressed
            # by preferences, by this category"): no delivery will exist
            # to carry the answer to "why did R not get it".
            for recipient_id in recipient_ids:
                if recipient_id in muted:
                    journal.record_gate(
                        session, notification, recipient_id, category,
                    )
            recipient_ids = [r for r in recipient_ids if r not in muted]
            logger.info(
                "recipients_muted_category",
                notification_id=str(notification.id),
                category=category,
                muted=len(muted),
                remaining=len(recipient_ids),
            )
        if not recipient_ids:
            # Every recipient muted it: their decision, not a failure.
            notification.status = NotificationStatus.SUPPRESSED
            journal.record_job(session, notification, JournalStep.RESOLVE)
            logger.info(
                "notification_all_muted",
                notification_id=str(notification.id),
                category=category,
            )
            return []

    # The channels the profile routed the type to at intake, and the rule
    # among them, at intake too (B): a row of first_with_address_jobs,
    # none for `every`. The outside channels each recipient switched off
    # (G1) come in ONE read, and only for a job that has one: `every`
    # leaves them out, first_with_address passes them over.
    channels = notification.channels
    switched_off: dict[UUID, frozenset[str]] = {}
    if any(channel != DeliveryChannel.IN_APP for channel in channels):
        switched_off = await switched_off_channels(session, recipient_ids)
    routes: dict[UUID, list[str]]
    if await session.get(FirstWithAddressJob, notification.id) is None:
        routes = {
            recipient_id: [
                channel for channel in channels
                if channel not in switched_off.get(recipient_id, frozenset())
            ]
            for recipient_id in recipient_ids
        }
    else:
        routes = await _first_with_address_routes(
            session, channels, recipient_ids, switched_off,
        )

    # -- The switches' gate (G1): a recipient whose switch-offs left them
    # none of the job's channels -- a type without in_app -- is a gate row
    # without a category (journal.record_gate): no delivery will exist to
    # say why they got nothing. Every recipient so: their decision, as
    # when every one muted it. --
    left_out = [r for r in recipient_ids if not routes[r]]
    for recipient_id in left_out:
        journal.record_gate(session, notification, recipient_id, None)
    if left_out:
        logger.info(
            "recipients_switched_off_every_channel",
            notification_id=str(notification.id),
            switched_off=len(left_out),
            remaining=len(recipient_ids) - len(left_out),
        )
    if len(left_out) == len(recipient_ids):
        notification.status = NotificationStatus.SUPPRESSED
        journal.record_job(session, notification, JournalStep.RESOLVE)
        logger.info(
            "notification_all_switched_off",
            notification_id=str(notification.id),
        )
        return []

    # Create delivery records.
    deliveries: list[NotificationDelivery] = []
    for recipient_id in recipient_ids:
        for channel in routes[recipient_id]:
            delivery = NotificationDelivery(
                notification_id=notification.id,
                recipient_id=recipient_id,
                channel=channel,
                status=DeliveryStatus.PENDING,
            )
            session.add(delivery)
            deliveries.append(delivery)
            journal.record_delivery(
                session, notification, delivery, JournalStep.RESOLVE,
            )

    notification.status = NotificationStatus.PROCESSING
    journal.record_job(session, notification, JournalStep.RESOLVE)
    await session.flush()

    logger.info(
        "notification_resolved",
        notification_id=str(notification.id),
        recipients=len(recipient_ids),
        channels=len(channels),
        deliveries=len(deliveries),
    )

    return deliveries


async def _first_with_address_routes(
    session: AsyncSession,
    channels: list[str],
    recipient_ids: list[UUID],
    switched_off: dict[UUID, frozenset[str]],
) -> dict[UUID, list[str]]:
    """The channels of each recipient under `delivery: first_with_address`
    (B): in_app when the type lists it, plus ONE external channel -- the
    first of the list that is on for this instance and has the
    recipient's address (has_address, the channel's own gate).

    A channel the recipient switched off (G1, `switched_off`) is passed
    over like one without the address: the rule picks among the rest.
    Every external channel of the list switched off is no external
    delivery at all -- in_app alone, or nothing (the caller's gate row):
    the person's choice, not a gap in the address book, so no no_address.

    No such channel -- the recipient has no address in any channel that
    is on -- is still one delivery, into the first external channel that
    is on: its formatter ends it failed, no_address, the product's data
    defect seen in the journal. No external channel on at all is one
    delivery into the first external channel of the list, which ends in
    "channel unavailable" as every delivery into a switched-off channel
    does. The order is the list's; the loader refuses the rule on a type
    with in_app alone, so the list has an external channel.

    The addresses of the whole audience come in ONE read, the ids as one
    array parameter: no query per recipient, and no bind parameter per
    recipient either (the wire's 32767 -- the KNOWN CEILING of
    app/audience/prefs.py muted_recipient_ids is not repeated here).

    KNOWN CEILING (acknowledged by design, do not "fix" ad hoc):
      1. Mechanics: the channel is chosen HERE, at resolve, by the
         addresses, the instance's channel flags and the recipient's
         switch-offs as they are now. A delivery can wait long after it
         (the schedule gate holds it for hours, a transient retry backs
         off): an address that goes away meanwhile ends it failed
         no_address, a flag switched off by a restart ends it in
         "channel unavailable", a switch-off set later silences it at
         the send (SUPPRESSED, deliver_notification) without changing
         its channel, and an address that appears in another channel is
         not used.
      2. Status: acknowledged by design.
      3. Task: none -- the form of v4.4 (section 2) decides the channel
         per recipient once; no change of channel after resolve was
         asked for.
      4. Reopen when: the journal shows deliveries of first_with_address
         jobs ending no_address or "channel unavailable" while the
         recipient had an address in another channel that was on at the
         time of the attempt.
      5. Agreed fix shape: choose again at the attempt, for a delivery
         that has not yet been attempted, before the formatter is asked.
      6. Rejected: moving a waiting delivery to another channel -- a
         delivery's channel is its identity (the journal's rows, the
         inbox, the push, the read by key), and a delivery that changes
         channel rewrites that history.
    """
    live = {
        name for name, state in settings.channel_states.items()
        if state == ChannelState.LIVE
    }
    external = [c for c in channels if c != DeliveryChannel.IN_APP]
    rows = await session.execute(
        select(Recipient.id, Recipient.telegram_id, Recipient.email).where(
            Recipient.id == any_(
                bindparam("recipient_ids", recipient_ids, ARRAY(Uuid)),
            ),
        )
    )
    addresses = {row.id: (row.telegram_id, row.email) for row in rows}
    routes: dict[UUID, list[str]] = {}
    for recipient_id in recipient_ids:
        # Every resolved recipient has its row: a recipient is never
        # deleted, only tombstoned (app/audience/sync.py).
        telegram_id, email = addresses[recipient_id]
        off = switched_off.get(recipient_id, frozenset())
        candidates = [c for c in external if c not in off]
        if not candidates:
            routes[recipient_id] = [
                c for c in channels if c == DeliveryChannel.IN_APP
            ]
            continue
        switched_on = [c for c in candidates if c in live]
        chosen = next(
            (
                channel for channel in switched_on
                if has_address(channel, telegram_id=telegram_id, email=email)
            ),
            switched_on[0] if switched_on else candidates[0],
        )
        routes[recipient_id] = [
            c for c in channels if c == DeliveryChannel.IN_APP or c == chosen
        ]
    return routes


async def deliver_notification(
    session: AsyncSession,
    notification: Notification,
    slots: asyncio.Semaphore | None = None,
) -> bool:
    """Deliver pending deliveries of a LETTER via formatters (a model's job:
    take_model_call, ask_model, settle_model_call) --
    ONE PORTION of them (H7, delivery_portion): the due ones, in id
    order, at most one round of the lane's slots. Returns True when the
    portion was full, i.e. more of the job may be due: the caller wakes
    the lane's loop for the next portion rather than wait its interval.

    - Batch-loads Recipient objects for credentials and locale.
    - LATE-MUTE RE-CHECK (Phase 2.1): the resolve-time mute gate is
      the first line, but a delivery can sit gated for HOURS (the
      schedule gate stretched the wait far past the old 30-60s
      backoff). So
      right before sending, recipients who muted the notification's
      category since resolve are closed out terminally with
      DeliveryStatus.SUPPRESSED -- not FAILED (nothing broke): the
      recipient's decision, mirroring the notification-level
      SUPPRESSED. The category is the intake snapshot (F1.3). One
      batched lookup per pass;
      checked BEFORE the schedule gate (no point deferring a muted
      delivery). Attempts and error_message stay untouched (a skip is
      not an attempt; prior transient history is kept).
    - LATE SWITCH-OFF RE-CHECK (G1): the same for an outside channel
      the recipient switched off since resolve -- SUPPRESSED, one
      batched read per pass, before the schedule gate; the delivery
      keeps its channel.
    - DELIVERY SCHEDULE (Phase 2; polarity flipped in R-5): a
      delivery whose recipient is OUTSIDE their allowed periods is
      DEFERRED, not sent -- unless the job's type declared
      recipient_schedule: bypass (H3), which skips this gate and no
      other -- next_retry_at is set to the next period's
      start (recipient's timezone) and the existing retry gate keeps
      it invisible to the poll until then. Attempts and error_message
      stay untouched: deferral is not a failure. Checked per attempt,
      so backoff retries landing outside the periods are deferred too
      -- which is one of the two reasons this gate cannot live in the
      product (the other: comms creates message pings and close
      notices itself, for which no product ever computed a time).
      TIGHT EXPIRY OUTSIDE THE PERIODS: when the next opening lands
      past the notification's expiry_at, the step-0 expire sweep will
      mark it EXPIRED before the gate reopens -- a deliberate expiry,
      not a late send (a "1 hour before" reminder deferred past its
      anchor must die quietly, not arrive mid-session). The
      delivery_schedule_deferred log carries beyond_expiry=true for
      causality.
    - CHANNEL RATE LIMIT (Phase 2.2): a 429 is "come back later", not
      a message failure -- the delivery is deferred via next_retry_at
      using the SERVER-NAMED retry_after (capped at
      notification_max_retry_after_seconds -- a dedicated trust limit
      on channel-named waits, generous so capping stays exceptional;
      plus proportional one-sided jitter, up to +50% of the honored
      wait, against thundering herd -- Phase 3a item 7), without
      burning an attempt; a per-delivery deferral budget
      (rate_limit_deferrals vs
      settings.notification_max_rate_limit_deferrals) bounds the
      loop, past it a 429 degrades to a regular transient failure.
      Its deferral log carries the same beyond_expiry causality flag
      as the quiet gate. (Third path past expiry -- the plain
      transient backoff gate, 30-600s -- is known and unflagged: the
      shortest window of the three, not worth threading the
      notification through _apply_transient_failure for one log
      field.)
    - Concurrent delivery via asyncio.gather in the lane's slots: the
      semaphore the lane's jobs in work share (`slots`, P5-L) -- or,
      for a caller attempting one job outside a lane's run, slots of its
      own, a portion's.
    - asyncio.wait_for with timeout per formatter call: the job's
      lane's (P4-3), around the call and not around the wait for a slot.
    - PermanentDeliveryError -> immediate FAILED with its FailureClass,
      no attempts increment (F1.3: the class is the exception's type).
    - WAIT REASONS (F1.3): every path that sets next_retry_at sets
      wait_reason with it (recipient schedule, provider rate limit,
      transient backoff); a delivery taken into an attempt has both
      cleared first, so a reason never outlives the wait it explains.
    - Transient failure gates the next attempt via next_retry_at
      (exponential backoff, review 1.1); gated deliveries are skipped.
    - Error messages sanitized to prevent credential leaks.

    Args:
        session: Active DB session (caller commits).
        notification: The notification whose deliveries to process.
        slots: The lane's slots, shared with its other jobs in work
            (app/engine/processor.py LaneJobs); None -- this job's own.

    Returns:
        Whether the portion was full.
    """
    now = datetime.now(UTC)
    portion = delivery_portion(Lane(notification.lane))
    stmt = (
        select(NotificationDelivery)
        .where(
            NotificationDelivery.notification_id == notification.id,
            NotificationDelivery.status == DeliveryStatus.PENDING,
            or_(
                NotificationDelivery.next_retry_at.is_(None),
                NotificationDelivery.next_retry_at <= now,
            ),
        )
        # Read off ix_notification_deliveries_status (status,
        # notification_id, id), migration 0029 (H12): the job's waiting
        # deliveries already in id order, so neither a walk of the primary
        # key past every other job's rows nor a sort of all of this job's.
        # The order itself carries no meaning (ids are uuid4); it keeps a
        # portion the same from one attempt to the next. If the planner
        # does not take that index, the walk of the primary key IS its
        # other path (up to 190 957 buffers, measured; the inbox path is
        # closed by migration 0031, H15): KNOWN CEILING on
        # first_waiting_delivery (H14 FIX), the full text there.
        .order_by(NotificationDelivery.id)
        .limit(portion)
    )
    result = await session.execute(stmt)
    deliveries = list(result.scalars().all())

    if not deliveries:
        return False

    # -- Batch load recipients for all pending deliveries --
    recipient_ids: set[UUID | None] = {d.recipient_id for d in deliveries}
    people: set[UUID] = {r for r in recipient_ids if r is not None}
    recipients_by_id: dict[UUID, Recipient] = {}
    if people:
        recipient_result = await session.execute(
            select(Recipient).where(Recipient.id.in_(people)),
        )
        recipients_by_id = {r.id: r for r in recipient_result.scalars().all()}
    # Without a recipient: the email of a job of the target "address" (A-3),
    # with its letter. (A model's delivery has none either: take_model_call.)
    letter: AddressLetter | None = None
    if None in recipient_ids:
        letter = await _address_letter(session, notification)
    # The HTML of the letter's content (M-3): read once per pass, when the
    # pass has an email for a person -- the only delivery that sends it
    # (the target "address" never carries it).
    content_html: str | None = None
    if any(
        d.channel == DeliveryChannel.EMAIL and d.recipient_id is not None
        for d in deliveries
    ):
        content = await session.get(EmailContent, notification.id)
        content_html = None if content is None else content.html

    # The file the messages carry (TI-5), read at the send: the job holds
    # its reference alone, so a file forgotten since its intake is gone.
    file: InboundFile | None = None
    if notification.telegram is not None and "file" in notification.telegram:
        file = await session.get(InboundFile, UUID(notification.telegram["file"]))

    # -- Accepted by the channel in an attempt that did not commit: the
    # letter is out. Read once per pass, by (recipient, channel). --
    # Narrowed to the portion's recipients (H7): the job's whole journal
    # read once per portion would grow with every portion sent.
    accepted = await journal.accepted_answers(
        session, [notification.id], recipient_ids=recipient_ids,
    )

    # -- Late-mute re-check: one batched probe per pass, over the
    # category snapshotted at intake (F1.3) --
    category = notification.category
    muted: set[UUID] = set()
    if category is not None and people:
        muted = await muted_recipient_ids(session, category, list(people))

    # -- Late switch-off re-check (G1): the same, for an outside channel
    # the recipient switched off since resolve -- one read per pass, the
    # ids as one array. The delivery keeps its channel (B's KNOWN
    # CEILING, _first_with_address_routes): it is silenced, not moved. --
    switched_now: dict[UUID, frozenset[str]] = {}
    if people and any(
        d.recipient_id is not None and d.channel != DeliveryChannel.IN_APP
        for d in deliveries
    ):
        switched_now = await switched_off_channels(session, list(people))

    # -- Concurrent delivery via gather + the lane's slots (P4-1, P5-L) --
    semaphore = slots or asyncio.Semaphore(portion)
    tasks = []

    # The edits that come back from a wait for their message (TI-5): the
    # wait was said when it began.
    waited: set[UUID] = set()
    for delivery in deliveries:
        # -- Leaving the wait: the gate that held this delivery has
        # opened; its reason goes with it. A gate below may set both
        # again. --
        if delivery.wait_reason == WaitReason.MESSAGE_QUEUE:
            waited.add(delivery.id)
        delivery.next_retry_at = None
        delivery.wait_reason = None

        # -- Already accepted (KNOWN CEILING T12 closed): an attempt
        # handed this letter to the channel and then tore before its
        # commit. The channel's answer was journaled in its own
        # transaction; the delivery is closed SENT at the moment the
        # channel took it, and the channel is NOT called again. Checked
        # before every gate: a letter that went out is not un-sent by a
        # deactivation, a mute or a schedule that came after it. --
        accepted_at = accepted.get(
            (notification.id, delivery.recipient_id, delivery.channel),
        )
        if accepted_at is not None:
            _close_accepted(delivery, accepted_at)
            if (
                delivery.channel == DeliveryChannel.IN_APP
                and delivery.recipient_id is not None
            ):
                _keep_rendered_in_app(
                    session, notification, delivery,
                    recipients_by_id[delivery.recipient_id],
                )
            journal.record_delivery(
                session, notification, delivery, JournalStep.DELIVER,
            )
            logger.info(
                "delivery_closed_from_journal",
                delivery_id=str(delivery.id),
                accepted_at=accepted_at.isoformat(),
            )
            continue

        # -- The email of a job of the target "address" (A-3): no
        # recipient, so none of the gates below either -- the code of a
        # sign-in goes at any hour, to the address it was asked for. --
        if delivery.recipient_id is None:
            assert letter is not None
            tasks.append(
                _deliver_single(
                    semaphore, get_formatter(delivery.channel), notification,
                    delivery, letter,
                )
            )
            continue

        # Every delivery for a person has its recipient row:
        # recipient_id is a foreign key with ON DELETE CASCADE, so
        # deleting a recipient deletes its deliveries. (A "recipient not
        # found -> FAILED" branch stood here for a state that cannot
        # exist; removed in F1.3 rather than given a failure class.)
        recipient = recipients_by_id[delivery.recipient_id]

        # -- Late activity gate (F1.4): deactivated or deleted by the
        # product after resolve -> close out, no send. Checked first: a
        # person the product removed is not asked about their mutes. --
        if not recipient.active:
            delivery.status = DeliveryStatus.RECIPIENT_INACTIVE
            journal.record_delivery(
                session, notification, delivery, JournalStep.DELIVER,
            )
            logger.info(
                "delivery_recipient_inactive",
                delivery_id=str(delivery.id),
                recipient_id=str(delivery.recipient_id),
            )
            continue

        # -- Late-mute gate: muted while gated -> close out, no send --
        if delivery.recipient_id in muted:
            delivery.status = DeliveryStatus.SUPPRESSED
            journal.record_delivery(
                session, notification, delivery, JournalStep.DELIVER,
                category=category,
            )
            logger.info(
                "delivery_muted_skipped",
                delivery_id=str(delivery.id),
                recipient_id=str(delivery.recipient_id),
                category=category,
            )
            continue

        # -- Late switch-off gate (G1): switched off while gated -> close
        # out, no send, as a late mute; the journal row names the channel
        # (the delivery's). --
        if delivery.channel in switched_now.get(
            delivery.recipient_id, frozenset(),
        ):
            delivery.status = DeliveryStatus.SUPPRESSED
            journal.record_delivery(
                session, notification, delivery, JournalStep.DELIVER,
            )
            logger.info(
                "delivery_channel_switched_off",
                delivery_id=str(delivery.id),
                recipient_id=str(delivery.recipient_id),
                channel=delivery.channel,
            )
            continue

        # -- Schedule gate: defer, never suppress --
        # The recipient's allowed periods (app/audience/schedule.py).
        # None means "now is fine" -- both when a period covers now
        # and when there is no schedule at all. A job whose type
        # declared recipient_schedule: bypass (snapshotted at intake,
        # H3) does not wait for them -- a code someone is waiting for
        # right now goes at night too. The mute gates above are not
        # this gate and do not read the field.
        # The polarity errs toward the recipient (H5): the schedule is
        # asked for EVERY value but bypass, so a value this gate does
        # not know -- the enum grown, a row it was never written for --
        # waits for the recipient's period instead of going at night.
        quiet_until = (
            recipient_deferred_until(recipient, now)
            if notification.recipient_schedule != RecipientSchedule.BYPASS
            else None
        )
        if quiet_until is not None:
            delivery.next_retry_at = quiet_until
            delivery.wait_reason = WaitReason.RECIPIENT_SCHEDULE
            journal.record_delivery(
                session, notification, delivery, JournalStep.DELIVER,
            )
            # Causality flag: the deferral pushes the delivery past
            # the notification's expiry -> step-0 will EXPIRE it
            # before it ever sends. Deliberate (a reminder deferred
            # past its anchor must die, not arrive late), but the log
            # must show WHY it died.
            beyond_expiry = (
                notification.expiry_at is not None
                and quiet_until > notification.expiry_at
            )
            logger.info(
                "delivery_schedule_deferred",
                delivery_id=str(delivery.id),
                recipient_id=str(recipient.id),
                until=quiet_until.isoformat(),
                beyond_expiry=beyond_expiry,
            )
            continue

        formatter = get_formatter(delivery.channel)
        tasks.append(
            _deliver_single(
                semaphore, formatter, notification, delivery, recipient,
                content_html=(
                    content_html if delivery.channel == DeliveryChannel.EMAIL
                    else None
                ),
                file=file,
            )
        )

    if tasks:
        # EVERY DELIVERY TO ITS END BEFORE THE ATTEMPT DECIDES (TX-3).
        # Plain gather raised the first exception at once while the
        # others ran on -- calling the provider, journaling its answer --
        # after the attempt had rolled back. Cancelling them instead
        # could cut one after the provider accepted and before its
        # journal row: out, not journaled, sent again by the next
        # attempt. So each runs to its end and journals its answer
        # first, the next attempt reads it (journal.accepted_answers) and
        # does not send twice; then the first exception is raised -- a
        # cancellation (a BaseException) before any other, so a stop of
        # the worker is never swallowed.
        gathered = await asyncio.gather(*tasks, return_exceptions=True)
        failures = [r for r in gathered if isinstance(r, BaseException)]
        stops = [f for f in failures if not isinstance(f, Exception)]
        if stops:
            raise stops[0]
        if failures:
            raise failures[0]
        results = [
            r for r in gathered if not isinstance(r, BaseException)
        ]

        # Apply results to delivery objects (sequential, session-safe).
        for delivery, outcome in results:
            _apply_outcome(
                session, notification, delivery, outcome,
                waited=delivery.id in waited,
            )

    await session.flush()
    return len(deliveries) == portion


def _apply_outcome(
    session: AsyncSession,
    notification: Notification,
    delivery: NotificationDelivery,
    outcome: "_DeliveryOutcome",
    *,
    waited: bool = False,
) -> None:
    """Apply what a call came to to its delivery, with its journal row:
    a letter's (deliver_notification) and a model's (settle_model_call).
    `waited` -- an edit that came back from a wait for its message."""
    if outcome.superseded:
        # An edit overtaken by a later one (TI-5): not a send.
        delivery.status = DeliveryStatus.SUPERSEDED
    elif outcome.busy:
        # Another call is changing the edit's message (TI-5): no
        # attempt spent. ONE wait, one row and one push, however
        # many attempts find the message busy.
        delivery.next_retry_at = datetime.now(UTC) + timedelta(
            seconds=(
                _EDIT_NEXT_WAIT_SECONDS if waited
                else _EDIT_FIRST_WAIT_SECONDS
            ),
        )
        delivery.wait_reason = WaitReason.MESSAGE_QUEUE
        session.info[EDIT_ASKS_AGAIN_AT] = delivery.next_retry_at
        if waited:
            return
    elif outcome.failure_class is not None:
        delivery.status = DeliveryStatus.FAILED
        delivery.failure_class = outcome.failure_class
        delivery.error_message = outcome.error
    elif outcome.retry_after is not None:
        # -- Channel rate limit (429): defer, don't burn --
        budget = settings.notification_max_rate_limit_deferrals
        if delivery.rate_limit_deferrals < budget:
            delivery.rate_limit_deferrals += 1
            # CAP the honored server wait (Phase 2.3):
            # retry_after is UNTRUSTED channel output steering
            # our scheduler -- a pathological value (ms-vs-s
            # mixup, buggy server) must not park the delivery
            # for hours. The ceiling is a dedicated TRUST knob
            # (max_retry_after), deliberately generous so that
            # capping stays EXCEPTIONAL: capped=true below
            # means "the channel asked to wait longer than we
            # are willing to honor" -- overriding the very
            # server that rate-limits us is the road to bot
            # bans if it ever becomes routine. Pairs with
            # rate_limit_deferrals as a promotion signal for
            # the broadcast-hardening backlog. A LEGITIMATE
            # wait beyond the cap burns the deferral budget in
            # cap-sized bites and ends in an explicit FAILED
            # with full history -- better observability than
            # silently parking on a value we cannot verify.
            honored = min(
                outcome.retry_after,
                float(settings.notification_max_retry_after_seconds),
            )
            capped = outcome.retry_after > honored
            # Jitter on top (added AFTER the cap -- the jitter
            # is ours, not the server's): every delivery
            # deferred by one burst must NOT wake in the same
            # tick and 429 again (thundering herd).
            # PROPORTIONAL (Phase 3a item 7): a fixed 1-2s
            # spreads a 3s wait fine and a 3000s flood wait not
            # at all -- the spread must scale with the wait.
            # ONE-SIDED (fix D): uniform(0, max) never wakes a
            # delivery EARLIER than the server asked; the
            # effective ceiling is cap x (1 + max fraction) =
            # cap x 1.5 (documented on the cap knob in
            # app/core/config.py).
            delay = honored * (
                1.0 + random.uniform(
                    0.0, _RATE_LIMIT_JITTER_MAX_FRACTION,
                )
            )
            next_retry_at = datetime.now(UTC) + timedelta(
                seconds=delay,
            )
            delivery.next_retry_at = next_retry_at
            delivery.wait_reason = WaitReason.PROVIDER_RATE_LIMIT
            # The provider's words go into the record on EVERY
            # deferral (F1.3), not only when the budget runs out:
            # "where did it tear" is answered by the row.
            delivery.error_message = outcome.error
            # Same causality flag as the quiet-hours gate: the
            # deferral pushes the delivery past expiry -> the
            # step-0 sweep will EXPIRE it, deliberately.
            beyond_expiry = (
                notification.expiry_at is not None
                and next_retry_at > notification.expiry_at
            )
            logger.info(
                "delivery_rate_limit_deferred",
                delivery_id=str(delivery.id),
                retry_after=outcome.retry_after,
                capped=capped,
                deferrals=delivery.rate_limit_deferrals,
                budget=budget,
                beyond_expiry=beyond_expiry,
            )
        else:
            # Budget exhausted: this 429 degrades to a regular
            # transient failure -- the attempts budget takes
            # over, which is finite (no infinite deferral).
            logger.warning(
                "delivery_rate_limit_budget_exhausted",
                delivery_id=str(delivery.id),
                deferrals=delivery.rate_limit_deferrals,
                budget=budget,
            )
            _apply_transient_failure(notification, delivery, outcome.error)
    elif outcome.success:
        delivery.attempts += 1
        delivery.status = DeliveryStatus.SENT
        delivery.sent_at = datetime.now(UTC)
        if outcome.in_app is not None:
            _keep_in_app_text(session, delivery, outcome.in_app)
    elif outcome.repeatable and delivery.attempts == 0:
        # An edit without an answer: its buttons may be on the
        # screen, and their presses are dropped until it is answered
        # (app/telegram/messages.py). No attempt spent (H1): the call
        # and its repeat are one, and the budget of the type and its
        # pauses begin after it.
        delivery.error_message = outcome.error
        delivery.next_retry_at = datetime.now(UTC) + timedelta(
            seconds=EDIT_AGAIN_SECONDS,
        )
        delivery.wait_reason = WaitReason.TRANSIENT_BACKOFF
        session.info[EDIT_ASKS_AGAIN_AT] = delivery.next_retry_at
    else:
        _apply_transient_failure(notification, delivery, outcome.error)
    journal.record_delivery(
        session, notification, delivery, JournalStep.DELIVER,
    )


def _keep_in_app_text(
    session: AsyncSession,
    delivery: NotificationDelivery,
    letter: InAppLetter,
) -> None:
    """Keep an in_app delivery's inbox text (E) in the transaction that
    makes it SENT: the delivery is SENT with its text or not at all. The
    text holds the fields the sheet rendered -- one of the two may be
    NULL, the inbox then taking the job's own (R-2); at least one is
    there (ck_in_app_texts_some)."""
    session.add(InAppText(
        delivery_id=delivery.id, title=letter.title, body=letter.body,
    ))


def _keep_rendered_in_app(
    session: AsyncSession,
    notification: Notification,
    delivery: NotificationDelivery,
    recipient: Recipient,
) -> None:
    """The inbox text of an in_app delivery closed SENT from the journal
    (TX-3): the attempt that rendered it tore, and its row went with the
    rollback -- rendered again for the recipient (render_in_app: no
    channel call, the same inputs) and kept in the transaction of the
    SENT. Nothing when the type has no in_app sheet or none of its
    fields rendered. One copy for the next attempt (deliver_notification)
    and for every closing path (close_waiting_deliveries, R-2)."""
    inbox_text = render_in_app(notification, recipient)
    if inbox_text is not None:
        _keep_in_app_text(session, delivery, inbox_text)


def _close_accepted(delivery: NotificationDelivery, accepted_at: datetime) -> None:
    """Close a waiting delivery the channel already accepted: SENT at
    the moment it was accepted, counted as the attempt that sent it --
    the state the rolled-back attempt would have committed."""
    delivery.next_retry_at = None
    delivery.wait_reason = None
    delivery.attempts += 1
    delivery.status = DeliveryStatus.SENT
    delivery.sent_at = accepted_at


def _apply_transient_failure(
    notification: Notification,
    delivery: NotificationDelivery,
    error: str | None,
) -> None:
    """Apply one transient failure: burn an attempt, gate or fail.

    Shared by the regular transient path and the exhausted-budget 429
    path (a 429 past the deferral budget behaves exactly like any
    other transient error).

    The ceiling and the backoff base are the JOB's -- its type's, as
    snapshotted at intake (H1, spec §9.7); the cap is the deploy's.
    """
    delivery.attempts += 1
    delivery.error_message = error
    if delivery.attempts >= notification.retry_max_attempts:
        delivery.status = DeliveryStatus.FAILED
        delivery.failure_class = FailureClass.TRANSIENT_EXHAUSTED
    else:
        # Exponential backoff gate: base * 2**(attempts-1),
        # capped. Without it all attempts burned within one
        # poll interval (review 1.1).
        backoff_seconds = min(
            notification.retry_backoff_seconds
            * 2 ** (delivery.attempts - 1),
            settings.notification_retry_backoff_max_seconds,
        )
        delivery.next_retry_at = datetime.now(UTC) + timedelta(
            seconds=backoff_seconds,
        )
        delivery.wait_reason = WaitReason.TRANSIENT_BACKOFF


def _failure_class_of(exc: PermanentDeliveryError) -> FailureClass:
    """The failure class a permanent channel exception stands for."""
    if isinstance(exc, ConfigurationError):
        return FailureClass.CONFIGURATION
    if isinstance(exc, NoAddressError):
        return FailureClass.NO_ADDRESS
    if isinstance(exc, MessageRejectedError):
        return FailureClass.MESSAGE_REJECTED
    if isinstance(exc, MessageGoneError):
        return FailureClass.MESSAGE_GONE
    # PermanentDeliveryError refuses construction; another subclass
    # added without a class must fail loudly here, not pick one.
    raise TypeError(f"no failure class for {type(exc).__name__}")


class _DeliveryOutcome:
    """Result of a single delivery attempt."""

    __slots__ = (
        "busy",
        "error",
        "failure_class",
        "in_app",
        "repeatable",
        "retry_after",
        "success",
        "superseded",
        "unanswered",
    )

    def __init__(
        self,
        *,
        success: bool = False,
        failure_class: FailureClass | None = None,
        error: str | None = None,
        retry_after: float | None = None,
        in_app: InAppLetter | None = None,
        superseded: bool = False,
        busy: bool = False,
        unanswered: bool = False,
        repeatable: bool = False,
    ) -> None:
        self.success = success
        # An edit Telegram was not asked about (TI-5): overtaken, or its
        # message is in another call.
        self.superseded = superseded
        self.busy = busy
        # An edit Telegram may have carried out: nobody knows (FIX-F1).
        self.unanswered = unanswered
        # ... for the first time: its one repeat has not been given. The
        # mark of the message says it (Claim.unanswered), so there is one
        # repeat for a delivery whatever comes between.
        self.repeatable = repeatable
        # Non-None marks a permanent failure: its class, decided once.
        self.failure_class = failure_class
        self.error = error
        # Non-None marks a channel rate limit (429): the server-named
        # wait in seconds. Handled by the apply loop against the
        # deferral budget.
        self.retry_after = retry_after
        # The inbox text an in_app delivery rendered (E): kept with the
        # SENT it comes with, in the attempt's session.
        self.in_app = in_app


# How much longer than its call an edit holds its message (TI-5): the lease
# ends by itself only when the process that took it is gone.
_EDIT_LEASE_MARGIN_SECONDS = 10.0

# How soon an edit asks again for a message in another call: at first about as
# long as a call takes -- a person is looking at the message --, then once a
# second. By this process's clock alone, and not to the end of the lease: that
# is far longer than the call, and by the clock of the database.
_EDIT_FIRST_WAIT_SECONDS = 0.25
_EDIT_NEXT_WAIT_SECONDS = 1.0

# How soon an edit without an answer tries again the first time, whatever the
# pause of its type: made twice it is one edit, no second letter. That try
# spends no attempt; those after it have the pauses of the type, from the first.
EDIT_AGAIN_SECONDS = 1.0

# session.info key: when the edit this attempt put off asks again -- the
# processor's, once the attempt is committed (app/engine/processor.py).
EDIT_ASKS_AGAIN_AT = "edit_asks_again_at"

# Why an edit is refused with no call to Telegram (claim_edit).
_NO_EDIT = {
    NoEdit.GONE: "comms no longer remembers the message",
    NoEdit.ANOTHER_BOT: "the message was sent by another bot",
    NoEdit.ANOTHER_CHAT: "the message is in another chat than theirs",
}


async def _deliver_single(
    semaphore: AbstractAsyncContextManager[Any],
    formatter: ChannelFormatter | ModelChannel,
    notification: Notification,
    delivery: NotificationDelivery,
    recipient: Recipient | AddressLetter | None,
    call: LLMCall | None = None,
    *,
    content_html: str | None = None,
    file: InboundFile | None = None,
    answers: AbstractAsyncContextManager[Any] | None = None,
) -> tuple[NotificationDelivery, _DeliveryOutcome]:
    """Deliver a single notification with concurrency control.

    THE LLM DELIVERY (P5-1) runs here too -- this is the one place a
    channel exception becomes a failure class. With `call` the channel
    is ASKED (ModelChannel.ask, the letter and the job's sets) and its
    answer is stored with the journal row (journal.record_channel_answer)
    -- a delivery is SENT only with its answer stored. Its bound is the
    channel's own, LLM_DELIVER_TIMEOUT_SECONDS for each set of the job's
    list: the lanes' 30 is email's and telegram's, and a model writes for
    longer (app/core/channels.py own_deliver_timeout). It is called with no
    session open and its slot already taken (ask_model); `answers` bounds how
    many answers are written at once.

    KNOWN CEILING (acknowledged by design -- P5-1, P5-L, the places of a
    lane):
      1. Mechanics: an llm call holds one of its lane's places
         (lane_jobs) and one of its slots for up to
         LLM_DELIVER_TIMEOUT_SECONDS for each set of its list. The
         lane's other jobs go on in the rest -- until as many model
         calls as the lane has places are in work at once: then every
         job of the lane waits behind them, a login code by email too,
         if the profile put both kinds in one lane. In bulk (one place)
         that is a single call.
      2. Status: acknowledged by design.
      3. Backlog ref: none -- the choice of lane is the product's, and
         deploy/INTEGRATION.md tells it where an llm type belongs.
      4. Promotion trigger (observable): the worker's startup line
         `lane_mixes_llm` (app/worker.py), which names every lane that
         carries llm types beside types for people, together with an
         `oldest_ready_seconds` of that lane (GET /api/v1/lanes/depth)
         above its poll interval.
      5. Agreed fix: the product moves its llm types to a lane without
         types for people and with more than one place, and gives that
         lane the places it needs (RS1, types.yaml `lanes`).
      6. Rejected: refusing a lane that mixes the two at startup (a red
         start on a valid profile; the choice of lane is the product's);
         raising the lanes' timeouts to the model's (the interactive
         email would wait minutes for a dead provider); a lane of comms'
         own for llm (the lanes are a closed set, spec §8); places of a
         lane kept apart for llm calls (a decision by the job's kind
         inside a lane's run -- the lane is the product's one word on
         that, spec §8.3); more places than slots (a place beyond the
         slots only waits for one).

    Runs formatter.deliver() under semaphore with the timeout of the
    job's lane (P4-3, spec §8.5) -- inside the slot, so a call waiting
    for one is not timed; startup holds every lane's timeout above the
    client timeout of every live channel (app/core/config.py
    deliver_timeout_problems), so the client's own error, which still
    tells a call that never reached the provider from one left without
    an answer, comes first. Does NOT
    touch the attempt's SQLAlchemy session -- only the external call and
    the journal: whatever the channel answered is written in its OWN
    transaction right here, before the attempt goes on
    (journal.record_channel_answer). Returns (delivery, outcome) for the
    caller to apply to the attempt's session.

    `content_html`: the HTML of the letter's content (M-3), only for a
    person's email whose job carried it -- the channel then sends it in
    the brand's frame (ContentChannel.deliver_content).

    A TELEGRAM MESSAGE WITH A FILE, OR AN EDIT OF ONE (TI-5): `file` -- what
    the job's `telegram.file` still names. An edit takes its message first
    (app/telegram/messages.py claim_edit, a transaction of its own, over
    before the call): overtaken by a later edit, or told to wait, it does
    not reach the channel and leaves no answer in the journal. A message
    taken is given back with the answer (record_channel_answer) -- in the
    session the answer has anyway, so the slot holds one at a time.

    REFUSED BY COMMS (`refusal`): an edit whose message is not there for the
    person, or a file no longer kept. The delivery fails with its class;
    Telegram was not asked, so there is no answer to journal, and nothing
    was taken.
    """
    llm_answer: LLMAnswer | None = None
    message: TelegramMessage | None = None
    telegram = notification.telegram or {}
    if delivery.channel != DeliveryChannel.TELEGRAM:
        telegram = {}
    held: Claim | None = None
    refusal: PermanentDeliveryError | None = None
    timeout: float
    if call is None:
        timeout = settings.lane_deliver_timeout(Lane(notification.lane))
    else:
        timeout = model_call_seconds(len(call.sets), call.audio is not None)
    async with semaphore:
        if "edit_of" in telegram:
            assert isinstance(recipient, Recipient)
            claimed = await claim_edit(
                UUID(telegram["edit_of"]), job=notification.id,
                seconds=timeout + _EDIT_LEASE_MARGIN_SECONDS,
                chat=cast(MessageChannel, formatter).chat_with(recipient),
            )
            if claimed is NoEdit.SUPERSEDED:
                logger.info("delivery_superseded", delivery_id=str(delivery.id))
                return delivery, _DeliveryOutcome(superseded=True)
            if claimed is NoEdit.BUSY:
                return delivery, _DeliveryOutcome(busy=True)
            if isinstance(claimed, Claim):
                held = claimed
            else:
                refusal = MessageGoneError(_NO_EDIT[claimed])
        elif "file" in telegram and file is None:
            refusal = MessageRejectedError("comms no longer keeps the file")
        try:
            if refusal is not None:
                raise refusal
            # The two shapes of a channel: a person's channel is given a
            # recipient, the model channel a call -- the caller passes
            # exactly one of the two (deliver_notification).
            if isinstance(recipient, AddressLetter):
                # An address outside the address book (A-3).
                success = await asyncio.wait_for(
                    cast(AddressChannel, formatter).deliver_to_address(
                        notification, delivery, recipient,
                    ),
                    timeout=timeout,
                )
            elif content_html is not None:
                # An email with the HTML of its content (M-3).
                assert isinstance(recipient, Recipient)
                success = await asyncio.wait_for(
                    cast(ContentChannel, formatter).deliver_content(
                        notification, delivery, recipient, content_html,
                    ),
                    timeout=timeout,
                )
            elif held is not None:
                assert isinstance(recipient, Recipient)
                success = await asyncio.wait_for(
                    cast(MessageChannel, formatter).deliver_edit(
                        notification, delivery, recipient, held,
                    ),
                    timeout=timeout,
                )
            elif "file" in telegram:
                assert isinstance(recipient, Recipient) and file is not None
                success = await asyncio.wait_for(
                    cast(MessageChannel, formatter).deliver_file(
                        notification, delivery, recipient, file,
                    ),
                    timeout=timeout,
                )
            elif call is None:
                assert recipient is not None
                success = await asyncio.wait_for(
                    cast(ChannelFormatter, formatter).deliver(
                        notification, delivery, recipient,
                    ),
                    timeout=timeout,
                )
            else:
                assert call.letter is not None
                reply = await asyncio.wait_for(
                    cast(ModelChannel, formatter).ask(
                        call.letter, call.sets, call.audio,
                    ),
                    timeout=timeout,
                )
                llm_answer = _answer_row(call, reply)
                success = True
        except PermanentDeliveryError as exc:
            # THE one place a channel exception becomes a failure class:
            # the exception's type is the class (formatters raise only
            # the subclasses -- the base refuses construction).
            failure_class = _failure_class_of(exc)
            # A dead channel is LOUD (spec §5.6): every message will die
            # the same way until the deploy changes.
            log = (
                logger.error
                if failure_class is FailureClass.CONFIGURATION
                else logger.warning
            )
            log(
                "delivery_permanent_failure",
                delivery_id=str(delivery.id),
                channel=delivery.channel,
                failure_class=failure_class.value,
                error=exception_text(exc)[:200],
            )
            answer = journal.answer_of(exc, failure_class)
            outcome = _DeliveryOutcome(
                failure_class=failure_class,
                error=journal.answer_text(answer, exc),
            )
            if exc is refusal:
                return delivery, outcome
        except RateLimitedError as exc:
            # Deliberately no log here: whether this becomes a deferral
            # or degrades to a transient failure is decided in the
            # apply loop (it owns the budget counter) -- that decision
            # log is the valuable one, and doubling it would be noise.
            answer = journal.answer_of(exc)
            outcome = _DeliveryOutcome(
                error=journal.answer_text(answer, exc),
                retry_after=exc.retry_after,
                # Not carried out this time; the time before may have been.
                unanswered=held is not None and held.unanswered,
            )
        except TimeoutError as exc:
            logger.warning(
                "delivery_timeout",
                delivery_id=str(delivery.id),
                channel=delivery.channel,
                timeout=timeout,
            )
            outcome = _DeliveryOutcome(
                error=f"Timeout after {timeout}s",
                unanswered=held is not None,
                repeatable=held is not None and not held.unanswered,
            )
            answer = journal.answer_of(exc)
        except Exception as exc:
            # Not logger.exception(): the renderer would print the chain
            # raw, and the telegram network error carries the bot token
            # in its text and in its __cause__. Same event, same level,
            # same `exception` key -- redacted (app/core/sanitize.py).
            logger.error(
                "delivery_error",
                delivery_id=str(delivery.id),
                channel=delivery.channel,
                exception=sanitized_traceback(exc),
            )
            # error_message by the journal's rule (H8): this is comms' own
            # exception, so its class and place -- never its text.
            answer = journal.answer_of(exc)
            outcome = _DeliveryOutcome(
                error=journal.answer_text(answer, exc),
                unanswered=held is not None,
                repeatable=held is not None and not held.unanswered,
            )
        else:
            if isinstance(success, TelegramSent):
                # Where the message is, and its buttons (TI-4): kept with
                # the channel's answer.
                assert isinstance(recipient, Recipient)
                message = remembered(
                    success.message,
                    notification_id=notification.id,
                    recipient_id=recipient.id,
                    block=notification.telegram,
                    sent_as=success.sent_as,
                )
            outcome = _DeliveryOutcome(
                success=bool(success),
                in_app=success if isinstance(success, InAppLetter) else None,
            )
            # A letter rendered with fields that did not resolve (TPL-1):
            # their paths go with the channel's answer, into the journal.
            answer = (
                journal.accepted(
                    success.unresolved if isinstance(success, Sent) else ()
                )
                if success
                else journal.Answer(outcome=ChannelAnswer.TRANSIENT)
            )
        stored = await journal.record_channel_answer(
            delivery, answer, llm_answer=llm_answer, message=message,
            edit=None if held is None else EditEnd(
                held,
                taken=notification.telegram if outcome.success else None,
                unanswered=outcome.unanswered,
            ),
            turn=answers,
        )
        if llm_answer is not None and not stored:
            # The model answered and the answer could not be kept: not a
            # SENT without its answer -- transient, asked again.
            outcome = _DeliveryOutcome(
                error="the model answered, but the answer could not be "
                "stored (journal_channel_answer_error in the log)",
            )
        return delivery, outcome


# -----------------------------------------------------------------------------
# A model's job in its three steps (RS1) -- app/engine/processor.py THE CALL
# OF A MODEL runs them
# -----------------------------------------------------------------------------

# How much longer than the call's own bound its lease is: the answer's write,
# and the wait for a turn before it and before the outcome's. A call never
# outlives its lease -- it is cut at its bound.
MODEL_LEASE_MARGIN_SECONDS = 30.0


@dataclass(frozen=True)
class ModelCall:
    """A model's job taken: what is asked, and the lease it is held by --
    notifications.attempt_until as this attempt wrote it."""

    notification: Notification
    delivery: NotificationDelivery
    call: LLMCall
    lease: datetime


async def take_model_call(
    session: AsyncSession, notification: Notification,
) -> ModelCall | None:
    """Take a resolved model's job into its call: the lease is written, the
    caller commits. None -- a model answered already, in an attempt that did
    not get to its outcome: the delivery is closed SENT from the journal and
    nobody is asked. The caller holds the job's row, ready."""
    delivery = (await session.execute(
        select(NotificationDelivery).where(
            NotificationDelivery.notification_id == notification.id,
        )
    )).scalar_one()
    accepted = await journal.accepted_answers(session, [notification.id])
    accepted_at = accepted.get((notification.id, None, delivery.channel))
    if accepted_at is not None:
        _close_accepted(delivery, accepted_at)
        journal.record_delivery(
            session, notification, delivery, JournalStep.DELIVER,
        )
        logger.info(
            "delivery_closed_from_journal",
            delivery_id=str(delivery.id),
            accepted_at=accepted_at.isoformat(),
        )
        return None
    delivery.next_retry_at = None
    delivery.wait_reason = None
    call = await session.get_one(LLMCall, notification.id)
    lease = await session.scalar(
        update(Notification)
        .where(Notification.id == notification.id)
        .values(attempt_until=func.clock_timestamp() + timedelta(
            seconds=model_call_seconds(len(call.sets), call.audio is not None)
            + MODEL_LEASE_MARGIN_SECONDS,
        ))
        .returning(Notification.attempt_until)
        .execution_options(synchronize_session=False)
    )
    assert lease is not None
    return ModelCall(notification, delivery, call, lease)


async def ask_model(
    taken: ModelCall, answers: AbstractAsyncContextManager[Any],
) -> _DeliveryOutcome:
    """The call, with no session open: the caller holds a slot of the lane.
    What the model answered is committed on its own before this returns
    (journal.record_channel_answer), in a turn of `answers`."""
    _, outcome = await _deliver_single(
        nullcontext(), get_model_channel(), taken.notification, taken.delivery,
        None, taken.call, answers=answers,
    )
    return outcome


async def settle_model_call(
    session: AsyncSession, taken: ModelCall, outcome: _DeliveryOutcome,
) -> Notification | None:
    """The outcome of the call onto its delivery, the lease given back; the
    caller folds the job and commits. None -- the lease is no longer this
    attempt's: it ran out, and another attempt or a close has the job.
    Nothing is written then; what the model answered is in the journal."""
    notification = (await session.execute(
        select(Notification)
        .where(
            Notification.id == taken.notification.id,
            Notification.attempt_until == taken.lease,
        )
        .with_for_update(key_share=True)
    )).scalar_one_or_none()
    if notification is None:
        logger.warning(
            "model_call_settled_late",
            notification_id=str(taken.notification.id),
        )
        return None
    notification.attempt_until = None
    delivery = await session.get_one(NotificationDelivery, taken.delivery.id)
    _apply_outcome(session, notification, delivery, outcome)
    await session.flush()
    return notification


async def give_back_model_call(
    session: AsyncSession, notification_id: UUID, lease: datetime,
) -> None:
    """The call was cut short: the job is ready again at once -- unless the
    lease is no longer this one's. The caller commits."""
    await session.execute(
        update(Notification)
        .where(
            Notification.id == notification_id,
            Notification.attempt_until == lease,
        )
        .values(attempt_until=None)
        .execution_options(synchronize_session=False)
    )


def in_no_call() -> ColumnElement[bool]:
    """A job no attempt has in its call to a model: no lease, or one that ran
    out -- its attempt died. By the clock of the database, which wrote it."""
    return or_(
        Notification.attempt_until.is_(None),
        Notification.attempt_until <= func.now(),
    )


def _answer_row(call: LLMCall, reply: LLMReply) -> LLMAnswer:
    """The answer as it is kept: who answered, when, until when."""
    answered_at = datetime.now(UTC)
    return LLMAnswer(
        notification_id=call.notification_id,
        body=reply.body,
        answered_set=reply.set_name,
        answered_provider=reply.provider,
        answered_model=reply.model,
        audio_hash=reply.audio_hash,
        answered_at=answered_at,
        keep_until=answered_at + timedelta(seconds=call.answer_keep_seconds),
    )


# -----------------------------------------------------------------------------
# The parent's outcome -- THE FOLD (F1.3, spec §5.5)
# -----------------------------------------------------------------------------
#
# A notification is one job with many deliveries; its outcome is the
# FOLD of theirs. One rule, applied by rollup_notification and by
# nothing else:
#
#   1. SUPPRESSED and RECIPIENT_INACTIVE deliveries are taken out
#      first: a recipient's decision (a mute) and a product's decision
#      (deactivated or deleted, F1.4) are neither a delivery nor a
#      failure. If nothing else is left: SUPPRESSED when any recipient
#      muted it, otherwise NO_RECIPIENTS -- by send time the product
#      had removed everyone. Never FAILED.
#   2. Any delivery still PENDING -> the job stays PROCESSING.
#   3. Every remaining delivery SENT                 -> SENT.
#   4. At least one SENT and at least one not sent   -> PARTIAL_SENT.
#   5. None SENT: any FAILED -> FAILED; else any EXPIRED -> EXPIRED;
#      else CANCELLED. (A failure is what a product must act on, so it
#      outranks the two outcomes that were decided on purpose.)
#   6. No deliveries at all -> NO_RECIPIENTS: the recipients the
#      deliveries were made for are gone (ON DELETE CASCADE removed
#      them), so the audience is empty -- the same outcome as an empty
#      resolve, not an anomaly FAILED.
#
# EXPIRY AND CANCELLATION GO THROUGH THE DELIVERIES (close_notifications
# below): the waiting deliveries get the outcome (or SENT, when the
# channel already accepted them), then the job is folded by the same
# rule. A job half of which went out before its
# expiry is PARTIAL_SENT, not EXPIRED. Only a job with no deliveries
# yet (PENDING, not resolved) takes EXPIRED / CANCELLED directly.
#
# IN FLIGHT: an attempt runs inside the worker's transaction under a
# row lock on the notification (processor.py _attempt_job, FOR NO KEY
# UPDATE -- the lock rule is written at the lock). Expiry, cancellation and
# forgetting lock the same row FOR UPDATE, waiting, not skipping; the
# two modes conflict, so these apply to the state AFTER the attempt:
# what was sent stays sent, what is still waiting is closed -- and a
# waiting delivery the channel already accepted is closed SENT, not
# with the closing outcome (journal.accepted_answers), because the
# letter went out. A MODEL'S JOB (RS1) is held through its call by a
# lease, not by a row: expiry passes it by, cancellation waits for the
# lease (close_notifications), and forgetting never meets it -- its
# delivery has no recipient.
#
# THE ORDER OF ROW LOCKS (H7): a path that locks MORE THAN ONE job row
# locks them in ascending id -- ORDER BY notifications.id under the FOR
# UPDATE; Postgres sorts before it locks (LockRows over Sort), so the
# rows are taken in that order. Two such paths over overlapping sets
# then queue on the first row they share and never hold each other's
# next one: no 40P01. A deadlock is retried by the consumer since TX-1
# (app/core/database.py is_transient_db_error; asyncpg's
# DeadlockDetectedError reaches SQLAlchemy as a bare DBAPIError with
# SQLSTATE 40P01, which the rule reads), but a retry costs the stream
# its inline backoff, and a path the order keeps free of deadlocks does
# not pay it. The paths: close_notifications (expiry, cancellation)
# and withdraw_recipient (forgetting), which locks EVERY job it will
# write, finished ones included, before its mass updates. The batch
# delete of retention takes its jobs in the same order, through the
# primary key (_id_in_batch: id = ANY(ARRAY), whose keys an index scan
# walks sorted), and its cascade reaches a job's deliveries and journal
# only after the job -- so forgetting and retention queue on a job row,
# never on its children (tests/test_lock_order.py). Retention is the one
# deleter of jobs since R-1.


def first_waiting_delivery(
    notification_id: Any, *conditions: ColumnElement[bool],
) -> Select[tuple[UUID]]:
    """The id of a job's first waiting delivery, or no row: THE probe of
    "does the job still wait?" (H14) -- the fold (rollup_notification)
    and, correlated to the job row, a lane's selection and its depth
    (app/engine/processor.py ready_now).

    ORDERED BY THE COLUMNS OF ix_notification_deliveries_status (status,
    notification_id, id), migrations 0027/0029, with LIMIT 1. The order
    is what holds the path. An EXISTS lets the planner bet that a scan
    meets a match early -- with fresh statistics on a send of 50 000
    deliveries it estimates ~500 waiting rows of the job and prices a
    sequential scan at 1/500 of the table, and on the worst order (the
    job's waiting row last in the heap) it reads all of it: 720 buffers
    against 4 (measured, H14 report). Correlated, an EXISTS can also be
    hashed: every waiting delivery of every job read once to build the
    hash (4 993 buffers on stale statistics, measured). Ordered and
    limited, a sequential scan must read and sort every match before the
    first row; and a scalar subquery is not hashed. On every statistics
    measured -- 16 states, the one CI H13 met among them (statistics
    taken when nothing waited, the waiting rows and as many dead entries
    back since) -- the planner takes the status index: 4-7 buffers
    (tests/test_h9_release.py TestTheProbePlan,
    tests/test_waiting_probe.py).

    KNOWN CEILING (acknowledged by design -- H14 FIX, the paths left when
    the status index is not chosen):
      1. Mechanics: the form holds its path only while the planner takes
         ix_notification_deliveries_status. With the status an EQUALITY,
         status and notification_id are constants of the query and the
         order reduces to id, which the primary key gives: if that index
         is not chosen, the other path is a walk of the whole primary
         key -- up to 50 209 buffers here and 190 957 for the portion
         select (deliver_notification, same mechanism), measured with
         the status index dropped in a rolled back transaction. (The
         second such path, through the old ix_notification_deliveries_
         inbox -- every waiting delivery of every job, up to 18 825
         buffers, the plan CI H13 caught: Plan Rows 1, 10 002 entries,
         652 buffers -- is CLOSED, by schema: migration 0031 replaced
         that index with ix_notification_deliveries_unread, which holds
         sent, unread rows only, so no waiting delivery is in it; and
         the recipient index forgetting reads by has no status.
         tests/test_unread_index.py holds it, on the planner's whole
         set of paths.) What made the status index lose in H13 is not
         established.
      2. Status: acknowledged by design.
      3. Backlog ref: none -- no form found that closes the primary
         key's walk without losing the ordinary path (below).
      4. Promotion trigger (observable): a plan of this probe, of a
         lane's selection or depth (ready_now), or of the portion select
         that is not on ix_notification_deliveries_status -- in a CI
         plan test or an EXPLAIN on a box.
      5. Agreed fix: open for the primary key's walk.
      6. Rejected: the status as a closed range (status >= 'pending'
         AND <= 'pending'), which keeps the order off the primary key
         -- but ready_now on fresh statistics then takes
         ix_notification_deliveries_notification_id (the job's every
         delivery, 77-83 buffers against 4) and the portion select reads
         47-53 buffers against 4 in ordinary conditions (the scan runs
         past the job's rows into other jobs' waiting ones until the
         portion is full); EXISTS (above).
    """
    return (
        select(NotificationDelivery.id)
        .where(
            NotificationDelivery.notification_id == notification_id,
            NotificationDelivery.status == DeliveryStatus.PENDING,
            *conditions,
        )
        .order_by(
            NotificationDelivery.status,
            NotificationDelivery.notification_id,
            NotificationDelivery.id,
        )
        .limit(1)
    )


async def rollup_notification(
    session: AsyncSession,
    notification: Notification,
    step: JournalStep = JournalStep.ROLLUP,
) -> None:
    """Fold the deliveries' outcomes into the job's (see THE FOLD).

    Acts on PROCESSING only: every other status is either not resolved
    yet or already an outcome, and an outcome is never re-decided.

    Args:
        session: Active DB session (caller commits).
        notification: The notification to roll up.
        step: The journal step the fold is recorded under -- the
            pipeline's rollup, or the closing path that called it.
    """
    if notification.status != NotificationStatus.PROCESSING:
        return

    # A delivery still waiting decides alone (H9): the fold of any set
    # that holds a PENDING is "still open" (_fold), so the set is read
    # only once none waits. After every portion but the last (H7) one
    # probe -- first_waiting_delivery, the first entry of the job's
    # waiting range of ix_notification_deliveries_status -- instead of a
    # read of every delivery of the job: the square H7 took off
    # accepted_answers.
    if await session.scalar(first_waiting_delivery(notification.id)) is not None:
        return

    stmt = (
        select(NotificationDelivery.status)
        .where(NotificationDelivery.notification_id == notification.id)
        # Only DISTINCT statuses: the verdict needs the set, not one
        # row per delivery (Phase 2.2 -- constant-size result).
        .distinct()
    )
    result = await session.execute(stmt)
    statuses = {row[0] for row in result.all()}

    verdict = _fold(statuses)
    if verdict is None:
        return
    notification.status = verdict
    # A lease that ran out: its attempt died in the call (RS1).
    notification.attempt_until = None
    journal.record_job(session, notification, step)
    await forget_letters(session, notification)
    await session.flush()
    logger.info(
        "notification_rollup",
        notification_id=str(notification.id),
        status=notification.status,
    )


async def forget_letters(
    session: AsyncSession, notification: Notification,
) -> None:
    """What a job keeps only until its outcome, cleared at it: the
    model's letter (forget_llm_letter), the sign-in's letter
    (forget_login_letter) and the address of a product's letter
    (forget_address_letter, G2). Called beside the three transitions that give
    a job its outcome, under its row lock -- see forget_llm_letter."""
    await forget_llm_letter(session, notification)
    await forget_login_letter(session, notification)
    await forget_address_letter(session, notification)


async def forget_login_letter(
    session: AsyncSession, notification: Notification,
) -> None:
    """Clear the address, the masked code and the label of a sign-in's
    letter that reached its outcome (A-3): they were only ever needed to
    send it. The language stays. A no-op for a job of another type, and
    for one still active. The caller holds the job's row lock; the row
    written is login_letters, whose other writers are intake and the
    cascade -- its foreign key is not changed, so the UPDATE takes no
    lock on the job."""
    if notification.type != LOGIN_LETTER_TYPE:
        return
    if notification.status in (
        NotificationStatus.PENDING, NotificationStatus.PROCESSING,
    ):
        return
    await session.execute(
        update(LoginLetter)
        .where(
            LoginLetter.notification_id == notification.id,
            LoginLetter.address.is_not(None),
        )
        .values(address=None, code=None, link_label=None)
    )


async def forget_address_letter(
    session: AsyncSession, notification: Notification,
) -> None:
    """Clear the address of a product's letter that reached its outcome
    (G2): it was only ever needed to send it. The language stays. A
    no-op for another job, and for one still active. As
    forget_login_letter: the caller holds the job's row lock; the row
    written is address_letters, whose other writers are intake and the
    cascade."""
    if (
        notification.target_type != ADDRESS_TARGET
        or notification.type == LOGIN_LETTER_TYPE
    ):
        return
    if notification.status in (
        NotificationStatus.PENDING, NotificationStatus.PROCESSING,
    ):
        return
    await session.execute(
        update(ProductAddressLetter)
        .where(
            ProductAddressLetter.notification_id == notification.id,
            ProductAddressLetter.address.is_not(None),
        )
        .values(address=None)
    )


async def _address_letter(
    session: AsyncSession, notification: Notification,
) -> AddressLetter:
    """The letter of a job of the target "address": the sign-in's (A-3),
    its code unmasked for this attempt only -- held in memory, never
    written back; or a product's (G2), its address and language. A job
    still waiting has its letter (forget_letters clears it only at the
    outcome)."""
    if notification.type != LOGIN_LETTER_TYPE:
        product = await session.get(ProductAddressLetter, notification.id)
        assert product is not None and product.address is not None
        return AddressLetter(
            address=product.address,
            code=None,
            link_label=None,
            language=product.language,
        )
    row = await session.get(LoginLetter, notification.id)
    assert row is not None and row.address is not None and row.code is not None
    return AddressLetter(
        address=row.address,
        code=unmask_code(row.code, str(notification.id)),
        link_label=row.link_label,
        language=row.language,
    )


async def forget_llm_letter(
    session: AsyncSession, notification: Notification,
) -> None:
    """Clear the model's letter of a job that reached its outcome (P5-1,
    spec §14.12 item 5), and the link to its audio body with it (P5-2):
    both were only ever needed to ask; the letter's hash stays
    (llm_calls.letter_hash), and the body's is on the answer. A no-op
    for a job for people, and for one still active.

    Called beside the three transitions that give an llm job its
    outcome: the fold (rollup_notification -- the attempt, expiry and
    cancellation of a resolved job, the pipeline's ceiling), the direct
    close of a job not resolved yet (close_notifications), and the
    ceiling's close of a job whose resolve failed
    (app/engine/processor.py _close_at_ceiling). The caller holds the
    job's row lock. The row written is llm_calls, whose other writers are
    intake and the cascade -- and its foreign key is not changed, so the
    UPDATE takes no lock on the job.
    """
    if not is_llm_route(notification.channels):
        return
    if notification.status in (
        NotificationStatus.PENDING, NotificationStatus.PROCESSING,
    ):
        return
    await session.execute(
        update(LLMCall)
        .where(
            LLMCall.notification_id == notification.id,
            LLMCall.letter.is_not(None),
        )
        # The link to the body goes with the letter (P5-2): a signed URL
        # to a person's voice is not kept past the outcome.
        # ck_llm_calls_audio_with_letter: no link without its letter.
        .values(letter=None, audio=None)
    )


def _fold(statuses: set[str]) -> NotificationStatus | None:
    """THE FOLD over the set of delivery statuses; None = still open."""
    if not statuses:
        return NotificationStatus.NO_RECIPIENTS
    active = statuses - {
        DeliveryStatus.SUPPRESSED, DeliveryStatus.RECIPIENT_INACTIVE,
    }
    if not active:
        if DeliveryStatus.SUPPRESSED in statuses:
            return NotificationStatus.SUPPRESSED
        return NotificationStatus.NO_RECIPIENTS
    if DeliveryStatus.PENDING in active:
        return None
    if active == {DeliveryStatus.SENT}:
        return NotificationStatus.SENT
    if active == {DeliveryStatus.SUPERSEDED}:
        # An edit (TI-5): its job has this one delivery.
        return NotificationStatus.SUPERSEDED
    if DeliveryStatus.SENT in active:
        return NotificationStatus.PARTIAL_SENT
    if DeliveryStatus.FAILED in active:
        return NotificationStatus.FAILED
    if DeliveryStatus.EXPIRED in active:
        return NotificationStatus.EXPIRED
    return NotificationStatus.CANCELLED


# The two outcomes a job can be CLOSED with from outside the attempt,
# and the delivery outcome each gives the deliveries still waiting.
_CLOSING = {
    NotificationStatus.EXPIRED: DeliveryStatus.EXPIRED,
    NotificationStatus.CANCELLED: DeliveryStatus.CANCELLED,
}

# The journal step each closing outcome is recorded under.
_CLOSING_STEP = {
    NotificationStatus.EXPIRED: JournalStep.EXPIRE,
    NotificationStatus.CANCELLED: JournalStep.CANCEL,
}


async def withdraw_recipient(session: AsyncSession, recipient_id: UUID) -> int:
    """Close a deleted recipient's deliveries (F1.4, forgetting).

    Every delivery of theirs still waiting takes RECIPIENT_INACTIVE
    (wait fields cleared) -- or SENT, when the channel already accepted
    it (close_waiting_deliveries) -- and each affected job is folded
    (THE FOLD).
    The jobs are locked FOR UPDATE and the lock is WAITED for, like
    expiry and cancellation: an attempt in flight on a job with
    committed deliveries of theirs finishes first. The FIRST attempt of
    a job has none committed, so this lock does not see it: what orders
    forgetting after that attempt is the tombstone, which runs before
    this function (app/forgetting.py, WHAT HOLDS THE WINDOW). EVERY
    job the mass updates below reach is locked -- finished ones too, in
    ascending id (THE ORDER OF ROW LOCKS): those updates touch the
    deliveries and journal rows of finished jobs that retention deletes
    in batches, and two writers of the same rows
    that took them in two orders would deadlock. Every
    delivery of theirs, finished or not, loses its error_message -- a
    provider's words may quote the address being forgotten -- and every
    journal row of theirs loses its provider_text, for the same reason.

    Returns the number of deliveries closed.

    # KNOWN CEILING (forgetting is one transaction over every job of the
    # person; acknowledged by design):
    #   1. Mechanics: the select below takes FOR UPDATE on EVERY job that
    #      has a delivery of this recipient -- finished ones too, until
    #      retention deletes them -- and holds them all until the
    #      caller's one transaction (forget_recipient: the tombstone, the
    #      deletions, this) commits. A person in many jobs holds that
    #      many job rows at once, and the attempts and sweeps of those
    #      jobs wait behind it. The expiry sweep takes its jobs in
    #      portions (app/engine/processor.py _EXPIRY_PORTION, PERF-1);
    #      this does not.
    #   2. Status: acknowledged by design.
    #   3. Backlog ref: none -- no product forgets a recipient today (no
    #      user_deleted, no DELETE /api/v1/recipients/{id} in aivis or
    #      velo, PERF-1), so the width has no consumer.
    #   4. Promotion trigger: a product starts sending user_deleted or
    #      DELETE /api/v1/recipients/{id}; OR a recipient has more jobs
    #      than one portion of the expiry sweep (_EXPIRY_PORTION).
    #   5. Agreed fix: the caller commits the tombstone, the deletions and
    #      a first portion of jobs, then withdraws the rest in portions,
    #      one commit each, in id order; a repeated forgetting no longer
    #      returns early on a tombstone but withdraws again, so a failure
    #      in the middle is finished by the repeat the consumer or the
    #      product already makes.
    #   6. Rejected: a deferred worker pass over the tombstones -- the
    #      DELETE would be answered before the deliveries are withdrawn;
    #      portions inside the one transaction -- a row lock is held to
    #      the commit, so they would hold exactly as many rows.
    """
    # The lock below waits for an attempt in flight: as long as its hold.
    await wait_for_attempts(session)
    touched = (
        await session.execute(
            select(Notification)
            .where(
                Notification.id.in_(
                    select(NotificationDelivery.notification_id).where(
                        NotificationDelivery.recipient_id == recipient_id,
                    )
                ),
            )
            .order_by(Notification.id)
            .with_for_update()
        )
    ).scalars().all()
    # Read under the locks: no attempt adds or moves a delivery of a
    # locked job.
    waiting_in = set(
        (
            await session.execute(
                select(NotificationDelivery.notification_id).where(
                    NotificationDelivery.recipient_id == recipient_id,
                    NotificationDelivery.status == DeliveryStatus.PENDING,
                )
            )
        ).scalars().all()
    )
    parents = [job for job in touched if job.id in waiting_in]
    closed = 0
    for notification in parents:
        closed += await close_waiting_deliveries(
            session,
            notification,
            DeliveryStatus.RECIPIENT_INACTIVE,
            JournalStep.WITHDRAW,
            NotificationDelivery.recipient_id == recipient_id,
        )
    await session.execute(
        update(NotificationDelivery)
        .where(NotificationDelivery.recipient_id == recipient_id)
        .values(error_message=None)
    )
    # THE ONE EDIT OF THE JOURNAL, and why it is allowed: forgetting
    # outweighs append-only. Append-only is a property of the design;
    # forgetting is an obligation to a person (spec §10.4), within what
    # app/forgetting.py WHAT STAYS names.
    # A provider's words may quote the address being forgotten -- the
    # reason error_message is cleared just above -- and the journal keeps
    # the same words for the same recipient. Only that column, only this
    # recipient; every other field of the row stays, and so does the
    # path. The fence test names this function as the single exception.
    await session.execute(
        update(NotificationTransition)
        .where(
            NotificationTransition.recipient_id == recipient_id,
            NotificationTransition.provider_text.is_not(None),
        )
        .values(provider_text=None)
    )
    for notification in parents:
        await rollup_notification(session, notification, JournalStep.WITHDRAW)
    await session.flush()
    return closed


async def close_notifications(
    session: AsyncSession,
    condition: Any,
    outcome: NotificationStatus,
    *,
    limit: int | None = None,
    after_calls: bool = True,
) -> int:
    """Expire or cancel every ACTIVE job matching `condition` -- or, with
    `limit`, the first `limit` of them in id order: ONE PORTION, for a
    caller that commits between portions (the expiry sweep, PERF-1). The
    order and the lock are the same either way, so portions keep THE
    ORDER OF ROW LOCKS; a portion shorter than `limit` is the last one.

    The waiting deliveries take the outcome (one the channel already
    accepted is closed SENT -- close_waiting_deliveries) and the job is
    folded (see THE FOLD); a job with no deliveries yet takes the
    outcome directly.
    A job already at an outcome is not touched -- that is the guard,
    and a second call is a zero-row no-op. Rows are locked FOR UPDATE
    and the lock is WAITED for: an attempt in flight finishes first --
    in ascending id (THE ORDER OF ROW LOCKS).

    AN ATTEMPT IN ITS CALL TO A MODEL holds no row (RS1): it is waited for by
    its lease, no row locked meanwhile -- the call writes its outcome onto
    the job --, and the jobs are locked once none of them is in a call. A
    call that began between the two gives the locks back and is waited for
    too. `after_calls` False: the caller's `condition` leaves such jobs out
    (in_no_call), and nothing is waited for -- the expiry sweep, which finds
    them at its next pass.

    Returns the number of jobs closed.
    """
    delivery_outcome = _CLOSING[outcome]
    step = _CLOSING_STEP[outcome]
    active = and_(condition, Notification.status.in_(ACTIVE_STATUSES))
    stmt = (
        select(Notification)
        .where(active)
        .order_by(Notification.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if limit is not None:
        stmt = stmt.limit(limit)
    while True:
        if after_calls:
            await _calls_ended(session, active)
        # The lock below waits for an attempt in flight: as long as its hold.
        await wait_for_attempts(session)
        if not after_calls:
            notifications = list((await session.execute(stmt)).scalars().all())
            break
        # In a SAVEPOINT: rolled back to, it gives the row locks back.
        locks = await session.begin_nested()
        notifications = list((await session.execute(stmt)).scalars().all())
        if await _longest_lease(session, active) is None:
            await locks.commit()
            break
        await locks.rollback()
    for notification in notifications:
        if notification.status == NotificationStatus.PENDING:
            # Not resolved: no deliveries exist to carry the outcome.
            notification.status = outcome
            journal.record_job(session, notification, step)
            await forget_letters(session, notification)
            continue
        await close_waiting_deliveries(
            session, notification, delivery_outcome, step,
        )
        await rollup_notification(session, notification, step)
    await session.flush()
    return len(notifications)


# How often a close asks whether a call to a model has ended.
_CALL_POLL_SECONDS = 0.25


async def _longest_lease(
    session: AsyncSession, condition: ColumnElement[bool],
) -> float | None:
    """The seconds left of the longest lease among the jobs of `condition` in
    a call to a model; None -- none of them is in one."""
    left: float | None = await session.scalar(select(func.max(
        func.extract(
            "epoch", Notification.attempt_until - func.clock_timestamp(),
        ),
    )).where(condition, Notification.attempt_until > func.clock_timestamp()))
    return None if left is None else float(left)


async def _calls_ended(
    session: AsyncSession, condition: ColumnElement[bool],
) -> None:
    """Wait until no job of `condition` is in a call to a model, holding no
    row. A lease ends by itself, so the first look says how long this may
    take; past it -- the jobs were asked again and again meanwhile --
    LockHeldError: nothing was closed, and the consumer tries again. Each
    look is a step of the watched loop (app/core/liveness.py)."""
    left = await _longest_lease(session, condition)
    if left is None:
        return
    over = time.monotonic() + left + MODEL_LEASE_MARGIN_SECONDS
    while left is not None:
        if time.monotonic() > over:
            raise LockHeldError("the job is asked of a model again and again")
        liveness.step()
        await asyncio.sleep(_CALL_POLL_SECONDS)
        left = await _longest_lease(session, condition)


async def close_waiting_deliveries(
    session: AsyncSession,
    notification: Notification,
    outcome: DeliveryStatus,
    step: JournalStep,
    *conditions: Any,
    failure_class: FailureClass | None = None,
) -> int:
    """Close the job's waiting deliveries (optionally narrowed by
    `conditions`) with `outcome` -- one journal row per delivery.

    Shared by every path that closes deliveries from outside an attempt:
    expiry, cancellation, forgetting, and the pipeline's ceiling
    (app/engine/processor.py). A waiting delivery the channel already
    accepted -- in an attempt that tore before its commit -- is closed
    SENT instead: the letter went out, and no closing outcome may say
    otherwise. The rest are closed in ONE UPDATE; its RETURNING is the
    loop the journal rows are written from (a mass transition has no
    loop over objects of its own). An accepted in_app delivery gets its
    inbox text here, as it would in the next attempt (R-2).

    The caller holds the job's row lock and folds the job afterwards.
    Returns the number of deliveries closed.
    """
    notification_id = notification.id
    waiting = (
        NotificationDelivery.notification_id == notification_id,
        NotificationDelivery.status == DeliveryStatus.PENDING,
        *conditions,
    )
    closed = 0
    accepted = await journal.accepted_answers(session, [notification_id])
    if accepted:
        sent = [
            delivery for delivery in (
                await session.execute(
                    select(NotificationDelivery).where(*waiting),
                )
            ).scalars().all()
            if (notification_id, delivery.recipient_id, delivery.channel)
            in accepted
        ]
        # The recipients of the accepted in_app deliveries, ONE read for
        # the job: their inbox text is rendered at the close (R-2), as
        # the next attempt would. A tombstone (forgetting) has no locale:
        # the default language.
        inbox_ids = {
            delivery.recipient_id for delivery in sent
            if delivery.channel == DeliveryChannel.IN_APP
            and delivery.recipient_id is not None
        }
        inbox_recipients: dict[UUID, Recipient] = {}
        if inbox_ids:
            inbox_recipients = {
                recipient.id: recipient for recipient in (
                    await session.execute(
                        select(Recipient).where(Recipient.id.in_(inbox_ids)),
                    )
                ).scalars().all()
            }
        for delivery in sent:
            _close_accepted(
                delivery,
                accepted[(notification_id, delivery.recipient_id, delivery.channel)],
            )
            if (
                delivery.channel == DeliveryChannel.IN_APP
                and delivery.recipient_id in inbox_recipients
            ):
                _keep_rendered_in_app(
                    session, notification, delivery,
                    inbox_recipients[delivery.recipient_id],
                )
            journal.record_delivery(session, notification, delivery, step)
            closed += 1
        await session.flush()
    rows = await session.execute(
        update(NotificationDelivery)
        .where(*waiting)
        .values(
            status=outcome,
            failure_class=failure_class,
            next_retry_at=None,
            wait_reason=None,
        )
        .returning(
            NotificationDelivery.recipient_id,
            NotificationDelivery.channel,
            NotificationDelivery.status,
            NotificationDelivery.attempts,
            NotificationDelivery.failure_class,
        )
    )
    closed += journal.record_closed_rows(session, notification_id, rows, step)
    return closed


# ---------------------------------------------------------------------------
# In-app inbox functions (cbshome Sprint 8.3; HTTP surface is Phase 3)
# ---------------------------------------------------------------------------


# Phase 3a item 5: terminal statuses subject to retention -- ALL of
# them (eight since TI-5). PARTIAL_SENT was missing from the original spec list; the
# Phase 3a report flagged it (rows would be immortal: polling never
# picks them up, rollup never returns to them) and Master-chat ruled
# it IN (Phase 3a.1): a partial send is no less finished than a full
# one, and 90 days covers any incident review. Active statuses
# (PENDING / PROCESSING) must never appear here.
_RETENTION_TERMINAL_STATUSES = (
    NotificationStatus.SENT,
    NotificationStatus.PARTIAL_SENT,
    NotificationStatus.FAILED,
    NotificationStatus.EXPIRED,
    NotificationStatus.CANCELLED,
    NotificationStatus.SUPPRESSED,
    NotificationStatus.NO_RECIPIENTS,
    NotificationStatus.SUPERSEDED,
)


# The outcomes retention ages from created_at, not from the latest of
# created_at, scheduled_at and expiry_at (REV-8, A1): the one a job can
# reach before it is due. See delete_terminal_notifications_batch.
_RETENTION_FROM_CREATION_STATUSES = (NotificationStatus.CANCELLED,)


def _retention_age() -> ColumnElement[datetime]:
    """The instant a terminal job's retention counts from -- ONE
    expression, the one KNOWN CEILING BL-3's index would be built on
    (app/engine/processor.py cleanup_terminal_notifications): the
    latest of created_at, scheduled_at and expiry_at (A1), created_at
    for a cancelled job (REV-8). greatest() skips a NULL, so a job with
    no expiry_at ages as before."""
    return case(
        (
            Notification.status.in_(_RETENTION_FROM_CREATION_STATUSES),
            Notification.created_at,
        ),
        else_=func.greatest(
            Notification.created_at,
            Notification.scheduled_at,
            Notification.expiry_at,
        ),
    )


async def delete_terminal_notifications_batch(
    session: AsyncSession,
    *,
    cutoff: datetime,
    limit: int,
) -> int:
    """Delete ONE batch of terminal notifications older than cutoff.

    COMMIT-FREE (P-01: the service never commits) -- returns the
    number of rows deleted in this batch; the caller (the retention
    pass in app/engine/processor.py, fix C) owns the drain loop and
    the per-batch commit. Deliveries follow by FK cascade.

    The batch is picked oldest-first via an IN subquery (ORDER BY
    created_at LIMIT n): DELETE ... LIMIT is not portable SQL, and the
    subquery bounds each transaction to `limit` rows plus their
    cascade -- an unbounded DELETE over a 90-day backlog was rejected
    in the handoff (one long transaction + cascade).

    AGE FROM THE LATER OF created_at AND scheduled_at (REV-2): a job is
    not deleted before it has lived its retention from the moment it
    was due. Measured on created_at alone, a reminder scheduled past
    the horizon was deleted within the hour of its send -- gone from
    the inbox, 404 by its key. AND OF expiry_at (A1): nor before it has
    lived its retention from the last moment it could be delivered.
    Measured without it, a job whose deadline lay past the period -- an
    envelope's absolute expiry_at, a profile's expires_after longer
    than the period -- was deleted while its event could still be
    delivered, its key with it, and a replay of the event was a new job:
    a second letter. Its key is now kept until the deadline and the
    period after it (deploy/INTEGRATION.md "How long comms keeps
    things"); no request is refused for it.

    EXCEPT A CANCELLED JOB (REV-8), which ages from created_at
    (_RETENTION_FROM_CREATION_STATUSES): the one outcome a job can reach
    before it is due -- a cancel of a job still pending; every other
    outcome comes of an attempt, and only a due job is attempted
    (app/engine/processor.py ready_now), or of an expiry, which is after
    scheduled_at. Measured from scheduled_at (or its
    expiry_at), a reminder cancelled two years ahead kept its title and
    body two years and the period. The model carries no updated_at: a
    job WITHOUT an expiry_at that ends long after it was due -- retries,
    a channel down -- still ages from created_at and scheduled_at only
    (app/engine/changes.py KNOWN CEILING P2-3).

    THE ONE DELETER OF JOBS (R-1): a job is removed here and nowhere
    else -- its expiry_at bounds when it may be delivered and is where
    its retention counts from at the latest (A1), never its end; its
    idempotency key lives as long as the job (deploy/INTEGRATION.md
    section 7, "How long comms keeps things").
    The expiry cleanup that deleted a finished job past its expiry_at
    is gone; its index stays until the next major (KNOWN CEILING on
    ix_notifications_expired_deletable, app/core/schema_objects.py).
    A model's answer does not hold the job: answer_keep is not longer
    than the retention period (app/profile/loader.py
    _check_answer_keep), and the answer goes with the job.

    NOT WHILE A PUSH IS OWED (REV-2):
    a job with a row in push_outbox is skipped -- the cascade would
    take the push with the job before the product got it. The relay
    deletes the row once it has published; the next pass deletes the
    job. An anti-join on push_outbox (measured at 200k jobs: a hash
    anti-join over the outbox, beside BL-3's scan). A push row is
    written only in the transaction of a job's transition, and a job's
    outcome row with it: a job this select sees terminal has every
    push row it will ever have committed, and visible here.

    KNOWN CEILING (acknowledged by design -- REV-2, a push never
    published):
      1. Mechanics: a job whose push the relay never publishes (redis
         away for good, the consumer process not running) is never
         deleted -- retention is no longer the one bound on how long a
         job is kept.
      2. Status: acknowledged by design.
      3. Backlog ref: none -- the relay down that long is an incident
         of its own, said in its log (push_relay_error).
      4. Promotion trigger (observable): a push_outbox row whose job
         is older than the retention period.
      5. Agreed fix: none needed -- mend the relay; its next ticks
         publish the backlog and the next retention pass deletes.
      6. Rejected: deleting the job past a deadline whatever it owes
         (the product loses a result it was promised -- the reason for
         the skip); a second horizon for owed pushes (a new setting for
         a failure that is an incident).

    BY SCAN: the select has no index of its own -- KNOWN CEILING BL-3
    on app/engine/processor.py cleanup_terminal_notifications.
    """
    batch_ids = (
        select(Notification.id)
        .where(
            Notification.status.in_(_RETENTION_TERMINAL_STATUSES),
            _retention_age() < cutoff,
            ~exists().where(PushOutbox.notification_id == Notification.id),
        )
        .order_by(Notification.created_at)
        .limit(limit)
        .scalar_subquery()
    )
    result = await session.execute(
        delete(Notification).where(_id_in_batch(batch_ids)),
    )
    deleted: int = result.rowcount  # type: ignore[attr-defined]
    return deleted


def _id_in_batch(batch_ids: Any) -> Any:
    """`id = ANY(ARRAY(<batch select>))` -- the delete of a batch (H5).

    The batch is selected ONCE (an InitPlan) and its rows are then
    deleted through the primary key -- the SHAPE is fixed here, not
    left to the estimates. The plain `id IN (<batch select>)` leaves
    the join to the planner: on a large table with a small batch it
    picks the same nested loop on the pkey (measured: identical
    buffers and time at 50k rows / a 250-row batch), but on other
    estimates -- a batch that is a large fraction of the table -- it
    picks a hash semi-join over a seq scan of notifications. That
    choice is the planner's to make per ANALYZE, and a delete that runs
    batch after batch through a backlog should not change plan under
    it. Used by retention's batch delete.
    """
    return Notification.id == any_(func.array(batch_ids))


async def purge_llm_answers(
    session: AsyncSession, *, now: datetime, limit: int,
) -> int:
    """Clear ONE batch of model answers past their term (P5-1, spec
    §14.12 item 5): body -> NULL where keep_until has passed. The
    snapshot -- set, provider, model, when -- stays with the job, and so
    does the letter's hash: what answered which letter outlives the
    answer. COMMIT-FREE like the batch deletes: the caller commits.

    By ix_llm_answers_keep (keep_until WHERE body IS NOT NULL), in term
    order, through the primary key. The rows written: llm_answers only,
    whose other writers are the channel's answer (an INSERT -- never a
    row this sees) and the cascade of a job's deletion. Returns the
    number cleared.
    """
    batch_ids = (
        select(LLMAnswer.notification_id)
        .where(LLMAnswer.body.is_not(None), LLMAnswer.keep_until < now)
        .order_by(LLMAnswer.keep_until)
        .limit(limit)
        .scalar_subquery()
    )
    result = await session.execute(
        update(LLMAnswer)
        .where(LLMAnswer.notification_id == any_(func.array(batch_ids)))
        .values(body=None)
    )
    cleared: int = result.rowcount  # type: ignore[attr-defined]
    return cleared


def _navigation_intent(
    action_data: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Extract the NAVIGATIONAL subset of action_data for the inbox.

    action_data carries TWO things (arch §2.3): the deep-link intent
    ({action, params}) and the template variables. The variables are
    internal rendering material -- already substituted into the
    title/body the inbox returns -- and must NOT leak into the frozen
    inbox contract (Master-chat review, Phase 3b amendment A). The
    frontend needs exactly one thing from action_data: where a tap
    goes.

    Whitelist, not blacklist: only "action" (and "params", when
    present and non-empty) survive. No action -> None (the item is
    not tappable). The params dict is passed through as-is -- shape
    validation belongs to the producer (Phase 3c), not to a read path.
    """
    if not action_data:
        return None
    action = action_data.get("action")
    if not action:
        return None
    intent: dict[str, Any] = {"action": action}
    params = action_data.get("params")
    if params:
        intent["params"] = params
    return intent


def _job_not_expired() -> ColumnElement[bool]:
    """The inbox's one rule of time (R-5): a delivery is shown, counted
    and written by the inbox while its job's expiry_at has not passed --
    `expiry_at < now()` hides it, NULL never does. now() is the
    database's, the start of the transaction: the page and its badge
    (one read-only transaction, app/core/database.py get_db_reader), a
    `read` and the badge it answers with (one transaction) compare
    against one moment. An expiry_at equal to that moment is still
    shown, as the expiry sweep does not expire it yet (strict `<`,
    app/engine/processor.py expire_overdue_notifications). The job and
    its deliveries stay readable by its key until retention (R-1); this
    is the inbox's view only, as in v4.0.1, when the expiry cleanup took
    the delivery away with its job. expiry_at is written once, at intake
    (create_notification), so the rule reads a value nobody changes and
    takes no lock on notifications.

    The form is a scalar subquery on the job's primary key: Postgres
    runs it as a SubPlan per delivery row, through notifications_pkey,
    whatever the statistics say.

    # KNOWN CEILING (the inbox pays a primary-key probe per delivery it
    # reads; acknowledged by design -- R-5):
    #   1. Mechanics: the badge (get_unread_count) and read-all
    #      (mark_all_read) probe notifications_pkey once for every
    #      unread in_app delivery of the recipient, the expired ones
    #      included -- and since R-1 those stay until retention, so a
    #      recipient who never reads entries that expire (reminders,
    #      prompts) gathers up to the whole notification history of
    #      them. A page probes once for every delivery it walks, the
    #      expired between the shown ones included. Measured on 200k
    #      jobs, one recipient with 4000 unread of which nine in ten
    #      expired: the badge 4000 probes (~16k buffers, tens of ms
    #      warm); the page of 21 walked 41 rows, ~0.2 ms.
    #   2. Status: acknowledged by design.
    #   3. Backlog ref: none -- the cheap form needs an index or a
    #      column, a migration other than a new table, which the
    #      Customer's order 2 section 2 rules out for v4.2.
    #   4. Promotion trigger (observable): the first tag v5.* on primer,
    #      or order 2 section 2 withdrawn.
    #   5. Agreed fix: a new migration -- a partial index that serves
    #      the rule, or expiry_at copied into the delivery at resolve
    #      and the rule read off the delivery row itself.
    #   6. Rejected: NOT EXISTS or a JOIN on notifications -- the
    #      planner is then free to hash the recipient's rows against a
    #      Parallel Seq Scan of all of notifications, and did on one
    #      ANALYZE of the measurement above; the filter in the route --
    #      a keyset page would come back short of its limit with a
    #      next_cursor, and the badge would need a second count.
    """
    # Its own name for the job: the page joins notifications too, and
    # the subquery must read the delivery's job, not correlate to that.
    job = aliased(Notification)
    expired = (
        select(job.expiry_at < func.now())
        .where(job.id == NotificationDelivery.notification_id)
        .correlate(NotificationDelivery)
        .scalar_subquery()
    )
    return ~func.coalesce(expired, false())


async def list_recipient_deliveries(
    session: AsyncSession,
    recipient_id: UUID,
    *,
    limit: int = 20,
    cursor: tuple[datetime, UUID] | None = None,
    type_filter: str | None = None,
    channel_filter: str | None = None,
) -> tuple[list[dict[str, Any]], tuple[datetime, UUID] | None]:
    """List sent deliveries for a recipient, keyset-paginated.

    Only deliveries with status=sent are returned (the recipient sees
    only what was actually delivered), and of those only the ones whose
    job's expiry_at has not passed (_job_not_expired, R-5) -- the
    cursor is the last row SHOWN, so the next page goes on past the
    hidden ones. Results enriched with title,
    body, type and the NAVIGATIONAL action_data subset from the parent
    Notification, newest-first -- the title and the body of an in_app
    delivery whose type has an in_app sheet are the ones rendered for
    its recipient at the send (E, in_app_texts), field by field.

    KEYSET (Phase 3b item 2, replaces the Phase 1 offset version --
    offset pagination re-scans every skipped row and shifts under
    concurrent inserts; its only consumers were tests):
      - order: (sent_at DESC, id DESC). sent_at alone is not unique
        (one notification fans out a batch of deliveries within the
        same timestamp resolution), so the delivery id breaks ties --
        together they are a stable total order.
      - cursor: the (sent_at, id) pair of the LAST row of the previous
        page; the next page is WHERE (sent_at, id) < (cursor) in that
        order (a Postgres row-value comparison).
      - limit+1 rows are fetched to learn whether a next page exists
        without a COUNT.

    Args:
        session: Active DB session (read-only).
        recipient_id: Recipient (= product user) id.
        limit: Page size, already bounded by the route
            (app/api/paging.py page_limit_query: 1..PAGE_LIMIT_MAX).
        cursor: (sent_at, id) of the last row already seen, or None
            for the first page.
        type_filter: Filter by Notification.type (exact match).
        channel_filter: Filter by NotificationDelivery.channel.

    Returns:
        (items, next_cursor) where items are plain dicts and
        next_cursor is the (sent_at, id) pair to request the next page
        with, or None when this page is the last.
    """

    conditions = [
        NotificationDelivery.recipient_id == recipient_id,
        NotificationDelivery.status == DeliveryStatus.SENT,
        _job_not_expired(),
    ]

    if type_filter:
        conditions.append(Notification.type == type_filter)
    if channel_filter:
        conditions.append(NotificationDelivery.channel == channel_filter)
    if cursor is not None:
        # Row-value comparison: tuple_(cols) against a plain Python
        # tuple of the cursor values -- Postgres evaluates
        # (sent_at, id) < (:sent_at, :id) natively.
        conditions.append(
            tuple_(NotificationDelivery.sent_at, NotificationDelivery.id)
            < cursor
        )

    stmt = (
        select(NotificationDelivery, Notification)
        .join(
            Notification,
            NotificationDelivery.notification_id == Notification.id,
        )
        .where(*conditions)
        .order_by(
            NotificationDelivery.sent_at.desc(),
            NotificationDelivery.id.desc(),
        )
        .limit(limit + 1)
    )
    result = await session.execute(stmt)
    rows = result.all()

    has_more = len(rows) > limit
    rows = rows[:limit]

    # The inbox texts rendered for these in_app deliveries (E), in ONE
    # read by primary key -- the page's own statement stays as it was:
    # no join the planner could turn into a scan (R-5's KNOWN CEILING
    # on _job_not_expired names that hazard). A field the type's sheet
    # did not have, and a delivery with no row, take the job's text.
    in_app_ids = [
        delivery.id for delivery, _ in rows
        if delivery.channel == DeliveryChannel.IN_APP
    ]
    texts: dict[UUID, tuple[str | None, str | None]] = {}
    if in_app_ids:
        text_rows = await session.execute(
            select(InAppText.delivery_id, InAppText.title, InAppText.body)
            .where(InAppText.delivery_id == any_(
                bindparam("delivery_ids", in_app_ids, ARRAY(Uuid)),
            ))
        )
        texts = {row.delivery_id: (row.title, row.body) for row in text_rows}

    items: list[dict[str, Any]] = []
    for delivery, notification in rows:
        title, body = texts.get(delivery.id, (None, None))
        items.append({
            "id": delivery.id,
            "channel": delivery.channel,
            "status": delivery.status,
            "read_at": delivery.read_at,
            "sent_at": delivery.sent_at,
            "created_at": delivery.created_at,
            "type": notification.type,
            "title": notification.title if title is None else title,
            "body": notification.body if body is None else body,
            "action_data": _navigation_intent(notification.action_data),
        })

    next_cursor: tuple[datetime, UUID] | None = None
    if has_more and rows:
        last_delivery, _ = rows[-1]
        # sent_at is non-null for every status=sent row by pipeline
        # construction; assert keeps mypy honest about the invariant.
        assert last_delivery.sent_at is not None
        next_cursor = (last_delivery.sent_at, last_delivery.id)

    return items, next_cursor


async def get_unread_count(
    session: AsyncSession,
    recipient_id: UUID,
    *,
    channel: str | None = None,
) -> int:
    """Count unread sent deliveries for the badge counter.

    Unread = status=sent AND read_at IS NULL AND the job's expiry_at
    not passed (_job_not_expired, R-5). `channel` scopes the
    count (the inbox badge counts in_app only -- a telegram delivery
    is never "read" and its read_at stays NULL forever; counting it
    would inflate the badge permanently). None = all channels
    (service-level generality).
    """
    conditions = [
        NotificationDelivery.recipient_id == recipient_id,
        NotificationDelivery.status == DeliveryStatus.SENT,
        NotificationDelivery.read_at.is_(None),
        _job_not_expired(),
    ]
    if channel is not None:
        conditions.append(NotificationDelivery.channel == channel)
    stmt = (
        select(func.count())
        .select_from(NotificationDelivery)
        .where(*conditions)
    )
    result = await session.execute(stmt)
    return result.scalar_one()


async def mark_delivery_read(
    session: AsyncSession,
    recipient_id: UUID,
    delivery_id: UUID,
) -> None:
    """Mark a single delivery as read (idempotent).

    Sets read_at to now if not already set. Does nothing if already read.

    Raises:
        NotFoundError: If delivery not found, belongs to another
            recipient, or its job's expiry_at has passed
            (_job_not_expired, R-5) -- the inbox no longer shows it, and
            v4.0.1, whose expiry cleanup had deleted it, answered 404.
    """
    stmt = select(NotificationDelivery).where(
        NotificationDelivery.id == delivery_id,
        NotificationDelivery.recipient_id == recipient_id,
        _job_not_expired(),
    )
    result = await session.execute(stmt)
    delivery = result.scalar_one_or_none()

    if delivery is None:
        raise NotFoundError("Notification not found")

    # Idempotent: skip if already read.
    if delivery.read_at is not None:
        return

    delivery.read_at = datetime.now(UTC)
    await session.flush()


async def mark_all_read(
    session: AsyncSession,
    recipient_id: UUID,
    *,
    channel: str | None = None,
) -> int:
    """Mark all sent deliveries as read for a recipient.

    Only updates deliveries with status=sent AND read_at IS NULL whose
    job's expiry_at has not passed (_job_not_expired, R-5): the ones the
    inbox shows -- an expired one keeps its read_at, as in v4.0.1, where
    it no longer existed. `channel` scopes the update (the inbox read-all touches in_app
    only); None = all channels.

    Returns:
        Number of deliveries marked as read.
    """
    conditions = [
        NotificationDelivery.recipient_id == recipient_id,
        NotificationDelivery.status == DeliveryStatus.SENT,
        NotificationDelivery.read_at.is_(None),
        _job_not_expired(),
    ]
    if channel is not None:
        conditions.append(NotificationDelivery.channel == channel)
    stmt = (
        update(NotificationDelivery)
        .where(*conditions)
        .values(read_at=datetime.now(UTC))
    )
    result = await session.execute(stmt)
    await session.flush()
    marked: int = result.rowcount  # type: ignore[attr-defined]
    return marked
