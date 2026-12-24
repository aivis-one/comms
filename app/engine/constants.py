# =============================================================================
# COMMS Service -- Engine Constants
# =============================================================================
#
# Infrastructure enums for the two-level notification architecture,
# merged from the cbshome (base) and velo copies:
#   Notification         -- channel-agnostic event record
#   NotificationDelivery -- per-recipient, per-channel delivery record
#
# DE-DOMAINIZATION (the key difference from both donors):
#   There is NO NotificationType enum here. Notification types are
#   domain vocabulary -- they are registered by the per-deploy product
#   profile (app/profile/registry.py). The engine validates types
#   against the registry, never against a hardcoded enum.
#
#   TargetType is likewise generic: USER / GROUP / ALL. The donors'
#   domain targets map onto it product-side:
#     cbshome role:<r>      -> GROUP "role_<r>"
#     velo    practice:<id> -> GROUP "practice_<id>"
#
# NOTIFICATION STATUS LIFECYCLE (spec §5.5; F1.3):
#   pending -> no_recipients | suppressed | expired | cancelled
#   pending -> processing -> THE FOLD of the deliveries
#                            (app/engine/service.py): sent |
#                            partial_sent | failed | expired |
#                            cancelled | suppressed | no_recipients |
#                            superseded
#
#   NO_RECIPIENTS and SUPPRESSED are the two facts one SKIPPED used to
#   hide: an empty audience (fix the sync) and every recipient muted
#   (their decision). Neither is a fault (FAILED would drown real
#   alerts) nor a delivery (SENT would hide a broken sync).
#
# DELIVERY STATUS LIFECYCLE (F1.3):
#   pending -> sent | failed (+ FailureClass) | suppressed | expired
#            | cancelled | recipient_inactive | superseded
#   pending -> pending with a WaitReason (schedule, 429, backoff, the
#              queue of a Telegram message)
#
#   SUPPRESSED -- the recipient muted the category, or switched the
#   delivery's channel off (G1), while the delivery waited: not a fault,
#   not a send. RECIPIENT_INACTIVE -- the product
#   deactivated or deleted the recipient while it waited (F1.4).
#   EXPIRED / CANCELLED -- the parent was closed while this delivery
#   waited. SUPERSEDED -- an edit of a Telegram message overtaken by one
#   accepted later; its job, of one delivery, ends the same.
# =============================================================================

import enum


class IntakeOutcomeClass(enum.StrEnum):
    """Why a request was not accepted (intake_outcomes.outcome, F1.2)."""

    # The envelope could not be accepted -- the product's side.
    REJECTED_AT_INTAKE = "rejected_at_intake"
    # The key is taken by an accepted job with different bytes.
    CONFLICT = "conflict"


class NotificationStatus(enum.StrEnum):
    """Notification lifecycle status (spec §5.5).

    accepted -> queued -> in flight -> outcome. Active: PENDING (not
    resolved yet), PROCESSING (resolved, deliveries on their way). The
    rest are outcomes; the parent's outcome is the FOLD of its
    deliveries (app/engine/service.py rollup_notification), except the
    three that are decided before any delivery exists.
    """

    PENDING = "pending"
    PROCESSING = "processing"
    SENT = "sent"
    PARTIAL_SENT = "partial_sent"
    FAILED = "failed"
    EXPIRED = "expired"
    # The product (or its reminder_cancel) cancelled the job (F1.3).
    CANCELLED = "cancelled"
    # Every recipient muted the category, or switched off every channel
    # the job had for them (G1): the recipients' decision, NOT a
    # failure -- nothing to fix (F1.3; was half of SKIPPED).
    SUPPRESSED = "suppressed"
    # The audience was empty: fix the product's sync (F1.3; was the
    # other half of SKIPPED).
    NO_RECIPIENTS = "no_recipients"
    # An edit of a Telegram message overtaken by one accepted later (TI-5):
    # it never went to Telegram, and nothing is to be done.
    SUPERSEDED = "superseded"


# The statuses of a job not closed yet -- ONE copy (TX-3): the code reads
# it (app/engine/service.py), and migrations 0037 and 0038 build
# ck_notifications_transient_wait_open from it (0037's up, 0038's down;
# the CHECK is gone at head since 0038).
ACTIVE_STATUSES: tuple[NotificationStatus, ...] = (
    NotificationStatus.PENDING,
    NotificationStatus.PROCESSING,
)


class DeliveryStatus(enum.StrEnum):
    """Per-recipient, per-channel delivery status.

    "In flight" is not a status: an attempt runs inside one transaction
    under the notification's row lock and is never committed half-way,
    so nothing outside can observe it.
    """

    PENDING = "pending"
    SENT = "sent"
    # Always with a FailureClass (CHECK ck_deliveries_failure_class).
    FAILED = "failed"
    # The recipient muted the category, or switched the delivery's
    # channel off (G1), after resolve (both re-checked at deliver time):
    # the recipient's decision, not a failure.
    SUPPRESSED = "suppressed"
    # The parent expired / was cancelled while this delivery waited.
    EXPIRED = "expired"
    CANCELLED = "cancelled"
    # The product deactivated or deleted the recipient between resolve
    # and send (F1.4): not a failure (nothing to fix) and not a mute
    # (the product decided, not the recipient). Which of the two is on
    # the recipient row (recipients.deleted_at).
    RECIPIENT_INACTIVE = "recipient_inactive"
    # An edit overtaken by one accepted later (TI-5): not sent.
    SUPERSEDED = "superseded"


class FailureClass(enum.StrEnum):
    """Why a delivery failed -- six outcomes, six actions (spec §5.6).

    Set together with DeliveryStatus.FAILED and only then. The five
    channel classes: one channel exception maps to exactly one class, in
    one place (app/engine/service.py _deliver_single). The sixth,
    PIPELINE, is comms' own defect (app/engine/processor.py).
    """

    # The channel was unavailable for the whole attempt budget.
    TRANSIENT_EXHAUSTED = "transient_exhausted"
    # This message will not arrive; others go (recipient closed the
    # channel, malformed letter for this channel, provider rejected it).
    MESSAGE_REJECTED = "message_rejected"
    # The channel is dead on this deploy -- fix the deploy. LOUD.
    CONFIGURATION = "configuration"
    # The recipient has no address in this channel -- fix the sync.
    NO_ADDRESS = "no_address"
    # The Telegram message an edit is for is not there to be edited --
    # send a new one (TI-5).
    MESSAGE_GONE = "message_gone"
    # A defect of comms itself (T12): the job's pipeline raised on
    # every one of its attempts, so its waiting deliveries are closed
    # with this class. Not the channel, not the letter -- fix comms.
    # Set in one place: app/engine/processor.py _record_pipeline_failure.
    PIPELINE = "pipeline"


class PipelineStep(enum.StrEnum):
    """Where an attempt of the pipeline tore (notifications.pipeline_step,
    T12). The order is the order of the attempt in
    app/engine/processor.py."""

    # Taking the row lock / re-reading its status.
    LOCK = "lock"
    RESOLVE = "resolve"
    DELIVER = "deliver"
    ROLLUP = "rollup"
    # The attempt's own commit.
    COMMIT = "commit"


class WaitReason(enum.StrEnum):
    """Why a pending delivery waits (spec §5.5), next to next_retry_at.

    Set exactly when next_retry_at is set (CHECK
    ck_deliveries_wait_reason); both are cleared when the delivery is
    taken into an attempt. A pending delivery with neither is waiting
    for its turn in the queue.
    """

    # Outside the recipient's allowed delivery periods.
    RECIPIENT_SCHEDULE = "recipient_schedule"
    # The provider named a wait (HTTP 429).
    PROVIDER_RATE_LIMIT = "provider_rate_limit"
    # comms' own backoff after a transient failure -- neither the
    # recipient nor the provider named it.
    TRANSIENT_BACKOFF = "transient_backoff"
    # An edit waits for the change of its Telegram message that is on its
    # way, or for the removal of its buttons a press owes (TI-5).
    MESSAGE_QUEUE = "message_queue"


class JobWaitReason(enum.StrEnum):
    """Why an active JOB waits -- a journal value only (the job's own
    gate is pipeline_retry_at, which needs no reason column)."""

    # Behind the gate after a pipeline failure (T12).
    PIPELINE_RETRY = "pipeline_retry"


class JournalSubject(enum.StrEnum):
    """What a row of the transition journal is about (spec §6.4).

    JOB and DELIVERY rows are written in the transaction of the change
    they record, so a rolled-back attempt leaves none of them. CHANNEL
    rows are written in their OWN transaction right after the channel
    answered: what a provider said is a fact whether or not the attempt
    commits. GATE rows name a recipient a gate dropped before a
    delivery existed for them.
    """

    JOB = "job"
    DELIVERY = "delivery"
    CHANNEL = "channel"
    GATE = "gate"


class JournalStep(enum.StrEnum):
    """Where a transition happened. The five pipeline steps are the
    PipelineStep values: a pipeline failure is recorded under the step
    that tore."""

    INTAKE = "intake"
    LOCK = PipelineStep.LOCK.value
    RESOLVE = PipelineStep.RESOLVE.value
    DELIVER = PipelineStep.DELIVER.value
    ROLLUP = PipelineStep.ROLLUP.value
    COMMIT = PipelineStep.COMMIT.value
    EXPIRE = "expire"
    CANCEL = "cancel"
    WITHDRAW = "withdraw"
    # The pipeline exhausted its attempts (T12) and closed the job.
    CEILING = "ceiling"


class ChannelAnswer(enum.StrEnum):
    """The outcome column of a CHANNEL row: what the channel said."""

    # The channel took the letter. The record the next attempt and
    # every closing path read: such a delivery is SENT, not re-sent.
    ACCEPTED = "accepted"
    # A permanent refusal (with its FailureClass).
    REFUSED = "refused"
    # HTTP 429: come back later.
    RATE_LIMITED = "rate_limited"
    # A provider-side transient failure.
    TRANSIENT = "transient"
    # No answer within the call's timeout.
    TIMEOUT = "timeout"
    # An exception of comms' own around the call: class and place only.
    ERROR = "error"


class DeliveryChannel(enum.StrEnum):
    """Supported delivery channels (infrastructure, not domain).

    New channel = new formatter + new member here; the pipeline
    itself does not change (see formatters registry).
    """

    TELEGRAM = "telegram"
    EMAIL = "email"
    PUSH = "push"
    IN_APP = "in_app"
    # A model behind a named key set (P5-1, spec §14). Its delivery has
    # no recipient: a job of an llm type has exactly one delivery, on
    # this channel, whose answer is the model's (app/engine/models.py
    # LLMCall / LLMAnswer).
    LLM = "llm"


class TargetType(enum.StrEnum):
    """How to resolve notification recipients (generic, sync-projection).

    USER  -- target_value is a bare product user id (uuid string).
    GROUP -- target_value is an opaque group_key synced by the product.
    ALL   -- every active recipient; target_value is ignored ("*" by
             convention).
    """

    USER = "user"
    GROUP = "group"
    ALL = "all"


# THE TARGET "ADDRESS" (A-3): a job whose one delivery, on the email
# channel, goes to an address outside the address book -- no recipient
# row, no resolve, no gate that asks about a person. NOT a TargetType on
# purpose: the intake (API, stream) validates against TargetType, and an
# address job is made only inside comms, by the sign-in's letter
# (app/engine/login_letter.py). Its target_value is the address's keyed
# fingerprint; the address itself is in login_letters until the outcome.
ADDRESS_TARGET = "address"
