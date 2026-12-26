# =============================================================================
# COMMS Service -- Notification Models
# =============================================================================
#
# Canonical merge of the cbshome (base) and velo notification models.
#
# TWO-LEVEL ARCHITECTURE:
#
# Notification:
#   Channel-agnostic event record. One row per event. Contains targeting
#   info (target_type + target_value) that the resolver expands into
#   concrete NotificationDelivery rows.
#
# NotificationDelivery:
#   One row per recipient per channel. Created by the resolver stage of
#   the pipeline. Tracks delivery attempts, status and read state.
#
# PIPELINE:
#   resolve:  Notification -> N NotificationDelivery (by target)
#   deliver:  NotificationDelivery -> ChannelFormatter -> external service
#   rollup:   NotificationDelivery statuses -> Notification.status
#
# IMMUTABILITY (enforced, not just documented):
#   Notification title/body are immutable after the row is persisted.
#   The @validates guard below raises on reassignment once the object
#   has a database identity. Only status is updated by the pipeline.
#
# MERGE NOTES (cbshome = base):
#   - delivery.read_at kept from cbshome (badge/inbox, Sprint 8.3).
#   - type widened to String(50) (velo) -- product type keys such as
#     "waitlist_spot_available" do not fit cbshome's String(30).
#   - delivery.user_id -> recipient_id, FK to the sync-projection
#     recipients table (de-domainization).
#   - created_at-only rows (cbshome); velo's TimestampMixin dropped --
#     the pipeline mutates status, but audit-grade updated_at was never
#     consumed by either donor.
#
# CASCADE:
#   NotificationDelivery.notification_id -> CASCADE delete.
#   NotificationDelivery.recipient_id -> CASCADE delete.
# =============================================================================

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    ARRAY,
    BigInteger,
    DateTime,
    ForeignKey,
    Identity,
    Integer,
    SmallInteger,
    String,
    Text,
    Uuid,
    func,
    inspect,
    text,
)
from sqlalchemy.dialects.postgresql.base import ischema_names
from sqlalchemy.orm import Mapped, mapped_column, validates
from sqlalchemy.types import UserDefinedType

from app.core.constants import (
    FINGERPRINT_LEN,
    MAX_BODY_LEN,
    MAX_CATEGORY_LEN,
    MAX_CORRELATION_LEN,
    MAX_EMAIL_LEN,
    MAX_IDEMPOTENCY_KEY_LEN,
    MAX_LLM_SET_NAME_LEN,
    MAX_TARGET_VALUE_LEN,
    MAX_TITLE_LEN,
    MAX_TYPE_KEY_LEN,
)
from app.core.database import JSON_VALUE, Base
from app.core.mixins import UUIDMixin
from app.engine.constants import DeliveryStatus, NotificationStatus


class Notification(UUIDMixin, Base):
    """Channel-agnostic notification -- one row per event."""

    __tablename__ = "notifications"

    # Domain type key, validated against the profile registry
    # (NOT a hardcoded enum -- see app/profile/registry.py). Width is
    # the shared constant so the profile validator checks against the
    # same number the column declares (Phase 3a item 6).
    type: Mapped[str] = mapped_column(
        String(MAX_TYPE_KEY_LEN),
        nullable=False,
        index=True,
    )

    # THE LETTER OF A JOB FOR PEOPLE, and its address. NULL exactly on a
    # job of an llm type (P5-1): its letter is the model's, kept in
    # llm_calls until the outcome, and it has no audience -- its one
    # delivery has no recipient. CHECK ck_notifications_letter_by_kind
    # (migration 0026) ties the four to the kind: all NULL when the
    # channels are exactly ["llm"], none NULL otherwise. Readers on the
    # path of a person's channel take them through letter_text().
    title: Mapped[str | None] = mapped_column(
        String(MAX_TITLE_LEN),
        nullable=True,
    )

    body: Mapped[str | None] = mapped_column(
        String(MAX_BODY_LEN),
        nullable=True,
    )

    target_type: Mapped[str | None] = mapped_column(
        String(20),
        nullable=True,
    )

    # Bare value: uuid string for USER, group_key for GROUP, "*" for ALL.
    target_value: Mapped[str | None] = mapped_column(
        String(MAX_TARGET_VALUE_LEN),
        nullable=True,
    )

    # The request's idempotency key (F1.2: REQUIRED on every intake
    # path). The plain unique index uq_notifications_idempotency_key
    # (migrations 0005, 0012) makes the database the arbiter of "same
    # key": a second insert fails on flush, and the service then
    # compares FINGERPRINTS to tell a replay from a conflict
    # (app/engine/service.py accept_notification). How long the key
    # keeps answering is bounded by retention -- the KNOWN CEILING on
    # `fingerprint` below says how.
    idempotency_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN),
        nullable=False,
    )

    # SHA-256 hex digest of the request's BYTES -- what "the same
    # content" means under one key. Compared, never read: equality of
    # bytes is not an interpretation of meaning (spec §5.8). Two ways
    # of computing it exist, one per kind of producer (see
    # stream_fingerprint / canonical_fingerprint in
    # app/engine/service.py for why).
    #
    # KNOWN CEILING -- dedup AND conflict detection are bounded by
    # retention.
    #   1. Mechanics: the key answers only while its notification row
    #      exists. Retention deletes the row after
    #      NOTIFICATION_RETENTION_DAYS, freeing the key: a replay that
    #      arrives after the purge is accepted as NEW -- with the same
    #      bytes it duplicates the job, with different bytes it is not
    #      reported as a conflict. With retention disabled
    #      (NOTIFICATION_RETENTION_DAYS <= 0) the window is infinite.
    #   2. Status: acknowledged by design.
    #   3. Backlog ref: none -- a relationship between two settings
    #      (stream trim horizon, retention), not code work.
    #   4. Promotion trigger (observable): the stream's trim horizon is
    #      configured near NOTIFICATION_RETENTION_DAYS, or a
    #      notification_materialized log line names a key that an
    #      earlier, already purged notification carried.
    #   5. Agreed fix shape: a dedicated processed-keys table (key +
    #      fingerprint) with its OWN retention, decoupled from
    #      notifications.
    #   6. Rejected: that table NOW -- it merely moves the same
    #      retention question to a second table; and "never purge the
    #      key" -- unbounded growth for a replay window nobody uses.
    fingerprint: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN),
        nullable=False,
    )

    # The channels the profile routed this type to AT INTAKE (F1.2): a
    # snapshot, so a restart with another profile never re-routes a job
    # that was already accepted. The channel is never named by the
    # caller -- only the profile decides.
    channels: Mapped[list[str]] = mapped_column(
        JSON_VALUE,
        nullable=False,
    )

    # The preference category of the type AT INTAKE (F1.3): a snapshot,
    # like `channels`, so a type removed from the profile after intake
    # is still mute-gated by the category it was accepted with. NULL
    # means the type had no category (never gated).
    category: Mapped[str | None] = mapped_column(
        String(MAX_CATEGORY_LEN),
        nullable=True,
    )

    # What the type pushes back to the product, AT INTAKE (P3-1, spec
    # §7.4): an app/profile/registry.py PushOn value, snapshotted like
    # `channels` and `category`, so a restart with another profile
    # never changes what an accepted job pushes. Read by
    # app/engine/journal.py push_due; the CHECK ck_notifications_push_on
    # is in migration 0020. Width 24: the longest value,
    # "outcome_and_deferral", is 20.
    push_on: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
    )

    # The type's transport retry, AT INTAKE (H1, spec §9.7): the attempt
    # ceiling and the backoff base its deliveries retry by -- snapshotted
    # like push_on, so a profile changed between intake and a retry
    # never changes the rule of an accepted job. Read by
    # app/engine/service.py _apply_transient_failure; the backoff CAP
    # stays the deploy's (NOTIFICATION_RETRY_BACKOFF_MAX_SECONDS). The
    # CHECKs (the settings' own ranges) are in migration 0021.
    # Whether its deliveries wait for the recipient's schedule, AT
    # INTAKE (H3): an app/profile/registry.py RecipientSchedule value,
    # snapshotted like push_on, so a profile changed before delivery
    # never changes the rule of an accepted job. Read by the schedule
    # gate in app/engine/service.py deliver_notification -- and nowhere
    # else: the mute gates read the category. The CHECK
    # ck_notifications_recipient_schedule is in migration 0022. Width
    # 16: the longest value, "respect", is 7.
    recipient_schedule: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
    )

    # The type's isolation lane, AT INTAKE (P4-1, spec §8): an
    # app/core/lanes.py Lane value, snapshotted like push_on, so a
    # profile changed between intake and delivery never moves an
    # accepted job to another lane. Read by the worker's selection
    # (app/engine/processor.py process_lane) -- each lane selects only
    # its own jobs, by ix_notifications_lane_status_scheduled -- and by
    # the delivery concurrency of its lane (app/engine/service.py
    # lane_concurrency). The CHECK ck_notifications_lane is in
    # migration 0024. Width 16: the longest value, "interactive", is 11.
    lane: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
    )

    retry_max_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )
    retry_backoff_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )

    # The product's own reference from the envelope (F1.2). Stored and
    # handed back untouched; comms never interprets it. Cancellation
    # matches it by EQUALITY -- a comparison, not a reading (F1.3).
    correlation: Mapped[str | None] = mapped_column(
        String(MAX_CORRELATION_LEN),
        nullable=True,
    )

    # Deep-link intent + template variables -- the LETTER, opaque.
    # {"action": "open_thread", "params": {"thread_id": "uuid"}, ...}
    action_data: Mapped[dict[str, Any] | None] = mapped_column(
        JSON_VALUE,
        nullable=True,
    )

    # The product's own email (EM-1): {subject, text[, html]} -- part of
    # the letter, sent to the provider as it came (EmailFormatter);
    # NULL -- the email is composed from the profile and title/body.
    # Its form is held by ck_notifications_email_form and its SQL-NULL
    # by ck_notifications_email_not_json_null (migration 0036); its
    # lengths by the intake (app/transport/events.py
    # validate_email_letter). Lives with the row, like title and body.
    email: Mapped[dict[str, str] | None] = mapped_column(
        JSON_VALUE,
        nullable=True,
    )

    # The buttons of the Telegram message (TI-4): {buttons: rows of
    # {name, data}, one_shot} -- part of the letter; NULL -- none. Its form
    # is the intake's (app/transport/events.py validate_telegram_block). The
    # buttons of a message SENT are the message's own (app/telegram/).
    telegram: Mapped[dict[str, Any] | None] = mapped_column(
        JSON_VALUE,
        nullable=True,
    )

    scheduled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    expiry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    # Which layer decided expiry_at (F1.2): the envelope, the profile's
    # expires_after, or the comms default (no expiry). A registry.Layer
    # value -- read back through service.expiry_of().
    expiry_layer: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(20),
        default=NotificationStatus.PENDING,
        server_default=NotificationStatus.PENDING.value,
        nullable=False,
        index=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )

    # -- The pipeline's own failures (T12, migration 0015) --
    # How many attempts of the pipeline IN A ROW ended in an exception
    # of comms' own (not a channel answer -- those are the deliveries'
    # business); an attempt that commits sets it back to 0, with the
    # step and the error (REV-2, app/engine/processor.py _attempt_job),
    # and every failure stays in the journal. A transient failure of
    # the database counts while the database answers, and is not
    # written while it does not (WK-2).
    # At settings.notification_max_pipeline_attempts the job gets its
    # outcome (app/engine/processor.py, _record_pipeline_failure).
    pipeline_attempts: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default="0",
        nullable=False,
    )
    # The gate: until then the row is not selected, so a failing job
    # neither starves the healthy ones nor is starved by them.
    pipeline_retry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    # Until when an attempt has the job in its call to a model, by the
    # database's clock (RS1, migration 0069): the lease that keeps a second
    # attempt off while no transaction is open -- app/engine/processor.py THE
    # CALL OF A MODEL. NULL -- in no such call. Its value is the attempt's
    # own: the one whose value stands writes the outcome. Only a `processing`
    # job has one (CHECK ck_notifications_attempt_until).
    attempt_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    # Where it tore: a PipelineStep value.
    pipeline_step: Mapped[str | None] = mapped_column(
        String(10),
        nullable=True,
    )
    # The exception's CLASS and PLACE (module:line) -- never its text,
    # which may carry the letter's variables (spec §6.4).
    pipeline_error: Mapped[str | None] = mapped_column(
        String(300),
        nullable=True,
    )

    @validates("title", "body")
    def _forbid_mutation(self, key: str, value: str) -> str:
        """Enforce title/body immutability after creation.

        Reassignment is allowed while the object is still transient or
        pending (construction), and forbidden once it has a database
        identity (persisted / detached).
        """
        state = inspect(self)
        if state.has_identity:
            raise ValueError(
                f"Notification.{key} is immutable after creation"
            )
        return value

    def letter_text(self) -> tuple[str, str]:
        """(title, body) of a job for people -- the one way a person's
        channel reads them. A job of an llm type has neither (CHECK
        ck_notifications_letter_by_kind) and never reaches such a
        channel: its one delivery is on llm."""
        if self.title is None or self.body is None:
            raise RuntimeError(
                f"job {self.id} has no title/body: a job of an llm type "
                f"reached the path of a person's channel"
            )
        return self.title, self.body

    def __repr__(self) -> str:
        return (
            f"<Notification id={self.id} type={self.type} "
            f"status={self.status} target={self.target_type}:{self.target_value}>"
        )


class NotificationDelivery(UUIDMixin, Base):
    """Per-recipient, per-channel delivery record."""

    __tablename__ = "notification_deliveries"

    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    # De-domainization: points at the sync-projection recipient
    # (= product user id), not a product-local users table. NULL on the
    # llm channel always (P5-1): the model is not a person of the
    # address book, and its delivery is not a recipient's -- forgetting,
    # the inbox and the gates, all of which ask by recipient, never meet
    # it. NULL too on the email delivery of a job of the target
    # "address" (A-3): a letter to an address outside the address book,
    # met by none of them alike. CHECK ck_deliveries_recipient_by_channel
    # (migrations 0026, 0045).
    recipient_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("recipients.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )

    channel: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )

    # Indexed with the job, (status, notification_id), by migration 0027
    # -- not here: see app/core/schema_objects.py (H11).
    status: Mapped[str] = mapped_column(
        String(20),
        default=DeliveryStatus.PENDING,
        server_default=DeliveryStatus.PENDING.value,
        nullable=False,
    )

    sent_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    # Read tracking for the in-app inbox/badge (cbshome Sprint 8.3).
    # NULL = unread, non-NULL = read.
    read_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    attempts: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default="0",
        nullable=False,
    )

    # Phase 2.2: how many times this delivery was deferred by a
    # channel rate limit (HTTP 429). A SEPARATE budget from attempts:
    # 429 is not a message failure, so it must not burn the retry
    # budget -- but it must be bounded (a delivery cannot defer
    # forever). Past settings.notification_max_rate_limit_deferrals a
    # 429 degrades to a regular transient failure. A real column (not
    # JSONB) on purpose: "how many deliveries are being throttled
    # right now" must be a WHERE clause, not json archaeology.
    rate_limit_deferrals: Mapped[int] = mapped_column(
        SmallInteger,
        default=0,
        server_default="0",
        nullable=False,
    )

    # Review 1.1: earliest moment the next attempt may run. NULL = no
    # gate: waiting for its turn, or finished. Set by the service on a
    # transient failure (now + base * 2**(attempts-1), capped; the first
    # time an edit of a Telegram message has no answer -- in one second,
    # EDIT_AGAIN_SECONDS, no attempt spent), by the recipient's schedule
    # (next allowed period), by a 429 (provider's retry_after + jitter), by
    # an edit whose message is in another call (a quarter of a second, then
    # a second) -- each with its wait_reason below.
    next_retry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    # WHY next_retry_at is set (F1.3, spec §5.5): a WaitReason value.
    # Set exactly when next_retry_at is, only on a pending delivery;
    # both are cleared when the delivery is taken into an attempt.
    # Enforced by CHECK ck_deliveries_wait_reason (migration 0013): a
    # reason without a time, or a time without a reason, cannot exist.
    wait_reason: Mapped[str | None] = mapped_column(
        String(30),
        nullable=True,
    )

    # WHY the delivery failed (F1.3, spec §5.6): a FailureClass value.
    # Non-NULL exactly when status is failed -- CHECK
    # ck_deliveries_failure_class (migration 0013): "failed without a
    # class" cannot exist. error_message carries the provider's words;
    # the CLASS is what a program reads, never the text.
    failure_class: Mapped[str | None] = mapped_column(
        String(30),
        nullable=True,
    )

    error_message: Mapped[str | None] = mapped_column(
        String(2000),
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )

    def __repr__(self) -> str:
        return (
            f"<NotificationDelivery id={self.id} "
            f"channel={self.channel} status={self.status} "
            f"recipient={self.recipient_id}>"
        )


class IntakeOutcome(UUIDMixin, Base):
    """A request that was NOT accepted, recorded under its key (F1.2).

    Two classes, told apart by `outcome`, not by text:
      rejected_at_intake -- the envelope could not be accepted (unknown
                            type, malformed address, expiry already
                            passed, unknown field): the PRODUCT's
                            responsibility, the job was never taken;
      conflict           -- the key is taken by an accepted job whose
                            bytes differ: the product reused a key for
                            new content. The accepted job is untouched
                            and referenced by notification_id.
    A failure AFTER intake is not here: it is the accepted
    notification's own status.

    A rejection does NOT occupy the key: a product that fixes its
    request may resend it under the same key and have it accepted.

    The product reads them under its key (P2-2: GET
    /api/v1/notifications/by-key, the `intake` list;
    service.intake_outcomes_for). The unique index on (idempotency_key,
    fingerprint, outcome) lives in migration 0012
    (app/core/schema_objects.py): a replay of the same bytes records
    nothing new.
    """

    __tablename__ = "intake_outcomes"

    idempotency_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN),
        nullable=False,
    )
    fingerprint: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN),
        nullable=False,
    )
    outcome: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
    )
    # Redacted, human-readable; classification is `outcome`.
    reason: Mapped[str] = mapped_column(
        String(2000),
        nullable=False,
    )
    # The accepted job a conflict collided with; NULL for a rejection.
    # SET NULL, not CASCADE: retention purging the job must not erase
    # the record that a conflict happened.
    notification_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("notifications.id", ondelete="SET NULL"),
        nullable=True,
    )
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


class XID8(UserDefinedType):  # type: ignore[type-arg]
    """Postgres xid8 -- the id of the transaction that wrote a row.

    The dialect has no type for it; registered for reflection below so
    that `alembic check` compares the column instead of warning that it
    does not recognize it.
    """

    cache_ok = True

    def get_col_spec(self, **kw: Any) -> str:
        return "xid8"


ischema_names["xid8"] = XID8


class NotificationTransition(Base):
    """One transition of a job or a delivery -- the journal (spec §6.4).

    APPEND-ONLY. app/engine/journal.py is the one writer; a test walks
    app/ for any UPDATE or DELETE of this table. The single edit is
    forgetting (service.withdraw_recipient clears provider_text of the
    forgotten recipient's rows -- the same clearing F1.4 does on the
    deliveries). Rows go only with their job: ON DELETE CASCADE.

    NEVER the letter: no title, body, action_data, variables; never the
    text of a comms exception (only its class and place, in `error`).
    A provider's answer is kept sanitized, in `provider_text`.

    The CHECKs, the order index and the forgetting index live in
    migration 0017 (app/core/schema_objects.py).
    """

    __tablename__ = "notification_transitions"

    # THE ORDER: unique inside one transaction, where timestamps tie.
    id: Mapped[int] = mapped_column(
        BigInteger, Identity(always=True), primary_key=True,
    )
    # The writing transaction: commit visibility for a "changed since"
    # cursor, which the allocation order of id does not give.
    xact_id: Mapped[str] = mapped_column(
        XID8(),
        server_default=text("pg_current_xact_id()"),
        nullable=False,
    )
    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        nullable=False,
    )
    # No foreign key: a recipient is a tombstone, never deleted, and a
    # second deletion path is what the journal must not have. Forgetting
    # against an attempt in flight stands on it too (app/forgetting.py,
    # WHAT HOLDS THE WINDOW).
    recipient_id: Mapped[UUID | None] = mapped_column(Uuid, nullable=True)
    channel: Mapped[str | None] = mapped_column(String(20), nullable=True)
    # A JournalSubject value.
    subject: Mapped[str] = mapped_column(String(10), nullable=False)
    # A JournalStep value.
    step: Mapped[str] = mapped_column(String(20), nullable=False)
    # The status after the transition (job, delivery), a ChannelAnswer
    # (channel), DeliveryStatus.SUPPRESSED (gate).
    outcome: Mapped[str] = mapped_column(String(30), nullable=False)
    attempt: Mapped[int] = mapped_column(Integer, nullable=False)
    wait_reason: Mapped[str | None] = mapped_column(String(30), nullable=True)
    wait_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )
    failure_class: Mapped[str | None] = mapped_column(
        String(30), nullable=True,
    )
    category: Mapped[str | None] = mapped_column(
        String(MAX_CATEGORY_LEN), nullable=True,
    )
    # A comms exception's class and place -- never its text.
    error: Mapped[str | None] = mapped_column(String(300), nullable=True)
    # The provider's answer, sanitized before it is cut.
    provider_text: Mapped[str | None] = mapped_column(
        String(2000), nullable=True,
    )
    # TPL-1: on a channel row whose outcome is `accepted`, the paths of
    # the template that did not resolve in the letter the channel took --
    # the template's text, never the letter's. NULL when every field
    # resolved; never an empty array (ck_transitions_template_unresolved,
    # migration 0040).
    template_unresolved: Mapped[list[str] | None] = mapped_column(
        ARRAY(Text), nullable=True,
    )
    at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=text("clock_timestamp()"),
        nullable=False,
    )


class PushOutbox(Base):
    """A push owed to the product: "the job changed, go read it" (P3-1,
    spec §7.6). The reverse transactional outbox.

    WRITTEN in the transaction of the transition that owes it, by the
    one writer of transitions (app/engine/journal.py), so a rolled-back
    transition owes nothing. PUBLISHED after the commit by the relay
    (app/transport/push_relay.py), which XADDs the job's idempotency
    key and then DELETES the row: a published row has no reader, so
    deleting it is the mark. A relay that dies between the two
    publishes the key again -- a duplicate, harmless (spec §7.2).

    ONLY THE JOB: no status, no channel, never the letter -- the key is
    looked up at publish time. Rows go with their job (ON DELETE
    CASCADE); the index on notification_id is the cascade's lookup
    (migration 0020, app/core/schema_objects.py).
    """

    __tablename__ = "push_outbox"

    id: Mapped[int] = mapped_column(
        BigInteger, Identity(always=True), primary_key=True,
    )
    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


class LLMCall(Base):
    """What an llm job asks, and of whom (P5-1, spec §14.11, §14.12).

    One row per job of an llm type, written at intake beside the job.
    THE LETTER is the product's -- the chat messages, the response
    schema, the model's parameters -- and comms never reads it: the
    adapter hands it to the model as it came (app/engine/formatters.py
    LLMFormatter). It is kept only until the job's outcome and is then
    cleared (app/engine/service.py forget_llm_letter); its HASH stays, so
    "which letter was this answer to" outlives the letter (§14.11): a
    comparison of bytes, not a reading.

    `sets` and `answer_keep_seconds` are the type's AT INTAKE -- a
    snapshot like notifications.channels: a profile changed before the
    call neither re-routes nor re-terms an accepted job.

    The writers of this row: intake (insert), the outcome (letter and
    audio -> NULL, under the job's row lock), the cascade of the job's
    deletion.
    """

    __tablename__ = "llm_calls"

    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        primary_key=True,
    )
    # The ordered list of key set names (LLM_KEY_SETS) the call goes
    # through, first to last, on transport failures only.
    sets: Mapped[list[str]] = mapped_column(JSON_VALUE, nullable=False)
    # NULL once the job has its outcome -- SQL NULL (JSON_VALUE).
    letter: Mapped[dict[str, Any] | None] = mapped_column(
        JSON_VALUE, nullable=True,
    )
    # SHA-256 hex of the letter's canonical JSON
    # (app/engine/service.py canonical_fingerprint).
    letter_hash: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN), nullable=False,
    )
    # How long the answer is kept after it came (the type's answer_keep).
    answer_keep_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    # The link to the letter's audio body (P5-2): {"url", "format",
    # "max_bytes"} -- the signed link and the format as the product sent
    # them, and the type's max_audio_bytes AT INTAKE. NULL for a letter
    # without a body, and once the job has its outcome: it is cleared
    # with the letter (ck_llm_calls_audio_with_letter, migration 0028).
    # The body itself is never stored: fetched on every attempt.
    audio: Mapped[dict[str, Any] | None] = mapped_column(
        JSON_VALUE, nullable=True,
    )


class ProductAddressLetter(Base):
    """A product's letter to an address outside the address book (G2):
    what its one delivery needs that the job does not keep.

    One row per job a product sent to the target "address" (app/engine/
    constants.py ADDRESS_TARGET), written at intake beside the job --
    the sign-in's letter keeps its own (login_letters, A-3). THE ADDRESS
    as it was entered -- the letter goes there; never in the job's
    target_value (empty), never in a log. Cleared at the job's outcome
    (app/engine/service.py forget_letters), under the job's row lock.
    THE LANGUAGE of the letter: the request's, or the default -- no
    person's, it stays.

    The writers of this row: intake (insert), the outcome (address ->
    NULL), the cascade of the job's deletion. Migration 0048.
    """

    __tablename__ = "address_letters"

    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        primary_key=True,
    )
    # NULL once the job has its outcome; never empty
    # (ck_address_letters_address).
    address: Mapped[str | None] = mapped_column(
        String(MAX_EMAIL_LEN), nullable=True,
    )
    # One of the instance's LANGUAGES.
    language: Mapped[str] = mapped_column(String(3), nullable=False)


class EmailContent(Base):
    """The HTML of a letter's content, sent in the brand's frame (M-3):
    what a product's request carried as `content_html` -- part of the
    letter, as the job's title and body are, and kept as long as they
    are: until retention deletes the job (ON DELETE CASCADE). Never in
    the journal, a log line, an error or a job's reading.

    One row per job that carried it, written at intake beside the job
    (app/engine/service.py create_notification); read by the email's send
    (deliver_notification) and put into the frame's {content} as it is.
    The writers: intake (insert) and the cascade of the job's deletion.
    Its bound -- MAX_EMAIL_HTML_BYTES in UTF-8 -- is the intake's
    (app/transport/events.py validate_content_html); the table holds it
    not empty (ck_email_contents_html, migration 0049).
    """

    __tablename__ = "email_contents"

    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        primary_key=True,
    )
    html: Mapped[str] = mapped_column(Text, nullable=False)


class InAppText(Base):
    """The inbox text of one in_app delivery, rendered for its recipient
    at the send (E): the fields the type's in_app sheet gave, in the
    recipient's language (app/engine/formatters.py InAppFormatter).

    A field the sheet does not have is NULL here, and the inbox takes it
    from the job (title / body, the product's text); a type without an
    in_app sheet has no row at all. At least one field is there
    (ck_in_app_texts_some, migration 0047).

    The writers: deliver_notification of app/engine/service.py, in the
    transaction that makes the delivery SENT (and its closing from the
    journal, TX-3); the cascade of the delivery's deletion. The reader:
    the inbox page (list_recipient_deliveries), by primary key.
    """

    __tablename__ = "in_app_texts"

    delivery_id: Mapped[UUID] = mapped_column(
        ForeignKey("notification_deliveries.id", ondelete="CASCADE"),
        primary_key=True,
    )
    title: Mapped[str | None] = mapped_column(Text, nullable=True)
    body: Mapped[str | None] = mapped_column(Text, nullable=True)


class FirstWithAddressJob(Base):
    """A job whose type declared `delivery: first_with_address` (B).

    The type's rule AT INTAKE -- a snapshot like notifications.channels:
    a profile changed between intake and resolve does not change which
    channels an accepted job is delivered through. One row per such job,
    written at intake beside it; no row is the default rule, `every`.
    The one reader is app/engine/service.py resolve_notification.

    The writers of this row: intake (insert), the cascade of the job's
    deletion. Migration 0044.
    """

    __tablename__ = "first_with_address_jobs"

    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        primary_key=True,
    )


class LLMAnswer(Base):
    """The model's answer to an llm job, and who gave it (P5-1, §14.12).

    INSERTED IN THE TRANSACTION OF THE CHANNEL'S ANSWER
    (app/engine/journal.py record_channel_answer), together with the
    journal row `accepted`: an attempt that tears after the model
    answered keeps the paid answer, and the next attempt closes the
    delivery SENT from that row without a second call. An INSERT on a
    table of its own, so that write never waits for a row the attempt
    holds -- its foreign key takes FOR KEY SHARE on the job, which the
    attempt's FOR NO KEY UPDATE does not block (tests/test_llm_channel.py
    measures it).

    THE BODY is the provider's HTTP response body as it came, as TEXT:
    comms does not parse what the model said (spec §14.8) -- a JSONB
    would already re-order it. It is cleared when keep_until passes
    (app/engine/service.py purge_llm_answers); the snapshot of who
    answered stays with the job.

    THE SNAPSHOT is who ANSWERED (§12.1 condition 4): the set the call
    went through, and the provider and the model as the RESPONSE names
    them -- NULL when the response does not, never the requested ones.

    The writers of this row: the channel's answer (insert), the purge
    (body -> NULL), the cascade of the job's deletion.
    """

    __tablename__ = "llm_answers"

    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        primary_key=True,
    )
    body: Mapped[str | None] = mapped_column(Text, nullable=True)
    answered_set: Mapped[str] = mapped_column(
        String(MAX_LLM_SET_NAME_LEN), nullable=False,
    )
    answered_provider: Mapped[str | None] = mapped_column(
        String(200), nullable=True,
    )
    answered_model: Mapped[str | None] = mapped_column(
        String(200), nullable=True,
    )
    # SHA-256 hex of the audio body as fetched and sent (P5-2, spec
    # §14.11): the body is part of the question, and the letter's hash
    # is taken without its link -- a signature changes with every
    # upload. NULL when the letter had no body.
    audio_hash: Mapped[str | None] = mapped_column(
        String(FINGERPRINT_LEN), nullable=True,
    )
    answered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    keep_until: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )


class LoginLetter(Base):
    """The letter of a sign-in by a code (A-3): what its one delivery
    needs that the job does not keep.

    One row per job of the target "address" (app/engine/constants.py
    ADDRESS_TARGET), written at intake beside the job, in the start's
    transaction (app/engine/login_letter.py). THE ADDRESS as it was
    entered -- the letter goes there; THE CODE masked with the pepper
    and the job's id (app/login/codes.py mask_code); a link's label;
    the language of the letter. The three that tell of a person -- the
    address, the code, the label -- are cleared at the job's outcome
    (app/engine/service.py forget_login_letter), under the job's row
    lock; the language stays with the row.

    The writers of this row: intake (insert), the outcome (address,
    code and label -> NULL), the cascade of the job's deletion.
    """

    __tablename__ = "login_letters"

    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        primary_key=True,
    )
    # NULL once the job has its outcome (ck_login_letters_cleared).
    address: Mapped[str | None] = mapped_column(
        String(MAX_EMAIL_LEN), nullable=True,
    )
    # Six digits, masked; NULL with the address.
    code: Mapped[str | None] = mapped_column(String(6), nullable=True)
    # A link's only; NULL once the job has its outcome.
    link_label: Mapped[str | None] = mapped_column(String(200), nullable=True)
    # One of the instance's LANGUAGES, chosen at the start.
    language: Mapped[str] = mapped_column(String(3), nullable=False)
