# =============================================================================
# COMMS Service -- Messaging Models (Phase 4a)
# =============================================================================
#
# The messaging data layer (arch doc §2.4). Product-neutral: the
# "master" is just a recipient, a "practice" is an opaque subject_ref.
#
# SCHEMA INVARIANTS LIVE IN THE MIGRATION. Following the repo practice
# (notifications.idempotency_key, migration 0005), every messaging
# constraint and index -- the two dedup partial unique indexes, the
# subject_ref both-or-neither CHECK, the section key uniqueness, the
# read/unread composite index -- is declared in migration 0006, not in
# __table_args__. The models declare columns and simple single-column
# FK indexes only; the migration is the one place to review the
# invariants.
#
# WHY operator_target IS A POLYMORPHIC PAIR (not two FK columns):
#   operator_value is a recipient id for the USER form and a section id
#   for the SECTION form -- both UUIDs, but two different tables, so a
#   single column cannot carry a hard FK. It is kept NON-NULL so the
#   dedup indexes stay clean (two NULLs never collide in Postgres, so a
#   nullable operator would quietly break "one dm per pair"). Its
#   referent is verified in the service on creation, both forms
#   (threads.create_or_get_thread_detailed) -- the compensation for the missing
#   DB-level FK.
#
# RECIPIENT REFERENCES: client / sender / participant are real FKs to
# the audience-owned recipients table (referenced BY NAME -- messaging
# does not import app.audience). ondelete is RESTRICT, not the repo's
# usual CASCADE: a conversation outlives the people in it -- a recipient
# is never deleted, only made a tombstone (F1.4, app/forgetting.py) --
# and a conversation goes only when the PRODUCT deletes the thread
# (TK-2), never as a side effect of something else. RESTRICT keeps
# that so. (Migration 0006 gives the rationale of its day: "a thread is
# immortal by thread_id". TK-2 replaced the premise, not the choice.)
# =============================================================================

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    Boolean,
    DateTime,
    FetchedValue,
    ForeignKey,
    Integer,
    String,
    false,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.core.constants import (
    FINGERPRINT_LEN,
    MAX_IDEMPOTENCY_KEY_LEN,
    MAX_LOCALE_LEN,
)
from app.core.database import Base
from app.core.mixins import TimestampMixin, UUIDMixin
from app.messaging.constants import (
    MAX_MESSAGE_BODY_LEN,
    MAX_SECTION_KEY_LEN,
    MAX_SECTION_LABEL_LEN,
    MAX_SUBJECT_ID_LEN,
    MAX_SUBJECT_TYPE_LEN,
    MAX_THREAD_TITLE_LEN,
    ThreadStatus,
)


class Section(UUIDMixin, Base):
    """A first-class support section (arch doc §2.4).

    id / key / label, and whether the product has DECLARED a roster for
    it (API-1). The roster itself is section_members; who serves the
    section by it is the one rule in app/messaging/membership.py. This
    table also lets a thread's operator_target=section:<id> point at a
    real row.
    """

    __tablename__ = "sections"

    # Opaque product-facing key ("support", "billing", ...). UNIQUE is
    # enforced by uq_sections_key (migration 0006) -- kept out of the
    # model for the same reason the notifications idempotency index
    # lives only in the migration.
    key: Mapped[str] = mapped_column(
        String(MAX_SECTION_KEY_LEN),
        nullable=False,
    )

    label: Mapped[str] = mapped_column(
        String(MAX_SECTION_LABEL_LEN),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    # THE ROSTER WAS DECLARED (API-1, migration 0039): set by the first
    # section_membership_changed with `member: true` and never cleared.
    # It is what tells "the product removed everybody" (declared, empty
    # roster -> nobody serves) from "the product never kept a roster"
    # (undeclared -> every operator serves). Written only by
    # membership.set_membership; read by membership.serves_section and
    # membership.section_serves_clause.
    roster_declared: Mapped[bool] = mapped_column(
        Boolean,
        server_default=false(),
        nullable=False,
    )

    def __repr__(self) -> str:
        return f"<Section id={self.id} key={self.key!r}>"


class Thread(UUIDMixin, TimestampMixin, Base):
    """A conversation with a stable identity (arch doc §2.4).

    identity = thread_id: the dedup key is applied ONLY at creation
    (the two partial unique indexes in migration 0006), so a future
    retag (4b) preserves the thread and its history. `assignee`,
    `assigned_at`, `status` and `operator_target` are FIELDS here;
    their BEHAVIOR (claim, visibility, transitions) is Phase 4b.
    """

    __tablename__ = "threads"

    # The caller's Idempotency-Key and the digest of its request -- method,
    # path with parameters and the raw body bytes (F1.4, spec §10.7).
    # The same key with the same digest answers with THIS row (a DM or
    # a thread with a subject is also found by its dedup index under
    # ANOTHER key -- it keeps the key it was created with); the same
    # key with another digest is a conflict. The fact that the request
    # was served IS this row: no response is cached (a cached response
    # would be a second copy of the row's state). Unique index in
    # migration 0014 (app/core/schema_objects.py); rows are never
    # deleted, so the replay window is unbounded.
    idempotency_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN),
        nullable=False,
    )
    fingerprint: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN),
        nullable=False,
    )

    # The recipient this thread is with (VELO: the client user).
    client: Mapped[UUID] = mapped_column(
        ForeignKey("recipients.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )

    # operator_target = (operator_kind, operator_value). Polymorphic:
    # operator_value is a recipients.id (USER) or a sections.id
    # (SECTION). No hard FK (two target tables); non-null keeps the
    # dedup indexes clean. See module header.
    operator_kind: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )
    operator_value: Mapped[UUID] = mapped_column(
        nullable=False,
    )

    # -- Assignment axis. Phase 4b wires the operator axis it inherited
    #    "soft" from 4a. assignee ALWAYS points into recipients (one
    #    table) -- for a section thread it is the claiming agent, for a
    #    user thread it is pre-assigned to operator_value (the master) at
    #    creation -- so a hard FK is clean here, unlike the polymorphic
    #    operator_value (which has none). ondelete=RESTRICT for the same
    #    reason as client/sender/participant (see migration 0006): a
    #    recipient a thread references is not silently shredded.
    #    INVARIANT: assignee is set  <=>  assigned_at is set. --
    assignee: Mapped[UUID | None] = mapped_column(
        ForeignKey("recipients.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    assigned_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    # Dedup discriminator for the SUBJECTLESS case (arch doc §2.4).
    kind: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )

    # subject_ref = (subject_type, subject_id), OPAQUE to comms (never
    # parsed). Both-or-neither is enforced by a CHECK in migration
    # 0006.
    subject_type: Mapped[str | None] = mapped_column(
        String(MAX_SUBJECT_TYPE_LEN),
        nullable=True,
    )
    subject_id: Mapped[str | None] = mapped_column(
        String(MAX_SUBJECT_ID_LEN),
        nullable=True,
    )

    title: Mapped[str | None] = mapped_column(
        String(MAX_THREAD_TITLE_LEN),
        nullable=True,
    )
    priority: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
    )

    # Lifecycle status. Values LOCKED to open/resolved/closed (§2.4);
    # transitions are Phase 4b. Varchar + StrEnum value, no CHECK
    # (append-only), same shape as Notification.status.
    status: Mapped[str] = mapped_column(
        String(20),
        default=ThreadStatus.OPEN,
        server_default=ThreadStatus.OPEN.value,
        nullable=False,
    )

    # Activity marker = time of the last message. This is the socket
    # the 4b auto-close pass ("silent N days -> closed") scans; kept
    # SEPARATE from updated_at so a 4b claim/retag does not look like
    # thread activity. Its supporting index is deferred to 4b (like the
    # retention index, BL-3) -- see migration 0006.
    last_message_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    # Phase 4b -> 4c handoff socket. Set to the close time when a
    # SECTION thread reaches `closed` (auto-close OR manual operator
    # close -- "loud" is a property of the FORM, not the trigger);
    # NEVER set for user/DM threads ("quiet"). 4b only MARKS here; 4c
    # reads pending rows, sends the "conversation closed" notification,
    # and clears the mark. Cleared on client auto-reopen (the close was
    # voided before 4c sent). Unindexed in 4b -- 4c owns that read.
    close_notify_pending_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    # The row's REVISION (RV-1): 1 at birth, +1 on EVERY UPDATE of the
    # row, whoever writes it -- a product's call or comms itself
    # (auto-close, the close-notice bookkeeping, a message's activity).
    # The DATABASE moves it: trigger threads_revision (migration 0035)
    # sets NEW.revision := OLD.revision + 1 on every row an UPDATE
    # touches, so no writer can forget it, set it, or skip it -- one copy
    # of the rule, the raw-SQL path included. An UPDATE that matches no
    # row fires nothing: a conditional write that lost moves nothing.
    # Compared within ONE thread only; a deleted thread ends its
    # sequence and a new thread starts at 1 under a new id.
    #
    # The ORM learns the value the database wrote: server_onupdate=
    # FetchedValue() marks it as written by the server on UPDATE, and
    # eager_defaults (below) fetches it in the same statement
    # (RETURNING) -- so a thread just flushed answers its own revision,
    # never the one it was read with. Core paths (claim / assign /
    # release, app/messaging/operators.py) re-read the row after their
    # UPDATE, in the transaction that holds its lock.
    revision: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default="1",
        server_onupdate=FetchedValue(),
    )

    __mapper_args__ = {"eager_defaults": True}

    def __repr__(self) -> str:
        return (
            f"<Thread id={self.id} kind={self.kind} "
            f"status={self.status} client={self.client}>"
        )


class Message(UUIDMixin, Base):
    """A single message in a thread (arch doc §2.4).

    Immutable once written (append-only history) -- created_at only, no
    updated_at, mirroring the notification rows. The "message sent"
    notification is NOT emitted from the data layer by design: that
    path lives in app/notifier.py (notify_new_message).
    """

    __tablename__ = "messages"

    thread_id: Mapped[UUID] = mapped_column(
        ForeignKey("threads.id", ondelete="CASCADE"),
        nullable=False,
    )

    # Author of the message. RESTRICT (history-bearing) -- see the
    # module header and migration 0006.
    sender: Mapped[UUID] = mapped_column(
        ForeignKey("recipients.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )

    body: Mapped[str] = mapped_column(
        String(MAX_MESSAGE_BODY_LEN),
        nullable=False,
    )

    # The caller's Idempotency-Key and the digest of its request -- method,
    # path with parameters and the raw body bytes (F1.4, spec §10.7).
    # The same key with the same digest answers with THIS row; the same
    # key with another digest is a conflict. The fact that the request
    # was served IS this row: no response is cached (a cached response
    # would be a second copy of the row's state). Unique index in
    # migration 0014 (app/core/schema_objects.py); rows are never
    # deleted, so the replay window is unbounded.
    idempotency_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN),
        nullable=False,
    )
    fingerprint: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    def __repr__(self) -> str:
        return (
            f"<Message id={self.id} thread={self.thread_id} "
            f"sender={self.sender}>"
        )


class ThreadReadState(Base):
    """Per-participant read pointer for a thread (arch doc §2.4).

    (thread_id, participant) -> last_read_at. Composite PK, no
    surrogate id -- same shape as CategoryMute. "Unread in a thread" is
    DERIVED (read_state.count_unread), never stored. The upsert is
    race-safe and monotonic (read_state.mark_read).
    """

    __tablename__ = "thread_read_states"

    thread_id: Mapped[UUID] = mapped_column(
        ForeignKey("threads.id", ondelete="CASCADE"),
        primary_key=True,
    )

    # The reader (a recipient: the client or an operator). RESTRICT --
    # see the module header and migration 0006.
    participant: Mapped[UUID] = mapped_column(
        ForeignKey("recipients.id", ondelete="RESTRICT"),
        primary_key=True,
        index=True,
    )

    # Everything up to (and including) this instant is read.
    last_read_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    def __repr__(self) -> str:
        return (
            f"<ThreadReadState thread={self.thread_id} "
            f"participant={self.participant} last_read_at={self.last_read_at}>"
        )


class SectionMember(Base):
    """An operator declared as serving a section (T-67).

    THE SHAPE IS GroupMembership's, deliberately: a composite primary
    key over the pair, no surrogate id, no timestamps, an index on the
    second column so the reverse lookup ("which sections does this
    operator serve") is answerable. comms already has one membership
    table and this is the second one of the same kind, not a second
    convention.

    WHY NOT group_memberships ITSELF, since it exists: a group key is
    an opaque product string for ADDRESSING a broadcast, while this pair
    answers "who serves this section" and is read three times inside
    messaging (visibility, operate-authz, the pool push). Riding on the
    string table would mean a cross-repository key convention with no
    foreign key, where a renamed section key orphans its roster in
    silence. Here the section is referenced, not spelled.

    ondelete DIVERGES BETWEEN THE TWO COLUMNS, on purpose:
      - section CASCADE: a deleted section has no roster to keep;
      - operator CASCADE: a deleted recipient serves nothing.
    Both differ from the RESTRICT that guards thread references, and the
    reason is that a thread must never lose the identity it names while
    it lives -- it goes only when the product deletes it (TK-2) --
    whereas a membership row is a current fact with no history to
    protect.

    EMPTY IS NOT ONE STATE (API-1). A section with no rows here is
    served by ANY operator while its roster was never declared, and by
    NOBODY once it was (Section.roster_declared) -- that is the
    definition, not a migration window (see messaging/membership.py).
    """

    __tablename__ = "section_members"

    section_id: Mapped[UUID] = mapped_column(
        ForeignKey("sections.id", ondelete="CASCADE"),
        primary_key=True,
    )

    # The serving operator, a recipient (referenced BY NAME -- messaging
    # does not import app.audience).
    operator_id: Mapped[UUID] = mapped_column(
        ForeignKey("recipients.id", ondelete="CASCADE"),
        primary_key=True,
        index=True,
    )

    def __repr__(self) -> str:
        return (
            f"<SectionMember section={self.section_id} "
            f"operator={self.operator_id}>"
        )


class MessageVariantRequest(UUIDMixin, Base):
    """"A variant of this message in this language was asked for, by
    this job" -- the product's record, written when it queues the
    translation (P5-4). Insert only, never changed: a second request
    for the same language names another job, and the latest one is
    the one the feed reads (app/variants.py).

    `job_key` is the job's Idempotency-Key, as the product named it;
    `job_id` is the job it named THEN -- what the state is read by
    (3.8.0 -- fix). Neither is a foreign key: retention deletes jobs,
    while this row lives as long as its message. And retention frees
    the key: a later job under it is another job, and does not change
    this request -- whose job, gone, reads as "impossible".
    """

    __tablename__ = "message_variant_requests"

    message_id: Mapped[UUID] = mapped_column(
        ForeignKey("messages.id", ondelete="CASCADE"),
        nullable=False,
    )
    locale: Mapped[str] = mapped_column(String(MAX_LOCALE_LEN), nullable=False)
    job_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN), nullable=False,
    )
    job_id: Mapped[UUID] = mapped_column(nullable=False)
    # The caller's Idempotency-Key and its request's digest -- as on
    # messages (F1.4): the same key with the same digest answers with
    # this row, another digest is a conflict.
    idempotency_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN), nullable=False,
    )
    fingerprint: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN), nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


class MessageVariant(UUIDMixin, Base):
    """A message in another language, as the product wrote it (P5-4).

    The ORIGINAL IS UNTOUCHED: this is a separate row next to the
    message, never a change of it. Insert only, one per (message,
    locale): a second variant for a language is a conflict, not a
    replacement. Three forms, held by
    ck_message_variants_form (migration 0033):
      - the text: `body`, and the language the model found the
        message written in, `source_locale`, another than `locale`;
      - "none is needed": no body, `source_locale` = `locale`;
      - "declined": no body, `declined` -- the product read the
        model's answer and will write no variant (its words, its
        decision; comms does not read the answer).
    `answered_provider` / `answered_model` are COPIED from the job's
    answer snapshot (llm_answers) when the variant is written -- the
    provider and model that answered, never what the product says --
    and stay when retention deletes the job.
    """

    __tablename__ = "message_variants"

    message_id: Mapped[UUID] = mapped_column(
        ForeignKey("messages.id", ondelete="CASCADE"),
        nullable=False,
    )
    locale: Mapped[str] = mapped_column(String(MAX_LOCALE_LEN), nullable=False)
    source_locale: Mapped[str | None] = mapped_column(
        String(MAX_LOCALE_LEN), nullable=True,
    )
    body: Mapped[str | None] = mapped_column(
        String(MAX_MESSAGE_BODY_LEN), nullable=True,
    )
    declined: Mapped[bool] = mapped_column(Boolean, nullable=False)
    job_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN), nullable=False,
    )
    answered_provider: Mapped[str | None] = mapped_column(
        String(200), nullable=True,
    )
    answered_model: Mapped[str | None] = mapped_column(
        String(200), nullable=True,
    )
    idempotency_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN), nullable=False,
    )
    fingerprint: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN), nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

