# =============================================================================
# COMMS Service -- the models of the inbound (TI-1, TI-2, v4.7)
# =============================================================================
#
# InboundCursor -- how far the poll of a bot's updates has gone, and when
# Telegram last said that another receiver takes them. Written by the worker
# alone (app/inbound/cursor.py), read by the API for `warnings` of /health.
#
# InboundEvent -- what a person did in the bot's private chat, as the product
# reads it (app/inbound/feed.py); InboundFile -- a file they sent, by the
# reference the product holds; InboundOutbox -- "there is something new", owed
# to the stream (app/transport/inbound_relay.py).
#
# InboundCopy -- the product's request to have such a file in its storage, by
# the request's key (app/inbound/copies.py). It takes from the file what the
# copying needs, so it stands without the file as the file without the event.
#
# AN EVENT AND ITS FILE LIVE APART: the event -- the text, the names -- 7
# days, the file 30, so the file stands without the event: its own telegram_id
# (the forgetting finds it), its own type and size (the copy into the
# product's storage needs them). No foreign key between the two.
# =============================================================================

from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    DateTime,
    ForeignKey,
    Identity,
    Integer,
    String,
    Text,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.core.constants import FINGERPRINT_LEN, MAX_IDEMPOTENCY_KEY_LEN
from app.core.database import JSON_VALUE, Base


class InboundCursor(Base):
    """The cursor of one bot. BY BOT: another bot numbers its updates on
    its own, and an offset of the one before would throw them away."""

    __tablename__ = "inbound_cursors"

    bot_id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=False,
    )
    # The update_id after the last one taken, and when it was taken; both
    # NULL until the first.
    next_offset: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    taken_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )
    # The last 409 of Telegram to the poll; NULL -- never.
    conflict_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )


class InboundEvent(Base):
    """One event of the feed. `id` is its place: given under the feed's lock
    (app/inbound/feed.py add_event). The index of a person's events by time
    is the migration's (0062, app/core/schema_objects.py)."""

    __tablename__ = "inbound_events"

    id: Mapped[int] = mapped_column(
        BigInteger, Identity(always=True), primary_key=True,
    )
    event_id: Mapped[UUID] = mapped_column(nullable=False, default=uuid4)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    # Telegram's time, of a press ours; received_at is the database's.
    at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    telegram_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
    )
    # Every other field the product reads: the name, the language and the
    # kind's own (app/api/telegram_inbound.py holds their form).
    payload: Mapped[dict[str, Any]] = mapped_column(JSON_VALUE, nullable=False)


class InboundFile(Base):
    """A file a person sent; `ref` is what the product holds."""

    __tablename__ = "inbound_files"

    ref: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    telegram_id: Mapped[int] = mapped_column(
        BigInteger, nullable=False, index=True,
    )
    # Telegram's own name of the file, good for this bot alone.
    file_id: Mapped[str] = mapped_column(Text, nullable=False)
    file_unique: Mapped[str] = mapped_column(Text, nullable=False)
    sent_as: Mapped[str] = mapped_column(String(16), nullable=False)
    mime_type: Mapped[str | None] = mapped_column(Text, nullable=True)
    size: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
    )


class InboundCopy(Base):
    """A file to be put into the product's storage, and how it ended. Who
    writes it and when: app/inbound/copies.py. The index of the ones due and
    the CHECK are the migration's (0063, app/core/schema_objects.py)."""

    __tablename__ = "inbound_copies"

    idempotency_key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LEN), primary_key=True,
    )
    # Of the file's reference and the link: whether a key met again is the
    # same request.
    fingerprint: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN), nullable=False,
    )
    # The person who sent the file: the forgetting finds the copy by it.
    telegram_id: Mapped[int] = mapped_column(
        BigInteger, nullable=False, index=True,
    )
    file_id: Mapped[str] = mapped_column(Text, nullable=False)
    mime_type: Mapped[str | None] = mapped_column(Text, nullable=True)
    declared_size: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # The product's signed link: a secret; NULL from the copy's end.
    put_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    outcome: Mapped[str] = mapped_column(String(16), nullable=False)
    failure: Mapped[str | None] = mapped_column(String(32), nullable=True)
    size: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # The tries begun; the number of the one under way is its claim.
    attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    due_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
    )


class InboundOutbox(Base):
    """An entry of the stream owed for an event; published, it is deleted.
    Goes with its event."""

    __tablename__ = "inbound_outbox"

    event: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("inbound_events.id", ondelete="CASCADE"),
        primary_key=True, autoincrement=False,
    )
