# =============================================================================
# COMMS Service -- the models of the messages sent to Telegram (TI-4, v4.7)
# =============================================================================
#
# TelegramMessage -- a message Telegram took, and its buttons
# (app/telegram/messages.py); TelegramMessageChange -- the removal of its
# buttons still owed to Telegram (app/telegram/changes.py); InboundFile -- a
# file a person sent the bot (app/inbound/events.py writes it), which goes
# to another person by its reference (app/engine/service.py).
#
# NO KEY TO THE DELIVERY OR THE RECIPIENT. The row is written in the
# transaction of the channel's answer (app/engine/journal.py) while the
# attempt still holds its own: the delivery of a first attempt is not
# committed there, and a key to the recipient would close the cycle of
# app/forgetting.py (WHAT HOLDS THE WINDOW).
# =============================================================================

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import (
    ARRAY,
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Identity,
    Integer,
    String,
    Text,
    Uuid,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class TelegramMessage(Base):
    """A message Telegram took. `ref` is what the product holds. Lives as
    long as its job. One per message of a bot's chat:
    uq_telegram_messages_place (migration 0064)."""

    __tablename__ = "telegram_messages"

    ref: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    notification_id: Mapped[UUID] = mapped_column(
        ForeignKey("notifications.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    recipient_id: Mapped[UUID] = mapped_column(Uuid, nullable=False, index=True)
    # BY BOT: another bot numbers the messages of the same chat on its own.
    bot_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    # The `data` of each button, as the product sent it; none -- empty.
    buttons: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False)
    one_shot: Mapped[bool] = mapped_column(Boolean, nullable=False)
    # The one press of a `one_shot` message; NULL -- not pressed yet.
    pressed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )
    # text, audio or document: what an edit changes -- the text or the
    # caption.
    sent_as: Mapped[str] = mapped_column(String(16), nullable=False)
    # The job of the edit accepted last: any other edit is superseded. No
    # key: the message is not that job's.
    last_edit: Mapped[UUID | None] = mapped_column(Uuid, nullable=True)
    # A change of the message is on its way to Telegram until then at most
    # (app/telegram/messages.py, ONE AT A TIME); NULL -- none is.
    busy_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )


class TelegramMessageChange(Base):
    """The removal of a message's buttons owed to Telegram. Goes with the
    message."""

    __tablename__ = "telegram_message_queue"

    id: Mapped[int] = mapped_column(
        BigInteger, Identity(always=True), primary_key=True,
    )
    message: Mapped[UUID] = mapped_column(
        ForeignKey("telegram_messages.ref", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0,
    )
    # Not before; while it is on its way to Telegram -- the end of its
    # lease.
    next_try_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
        server_default=func.now(),
    )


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
