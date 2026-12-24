# =============================================================================
# COMMS Service -- the models of the messages sent to Telegram (TI-4, v4.7)
# =============================================================================
#
# TelegramMessage -- a message Telegram took, and its buttons
# (app/telegram/messages.py); TelegramMessageChange -- a change of it still
# owed to Telegram (app/telegram/changes.py).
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


class TelegramMessageChange(Base):
    """A change of a message owed to Telegram: its buttons taken away. `id`
    is its place in the message's queue. Goes with the message."""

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
    # Not before; while a change is on its way to Telegram -- the end of
    # its lease.
    next_try_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
        server_default=func.now(),
    )
