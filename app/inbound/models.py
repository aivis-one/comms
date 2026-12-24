# =============================================================================
# COMMS Service -- the model of the inbound's cursor (TI-1, v4.7)
# =============================================================================
#
# One row per bot: how far the poll of Telegram's updates has gone, and
# when Telegram last said that another receiver takes them. Written by the
# worker alone (app/inbound/cursor.py), read by the API for `warnings` of
# /health.
# =============================================================================

from datetime import datetime

from sqlalchemy import BigInteger, DateTime
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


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
