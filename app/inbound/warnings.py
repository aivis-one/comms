# =============================================================================
# COMMS Service -- what the inbound says in `warnings` of /health (TI-1)
# =============================================================================
#
# Two states in which people's messages are not received while the rest of
# comms works; neither is a failure of a check (app/api/report.py). The
# poll is the worker's and the answer the API's: the second state goes
# through the database (app/inbound/cursor.py note_conflict).
# =============================================================================

from datetime import timedelta

from app.core.channels import telegram_bot_id
from app.core.config import settings
from app.inbound.cursor import in_conflict

CONFLICT_SHOWN = timedelta(seconds=180)
"""Longer than the poll's pause after a 409 and a poll cut short by another
together: two servers polling one bot take turns, and the line stays."""

NO_TELEGRAM = (
    "Messages to the Telegram bot are not received: the option "
    "telegram_inbound is on, but the option telegram it needs is off. "
    "Everything else works. Switch telegram on, or telegram_inbound off."
)
ANOTHER_RECEIVER = (
    "Messages to the Telegram bot are not received: something else takes this "
    "bot's updates -- a webhook, or another server with the same bot (Telegram "
    "answers 409). Sending works. Remove the other receiver; receiving then "
    "starts by itself."
)


async def inbound_warnings() -> list[str]:
    """The lines for the server's administrator; none is an empty list.
    The database is asked only while the inbound is on."""
    if settings.telegram_inbound_enabled != "true":
        return []
    if not settings.telegram_inbound_on:
        return [NO_TELEGRAM]
    bot_id = int(telegram_bot_id(settings.telegram_bot_token))
    return [ANOTHER_RECEIVER] if await in_conflict(bot_id, CONFLICT_SHOWN) else []
