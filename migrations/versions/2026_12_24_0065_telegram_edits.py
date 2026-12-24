"""The edits of sent Telegram messages (TI-5).

Revision ID: 0065_telegram_edits
Revises: 0064_telegram_messages
Create Date: 2026-12-24

telegram_messages (app/telegram/models.py): sent_as -- text, audio or
document, `text` for the rows there are: nothing else was sent before;
last_edit -- the job of the edit accepted last; busy_until -- a change of the
message is on its way to Telegram.

notification_deliveries: the two CHECKs that name the failure classes and the
wait reasons take one more each -- `message_gone`, `message_queue`. Wider than
before, so no row can fail them; validated outside the transaction all the
same, not to scan the table under the lock.

THE DOWNGRADE drops the columns and says of an edit what the code before it
can read: `message_gone` -- `message_rejected`, `message_queue` --
`transient_backoff`, `superseded` -- `cancelled`.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0065_telegram_edits"
down_revision: str | None = "0064_telegram_messages"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SENT_AS = "ck_telegram_messages_sent_as"
_CLASS = "ck_deliveries_failure_class"
_WAIT = "ck_deliveries_wait_reason"

_CLASSES = (
    "transient_exhausted", "message_rejected", "configuration", "no_address",
    "pipeline",
)
_WAITS = ("recipient_schedule", "provider_rate_limit", "transient_backoff")


def _names(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{value}'" for value in values)


def _checks(
    classes: tuple[str, ...], waits: tuple[str, ...], valid: str,
) -> None:
    """The two CHECKs of notification_deliveries; `valid` -- " NOT VALID", or
    nothing."""
    op.execute(
        f"ALTER TABLE notification_deliveries DROP CONSTRAINT IF EXISTS {_CLASS}"
    )
    op.execute(
        f"ALTER TABLE notification_deliveries ADD CONSTRAINT {_CLASS} CHECK ("
        f"(status = 'failed' AND failure_class IS NOT NULL "
        f"AND failure_class IN ({_names(classes)})) "
        f"OR (status <> 'failed' AND failure_class IS NULL)){valid}"
    )
    op.execute(
        f"ALTER TABLE notification_deliveries DROP CONSTRAINT IF EXISTS {_WAIT}"
    )
    op.execute(
        f"ALTER TABLE notification_deliveries ADD CONSTRAINT {_WAIT} CHECK ("
        f"(next_retry_at IS NULL AND wait_reason IS NULL) "
        f"OR (next_retry_at IS NOT NULL AND status = 'pending' "
        f"AND wait_reason IS NOT NULL "
        f"AND wait_reason IN ({_names(waits)}))){valid}"
    )


def upgrade() -> None:
    op.execute(
        "ALTER TABLE telegram_messages ADD COLUMN IF NOT EXISTS sent_as "
        "varchar(16) NOT NULL DEFAULT 'text'"
    )
    op.execute("ALTER TABLE telegram_messages ALTER COLUMN sent_as DROP DEFAULT")
    op.execute(
        "ALTER TABLE telegram_messages ADD COLUMN IF NOT EXISTS last_edit uuid"
    )
    op.execute(
        "ALTER TABLE telegram_messages ADD COLUMN IF NOT EXISTS busy_until "
        "timestamptz"
    )
    op.execute(f"ALTER TABLE telegram_messages DROP CONSTRAINT IF EXISTS {_SENT_AS}")
    op.execute(
        f"ALTER TABLE telegram_messages ADD CONSTRAINT {_SENT_AS} "
        f"CHECK (sent_as IN ('text', 'audio', 'document')) NOT VALID"
    )
    _checks((*_CLASSES, "message_gone"), (*_WAITS, "message_queue"), " NOT VALID")
    with op.get_context().autocommit_block():
        op.execute(f"ALTER TABLE telegram_messages VALIDATE CONSTRAINT {_SENT_AS}")
        for name in (_CLASS, _WAIT):
            op.execute(
                f"ALTER TABLE notification_deliveries VALIDATE CONSTRAINT {name}"
            )


def downgrade() -> None:
    for name in (_CLASS, _WAIT):
        op.execute(
            f"ALTER TABLE notification_deliveries DROP CONSTRAINT IF EXISTS {name}"
        )
    op.execute(
        "UPDATE notification_deliveries SET failure_class = 'message_rejected' "
        "WHERE failure_class = 'message_gone'"
    )
    op.execute(
        "UPDATE notification_deliveries SET wait_reason = 'transient_backoff' "
        "WHERE wait_reason = 'message_queue'"
    )
    for table in ("notification_deliveries", "notifications"):
        op.execute(
            f"UPDATE {table} SET status = 'cancelled' WHERE status = 'superseded'"
        )
    _checks(_CLASSES, _WAITS, "")
    op.execute(f"ALTER TABLE telegram_messages DROP CONSTRAINT IF EXISTS {_SENT_AS}")
    for column in ("busy_until", "last_edit", "sent_as"):
        op.execute(f"ALTER TABLE telegram_messages DROP COLUMN IF EXISTS {column}")
