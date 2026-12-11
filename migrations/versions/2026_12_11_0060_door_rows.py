"""The rows comms-auth's role writes: the door's letter and its intake (R-K).

Revision ID: 0060_door_rows
Revises: 0059_door_bounds
Create Date: 2026-12-11

NO TABLE CHANGES. Two policies of 0059 bound tighter, so that a door
broken into neither stops nor bends the engine.

THE JOURNAL. The role's row of notification_transitions is the first
step of its own letter and nothing else: subject job, step intake,
outcome pending, attempt 0, every other column it may write NULL -- no
channel, no class of a failure, no outcome of a channel's answer the
health of the channels would count (or fail on), no text a product reads
in a job's journal. The row's id, its transaction and its time are the
database's: the role's right of INSERT names the other columns alone
(app/core/auth_role.py RIGHTS), so no future id of the journal is taken.

THE LETTER'S JOB. action_data is exactly the sign-in's purpose and ten
minutes -- a copy of CODE_LIFETIME (app/login/codes.py): when that
changes, a new migration (the door's letter is refused until then); a
number the database would spell in more digits than Python reads is not
ten. Its expiry is ahead of the transaction's start.

THE DOWNGRADE gives back 0059's two conditions.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0060_door_rows"
down_revision: str | None = "0059_door_bounds"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_THIS_LETTER = (
    "EXISTS (SELECT 1 FROM public.notifications n WHERE n.id = notification_id)"
)
_LETTER = (
    "type = 'login.email_code' AND target_type = 'address'"
    " AND title = '' AND body = '' AND email IS NULL"
    " AND channels = '[\"email\"]'::jsonb"
    " AND idempotency_key ~ '^login\\.email_code:[0-9a-f]{64}$'"
)

_JOB = (
    f"{_LETTER}"
    " AND action_data = jsonb_build_object("
    "'purpose', 'sign_in', 'expires_minutes', 10)"
    " AND expiry_at > now()"
)
_INTAKE = (
    f"{_THIS_LETTER}"
    " AND subject = 'job' AND step = 'intake' AND outcome = 'pending'"
    " AND attempt = 0"
    " AND recipient_id IS NULL AND channel IS NULL"
    " AND wait_reason IS NULL AND wait_until IS NULL"
    " AND failure_class IS NULL AND category IS NULL"
    " AND error IS NULL AND provider_text IS NULL"
    " AND template_unresolved IS NULL"
)

_JOB_0059 = (
    f"{_LETTER}"
    " AND action_data = jsonb_build_object("
    "'purpose', 'sign_in', 'expires_minutes', action_data -> 'expires_minutes')"
    " AND jsonb_typeof(action_data -> 'expires_minutes') = 'number'"
    " AND expiry_at IS NOT NULL"
)
_INTAKE_0059 = _THIS_LETTER


def _bind(job: str, intake: str) -> None:
    op.execute(
        f"ALTER POLICY door_letter_insert ON public.notifications"
        f" WITH CHECK ({job})"
    )
    op.execute(
        f"ALTER POLICY door_letter_insert ON public.notification_transitions"
        f" WITH CHECK ({intake})"
    )


def upgrade() -> None:
    _bind(_JOB, _INTAKE)


def downgrade() -> None:
    _bind(_JOB_0059, _INTAKE_0059)
