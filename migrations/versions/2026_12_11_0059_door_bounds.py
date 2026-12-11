"""What comms-auth's role may write and read, bound in the database (R-H).

Revision ID: 0059_door_bounds
Revises: 0058_auth_role
Create Date: 2026-12-11

NO TABLE CHANGES. The rights of the role are given by every `migrate`
(app/core/auth_role.py RIGHTS, converge); this migration makes the
objects they bind.

THE JOB OF A CODE'S LETTER IS ALL THE ROLE WRITES OF THE ENGINE. Row
security on notifications, notification_transitions and login_letters: a
policy for INSERT on each, and one for SELECT on the first two (an
INSERT ... RETURNING reads the new row back through it). The policies
are TO PUBLIC: every role but the owner and a superuser -- comms'
processes log in as `comms`, a superuser, and never meet them; a policy
naming comms_auth would not come back from a dump restored on a server
without the role (R-G, N2). A job the role inserts is the door's letter
of a code (app/engine/login_letter.py) and nothing else: its type, the
target address, no title, no body, no `email` block, the channel email,
action_data exactly the sign-in's purpose and the code's minutes, a key
of the sign-in's form, an expiry.
Its first step of the journal and its row of login_letters -- without a
label of a link -- go only to such a job made in the same transaction
(created_at is now(): the transaction's start).

THE ADDRESS BOOK IS READ BY FUNCTIONS. The role has no right on
recipients: the door finds a person by a Telegram id or an address, and
asks whether a person is active -- holding the row FOR SHARE in the
exchange (O-9) -- through four functions, SECURITY DEFINER, their
search_path pinned, every name qualified. EXECUTE is taken from PUBLIC
here; the role's is given by `migrate`.

THE DOWNGRADE drops the policies, row security and the functions.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0059_door_bounds"
down_revision: str | None = "0058_auth_role"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_DEFINER = "SECURITY DEFINER SET search_path = pg_catalog, pg_temp"

_FUNCTIONS: tuple[tuple[str, str], ...] = (
    (
        "door_person_by_telegram(bigint)",
        "CREATE FUNCTION public.door_person_by_telegram(telegram bigint)"
        " RETURNS TABLE (id uuid, locale varchar) LANGUAGE sql STABLE"
        f" {_DEFINER} AS $$"
        " SELECT r.id, r.locale FROM public.recipients r"
        " WHERE r.telegram_id = telegram AND r.active $$",
    ),
    (
        "door_person_by_email(text)",
        "CREATE FUNCTION public.door_person_by_email(address text)"
        " RETURNS TABLE (id uuid, locale varchar, email varchar)"
        f" LANGUAGE sql STABLE {_DEFINER} AS $$"
        " SELECT r.id, r.locale, r.email FROM public.recipients r"
        " WHERE lower(r.email) = lower(address) AND r.active $$",
    ),
    (
        "door_person_active(uuid)",
        "CREATE FUNCTION public.door_person_active(person uuid)"
        f" RETURNS boolean LANGUAGE sql STABLE {_DEFINER} AS $$"
        " SELECT r.active FROM public.recipients r WHERE r.id = person $$",
    ),
    (
        "door_person_held(uuid)",
        "CREATE FUNCTION public.door_person_held(person uuid)"
        f" RETURNS boolean LANGUAGE sql VOLATILE {_DEFINER} AS $$"
        " SELECT r.active FROM public.recipients r WHERE r.id = person"
        " FOR SHARE $$",
    ),
)

# A job of the door's letter made in this transaction: the subquery is
# the role's, and sees notifications through door_letter_select -- the
# door's letter, created_at now() (the transaction's start) -- alone.
_THIS_LETTER = (
    "EXISTS (SELECT 1 FROM public.notifications n WHERE n.id = notification_id)"
)

_POLICIES: tuple[tuple[str, str, str], ...] = (
    (
        "notifications", "door_letter_insert",
        "FOR INSERT TO PUBLIC WITH CHECK ("
        "type = 'login.email_code' AND target_type = 'address'"
        " AND title = '' AND body = '' AND email IS NULL"
        " AND channels = '[\"email\"]'::jsonb"
        " AND action_data = jsonb_build_object("
        "'purpose', 'sign_in', 'expires_minutes', action_data -> 'expires_minutes')"
        " AND jsonb_typeof(action_data -> 'expires_minutes') = 'number'"
        " AND idempotency_key ~ '^login\\.email_code:[0-9a-f]{64}$'"
        " AND expiry_at IS NOT NULL)",
    ),
    (
        "notifications", "door_letter_select",
        "FOR SELECT TO PUBLIC USING ("
        "type = 'login.email_code' AND created_at = now())",
    ),
    (
        "notification_transitions", "door_letter_insert",
        f"FOR INSERT TO PUBLIC WITH CHECK ({_THIS_LETTER})",
    ),
    (
        "notification_transitions", "door_letter_select",
        f"FOR SELECT TO PUBLIC USING ({_THIS_LETTER})",
    ),
    (
        "login_letters", "door_letter_insert",
        f"FOR INSERT TO PUBLIC WITH CHECK (link_label IS NULL AND {_THIS_LETTER})",
    ),
)


def upgrade() -> None:
    for signature, statement in _FUNCTIONS:
        op.execute(statement)
        op.execute(f"REVOKE ALL ON FUNCTION public.{signature} FROM PUBLIC")
    for table in dict.fromkeys(table for table, _, _ in _POLICIES):
        op.execute(f"ALTER TABLE public.{table} ENABLE ROW LEVEL SECURITY")
    for table, name, body in _POLICIES:
        op.execute(f"CREATE POLICY {name} ON public.{table} {body}")


def downgrade() -> None:
    for table, name, _ in _POLICIES:
        op.execute(f"DROP POLICY {name} ON public.{table}")
    for table in dict.fromkeys(table for table, _, _ in _POLICIES):
        op.execute(f"ALTER TABLE public.{table} DISABLE ROW LEVEL SECURITY")
    for signature, _ in _FUNCTIONS:
        op.execute(f"DROP FUNCTION public.{signature}")
