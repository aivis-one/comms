"""The door's rows count for the door alone; its Telegram attempts, its letter.

Revision ID: 0067_door_counts
Revises: 0066_door_codes
Create Date: 2026-12-25

login_codes: the role of comms-auth inserts a fresh open sign-in of ten
minutes at most, begun now -- not one dead already, nor one begun at
'infinity', which no purge takes. The windows of the address and of the IP
are read by the surface (app/login/codes.py), so their indexes hold it.

login_attempts.surface -- as login_codes.surface (0066): ROW SECURITY, the
role reads, inserts and updates the door's rows alone; its right of UPDATE is
taken_at (app/core/auth_role.py RIGHTS), and the verifier of an attempt taken
is erased by a trigger, for every writer.

notifications: the door's letter is the row the door's code writes
(app/engine/login_letter.py), column by column -- but the five the product's
profile gives (category, push_on, recipient_schedule, retry_max_attempts,
retry_backoff_seconds), which keep to their CHECKs.

THE ROWS THERE ARE become the product's: the default. A sign-in through
Telegram begun on the door before the upgrade is unknown to it after, and the
person begins again.

KNOWN CEILING: between `migrate` and the new container the old comms-auth
writes no surface, erases the verifier itself and dates its letter by its own
clock: the database refuses its sign-ins until it is replaced.

THE COLUMN FIRST, idempotent, then its CHECK validated outside the
transaction; the rest goes with the stamp (migrations/env.py).

THE DOWNGRADE (of 0066 too) leaves the role without the rights of the older
code: a release is rolled back by restoring its dump, never by a downgrade.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0067_door_counts"
down_revision: str | None = "0066_door_codes"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CHECK = "ck_login_attempts_surface"
_DOOR = "surface = 'door'"
_FRESH = (
    "created_at = now() AND expires_at > now()"
    " AND expires_at <= now() + interval '10 minutes' AND taken_at IS NULL"
)

_CODE = (
    f"{_DOOR} AND purpose = 'sign_in' AND {_FRESH}"
    " AND exhausted_at IS NULL AND failures = 0"
)
_ATTEMPT_POLICIES: tuple[tuple[str, str], ...] = (
    ("door_attempt_select", f"FOR SELECT TO PUBLIC USING ({_DOOR})"),
    (
        "door_attempt_insert",
        f"FOR INSERT TO PUBLIC WITH CHECK ({_DOOR} AND {_FRESH}"
        " AND NOT bot_access)",
    ),
    (
        "door_attempt_update",
        f"FOR UPDATE TO PUBLIC USING ({_DOOR}) WITH CHECK ({_DOOR})",
    ),
)

_LETTER = (
    "type = 'login.email_code' AND target_type = 'address'"
    " AND title = '' AND body = '' AND email IS NULL"
    " AND channels = '[\"email\"]'::jsonb"
    " AND idempotency_key ~ '^login\\.email_code:[0-9a-f]{64}$'"
    " AND action_data = jsonb_build_object("
    "'purpose', 'sign_in', 'expires_minutes', 10)"
)
_JOB_0066 = f"{_LETTER} AND expiry_at > now() AND telegram IS NULL"
_JOB = (
    f"{_LETTER} AND telegram IS NULL"
    " AND target_value ~ '^[0-9a-f]{64}$' AND fingerprint ~ '^[0-9a-f]{64}$'"
    " AND status = 'pending' AND lane = 'interactive' AND correlation IS NULL"
    " AND created_at = now() AND scheduled_at = now()"
    " AND expiry_at = now() + interval '10 minutes'"
    " AND expiry_layer = 'envelope'"
    " AND pipeline_attempts = 0 AND pipeline_retry_at IS NULL"
    " AND pipeline_step IS NULL AND pipeline_error IS NULL"
)

# The index, its key.
_WINDOWS: tuple[tuple[str, str], ...] = (
    ("ix_login_codes_address_window", "address_key"),
    ("ix_login_codes_ip_window", "ip_key"),
)


def _bind(table: str, policy: str, condition: str) -> None:
    op.execute(
        f"ALTER POLICY {policy} ON public.{table} WITH CHECK ({condition})"
    )


def _windows(columns: str) -> None:
    for index, key in _WINDOWS:
        op.execute(f"DROP INDEX public.{index}")
        where = " WHERE ip_key IS NOT NULL" if key == "ip_key" else ""
        op.execute(
            f"CREATE INDEX {index} ON public.login_codes"
            f" ({key}, {columns}){where}"
        )


def upgrade() -> None:
    op.execute(
        "ALTER TABLE login_attempts ADD COLUMN IF NOT EXISTS surface "
        "varchar(8) NOT NULL DEFAULT 'product'"
    )
    op.execute(f"ALTER TABLE login_attempts DROP CONSTRAINT IF EXISTS {_CHECK}")
    op.execute(
        f"ALTER TABLE login_attempts ADD CONSTRAINT {_CHECK} "
        f"CHECK (surface IN ('product', 'door')) NOT VALID"
    )
    with op.get_context().autocommit_block():
        op.execute(f"ALTER TABLE login_attempts VALIDATE CONSTRAINT {_CHECK}")
    op.execute(
        "CREATE FUNCTION public.login_attempts_erase() RETURNS trigger"
        " LANGUAGE plpgsql AS $$ BEGIN NEW.code_verifier := NULL;"
        " RETURN NEW; END $$"
    )
    op.execute(
        "CREATE TRIGGER login_attempts_erased BEFORE UPDATE"
        " ON public.login_attempts FOR EACH ROW"
        " WHEN (NEW.taken_at IS NOT NULL)"
        " EXECUTE FUNCTION public.login_attempts_erase()"
    )
    op.execute("ALTER TABLE public.login_attempts ENABLE ROW LEVEL SECURITY")
    for name, body in _ATTEMPT_POLICIES:
        op.execute(f"CREATE POLICY {name} ON public.login_attempts {body}")
    _windows("surface, created_at")
    _bind("login_codes", "door_code_insert", _CODE)
    _bind("notifications", "door_letter_insert", _JOB)


def downgrade() -> None:
    _bind("notifications", "door_letter_insert", _JOB_0066)
    _bind("login_codes", "door_code_insert", _DOOR)
    _windows("created_at")
    for name, _ in _ATTEMPT_POLICIES:
        op.execute(f"DROP POLICY {name} ON public.login_attempts")
    op.execute("ALTER TABLE public.login_attempts DISABLE ROW LEVEL SECURITY")
    op.execute("DROP TRIGGER login_attempts_erased ON public.login_attempts")
    op.execute("DROP FUNCTION public.login_attempts_erase()")
    op.execute(f"ALTER TABLE login_attempts DROP CONSTRAINT {_CHECK}")
    op.execute("ALTER TABLE login_attempts DROP COLUMN surface")
