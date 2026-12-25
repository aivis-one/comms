"""The attempts of a code are their surface's; the door's letter (FIX-A).

Revision ID: 0066_door_codes
Revises: 0065_telegram_edits
Create Date: 2026-12-25

login_codes.surface -- whose attempt it is, the product's or the door's
(app/login/codes.py Surface). ROW SECURITY on the table: comms-auth's role
reads, inserts and updates the door's rows alone (TO PUBLIC, as 0059's: the
owner is a superuser and meets no policy). Its right of UPDATE names a row's
count and its end only (app/core/auth_role.py RIGHTS), so the address, the
label and the code's HMAC of an attempt taken or dead are erased by a
trigger, for every writer.

notifications: the door's letter carries no `telegram` -- the column came
after 0060 bound the row.

THE ROWS THERE ARE become the product's: the default. An attempt begun on
the door before the upgrade is unknown to it after, and the person begins
again; the door's counts begin anew. Nothing says of an old row whose it is.

KNOWN CEILING: between `migrate` and the new container the old comms-auth
runs without its right to erase and without a surface in its insert: its
start and its check of a code are refused by the database until it is
replaced.

THE COLUMN FIRST, idempotent, then its CHECK validated outside the
transaction; the rest goes with the stamp (migrations/env.py).

THE DOWNGRADE drops all of it and gives back 0060's condition.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0066_door_codes"
down_revision: str | None = "0065_telegram_edits"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CHECK = "ck_login_codes_surface"
_DOOR = "surface = 'door'"
_POLICIES: tuple[tuple[str, str], ...] = (
    ("door_code_select", f"FOR SELECT TO PUBLIC USING ({_DOOR})"),
    ("door_code_insert", f"FOR INSERT TO PUBLIC WITH CHECK ({_DOOR})"),
    (
        "door_code_update",
        f"FOR UPDATE TO PUBLIC USING ({_DOOR}) WITH CHECK ({_DOOR})",
    ),
)

_JOB_0060 = (
    "type = 'login.email_code' AND target_type = 'address'"
    " AND title = '' AND body = '' AND email IS NULL"
    " AND channels = '[\"email\"]'::jsonb"
    " AND idempotency_key ~ '^login\\.email_code:[0-9a-f]{64}$'"
    " AND action_data = jsonb_build_object("
    "'purpose', 'sign_in', 'expires_minutes', 10)"
    " AND expiry_at > now()"
)
_JOB = f"{_JOB_0060} AND telegram IS NULL"


def _bind(job: str) -> None:
    op.execute(
        f"ALTER POLICY door_letter_insert ON public.notifications"
        f" WITH CHECK ({job})"
    )


def upgrade() -> None:
    op.execute(
        "ALTER TABLE login_codes ADD COLUMN IF NOT EXISTS surface "
        "varchar(8) NOT NULL DEFAULT 'product'"
    )
    op.execute(f"ALTER TABLE login_codes DROP CONSTRAINT IF EXISTS {_CHECK}")
    op.execute(
        f"ALTER TABLE login_codes ADD CONSTRAINT {_CHECK} "
        f"CHECK (surface IN ('product', 'door')) NOT VALID"
    )
    with op.get_context().autocommit_block():
        op.execute(f"ALTER TABLE login_codes VALIDATE CONSTRAINT {_CHECK}")
    op.execute(
        "CREATE FUNCTION public.login_codes_erase() RETURNS trigger"
        " LANGUAGE plpgsql AS $$ BEGIN NEW.address := NULL;"
        " NEW.link_label := NULL; NEW.code_hash := NULL; RETURN NEW; END $$"
    )
    op.execute(
        "CREATE TRIGGER login_codes_erased BEFORE UPDATE ON public.login_codes"
        " FOR EACH ROW WHEN (NEW.taken_at IS NOT NULL"
        " OR NEW.exhausted_at IS NOT NULL)"
        " EXECUTE FUNCTION public.login_codes_erase()"
    )
    op.execute("ALTER TABLE public.login_codes ENABLE ROW LEVEL SECURITY")
    for name, body in _POLICIES:
        op.execute(f"CREATE POLICY {name} ON public.login_codes {body}")
    _bind(_JOB)


def downgrade() -> None:
    _bind(_JOB_0060)
    for name, _ in _POLICIES:
        op.execute(f"DROP POLICY {name} ON public.login_codes")
    op.execute("ALTER TABLE public.login_codes DISABLE ROW LEVEL SECURITY")
    op.execute("DROP TRIGGER login_codes_erased ON public.login_codes")
    op.execute("DROP FUNCTION public.login_codes_erase()")
    op.execute(f"ALTER TABLE login_codes DROP CONSTRAINT {_CHECK}")
    op.execute("ALTER TABLE login_codes DROP COLUMN surface")
