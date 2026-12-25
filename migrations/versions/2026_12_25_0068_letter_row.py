"""A code's letter has its row, and the row one address (FIX-D1).

Revision ID: 0068_letter_row
Revises: 0067_door_counts
Create Date: 2026-12-25

A JOB OF A SIGN-IN'S LETTER IS COMMITTED WITH ITS ROW OF login_letters. A
job without one, or with one of no address, failed every attempt to send it
and held the lane from honest letters. A trigger of the constraint kind on
notifications, asked at the COMMIT: the job is inserted first, the row points
at it, so neither a policy of the job nor a foreign key can ask. It asks
every writer, the owner too -- app/engine/login_letter.py writes both in one
transaction. SECURITY DEFINER, its search_path pinned: comms-auth's role
inserts login_letters and never reads it.

THE ROW OF THE ROLE holds one address by the strict rule of
app/core/email_address.py, in the policy: no list, no name, no line break.
The characters are named by their codes -- the classes of a regular
expression are the locale's: whitespace, control and format characters,
separators. NULL is refused: only the job's outcome clears an address.

KNOWN CEILING: the characters Unicode has not assigned or leaves to private
use the code refuses and the policy takes; none makes a second addressee.

THE JOBS THERE ARE are not asked: one without its row ends with its term of
ten minutes.

THE DOWNGRADE drops the trigger and gives back 0059's condition; a release is
rolled back by restoring its dump.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0068_letter_row"
down_revision: str | None = "0067_door_counts"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Not one of these in an address: the marks of the strict rule; then
# whitespace, control and format characters, line and paragraph separators
# (Unicode's Cc, Cf, Zs, Zl, Zp), by their codes. The backslash stands away
# from the colon: SQLAlchemy's text() reads `\:` as its own escape.
_MARKS = r'<>()":,;\[\]\\@'
_UNSEEN = (
    r"\u0001-\u0020\u007F-\u00A0\u00AD\u0600-\u0605\u061C\u06DD"
    r"\u070F\u0890-\u0891\u08E2\u1680\u180E\u2000-\u200F"
    r"\u2028-\u202F\u205F-\u2064\u2066-\u206F\u3000\uFEFF"
    r"\uFFF9-\uFFFB\U000110BD\U000110CD\U00013430-\U0001343F"
    r"\U0001BCA0-\U0001BCA3\U0001D173-\U0001D17A\U000E0001"
    r"\U000E0020-\U000E007F"
)
_LOCAL = f"[^{_MARKS}{_UNSEEN}]+"
_LABEL = f"[^.{_MARKS}{_UNSEEN}]+"
_ADDRESS = rf"^{_LOCAL}@{_LABEL}(\.{_LABEL})*$"

_ROW_0059 = (
    "link_label IS NULL AND EXISTS (SELECT 1 FROM public.notifications n"
    " WHERE n.id = notification_id)"
)
_ROW = f"{_ROW_0059} AND address IS NOT NULL AND address ~ '{_ADDRESS}'"


def _bind(condition: str) -> None:
    op.execute(
        f"ALTER POLICY door_letter_insert ON public.login_letters"
        f" WITH CHECK ({condition})"
    )


def upgrade() -> None:
    op.execute(
        "CREATE FUNCTION public.login_letter_there() RETURNS trigger"
        " LANGUAGE plpgsql SECURITY DEFINER"
        " SET search_path = pg_catalog, pg_temp AS $$"
        " BEGIN IF NOT EXISTS (SELECT 1 FROM public.login_letters l"
        " WHERE l.notification_id = NEW.id AND l.address IS NOT NULL)"
        " THEN RAISE EXCEPTION 'the job of a sign-in''s letter without"
        " its row of login_letters' USING ERRCODE ="
        " 'integrity_constraint_violation', CONSTRAINT = 'login_letter_there';"
        " END IF; RETURN NULL; END $$"
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER login_letter_there"
        " AFTER INSERT ON public.notifications"
        " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW"
        " WHEN (NEW.type = 'login.email_code')"
        " EXECUTE FUNCTION public.login_letter_there()"
    )
    _bind(_ROW)


def downgrade() -> None:
    _bind(_ROW_0059)
    op.execute("DROP TRIGGER login_letter_there ON public.notifications")
    op.execute("DROP FUNCTION public.login_letter_there()")
