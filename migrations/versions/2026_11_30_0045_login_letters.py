"""The letter of a sign-in by a code: an email without a recipient (A-3).

Revision ID: 0045_login_letters
Revises: 0044_first_with_address_jobs
Create Date: 2026-11-30

  login_letters  new -- one row per job of the target "address": the
                 address as it was entered, the code masked, a link's
                 label (the three cleared at the job's outcome), the
                 letter's language. Hangs off the job by ON DELETE
                 CASCADE; its primary key is the job's id.
    ck_login_letters_cleared  the address and the code exactly together
    ck_login_letters_code     six digits
    ck_login_letters_label    a label only beside an address

  ck_deliveries_recipient_by_channel  widened -- a delivery without a
                 recipient: the llm channel's, always (as 0026), and the
                 email channel's, which may have one or not -- an email
                 to an address outside the address book. Every other
                 channel has its recipient.
  ck_transitions_subject_shape  widened alike for a delivery or channel
                 row of the journal.

No column of an existing table changes, and no row: what both CHECKs
allowed, they still allow. Whether an email delivery without a recipient
belongs to a job of the target "address" is held by the code (its one
branch in app/engine/service.py resolve_notification): a CHECK cannot
read another table.

FIX TX-3 (migrations/env.py's header, tests/test_migration_safety.py):
each CHECK of an existing table is dropped IF EXISTS and added NOT VALID
-- the catalog only, no row read -- and VALIDATEd in an autocommit_block,
under SHARE UPDATE EXCLUSIVE: reads and writes go on meanwhile. What
runs before the block can run twice: the table IF NOT EXISTS, each
constraint dropped IF EXISTS before it is added.

THE DOWNGRADE deletes the jobs of the target "address" (their deliveries,
journal and letters go by the cascade) -- the narrower CHECKs cannot
come back over them -- then restores 0026's two CHECKs and drops the
table, in one transaction.

Migration-owned: the three CHECKs of login_letters are listed in
app/core/schema_objects.py, beside the two widened (listed since 0026).
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0045_login_letters"
down_revision: str | None = "0044_first_with_address_jobs"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Who has no recipient: the llm channel always, the email channel may.
_PERSON = (
    "CASE channel WHEN 'llm' THEN recipient_id IS NULL "
    "WHEN 'email' THEN true ELSE recipient_id IS NOT NULL END"
)
_PERSON_0026 = "(recipient_id IS NULL) = (channel = 'llm')"
# The journal's row shape (migrations 0017, 0026), the person's rule of
# a delivery or channel row its one varying part.
_SUBJECT_SHAPE = (
    "(subject = 'job' AND recipient_id IS NULL AND channel IS NULL) OR "
    "(subject IS NOT NULL AND subject IN ('delivery', 'channel') "
    "AND channel IS NOT NULL AND {person}) OR "
    "(subject = 'gate' AND recipient_id IS NOT NULL AND channel IS NULL)"
)
_WIDENED = {
    ("notification_deliveries", "ck_deliveries_recipient_by_channel"): _PERSON,
    ("notification_transitions", "ck_transitions_subject_shape"): (
        _SUBJECT_SHAPE.format(person=_PERSON)
    ),
}
_NARROW = {
    ("notification_deliveries", "ck_deliveries_recipient_by_channel"): (
        _PERSON_0026
    ),
    ("notification_transitions", "ck_transitions_subject_shape"): (
        _SUBJECT_SHAPE.format(person=_PERSON_0026)
    ),
}


def upgrade() -> None:
    op.execute(
        "CREATE TABLE IF NOT EXISTS login_letters ("
        " notification_id uuid NOT NULL,"
        " address varchar(320),"
        " code varchar(6),"
        " link_label varchar(200),"
        " language varchar(3) NOT NULL,"
        " CONSTRAINT login_letters_pkey PRIMARY KEY (notification_id),"
        " CONSTRAINT login_letters_notification_id_fkey"
        " FOREIGN KEY (notification_id) REFERENCES notifications (id)"
        " ON DELETE CASCADE,"
        " CONSTRAINT ck_login_letters_cleared"
        " CHECK ((address IS NULL) = (code IS NULL)),"
        " CONSTRAINT ck_login_letters_code CHECK (code ~ '^[0-9]{6}$'),"
        " CONSTRAINT ck_login_letters_label"
        " CHECK (link_label IS NULL OR address IS NOT NULL))"
    )
    for (table, name), definition in _WIDENED.items():
        op.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {name}")
        op.execute(
            f"ALTER TABLE {table} ADD CONSTRAINT {name} "
            f"CHECK ({definition}) NOT VALID"
        )
    with op.get_context().autocommit_block():
        for table, name in _WIDENED:
            op.execute(f"ALTER TABLE {table} VALIDATE CONSTRAINT {name}")


def downgrade() -> None:
    """ONE TRANSACTION, the stamp included (FIX TX-3): no
    autocommit_block -- 0026's CHECKs come back with a plain ADD
    CONSTRAINT and its pass; a downgrade on a box is a rare manual act."""
    op.execute("DELETE FROM notifications WHERE target_type = 'address'")
    for (table, name), definition in _NARROW.items():
        op.execute(f"ALTER TABLE {table} DROP CONSTRAINT {name}")
        op.execute(
            f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK ({definition})"
        )
    op.execute("DROP TABLE login_letters")
