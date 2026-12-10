# =============================================================================
# COMMS Service -- comms-auth's own role of the database (R-F)
# =============================================================================
#
# comms-auth is the process the internet reaches. It does not log in as
# the database's owner (`comms`, POSTGRES_USER -- a superuser): it logs in
# as ROLE, which may do what the door does and nothing else -- no letter's
# text, no journal, no code of another's letter, no DDL. Its rights are
# the migrations': the role and the rights on the tables of its time are
# migration 0058's (migrations/versions/2026_12_10_0058_auth_role.py);
# A MIGRATION THAT ADDS A TABLE comms-auth reads or writes grants the role
# its rights on it, in its own body -- no default privilege does it for
# every table to come (a table of letters would be among them). A table
# of the door without its right is a refusal of the database on the
# door's way: tests/test_auth_role.py walks the whole door as ROLE.
#
# ITS PASSWORD is PASSWORD_KEY of primer.yaml `env` -- the machine's,
# minted, under `when: oauth` -- and the role logs in only with it: the
# machine's step `migrate` (a throwaway container of comms-app, whose
# environment alone holds the key -- deploy/docker-compose.yml) runs
# `alembic upgrade head`, and migrations/env.py sets the role's login at
# every run, not in a migration that runs once: a password the database
# outlived (a volume kept, a stack minted again) is set again at the next
# deploy, before comms-auth starts (primer.yaml stop_for_migrate). With
# the option `oauth` on, LOGIN with the key; off -- the key is the
# machine's literal -- NOLOGIN, no password: comms-auth opens no database
# then (app/core/config.py Settings._validate_auth).
#
# The key is read by `migrate` alone (MIGRATE_READS): no process of comms
# has it as a setting; comms-auth meets it in its DATABASE_URL only,
# built by compose.
# =============================================================================

import re

ROLE = "comms_auth"
PASSWORD_KEY = "COMMS_AUTH_DB_PASSWORD"
# The keys of primer.yaml `env` the step `migrate` reads (migrations/env.py)
# and no process does (tests/test_primer_yaml.py).
MIGRATE_READS: tuple[str, ...] = (PASSWORD_KEY,)

# A value the machine mints: its alphabet, no shorter than 32 (the
# machine's rule of `minted`). Checked before it is written into the
# statement -- ALTER ROLE takes no bound parameter.
_MINTED = re.compile(r"[A-Za-z0-9_-]{32,}")


class RolePasswordError(ValueError):
    """The key is not a value the machine mints: named, never its value."""


def login_statement(*, oauth_on: bool, password: str | None) -> str:
    """The statement that sets the role's login (the header): LOGIN with
    the key's value, the option on; NOLOGIN without a password, off."""
    if not oauth_on:
        return f"ALTER ROLE {ROLE} NOLOGIN PASSWORD NULL"
    if password is None or not _MINTED.fullmatch(password):
        raise RolePasswordError(
            f"{PASSWORD_KEY} is required with the option `oauth` on: the "
            f"machine's minted value, at least 32 characters of [A-Za-z0-9_-]."
        )
    return f"ALTER ROLE {ROLE} LOGIN PASSWORD '{password}'"
