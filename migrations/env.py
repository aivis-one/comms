# =============================================================================
# COMMS Service -- Alembic env.py
# =============================================================================
#
# Alembic migration environment (cbshome pattern). Imports all ORM
# models so that Base.metadata contains the full schema for
# autogenerate.
#
# RULE: add imports as modules are created.
# RULES (FIX TX-3), held by tests/test_migration_safety.py for every
# migration but the base revision (0049_email_contents, which creates the
# schema on an empty database and has no downgrade) -- different for the
# two directions, because alembic moves alembic_version only after the
# step returns:
#   upgrade():   no check of existing rows under a lock that stops writes --
#     a CHECK or FOREIGN KEY on an existing table is added NOT VALID and
#     VALIDATEd in an autocommit_block; SET NOT NULL only after such a
#     validated CHECK (col IS NOT NULL). What precedes the block is
#     committed before the stamp, so it is IDEMPOTENT (IF NOT EXISTS,
#     DROP ... IF EXISTS first): a failure later leaves the stamp BEHIND the
#     schema, and running upgrade again goes through.
#   downgrade(): NO autocommit_block -- one transaction with the stamp. A
#     partial commit there leaves the stamp AHEAD of the schema, and nothing
#     gets out of that. downgrade() is no way back on a box: a release of
#     comms is rolled back by restoring the dump taken before it (decision
#     of the owner, 30.11); downgrade() serves the tests that move a
#     database back to the base revision (tests/test_deploy_hardening.py
#     TestMigrationLockTimeout).
# COMMS-AUTH'S ROLE (R-G, R-K) is brought to its form (app/core/auth_role.py
# converge) by a command that leads the schema to the code's head -- upgrade,
# or stamp -- and never by a command that reads: `alembic current`, `alembic
# check` neither touch the role nor need its password. Alembic says which
# by the command's target revision (get_revision_argument(): a command
# that reads has none, and the call raises KeyError -- _leads_the_schema);
# the schema at the head after the run says the rest
# -- a downgrade ends below it and leaves the role to the migrations.
# =============================================================================

import asyncio
import os
from logging.config import fileConfig

from alembic import context
from alembic.script import ScriptDirectory
from sqlalchemy.ext.asyncio import create_async_engine

# ---------------------------------------------------------------------------
# Model imports -- required for Alembic autogenerate.
# ---------------------------------------------------------------------------
# Phase 1: audience sync projection
# Phase 2: category mutes (preferences)
from app.audience.models import (  # noqa: F401
    CategoryMute,
    GroupMembership,
    Recipient,
)
from app.core.auth_role import PASSWORD_KEY, converge
from app.core.config import settings
from app.core.database import Base
from app.core.schema_objects import include_object

# Phase 1: notification engine
from app.engine.models import Notification, NotificationDelivery  # noqa: F401

# v4.7: the cursor of the bot's updates (TI-1), what they bring (TI-2),
# the copies of its files (TI-3)
from app.inbound.models import InboundCursor, InboundEvent  # noqa: F401

# v4.2: the sign-in attempts of the option `login` (L-2)
from app.login.models import LoginAttempt  # noqa: F401

# Phase 4a: messaging data layer (threads / messages / read state /
# sections)
from app.messaging.models import (  # noqa: F401
    Message,
    Section,
    SectionMember,
    Thread,
    ThreadReadState,
)

# v4.6: the copies of the AI clients' documents (O-5)
from app.oauth.models import ClientDocument, SigningKey  # noqa: F401

# v4.7: the messages sent to Telegram (TI-4)
from app.telegram.models import TelegramMessage  # noqa: F401

# ---------------------------------------------------------------------------
#
# AUTOGENERATE FILTER (R-3). Schema invariants are declared in the
# migrations, not in __table_args__, so Base.metadata does not carry
# them and autogenerate would offer to DROP them -- ten index removals
# on a schema at head, four of them uniqueness that products depend on.
# include_object mutes exactly those objects, by name, and nothing
# else; the list and the reasoning live in app/core/schema_objects.py.
#
# It is passed to BOTH configure calls. In the offline branch it is
# inert today -- autogenerate needs a connection, so --sql mode never
# consults it -- and it is there so that the two configurations cannot
# drift apart, not because it fires.

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """Generate SQL without connecting to DB (--sql mode)."""
    url = settings.database_url
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        include_object=include_object,
    )

    with context.begin_transaction():
        context.run_migrations()


def _leads_the_schema() -> bool:
    """The command names a target revision: upgrade, downgrade, stamp --
    not current, not check (the header)."""
    try:
        return context.get_revision_argument() is not None
    except KeyError:
        return False


def do_run_migrations(connection) -> None:  # type: ignore[no-untyped-def]
    """Run migrations with a live connection."""
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_object=include_object,
        # What `alembic check` compares, said here rather than left to
        # alembic's defaults (REV-5): a column's type (the default since
        # alembic 1.12) and its SERVER DEFAULT (off by default) -- a
        # model whose default drifted from the database's is a red check,
        # not a silent difference.
        compare_type=True,
        compare_server_default=True,
    )

    with context.begin_transaction():
        context.run_migrations()
        # comms-auth's role brought to its form by a command that leads
        # the schema to the code's head (the header).
        heads = set(ScriptDirectory.from_config(config).get_heads())
        if (
            _leads_the_schema()
            and set(context.get_context().get_current_heads()) == heads
        ):
            converge(
                connection,
                oauth_on=settings.oauth_enabled == "true",
                password=os.environ.get(PASSWORD_KEY),
            )


async def run_async_migrations() -> None:
    """Create async engine and run migrations."""
    # A MIGRATION WAITS FOR A LOCK AT MOST 10 s (TX-4). Its DDL takes an
    # ACCESS EXCLUSIVE lock on a live table; queued behind a long
    # transaction, it would hold every query of that table queued behind
    # ITSELF, without a bound. With lock_timeout it fails instead (55P03),
    # its transaction rolls back whole, and the deploy machine's step
    # `migrate` (primer.yaml; a throwaway container of comms-app, the
    # worker and the consumer stopped) is red: the deploy stops there and
    # says so. Nothing of comms migrates at its start (W1-2).
    # Set on the migration's own connection (server_settings at
    # connect), not in a transaction it could leave with.
    connectable = create_async_engine(
        settings.database_url,
        # DB-1: no bound value in an error's text ([parameters]).
        hide_parameters=True,
        connect_args={"server_settings": {"lock_timeout": "10s"}},
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_async_migrations())
