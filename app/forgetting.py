# =============================================================================
# COMMS Service -- Forgetting a recipient (F1.4, spec §10.4)
# =============================================================================
#
# The product deleted a person; comms forgets how to reach them. Both
# write paths -- DELETE /api/v1/recipients/{id} and the user_deleted
# event -- call forget_recipient, and the deletion is ordered against
# snapshots by the same version rule (app/audience/sync.py).
#
# WHAT IS FORGOTTEN (every field by which the person can be reached):
#   - the recipient row becomes a TOMBSTONE: telegram_id, email,
#     locale, timezone and the delivery schedule NULL, active false,
#     deleted_at set -- CHECK ck_recipients_tombstone holds it;
#   - group memberships, category mutes, channel switch-offs (G1),
#     section roles, thread read pointers, the roles of the AI clients'
#     door (O-3) -- deleted;
#   - what they sent the bot, the files' references and their copies
#     into the product's storage (TI-2, TI-3, app/inbound/feed.py erase_of),
#     by the telegram_id the tombstone erased -- deleted, whatever the
#     option `telegram_inbound`; kept while another recipient has that
#     telegram_id: it is theirs too;
#   - the messages sent to them in Telegram, as comms remembers them, and
#     the removals of buttons still owed (TI-4, app/telegram/messages.py
#     erase_of) -- deleted, by the recipient, AFTER withdraw_recipient: it
#     holds every job of theirs by then, so no attempt in flight writes one
#     more. A press after it is a stranger's;
#   - deliveries still waiting -> RECIPIENT_INACTIVE (SENT when the
#     channel already accepted them), their jobs folded; error_message
#     cleared on every delivery of theirs, and provider_text on every
#     journal row of theirs (the journal's one edit);
#   - the codes of authorization and the sessions of the door's page
#     (O-10, app/oauth/consent.py erase_codes_of, app/oauth/signin.py
#     erase_sessions_of), then the connections of the AI clients, revoked
#     or not, and their refresh tokens (O-9, app/oauth/tokens.py
#     erase_of_person) -- ERASED, after the tombstone took the row,
#     whatever the option `oauth`. The codes and the sessions are taken
#     FOR UPDATE SKIP LOCKED: an exchange holds its code, a consent its
#     session, while it waits for the person's row the tombstone holds --
#     waiting for their rows here would close a cycle (40P01). Each of them
#     deletes the row it holds itself, after the tombstone: the exchange
#     reads the person forgotten (FOR SHARE, app/oauth/tokens.py) and
#     refuses, its code spent; the consent's decision deletes its session
#     whatever it decides.
#
# KNOWN CEILING: a code or a session may be WRITTEN for the person right
# after the forgetting -- by a consent (its code) or a sign-in (its
# session) that read the person active before the tombstone, and inserts
# its row when the tombstone commits (their foreign key waits for it, then
# passes). The row lives its time -- a code 60 seconds, a session 30
# minutes -- and is good for nothing: the exchange reads the person FOR
# SHARE and refuses one not active, the consent and the sign-in check
# `active`. When to mend: if such a row ever becomes good for something.
# How: those two writers read the person FOR SHARE before their insert, as
# the exchange does. Not done now: it changes two writers of the door for
# a row nobody can use (the dispatcher's gate of O-10).
#
# A SNAPSHOT OF `active: false` (O-9): both write paths of a snapshot --
# PUT /api/v1/recipients/{id} and user_upserted -- call take_snapshot
# here: the snapshot by its rule (app/audience/sync.py apply_snapshot),
# then, when the recipient as stored is not active, every connection of
# theirs revoked (app/oauth/tokens.py revoke_of_person) in the same
# transaction, the recipient's row held FOR NO KEY UPDATE by the snapshot
# -- whatever the option `oauth`: off, there is none, and on again none of
# a person who left meanwhile is alive. By the recipient AS STORED, so a
# replay of an inactive snapshot revokes too (nothing, by then), and a
# snapshot refused rolls the revocation back with it. A lock of the door's
# tables is waited for half a second there, too (HOW LONG IT WAITS below), and
# a revocation that did not get it takes the snapshot back with it: the two
# are written together or not at all. A person who stays active asks nothing
# of those tables. Here and not in
# app/audience: the address book does not import the door (app/__init__.py,
# the package graph).
#
# WHAT STAYS, and why: the tombstone row itself (threads and messages
# reference it with RESTRICT; deleting it would erase the other party's
# conversation or fail), threads and messages (a shared conversation --
# what happens to message BODIES is the product's decision, spec §10.6),
# and finished delivery rows (the delivery history; they carry the
# product's id, no way to reach anyone).
#
# WHAT HOLDS THE WINDOW against an attempt in flight (G1 item 1, tests/
# test_g1_forgetting_in_flight.py). An attempt resolves, delivers and
# commits in one transaction; a forgetting that lands while it stands in
# a channel call is ordered after it, never beside it:
#   - the FIRST attempt of a job inserts its deliveries, and their
#     foreign key takes FOR KEY SHARE on the recipient row until the
#     attempt commits. The tombstone takes that row FOR UPDATE
#     (sync._tombstone_once), which conflicts with KEY SHARE: forgetting
#     waits -- as long as the attempt's hold, the wait lifted by
#     sync.tombstone (wait_for_attempts, W6-2a) -- the letter goes while
#     the person is still known, and
#     withdraw_recipient then sees the committed deliveries and clears
#     what they carry. withdraw_recipient on its own would not wait --
#     it sees no committed delivery and returns 0; the tombstone is what
#     waits, so the tombstone comes first.
#   - a tombstone committed between the attempt's choice of ids and that
#     insert is seen by the late activity gate of deliver_notification:
#     it reads the recipient fresh, because resolve selects ids only and
#     no Recipient of an earlier read sits in the attempt's identity map.
#     A read of Recipient rows put into the attempt before that gate,
#     with the objects still referenced (the identity map holds them
#     weakly), would hand it a stale `active` and reopen the window.
#   - a LATER attempt inserts no delivery and takes no lock on the
#     recipient: the tombstone passes, and withdraw_recipient waits on
#     the job row (FOR UPDATE against the attempt's FOR NO KEY UPDATE).
#   - WHAT THIS STANDS ON: the journal's recipient_id carries no foreign
#     key (app/engine/models.py NotificationTransition). The channel's
#     answer is journaled from a second session while the attempt waits
#     for it; with such a key that session would take KEY SHARE on the
#     recipient, queue behind a tombstone that waits for the attempt, and
#     the attempt would wait for it -- a cycle across two connections
#     Postgres does not see. A foreign key there reopens this.
#
# HOW LONG IT WAITS FOR A LOCK. For an attempt in flight -- the tombstone, the
# jobs of withdraw_recipient --, as long as an attempt may hold its row
# (app/core/database.py wait_for_attempts): 150 s where the hold is 120. For
# what comms-auth's role may lock (app/core/auth_role.py KNOWN CEILING: LOCK
# TABLE) -- the advisory lock of erase_of, the door's tables --, half a second
# (waiting_briefly), then LockHeldError with nothing written: the consumer
# holds the event and tries again at its next pass over the pending list, the
# API answers 503. The two do not overlap: withdraw_recipient lifts the wait
# again after erase_of, and nothing waits for an attempt after it.
#
# A NEUTRAL MODULE, like app/notifier.py: it may import audience,
# messaging and engine, which never import each other in this direction.
# Callers commit.
# =============================================================================

from uuid import UUID

import structlog
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession

from app.audience.models import (
    CategoryMute,
    ChannelOptOut,
    GroupMembership,
    Recipient,
    RecipientRole,
)
from app.audience.sync import apply_snapshot, tombstone
from app.core.database import waiting_briefly
from app.engine.service import withdraw_recipient
from app.inbound.feed import erase_of
from app.messaging.models import SectionMember, ThreadReadState
from app.oauth.consent import erase_codes_of
from app.oauth.signin import erase_sessions_of
from app.oauth.tokens import erase_of_person, revoke_of_person
from app.telegram.messages import erase_of as erase_messages_of

logger = structlog.get_logger()


async def forget_recipient(
    session: AsyncSession, *, recipient_id: UUID, version: int,
) -> bool:
    """Forget one recipient; True if forgotten by THIS call.

    A repeated deletion returns False and changes nothing. A deletion
    older than the stored snapshot raises StaleSnapshotError, one at the
    stored version SnapshotConflictError (sync.tombstone). LockHeldError
    when a lock it waits for briefly is held (the header): the caller rolls
    back, and repeats later.
    """
    _, forgotten, telegram_id = await tombstone(
        session, recipient_id=recipient_id, version=version,
    )
    if not forgotten:
        return False
    # The recipient row is held FOR UPDATE by the tombstone from here on:
    # a preference write takes the same row first, so it is ordered
    # against these deletions, never between them (app/audience/prefs.py
    # THE ORDER OF ROW LOCKS).
    for statement in (
        delete(GroupMembership).where(GroupMembership.recipient_id == recipient_id),
        delete(CategoryMute).where(CategoryMute.recipient_id == recipient_id),
        delete(ChannelOptOut).where(ChannelOptOut.recipient_id == recipient_id),
        delete(RecipientRole).where(RecipientRole.recipient_id == recipient_id),
        delete(SectionMember).where(SectionMember.operator_id == recipient_id),
        delete(ThreadReadState).where(ThreadReadState.participant == recipient_id),
    ):
        await session.execute(statement)
    if telegram_id is not None:
        async with waiting_briefly(session):
            await erase_of(session, telegram_id)
    closed = await withdraw_recipient(session, recipient_id)
    await erase_messages_of(session, recipient_id)
    async with waiting_briefly(session):
        await erase_codes_of(session, recipient_id)
        await erase_sessions_of(session, recipient_id)
        await erase_of_person(session, recipient_id)
    await session.flush()
    logger.info(
        "recipient_forgotten",
        recipient_id=str(recipient_id),
        version=version,
        deliveries_closed=closed,
    )
    return True


async def take_snapshot(
    session: AsyncSession,
    *,
    recipient_id: UUID,
    version: int,
    telegram_id: int | None,
    email: str | None,
    locale: str | None,
    timezone: str | None,
    active: bool,
    roles: tuple[str, ...],
) -> Recipient:
    """Apply one snapshot (app/audience/sync.py apply_snapshot) and, the
    recipient as stored not active, revoke their connections (the
    header). Raises as apply_snapshot does, and LockHeldError when a table of
    the connections is held: the caller rolls back, and repeats later. The
    caller commits."""
    recipient = await apply_snapshot(
        session,
        recipient_id=recipient_id,
        version=version,
        telegram_id=telegram_id,
        email=email,
        locale=locale,
        timezone=timezone,
        active=active,
        roles=roles,
    )
    if not recipient.active:
        async with waiting_briefly(session):
            revoked = await revoke_of_person(session, recipient_id)
        if revoked:
            logger.info("oauth_connections_revoked", reason="inactive", count=revoked)
    return recipient
