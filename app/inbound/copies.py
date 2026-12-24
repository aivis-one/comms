# =============================================================================
# COMMS Service -- a person's file, asked for by the product (TI-3, v4.7)
# =============================================================================
#
# The product names a file (its reference, InboundFile.ref) and a signed link
# of its own storage; the worker copies the one to the other
# (app/inbound/transfer.py). This module is the request's row: how it is
# taken, claimed, tried again and ended.
#
# THE KEY names the request, by the rule of every key of comms: the same key
# with the same file and link is the same request -- its state now; with
# another, a conflict (409). The key is looked up FIRST: a request taken once
# is answered after its file's reference is gone too.
#
# A CLAIM IS A LEASE. claim() moves due_at LEASE ahead and counts the try, in
# a transaction of its own; the copying holds no connection and no row. A
# worker that dies in the middle leaves the lease to run out, and the file is
# copied again -- the same bytes over the same object. A worker told to stop
# gives the claim back (release). Every later write asks for the very claim
# it was made under (`attempts`): one that outlived its lease writes nothing.
#
# THE END is one transaction: the row ended, its link erased, and one event
# `file_result` in the feed. So the event comes once.
#
# LOCKS: the copy's row, then the feed's lock (app/inbound/feed.py). accept()
# holds the file's row FOR KEY SHARE while it writes the copy, and the
# forgetting deletes the files first, the copies next, the events last
# (feed.erase_of): a copy being written or ended meanwhile is waited for and
# deleted with what it wrote.
# =============================================================================

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_session_factory
from app.core.exceptions import IdempotencyConflictError, NotFoundError
from app.inbound.feed import FILE_RESULT, add_event
from app.inbound.models import InboundCopy
from app.telegram.models import InboundFile

LEASE = timedelta(seconds=240)
"""Longer than one try may take (app/inbound/transfer.py ATTEMPT_SECONDS)."""


class CopyOutcome(StrEnum):
    PENDING = "pending"
    STORED = "stored"
    FAILED = "failed"


class CopyFailure(StrEnum):
    """Why a file was not stored; the product's to read."""

    TOO_LARGE = "too_large"
    GONE = "gone"
    STORAGE_REFUSED = "storage_refused"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class Claim:
    """One try of one copy: what it needs, and which try it is."""

    idempotency_key: str = field(repr=False)
    attempts: int
    file_id: str = field(repr=False)
    mime_type: str | None = field(repr=False)
    declared_size: int | None
    put_url: str = field(repr=False)


def _fingerprint(file: str, put_url: str) -> str:
    return hashlib.sha256(json.dumps([file, put_url]).encode()).hexdigest()


def _reference(file: str) -> UUID | None:
    try:
        return UUID(file)
    except ValueError:
        return None


async def find_copy(session: AsyncSession, key: str) -> InboundCopy | None:
    """The copy asked for under the key, as it is now."""
    copy: InboundCopy | None = await session.scalar(
        select(InboundCopy).where(InboundCopy.idempotency_key == key),
    )
    return copy


async def accept_copy(
    session: AsyncSession, *, key: str, file: str, put_url: str,
) -> InboundCopy:
    """Take the request (the header); the caller has checked the link and
    commits. IdempotencyConflictError -- the key is another request's;
    NotFoundError -- comms does not know the file: its 30 days are over, its
    person is forgotten, or it never was."""
    fingerprint = _fingerprint(file, put_url)

    def the_same(copy: InboundCopy) -> InboundCopy:
        if copy.fingerprint != fingerprint:
            raise IdempotencyConflictError(
                "the idempotency_key was used for another file or link"
            )
        return copy

    taken = await find_copy(session, key)
    if taken is not None:
        return the_same(taken)
    ref = _reference(file)
    source = None if ref is None else await session.scalar(
        select(InboundFile)
        .where(InboundFile.ref == ref)
        .with_for_update(read=True, key_share=True)
    )
    if source is None:
        raise NotFoundError("comms does not know this file (any more)")
    await session.execute(
        insert(InboundCopy)
        .values(
            idempotency_key=key,
            fingerprint=fingerprint,
            telegram_id=source.telegram_id,
            file_id=source.file_id,
            mime_type=source.mime_type,
            declared_size=source.size,
            put_url=put_url,
            outcome=CopyOutcome.PENDING,
            attempts=0,
            due_at=func.now(),
            created_at=func.now(),
        )
        .on_conflict_do_nothing(index_elements=[InboundCopy.idempotency_key])
    )
    # Ours, or the one that raced us to the key.
    copy = await find_copy(session, key)
    if copy is None:  # the racer's person was forgotten in between
        raise NotFoundError("comms does not know this file (any more)")
    return the_same(copy)


async def claim_copy() -> Claim | None:
    """The copy due longest, claimed for LEASE; None -- none is due."""
    due = (
        select(InboundCopy.idempotency_key)
        .where(
            InboundCopy.outcome == CopyOutcome.PENDING,
            InboundCopy.due_at <= func.now(),
        )
        .order_by(InboundCopy.due_at)
        .limit(1)
        .with_for_update(skip_locked=True)
        .scalar_subquery()
    )
    async with get_session_factory()() as session, session.begin():
        row = (
            await session.execute(
                update(InboundCopy)
                .where(InboundCopy.idempotency_key == due)
                .values(
                    due_at=func.now() + LEASE, attempts=InboundCopy.attempts + 1,
                )
                .returning(
                    InboundCopy.idempotency_key, InboundCopy.attempts,
                    InboundCopy.file_id, InboundCopy.mime_type,
                    InboundCopy.declared_size, InboundCopy.put_url,
                )
                .execution_options(synchronize_session=False)
            )
        ).one_or_none()
    return None if row is None else Claim(*row)


def _claimed(claim: Claim) -> tuple[object, ...]:
    return (
        InboundCopy.idempotency_key == claim.idempotency_key,
        InboundCopy.outcome == CopyOutcome.PENDING,
        InboundCopy.attempts == claim.attempts,
    )


async def _move(claim: Claim, **values: object) -> None:
    async with get_session_factory()() as session, session.begin():
        await session.execute(
            update(InboundCopy)
            .where(*_claimed(claim))  # type: ignore[arg-type]
            .values(**values)
            .execution_options(synchronize_session=False)
        )


async def try_again(claim: Claim, seconds: float) -> None:
    """The try failed; the next one is due in `seconds`."""
    await _move(claim, due_at=func.now() + timedelta(seconds=seconds))


async def release(claim: Claim) -> None:
    """The try was cut short by the worker's stop: due at once, not counted."""
    await _move(claim, due_at=func.now(), attempts=claim.attempts - 1)


async def end_copy(
    claim: Claim, *, size: int | None = None, failure: CopyFailure | None = None,
) -> bool:
    """End the copy and say so in the feed, in one transaction (the header):
    stored with its size, or failed with its class. False -- the claim is no
    longer this one's, or the person was forgotten: nothing is written."""
    outcome = CopyOutcome.STORED if failure is None else CopyOutcome.FAILED
    async with get_session_factory()() as session, session.begin():
        telegram_id = await session.scalar(
            update(InboundCopy)
            .where(*_claimed(claim))  # type: ignore[arg-type]
            .values(outcome=outcome, failure=failure, size=size, put_url=None)
            .returning(InboundCopy.telegram_id)
            .execution_options(synchronize_session=False)
        )
        if telegram_id is None:
            return False
        await add_event(
            session, kind=FILE_RESULT, at=datetime.now(UTC),
            telegram_id=telegram_id,
            payload={
                "idempotency_key": claim.idempotency_key,
                "outcome": outcome.value,
                "class": failure.value if failure else None,
                "size": size,
            },
        )
    return True
