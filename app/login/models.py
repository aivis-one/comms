# =============================================================================
# COMMS Service -- the models of the sign-in's attempts (L-2, A-2)
# =============================================================================
#
# LoginAttempt -- a sign-in through Telegram (L-2); LoginCode -- a
# sign-in by a code sent by e-mail (A-2). For each: the columns, the
# primary key and the index of the purge; the CHECKs and the other
# indexes are the migrations'
# (migrations/versions/2026_11_24_0042_login_attempts.py,
# migrations/versions/2026_11_29_0043_login_codes.py,
# app/core/schema_objects.py MIGRATION_OWNED_CHECKS and
# MIGRATION_OWNED_INDEXES), as everywhere in comms. The writers of a
# LoginAttempt: the start (insert), the take (taken_at set, the verifier
# erased), the purge (delete) -- app/login/attempts.py. Of a LoginCode:
# the start (insert), the check (a wrong code counted, or the attempt
# taken or dead and its secrets erased), the purge (delete) --
# app/login/codes.py. LoginCodeLockedStart -- the mark of a LoginCode
# started while its address was locked (R-A, migration
# migrations/versions/2026_12_10_0057_login_code_locked_starts.py): its
# death feeds no lock; written by the start, deleted with its row
# (ON DELETE CASCADE).
# =============================================================================

from datetime import datetime
from enum import StrEnum

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.core.constants import FINGERPRINT_LEN, MAX_EMAIL_LEN
from app.core.database import Base


class Surface(StrEnum):
    """Whose an attempt is -- of either table, its column `surface`: the
    product's route's (comms-app), or comms' own sign-in page's
    (comms-auth), whose role meets the door's rows alone (migrations 0066,
    0067)."""

    PRODUCT = "product"
    DOOR = "door"


class LoginAttempt(Base):
    """One start of a sign-in, until it is taken and for 24 hours.

    No attribute is a secret in the repr: SQLAlchemy's default repr names
    the class and the object, not a column.
    """

    __tablename__ = "login_attempts"

    # SHA-256 hex of the attempt's `state`; the state itself is not kept.
    state_hash: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN), primary_key=True,
    )
    provider: Mapped[str] = mapped_column(String(16), nullable=False)
    # Whose attempt it is (Surface). The default is the product's -- a door
    # that forgot to say is refused.
    surface: Mapped[str] = mapped_column(
        String(8), nullable=False, server_default="product",
    )
    # The product's own return address, used by the code exchange as it
    # came (REDIRECT_URI_MAX of app/login/attempts.py).
    redirect_uri: Mapped[str] = mapped_column(String(2048), nullable=False)
    # The PKCE verifier; NULL from the moment the attempt is taken (the
    # trigger login_attempts_erased, migration 0067).
    code_verifier: Mapped[str | None] = mapped_column(String(128), nullable=True)
    bot_access: Mapped[bool] = mapped_column(Boolean, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    taken_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )


class LoginCode(Base):
    """One start of a sign-in by a code sent by e-mail, for 24 hours.

    What a person could be found by is kept only while the attempt is
    open: the address as it was entered (and a link's label) is erased
    when the attempt is taken or dies, by the trigger login_codes_erased.
    The rest is fingerprints: of the attempt (SHA-256), and keyed with the
    pepper (HMAC) -- of the code, of the address in lower case, of the
    link's key and of the browser's IP; the limits compare them for
    equality only.

    No attribute is a secret in the repr: SQLAlchemy's default repr names
    the class and the object, not a column.
    """

    __tablename__ = "login_codes"

    # SHA-256 hex of the attempt the product holds; never the attempt.
    attempt_hash: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN), primary_key=True,
    )
    # Whose attempt it is (Surface). The default is the product's -- a door
    # that forgot to say is refused.
    surface: Mapped[str] = mapped_column(
        String(8), nullable=False, server_default="product",
    )
    # sign_in, verify, reset or link (app/login/codes.py Purpose).
    purpose: Mapped[str] = mapped_column(String(8), nullable=False)
    # The address as it was entered -- the letter goes there; NULL once
    # the attempt is taken or dead.
    address: Mapped[str | None] = mapped_column(
        String(MAX_EMAIL_LEN), nullable=True,
    )
    # HMAC of the address in lower case: the limits and the lock.
    address_key: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN), nullable=False,
    )
    # What a link binds, for the letter and the answer; a link's only,
    # NULL once the attempt is taken or dead (LINK_LABEL_MAX).
    link_label: Mapped[str | None] = mapped_column(String(200), nullable=True)
    # HMAC of a link's key: the limit of a link; NULL for another purpose.
    link_key_hash: Mapped[str | None] = mapped_column(
        String(FINGERPRINT_LEN), nullable=True,
    )
    # HMAC of the browser's IP, when the product gave it: the IP limit.
    ip_key: Mapped[str | None] = mapped_column(
        String(FINGERPRINT_LEN), nullable=True,
    )
    # HMAC of the code, bound to the attempt; NULL once taken or dead.
    code_hash: Mapped[str | None] = mapped_column(
        String(FINGERPRINT_LEN), nullable=True,
    )
    # Wrong codes so far; at MAX_WRONG_CODES the attempt is dead.
    failures: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    taken_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )
    exhausted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )


class LoginCodeLockedStart(Base):
    """An attempt started under its address's lock (app/login/codes.py):
    the row's key, and nothing else."""

    __tablename__ = "login_code_locked_starts"

    attempt_hash: Mapped[str] = mapped_column(
        String(FINGERPRINT_LEN),
        ForeignKey("login_codes.attempt_hash", ondelete="CASCADE"),
        primary_key=True,
    )
