# =============================================================================
# COMMS Service -- the sign-in by a code sent by e-mail: start, check,
# purge (A-2)
# =============================================================================
#
# A product starts a sign-in by e-mail for an address (the option
# `login_email`): comms makes the attempt (32 random bytes, 43 characters
# of base64url, handed to the product) and a code of six digits, sent to
# the address by a letter the start's hook orders in its transaction (A-3,
# app/engine/login_letter.py; LetterOrder). The attempt lives
# CODE_LIFETIME from its start; the code is checked against it until it
# is right once (the attempt TAKEN) or wrong MAX_WRONG_CODES times (the
# attempt DEAD). The row is deleted CODE_KEEP after it was created, by
# the worker's purge (app/worker.py). Who is let in, or what an address
# proves to a product, is the product's: comms proves that the person
# holds the mailbox, nothing more.
#
# WHAT IS KEPT. The SHA-256 of the attempt -- never the attempt. HMACs
# keyed with the instance's pepper (LOGIN_CODE_PEPPER), each of its own
# domain (_keyed): of the code (bound to the attempt), of the address as
# its limits fold it, of a link's key, of the browser's IP -- the
# address's and the IP's of the start's surface. The code is six
# digits: a plain hash of it is reversed by trying a million; the
# others are compared for equality only, which an HMAC keeps. In the
# clear only what the letter and the answer need: the address as it was
# entered (the letter goes there) and a link's label; both, with the
# code's HMAC, are erased by the database when the attempt is taken or
# dies (the trigger login_codes_erased, migration 0066) -- and an attempt
# left open keeps them until the purge removes its row, CODE_KEEP from its
# start.
#
# WHAT IS NEVER WRITTEN to a log, an answer of an error or a repr: the
# attempt, the code, the pepper, the IP, the address. This module logs
# nothing; the results hide them from their repr; the IP never reaches a
# statement of the database (its HMAC does), nor does the code from here
# (its HMAC does) -- its letter keeps it masked (mask_code) until the
# letter's outcome.
#
# THE LIMITS (the contract's form 4.4, part A 1.3) are counted over the
# rows of this table, in windows of created_at -- every purpose in one
# count by the address, by the IP (an IPv6 address by its /64, _ip_key on
# app/core/addresses.py client_address_key),
# and the lock; a link's distinct addresses by its key. A start the
# limits refuse writes nothing and is not counted. The LOCK of an
# address is silent: its start is answered as any other, its row is
# written -- with the HMAC of a secret nobody is given and no code of
# six digits can be, so that every check of it is a wrong code, to its
# death, and never a success (R-1) -- and the caller is told only that
# no letter may go (CodeStarted.code None).
#
# EACH SURFACE ITS OWN COUNTS (R-A; review 4.6, 1.1). A start comes from
# the product's route (Surface.PRODUCT, app/api/login_email.py) or from
# comms' own sign-in page, open to the internet (Surface.DOOR,
# app/auth.py). A window and the lock count the rows of the start's
# surface alone (`surface` in every one of their statements) -- by the
# column, not by the key: the keys of the address and of the IP are of the
# surface's own domain too (_address_key, _ip_key), but the door holds the
# pepper and can write a row of its own under the product's key. So the
# windows and the lock of a surface are its own: an anonymous on the door
# who kills attempts of another's address locks that address ON THE DOOR,
# never for the product's sign-in. A link's key is the product's alone (the door
# never links).
#
# A ROW IS ITS SURFACE'S (`surface`, migration 0066). The check names its
# surface, and an attempt of another's is unknown to it. comms-auth's role
# (app/core/auth_role.py) reads, writes and inserts the door's rows alone
# -- row security --, and of a row changes its count and its end, never the
# address, the code or the purpose; the row it inserts is a fresh open
# sign-in of ten minutes at most, begun now (migration 0067). So a door
# broken into, which holds the pepper, neither makes nor bends nor reads an
# attempt the product takes, nor is counted in the product's limits.
#
# KNOWN CEILING: the advisory lock of a key (THE LOCK ORDER below) is no
# row's, and any role of the database may take any: a door broken into that
# holds the lock of the product's key of an address keeps the product's
# starts of that address waiting to lock_timeout of comms-app
# (app/core/database.py LIMITS, 5 s), 55P03, 500 `internal`, for as long as
# it holds it. No other address waits. To close it: pg_advisory_* taken from
# PUBLIC, the door's own keys locked through a function.
#
# KNOWN CEILING: the marks (login_code_locked_starts) carry no surface: the
# role may mark an attempt of the product's whose hash it knows, and that
# attempt's death then feeds no lock of its address.
#
# AN ATTEMPT STARTED UNDER THE LOCK DOES NOT FEED IT (R-A). Its start
# writes, beside its row, a mark (login_code_locked_starts, migration
# 0057; gone with the row, ON DELETE CASCADE); _LOCKED counts no marked
# death -- neither as the death that makes a lock nor among those it
# counts. Before, every attempt of a locked address died of wrong codes
# and its death locked the address an hour more: forever, while somebody
# kept starting.
#
# THE KEY OF AN ADDRESS'S LIMITS IS COARSER THAN THE SUBJECT (R-A):
# _limit_form folds the address as mail services fold one mailbox --
# NFKC and casefold, the domain by UTS-46 to its A-label -- so the
# spellings of one mailbox share one count, the address's starts and its
# lock. A key only groups: a match too many costs an address a shared
# quota, never a stranger's sign-in. The subject, what the product is
# answered and how a person is looked up stay normalized(). Not folded:
# the rules of a mail service (dots, `+`). Folded by casefold: the sharp s
# and `ss` -- one key. A trailing dot of the domain is cut. A domain UTS-46
# refuses is folded alike, without its A-label (R-I).
#
# THE LOCK ORDER (the start; nothing else here takes an advisory lock):
#   1. pg_advisory_xact_lock of the address's key,
#   2. of the link's key, for a link,
#   3. of the IP's key, when the IP is given,
# then the windows are read and the row inserted. Each start takes at
# most one key of each kind, always in this order, so two starts never
# wait on each other in a cycle; the locks go with the start's commit.
# Without them two starts of one address at once both counted four and
# both wrote: the limits held only between starts one after another.
#
# THE WRITERS of a row: the start INSERTs a new one (a random key) -- and,
# under the lock, its mark (login_code_locked_starts), which takes KEY
# SHARE on the row it just inserted, nobody else's; the
# check holds one row FOR NO KEY UPDATE -- it changes no key -- and
# UPDATEs it in the same transaction; the purge DELETEs rows older than
# CODE_KEEP, and its marks with it (ON DELETE CASCADE). The check and the
# purge never want the same row (a row the check writes is younger than
# CODE_LIFETIME); the one foreign key pointing at the table is the mark's,
# whose KEY SHARE a check's FOR NO KEY UPDATE does not wait for; the
# start's advisory locks are no row's. The purge waits for no row: it takes
# those nobody holds (SKIP LOCKED). No cycle to build.
#
# THE CHECK compares HMACs with hmac.compare_digest -- in Python, so
# between the read and the write; the row is held from the read to the
# commit, so two checks of one attempt at once run one after the other:
# never two successes, never a wrong code not counted.
#
# ONE CLOCK: every time of a row is the database's now(); a window is
# compared against now() of the transaction that reads it.
# =============================================================================

import hashlib
import hmac
import secrets
import unicodedata
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum

import idna
from sqlalchemy import Interval, bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.addresses import client_address_key
from app.core.config import settings
from app.core.database import get_session_factory
from app.login.attempts import state_fingerprint
from app.login.models import Surface

# The terms of the contract (form 4.4, part A 1.3): constants of comms,
# not settings.
CODE_LIFETIME = timedelta(minutes=10)
CODE_KEEP = timedelta(hours=24)
CODE_DIGITS = 6
MAX_WRONG_CODES = 5
# Starts of one address (every purpose together) in a window.
#
# KNOWN CEILING (acknowledged by design -- R-I, N8 of the review of 4.6's
# second round):
#   1. Mechanics: the address's count and its lock are by the address
#      alone (on its surface, R-A), never by the address and the client's
#      IP. An anonymous on the door who starts ADDRESS_STARTS sign-ins of
#      another's address in ADDRESS_WINDOW -- or kills LOCK_DEATHS of them
#      by wrong codes -- keeps the e-mail sign-in on the DOOR closed for
#      that address while he goes on: its owner's start there is 429 or
#      silent. The product's sign-in of the address is not touched (its
#      own surface), nor any other.
#   2. Status: acknowledged by design (the owner's decision).
#   3. Backlog ref: the dispatcher's register of ceilings (R-I's report).
#   4. Promotion trigger (observable): a person who cannot sign in on the
#      door by e-mail, reported, while starts of the address come from an
#      address that is not theirs.
#   5. Agreed fix: none yet -- whatever eases it must keep the victim's
#      mailbox from a flood of letters, which this count is.
#   6. Rejected: counting by the pair address and IP -- every new IP of an
#      attacker would be a fresh quota of letters to the victim's mailbox,
#      the very harm the count stops.
ADDRESS_STARTS = 5
ADDRESS_WINDOW = timedelta(hours=1)
# Starts from one IP, when the product gives it.
IP_STARTS = 20
IP_WINDOW = timedelta(hours=1)
# Distinct addresses of one link's key.
LINK_ADDRESSES = 5
LINK_WINDOW = timedelta(hours=24)
# LOCK_DEATHS dead attempts within LOCK_SPAN lock the address for
# LOCK_TIME from the last of them.
LOCK_DEATHS = 3
LOCK_SPAN = timedelta(hours=1)
LOCK_TIME = timedelta(hours=1)
# The attempt: 32 random bytes, 43 characters of base64url.
ATTEMPT_BYTES = 32
# The widths of what a product gives, at most (the columns are as wide:
# migration 0043; a link's key is kept as its HMAC). The address's is
# MAX_EMAIL_LEN of app/core/constants.py.
LINK_LABEL_MAX = 200
LINK_KEY_MAX = 128


class Purpose(StrEnum):
    """What the product proves the mailbox for -- one mechanism; the
    text of the letter tells them apart."""

    SIGN_IN = "sign_in"
    VERIFY = "verify"
    RESET = "reset"
    LINK = "link"


@dataclass(frozen=True)
class CodeStarted:
    """A start answered. `code` is None when the address is locked: the
    answer is the same, and no letter may go. The attempt and the code
    are kept out of the repr."""

    attempt: str = field(repr=False)
    expires_at: datetime
    code: str | None = field(repr=False)


@dataclass(frozen=True)
class RateLimited:
    """A start refused by a limit; nothing was written. `retry_after`:
    whole seconds until a start of the same would be taken, at least 1."""

    retry_after: int


@dataclass(frozen=True)
class CodeAccepted:
    """The code was right: the attempt is taken. `address` as it was
    entered, `subject` in lower case; both, and the label, are erased in
    the row already and kept out of the repr here."""

    purpose: Purpose
    subject: str = field(repr=False)
    address: str = field(repr=False)
    link_label: str | None = field(repr=False)
    verified_at: datetime


@dataclass(frozen=True)
class CodeWrong:
    """A wrong code, counted; the attempt lives. `remaining`: wrong codes
    it still takes before it dies (MAX_WRONG_CODES in all)."""

    remaining: int


class CodeRefused(StrEnum):
    """Why a code was not checked against its attempt."""

    # The attempt was never given on this surface, or it is older than
    # CODE_KEEP (purged or not yet).
    UNKNOWN = "unknown"
    # Open, and CODE_LIFETIME has passed since its start.
    EXPIRED = "expired"
    # Taken already -- by an earlier check, or one that won a race.
    REPLAYED = "replayed"
    # Dead: MAX_WRONG_CODES wrong codes -- this one the last, or before.
    EXHAUSTED = "exhausted"


def normalized(address: str) -> str:
    """The address as the subject and the look-up of a person read it:
    the whole of it in lower case, by Python's rule -- never the
    database's, whose lower() follows its collation. No rule of a mail
    service (dots, `+`). The limits read it coarser (_limit_form)."""
    return address.lower()


# The dots UTS-46 reads as `.`: the ideographic, the fullwidth and the
# halfwidth ideographic full stop.
_UTS46_DOTS = str.maketrans({"\u3002": ".", "\uff0e": ".", "\uff61": "."})


def _folded(part: str) -> str:
    return unicodedata.normalize(
        "NFKC", unicodedata.normalize("NFKC", part).casefold(),
    )


def _limit_form(address: str) -> str:
    """The address as its limits read it -- coarser than normalized()
    (the header), ONE FORM whatever idna says: each part NFKC and
    casefold, the domain's dots of UTS-46 made `.` and its trailing dots
    cut, then the domain by UTS-46 to its A-label -- or, where UTS-46
    refuses it, the domain as folded so far (R-I; N5 of the review's
    second round: lower() alone there, and a trailing dot kept, gave one
    mailbox keys of its own)."""
    local, _, domain = address.partition("@")
    folded_domain = _folded(domain).translate(_UTS46_DOTS).rstrip(".")
    try:
        domain_form = idna.encode(folded_domain, uts46=True).decode("ascii")
    except (idna.IDNAError, UnicodeError):
        domain_form = folded_domain
    return f"{_folded(local)}@{domain_form}"


def _address_key(address: str, surface: Surface) -> str:
    """The key of an address's windows and lock on `surface`."""
    return _keyed(f"address:{surface}", _limit_form(address))


def _keyed(domain: str, value: str) -> str:
    """HMAC-SHA256 of `value` under the pepper, in `domain`: one value
    of two domains gives two keys. Hex."""
    message = f"{domain}\0{value}".encode()
    pepper = settings.login_code_pepper.encode()
    return hmac.new(pepper, message, hashlib.sha256).hexdigest()


def _code_hash(attempt_hash: str, code: str) -> str:
    return _keyed("code", f"{attempt_hash}\0{code}")


def _ip_key(client_ip: str, surface: Surface) -> str:
    """The key of the IP limit on `surface`, keyed: the one key of a
    client's address (app/core/addresses.py client_address_key -- an IPv6
    address by its /64), under the pepper. Its form is the caller's to
    check."""
    return _keyed(f"ip:{surface}", client_address_key(client_ip))


def _lock_id(key: str) -> int:
    """The advisory lock of a key: its first 8 bytes, a signed bigint.
    Two keys sharing them only wait for each other."""
    return int.from_bytes(bytes.fromhex(key[:16]), "big", signed=True)


def _new_code() -> str:
    return f"{secrets.randbelow(10 ** CODE_DIGITS):0{CODE_DIGITS}d}"


_LOCK = text("SELECT pg_advisory_xact_lock(:id)")

# The N-th newest row of a key in its window: while it exists, the key
# has N starts in the window, and the window loses one when the N-th
# newest leaves it -- the honest wait, in whole seconds, at least 1.
_WAIT = (
    "SELECT greatest(1, ceil(extract(epoch FROM"
    " t.created_at + :window - now())))::int FROM ({rows}) t"
)
_NTH_NEWEST = (
    "SELECT created_at FROM login_codes"
    " WHERE {column} = :key AND surface = :surface"
    " AND created_at > now() - :window"
    " ORDER BY created_at DESC OFFSET :n - 1 LIMIT 1"
)
_ADDRESS_WAIT = text(
    _WAIT.format(rows=_NTH_NEWEST.format(column="address_key")),
).bindparams(
    bindparam("window", ADDRESS_WINDOW, type_=Interval()),
    bindparam("n", ADDRESS_STARTS),
)
_IP_WAIT = text(
    _WAIT.format(rows=_NTH_NEWEST.format(column="ip_key")),
).bindparams(
    bindparam("window", IP_WINDOW, type_=Interval()),
    bindparam("n", IP_STARTS),
)
# A link's distinct OTHER addresses by the newest start of each: while
# the N-th newest exists, a new address would be one too many; an
# address the key had in the window is no new one.
_LINK_WAIT = text(_WAIT.format(rows=(
    "SELECT max(created_at) AS created_at FROM login_codes"
    " WHERE link_key_hash = :key AND surface = :surface"
    " AND created_at > now() - :window"
    " AND address_key <> :address_key"
    " GROUP BY address_key"
    " ORDER BY created_at DESC OFFSET :n - 1 LIMIT 1"
))).bindparams(
    bindparam("window", LINK_WINDOW, type_=Interval()),
    bindparam("n", LINK_ADDRESSES),
)
# Locked: a death within LOCK_TIME that is the LOCK_DEATHS-th or later
# within LOCK_SPAN up to it -- the lock lasts LOCK_TIME from the death
# that made it. No death of an attempt started under the lock counts,
# as the one that makes it or among those counted (the header).
_UNMARKED = (
    " AND NOT EXISTS (SELECT 1 FROM login_code_locked_starts m"
    " WHERE m.attempt_hash = {row}.attempt_hash)"
)
_LOCKED = text(
    "SELECT EXISTS (SELECT 1 FROM login_codes d"
    " WHERE d.address_key = :address_key AND d.surface = :surface"
    " AND d.exhausted_at > now() - :lock_time"
    + _UNMARKED.format(row="d")
    + " AND (SELECT count(*) FROM login_codes e"
    " WHERE e.address_key = :address_key AND e.surface = :surface"
    " AND e.exhausted_at > d.exhausted_at - :span"
    " AND e.exhausted_at <= d.exhausted_at"
    + _UNMARKED.format(row="e")
    + ") >= :deaths)"
).bindparams(
    bindparam("lock_time", LOCK_TIME, type_=Interval()),
    bindparam("span", LOCK_SPAN, type_=Interval()),
    bindparam("deaths", LOCK_DEATHS),
)
_INSERT = text(
    "INSERT INTO login_codes (attempt_hash, surface, purpose, address, address_key,"
    " link_label, link_key_hash, ip_key, code_hash, failures, created_at,"
    " expires_at)"
    " VALUES (:attempt_hash, :surface, :purpose, :address, :address_key, :link_label,"
    " :link_key_hash, :ip_key, :code_hash, 0, now(), now() + :lifetime)"
    " RETURNING expires_at"
).bindparams(bindparam("lifetime", CODE_LIFETIME, type_=Interval()))
_MARK = text(
    "INSERT INTO login_code_locked_starts (attempt_hash) VALUES (:attempt_hash)"
)


@dataclass(frozen=True)
class LetterOrder:
    """What the letter of a started attempt needs, handed to the start's
    hook (start_code `on_started`) inside the start's transaction: the
    address as it was entered, the code, a link's label, the language
    (None -- the instance's default), the attempt's term. The address,
    the code and the label are kept out of the repr."""

    attempt_hash: str
    purpose: Purpose
    address: str = field(repr=False)
    address_key: str
    code: str = field(repr=False)
    link_label: str | None = field(repr=False)
    language: str | None
    expires_at: datetime


# The hook a start runs in its transaction before the commit, with the
# start's session: the attempt and what the hook writes commit together
# or not at all. Not run for a locked address (no letter goes).
OnStarted = Callable[[AsyncSession, LetterOrder], Awaitable[None]]


def mask_code(code: str, salt: str) -> str:
    """The code as it may be kept until its letter is sent: shifted by a
    pad of six digits keyed with the pepper and `salt` (one pad per
    salt), modulo 10^6. Without the pepper the stored digits are as good
    as random; with it, unmask_code gives the code back."""
    return f"{(int(code) + _pad(salt)) % 10**CODE_DIGITS:0{CODE_DIGITS}d}"


def unmask_code(masked: str, salt: str) -> str:
    """The code mask_code hid under `salt`."""
    return f"{(int(masked) - _pad(salt)) % 10**CODE_DIGITS:0{CODE_DIGITS}d}"


def _pad(salt: str) -> int:
    digest = bytes.fromhex(_keyed("letter", salt))
    pad: int = int.from_bytes(digest[:8], "big") % 10**CODE_DIGITS
    return pad


async def start_code(
    *,
    surface: Surface,
    purpose: Purpose,
    address: str,
    link_label: str | None = None,
    link_key: str | None = None,
    client_ip: str | None = None,
    language: str | None = None,
    on_started: OnStarted | None = None,
) -> CodeStarted | RateLimited:
    """Start a sign-in by a code for `address`, or refuse it by a limit.

    In a session of its own, COMMITTED before it returns: the locks of
    the limits are held by nobody while the caller sends the letter.
    The forms of what is given -- the address, the IP, a link's label
    and key, given for a link and only for it, the language -- are the
    caller's to check (the route); the table refuses what breaks its
    CHECKs. `on_started` -- the letter's hook (A-3,
    app/engine/login_letter.py): run with the start's session before its
    commit, unless the address is locked. `surface` -- whose windows and
    lock it counts in (the header); no default: a caller that forgot it
    would share another's.
    """
    address_key = _address_key(address, surface)
    link_key_hash = None if link_key is None else _keyed("link", link_key)
    ip_key = None if client_ip is None else _ip_key(client_ip, surface)
    async with get_session_factory()() as session:
        # THE LOCK ORDER (the header): the address, the link, the IP.
        for key in (address_key, link_key_hash, ip_key):
            if key is not None:
                await session.execute(_LOCK, {"id": _lock_id(key)})
        counted = {"surface": surface.value}
        waits = [await session.scalar(
            _ADDRESS_WAIT, {"key": address_key, **counted},
        )]
        if link_key_hash is not None:
            waits.append(await session.scalar(
                _LINK_WAIT,
                {"key": link_key_hash, "address_key": address_key, **counted},
            ))
        if ip_key is not None:
            waits.append(await session.scalar(_IP_WAIT, {"key": ip_key, **counted}))
        over = [wait for wait in waits if wait is not None]
        if over:
            await session.rollback()
            return RateLimited(retry_after=max(over))
        locked = bool(await session.scalar(
            _LOCKED, {"address_key": address_key, **counted},
        ))
        attempt = secrets.token_urlsafe(ATTEMPT_BYTES)
        attempt_hash = state_fingerprint(attempt)
        # A locked address gets the HMAC of a SECRET nobody is given --
        # never six digits: a code of six digits guessed would match it,
        # and five starts an hour times five codes went on past the lock
        # (R-1; review 4.1). The check needs nothing of it: no code of
        # six digits is this secret, so a locked attempt is wrong codes
        # to its death.
        code = _new_code() if not locked else secrets.token_urlsafe(
            ATTEMPT_BYTES,
        )
        expires_at = await session.scalar(_INSERT, {
            "attempt_hash": attempt_hash,
            "surface": surface.value,
            "purpose": purpose.value,
            "address": address,
            "address_key": address_key,
            "link_label": link_label,
            "link_key_hash": link_key_hash,
            "ip_key": ip_key,
            "code_hash": _code_hash(attempt_hash, code),
        })
        assert expires_at is not None  # RETURNING of the row just inserted
        if locked:
            await session.execute(_MARK, {"attempt_hash": attempt_hash})
        if on_started is not None and not locked:
            await on_started(session, LetterOrder(
                attempt_hash=attempt_hash, purpose=purpose, address=address,
                address_key=address_key, code=code, link_label=link_label,
                language=language, expires_at=expires_at,
            ))
        await session.commit()
    return CodeStarted(
        attempt=attempt, expires_at=expires_at,
        code=None if locked else code,
    )


# The row of an attempt younger than CODE_KEEP, held to the commit.
_HOLD = text(
    "SELECT purpose, address, link_label, code_hash, failures,"
    " taken_at IS NOT NULL AS taken, exhausted_at IS NOT NULL AS dead,"
    " expires_at > now() AS in_term"
    " FROM login_codes"
    " WHERE attempt_hash = :attempt_hash AND surface = :surface"
    " AND created_at > now() - :keep"
    " FOR NO KEY UPDATE"
).bindparams(bindparam("keep", CODE_KEEP, type_=Interval()))
# _TAKE and _DIE erase the address, the label and the code's HMAC through the
# trigger login_codes_erased (the header).
_TAKE = text(
    "UPDATE login_codes SET taken_at = now()"
    " WHERE attempt_hash = :attempt_hash RETURNING taken_at"
)
_WRONG = text(
    "UPDATE login_codes SET failures = failures + 1"
    " WHERE attempt_hash = :attempt_hash RETURNING failures"
)
_DIE = text(
    "UPDATE login_codes SET failures = :failures, exhausted_at = now()"
    " WHERE attempt_hash = :attempt_hash"
).bindparams(bindparam("failures", MAX_WRONG_CODES))


async def check_code(
    attempt: str, code: str, *, surface: Surface,
) -> CodeAccepted | CodeWrong | CodeRefused:
    """Check `code` against the attempt of `surface` -- taken at most once,
    ever. No default: a caller that forgot it would take another's row.

    In a session of its own, COMMITTED before it returns. One
    transaction: the row held FOR NO KEY UPDATE, the HMACs compared in
    constant time, one UPDATE. A taken attempt is REPLAYED and a dead one
    EXHAUSTED whatever its term; an open one past its term is EXPIRED and
    is not written.
    """
    attempt_hash = state_fingerprint(attempt)
    async with get_session_factory()() as session:
        row = (await session.execute(
            _HOLD, {"attempt_hash": attempt_hash, "surface": surface.value},
        )).one_or_none()
        if row is None:
            await session.rollback()
            return CodeRefused.UNKNOWN
        if row.taken or row.dead or not row.in_term:
            await session.rollback()
            if row.taken:
                return CodeRefused.REPLAYED
            return CodeRefused.EXHAUSTED if row.dead else CodeRefused.EXPIRED
        if hmac.compare_digest(_code_hash(attempt_hash, code), row.code_hash):
            verified_at = await session.scalar(
                _TAKE, {"attempt_hash": attempt_hash},
            )
            await session.commit()
            return CodeAccepted(
                purpose=Purpose(row.purpose),
                subject=normalized(row.address),
                address=row.address,
                link_label=row.link_label,
                verified_at=verified_at,
            )
        if row.failures + 1 >= MAX_WRONG_CODES:
            await session.execute(_DIE, {"attempt_hash": attempt_hash})
            await session.commit()
            return CodeRefused.EXHAUSTED
        failures = await session.scalar(_WRONG, {"attempt_hash": attempt_hash})
        await session.commit()
    return CodeWrong(remaining=MAX_WRONG_CODES - failures)


# = ANY(ARRAY(...)), not IN: app/core/database.py PURGES AND THEIR PLAN.
_PURGE = text(
    "DELETE FROM login_codes WHERE attempt_hash = ANY(ARRAY("
    " SELECT attempt_hash FROM login_codes WHERE created_at < now() - :keep"
    " FOR UPDATE SKIP LOCKED))"
).bindparams(bindparam("keep", CODE_KEEP, type_=Interval()))


async def purge_login_codes() -> int:
    """Delete every attempt older than CODE_KEEP that nobody holds; how
    many. One statement over ix_login_codes_created_at, committed. A row
    held -- comms-auth's role may hold its own as long as it likes, and by
    a mark one of the product's -- is passed by, not waited for: it goes
    with a later purge, the others now."""
    async with get_session_factory()() as session:
        result = await session.execute(_PURGE)
        await session.commit()
    count: int = result.rowcount  # type: ignore[attr-defined]
    return count
