# =============================================================================
# COMMS Service -- Worker Entrypoint + Loops (neutral layer)
# =============================================================================
#
# Separate worker process: same Docker image as the API, different
# command (handoff item 1):
#
#   API:    uvicorn app.main:app --host 0.0.0.0 --port 8000
#   Worker: python -m app.worker
#
# This module is the NEUTRAL layer above both `engine` and `messaging`.
# It owns the eternal poll loops and ALL maintenance SCHEDULING:
#   - one delivery loop per lane of this process
#     (engine.processor.process_lane, P4-1), woken by intake through
#     one listener (engine.wake.listen_for_wakes, P4-2);
#   - one maintenance loop: the engine's expiry sweep and purge of the
#     model answers past their term
#     (engine.worker.run_engine_maintenance), the close-notify
#     consumer, and -- each behind its own cadence gate -- the
#     notification retention pass (engine.processor), the thread
#     auto-close pass (messaging.processor), the purges of the sign-in
#     attempts (login.attempts, login.codes) and of the door's rows past
#     their time: the copies of the AI clients' documents (oauth.copies),
#     the requests, sessions and codes (oauth.authorize, oauth.signin,
#     oauth.consent), the refresh tokens (oauth.tokens), the connections
#     (oauth.connections);
#   - with the option telegram_inbound and the channel telegram on, the
#     poll of the bot's updates (inbound.poll.run_inbound, TI-1) and the
#     copies of people's files into the product's storage
#     (inbound.transfer.run_copies, TI-3), and the changes of sent messages
#     a press owes (telegram.changes.run_changes, TI-4).
# Keeping the loops and both cadence gates here is what lets `engine`
# stay MESSAGING-FREE (Phase 4b, edit 3 / the DAG hygiene of 3b): the
# only place that imports both engine and messaging is this entrypoint.
#
# ONE LOOP PER LANE (P4-1, spec §8.2): a lane's pass waits for nothing
# but its own jobs. A bulk pass held by slow channel calls, or a
# maintenance pass waiting FOR UPDATE for an attempt in flight, delays
# only its own loop; every other lane goes on at its own interval. The
# lanes of the process come from COMMS_WORKER_LANES (all four when
# unset): one image, any set of lanes (spec §8.6).
#
# A LANE'S JOBS SIDE BY SIDE (P5-L): each lane loop owns a task group
# and the lane's places in it (_lane_loop, engine.processor.LaneJobs).
# A pass starts its jobs' attempts there and returns without waiting
# for them, so a job in a long call holds one of the lane's places, not
# its loop: the next pass -- woken by intake, by a full portion, or at
# the interval -- selects beside it.
#
# BACKOFF, per loop: a pass with no work -> that loop's interval doubles
# (up to NOTIFICATION_MAX_BACKOFF_SECONDS); work found -> back to
# NOTIFICATION_POLL_INTERVAL_SECONDS; a pass that raised -> the maximum.
# The settings are shared, the state is each loop's own.
#
# WAKE (P4-2, spec §8.4): the backoff decides how long an idle loop
# sleeps, not how soon it notices work. Intake wakes the loop of the
# job's lane (app/engine/wake.py): one listener per process sets the
# lane's event, the loop's sleep ends, the pass runs at once. The event
# is cleared just before each pass, so wakes that come during a pass --
# one or a thousand -- cost one more pass after it, never one each. A
# lost wake costs the interval, never the job. The maintenance loop has
# no producer of wakes: its event is never set and its sleep is its
# interval. A job that becomes due later is noticed by the poll (the
# KNOWN CEILING in app/engine/wake.py).
#
# LIVENESS (W3-1, app/core/liveness.py): every loop of this process but
# the wake listener is watched, with its bound -- a lane's longest wait
# for a step (lane_step_bound), the maintenance loop's the longest of its
# lanes' (its expiry waits for an attempt) -- and _main keeps the pulse
# file the compose healthcheck reads. A pass makes a step when it starts
# and whenever it takes a place -- the place an attempt gives back as it
# ends (app/engine/processor.py) -- a maintenance pass at every batch it
# commits; a sleep is a rest. A loop past its bound leaves the pulse to
# age: the container is unhealthy.
#
# THE SCHEMA (W6-2b): _main starts nothing on a schema that is not the
# head of the image's migrations -- it ends the process naming both
# (app/core/schema.py refuse_foreign_schema).
#
# SHUTDOWN: SIGTERM/SIGINT cancel the loops. Cancelling a lane loop
# cancels its task group, and with it every attempt the lane has in
# work: each is cancelled at its current await and rolled back with its
# session; what its channel calls already journaled stays
# (app/engine/journal.py). An answer the channel already gave is
# written first (WK-3, journal.record_channel_answer): the attempt
# waits for its row through the cancellation, within a bound, and the
# groups wait for the attempt -- so a stop does not send the letter a
# second time. A loop -- or an attempt in its group -- that ends any
# other way ends the process: the task groups cancel the rest and the
# error propagates -- the container restarts with every lane, instead
# of running on with some of them. Either way _main closes the
# formatters and the engine, and an error goes on to the process.
# =============================================================================

import asyncio
import contextlib
import signal
import time
from collections.abc import Awaitable, Callable
from typing import NamedTuple

import structlog

from app.core import liveness
from app.core.config import settings
from app.core.database import (
    ProcessRole,
    PurgeBehindError,
    dispose_engine,
    refused_by_limit,
    set_attempt_hold,
    set_process_role,
)
from app.core.lanes import Lane
from app.core.logging import setup_logging
from app.core.sanitize import pipeline_error_of, sanitized_traceback
from app.core.schema import refuse_foreign_schema
from app.engine.formatters import close_formatters, init_formatters
from app.engine.processor import (
    LaneJobs,
    cleanup_terminal_notifications,
    process_lane,
)
from app.engine.service import (
    LANE_CONCURRENCY,
    LANE_JOBS,
    attempt_hold,
    longest_attempt_hold,
)
from app.engine.wake import listen_for_wakes
from app.engine.worker import run_engine_maintenance
from app.inbound.feed import PURGE_INTERVAL_SECONDS as INBOUND_PURGE_SECONDS
from app.inbound.feed import PURGED_TABLES as INBOUND_TABLES
from app.inbound.feed import purge_inbound
from app.inbound.poll import run_inbound
from app.inbound.transfer import PLACES as COPY_PLACES
from app.inbound.transfer import run_copies
from app.login.attempts import PURGE_INTERVAL_SECONDS, purge_login_attempts
from app.login.codes import purge_login_codes
from app.messaging.processor import AutoClosePassError, auto_close_idle_threads
from app.notifier import consume_close_notifications
from app.oauth.authorize import PURGE_INTERVAL_SECONDS as REQUEST_PURGE_SECONDS
from app.oauth.authorize import purge_authorization_requests
from app.oauth.connections import PURGE_INTERVAL_SECONDS as CONNECTION_PURGE_SECONDS
from app.oauth.connections import purge_connections
from app.oauth.consent import PURGE_INTERVAL_SECONDS as CODE_PURGE_SECONDS
from app.oauth.consent import purge_codes
from app.oauth.copies import PURGE_INTERVAL_SECONDS as DOCUMENT_PURGE_SECONDS
from app.oauth.copies import purge_client_documents
from app.oauth.signin import PURGE_INTERVAL_SECONDS as SESSION_PURGE_SECONDS
from app.oauth.signin import purge_sessions
from app.oauth.tokens import PURGE_INTERVAL_SECONDS as TOKEN_PURGE_SECONDS
from app.oauth.tokens import purge_refresh_tokens
from app.profile.loader import (
    install_profile_from_settings,
    lanes_mixing_llm,
)
from app.telegram.changes import run_changes

logger = structlog.get_logger()

# -- Maintenance cadence gates (PER-PROCESS, Phase 3a fix H). None ->
# never ran in this process: the first maintenance pass runs it at once
# (restart = bounded catch-up). Two workers -> two cheap idempotent
# scans per interval; NO DB coordination (see the KNOWN CEILING markers
# in the two processors -- do not "fix" this with a distributed lock).
# Each pass keeps its OWN gate: retention, auto-close and the purge of
# the sign-in attempts are unrelated frequencies and must not share a
# timestamp. --
_last_retention_at: float | None = None
_last_auto_close_at: float | None = None
_last_login_purge_at: float | None = None
_last_login_code_purge_at: float | None = None
_last_document_purge_at: float | None = None
_last_request_purge_at: float | None = None
_last_session_purge_at: float | None = None
_last_code_purge_at: float | None = None
_last_token_purge_at: float | None = None
_last_connection_purge_at: float | None = None
_last_inbound_purge_at: float | None = None
# The purges of the door's tables refused by their brief limits, by name:
# how many times in a row (_isolated).
_door_refusals: dict[str, int] = {}
BEHIND_LINE_SECONDS = 3600


class _Lag(NamedTuple):
    """A purge behind: when its last line was logged, the rows deleted since
    that line, and all of them since the first."""

    said_at: float
    since_line: int
    total: int


# The purges behind (door_purge_behind, purge_behind; _isolated), by name,
# until they catch up (purge_caught_up). In memory alone: after a restart a
# tail still there is a new one, its line and its total begun anew, and one
# that ends at the first pass is not said at all.
_behind: dict[str, _Lag] = {}


def reset_retention_gate() -> None:
    """Reset the retention cadence gate (tests)."""
    global _last_retention_at
    _last_retention_at = None


def reset_auto_close_gate() -> None:
    """Reset the auto-close cadence gate (tests)."""
    global _last_auto_close_at
    _last_auto_close_at = None


def reset_login_purge_gate() -> None:
    """Reset the sign-in purge's cadence gate (tests)."""
    global _last_login_purge_at
    _last_login_purge_at = None


def reset_login_code_purge_gate() -> None:
    """Reset the cadence gate of the purge of the codes' attempts
    (tests)."""
    global _last_login_code_purge_at
    _last_login_code_purge_at = None


def reset_document_purge_gate() -> None:
    """Reset the cadence gate of the purge of the clients' documents
    (tests)."""
    global _last_document_purge_at
    _last_document_purge_at = None


def reset_request_purge_gate() -> None:
    """Reset the cadence gate of the purge of the requests of /authorize
    (tests)."""
    global _last_request_purge_at
    _last_request_purge_at = None


def reset_code_purge_gate() -> None:
    """Reset the cadence gate of the purge of the codes of authorization
    (tests)."""
    global _last_code_purge_at
    _last_code_purge_at = None


def reset_token_purge_gate() -> None:
    """Reset the cadence gate of the purge of the refresh tokens (tests)."""
    global _last_token_purge_at
    _last_token_purge_at = None


def reset_connection_purge_gate() -> None:
    """Reset the cadence gate of the purge of the connections (tests)."""
    global _last_connection_purge_at
    _last_connection_purge_at = None


def reset_inbound_purge_gate() -> None:
    """Reset the cadence gate of the purge of the inbound (tests)."""
    global _last_inbound_purge_at
    _last_inbound_purge_at = None


def reset_session_purge_gate() -> None:
    """Reset the cadence gate of the purge of the sessions of the door's
    page (tests)."""
    global _last_session_purge_at
    _last_session_purge_at = None


# Sessions the maintenance loop holds at once: its passes run one after
# another, each in one session at a time (the expiry sweep, the purge
# of answers, the close-notify consumer, retention, auto-close, the purges
# of the sign-in attempts, of the codes' attempts, of the clients'
# documents, of the requests of /authorize, of the door's sessions and of
# its codes).
# Counted
# with the lanes' against the pool (app/engine/service.py
# LANE_CONCURRENCY, LANE_JOBS; tests/test_lanes.py holds the sum).
MAINTENANCE_SESSIONS = 1

# Sessions the poll of the bot's updates holds at once (TI-1): one, while it
# takes an update; none while it waits for Telegram (app/inbound/poll.py).
INBOUND_SESSIONS = 1

# Sessions the copies of people's files hold at once (TI-3): one per place,
# while a copy is claimed or its end is written; none while a file is on its
# way (app/inbound/transfer.py).
COPY_SESSIONS = COPY_PLACES

# Sessions the changes of sent messages hold at once (TI-4): one, while a
# change is taken or closed; none during its call (app/telegram/changes.py).
CHANGES_SESSIONS = 1


async def run_maintenance_pass() -> int:
    """One pass of the maintenance loop: the engine's expiry sweep and
    purge of answers, the close-notify consumer, then the two slow
    passes -- each gated to its OWN cadence.

    It runs beside the lane loops, never on the delivery path: the
    expiry sweep waits FOR UPDATE for an attempt in flight, and that
    wait is this loop's alone. Each slow pass is skipped when disabled
    (days <= 0; the startup log names it) and otherwise gated to its
    interval. The passes commit per batch, so transactions stay short
    even when a pass drains a backlog.

    Returns:
        Jobs expired, answers cleared and close notices emitted (drives
        the maintenance loop's backoff). The slow passes do not count: they
        keep their own cadence whatever the loop's interval.
    """
    global _last_retention_at, _last_auto_close_at, _last_login_purge_at
    global _last_login_code_purge_at, _last_document_purge_at
    global _last_request_purge_at, _last_session_purge_at, _last_code_purge_at
    global _last_token_purge_at, _last_connection_purge_at
    global _last_inbound_purge_at

    # EACH PASS ON ITS OWN (TX-3): a pass that fails is logged with its
    # class and place and the others still run in this cycle -- before,
    # a failed engine maintenance raised out of the cycle and took the
    # close notices, retention and auto-close with it. A slow pass's
    # cadence mark moves only after it SUCCEEDED, so a failed one runs
    # again next cycle instead of a whole interval later. But for the eight
    # purges of the sign-in's and the door's tables ended by their brief
    # limits; one with rows left runs again next cycle too (_isolated).
    done = 0
    engine_done = await _isolated("engine_maintenance", run_engine_maintenance)
    done += engine_done or 0

    # Close-notify consumer (Phase 4c item 2): EVERY pass -- a partial
    # index over a normally-empty flag set makes it cheap and prompt,
    # unlike the two growing-table maintenance scans below (own gates).
    notified = await _isolated("close_notifications", consume_close_notifications)
    done += notified or 0

    if settings.notification_retention_days > 0:
        now = time.monotonic()
        interval = settings.notification_retention_interval_seconds
        due = (
            _last_retention_at is None
            or now - _last_retention_at >= interval
        )
        if due and await _isolated(
            "retention", cleanup_terminal_notifications,
        ) is not None:
            _last_retention_at = now

    if settings.thread_auto_close_days > 0:
        now = time.monotonic()
        interval = settings.thread_auto_close_interval_seconds
        due = (
            _last_auto_close_at is None
            or now - _last_auto_close_at >= interval
        )
        if due and await _auto_close_pass() is not None:
            _last_auto_close_at = now

    # The purge of the sign-in attempts (L-2): ALWAYS, whatever the
    # notification retention and whether `login` is on -- an attempt is
    # kept 24 hours by the contract, and the rows of a time the option
    # was on must go after it is switched off. Off, it is one DELETE over
    # an empty index an interval. In batches, as every purge of the tables
    # comms-auth's role writes, below too (app/core/database.py
    # purge_in_batches).
    now = time.monotonic()
    due = (
        _last_login_purge_at is None
        or now - _last_login_purge_at >= PURGE_INTERVAL_SECONDS
    )
    if due and await _isolated(
        "login_purge", purge_login_attempts,
        of_the_door=("login_attempts",),
    ) is not None:
        _last_login_purge_at = now

    # The purge of the codes' attempts (A-2), alike and on its own: kept
    # 24 hours by the contract whatever `login_email`, behind a gate of
    # its own -- a failure of one purge leaves the other running.
    now = time.monotonic()
    due = (
        _last_login_code_purge_at is None
        or now - _last_login_code_purge_at >= PURGE_INTERVAL_SECONDS
    )
    if due and await _isolated(
        "login_code_purge", purge_login_codes,
        of_the_door=("login_codes",),
    ) is not None:
        _last_login_code_purge_at = now

    # The purge of the copies of the AI clients' documents (O-5), alike
    # and on its own: ALWAYS, whatever `oauth` -- the copies of a time the
    # option was on go after it is switched off.
    now = time.monotonic()
    due = (
        _last_document_purge_at is None
        or now - _last_document_purge_at >= DOCUMENT_PURGE_SECONDS
    )
    if due and await _isolated(
        "document_purge", purge_client_documents,
        of_the_door=("oauth_client_documents",),
    ) is not None:
        _last_document_purge_at = now

    # The purge of the requests of /authorize past their time (O-6), alike
    # and on its own: ALWAYS, whatever `oauth` -- the requests of a time
    # the option was on go after it is switched off.
    now = time.monotonic()
    due = (
        _last_request_purge_at is None
        or now - _last_request_purge_at >= REQUEST_PURGE_SECONDS
    )
    if due and await _isolated(
        "request_purge", purge_authorization_requests,
        of_the_door=("oauth_authorization_requests",),
    ) is not None:
        _last_request_purge_at = now

    # The purge of the dead sessions of the door's page (O-6b), alike and
    # on its own, whatever `oauth`.
    now = time.monotonic()
    due = (
        _last_session_purge_at is None
        or now - _last_session_purge_at >= SESSION_PURGE_SECONDS
    )
    if due and await _isolated(
        "session_purge", purge_sessions,
        of_the_door=("oauth_sessions",),
    ) is not None:
        _last_session_purge_at = now

    # The purge of the dead codes of authorization (O-7), alike and on its
    # own, whatever `oauth`.
    now = time.monotonic()
    due = (
        _last_code_purge_at is None
        or now - _last_code_purge_at >= CODE_PURGE_SECONDS
    )
    if due and await _isolated(
        "code_purge", purge_codes,
        of_the_door=("oauth_authorization_codes",),
    ) is not None:
        _last_code_purge_at = now

    # The purge of the refresh tokens past their time, used or not (O-8),
    # alike and on its own, whatever `oauth`.
    now = time.monotonic()
    due = (
        _last_token_purge_at is None
        or now - _last_token_purge_at >= TOKEN_PURGE_SECONDS
    )
    if due and await _isolated(
        "token_purge", purge_refresh_tokens,
        of_the_door=("oauth_refresh_tokens",),
    ) is not None:
        _last_token_purge_at = now

    # The connections without a live token marked revoked, the ones revoked
    # 30 days ago deleted (O-9), alike and on its own, whatever `oauth` --
    # after the tokens' purge: a token past its time is gone before the
    # connection is judged.
    now = time.monotonic()
    due = (
        _last_connection_purge_at is None
        or now - _last_connection_purge_at >= CONNECTION_PURGE_SECONDS
    )
    if due and await _isolated(
        "connection_purge", purge_connections,
        of_the_door=("oauth_connections", "oauth_refresh_tokens"),
    ) is not None:
        _last_connection_purge_at = now

    # What people sent the bot, past its 7 days, their files' references and
    # copies past 30 (TI-2, TI-3), in batches and on its own, whatever
    # `telegram_inbound`. Not of_the_door: the role has no right on these
    # tables, and a refusal by a limit is a defect.
    now = time.monotonic()
    due = (
        _last_inbound_purge_at is None
        or now - _last_inbound_purge_at >= INBOUND_PURGE_SECONDS
    )
    if due and await _isolated(
        "inbound_purge", purge_inbound, tables=INBOUND_TABLES,
    ) is not None:
        _last_inbound_purge_at = now

    return done


async def _auto_close_pass() -> int | None:
    """The auto-close pass on its own: its count, or None when it failed.
    Its failure keeps the log line it always had -- logged here, not in
    the pass: messaging cannot import the redactor
    (app/messaging/processor.py, AutoClosePassError). A step first, as
    _isolated."""
    liveness.step()
    try:
        return await auto_close_idle_threads()
    except AutoClosePassError as exc:
        logger.error(
            "thread_auto_close_pass_error",
            closed=exc.closed,
            exception=sanitized_traceback(exc),
        )
        return None
    except Exception as exc:
        logger.error(
            "maintenance_pass_error",
            maintenance_pass="auto_close",
            error=pipeline_error_of(exc),
        )
        return None


async def _isolated(
    name: str, run: Callable[[], Awaitable[int]], *,
    of_the_door: tuple[str, ...] = (), tables: tuple[str, ...] = (),
) -> int | None:
    """Run one maintenance pass on its own: its result, or None when it
    raised -- logged here with its class and place (TX-3). Each starts
    with a step of the maintenance loop (LIVENESS, the header).

    of_the_door: the tables of a purge comms-auth's role writes (app/core/
    auth_role.py). A purge its brief limits ended (app/core/
    database.py wait_briefly_for_locks) counts as a pass of nothing: the
    cadence mark moves, and the purge tries again an interval later -- tried
    every cycle, it held up expiry, close notices and retention for as long
    as a door broken into held the table. What it left is past its time and
    opens nothing. It is said by a line of its own, door_purge_refused: the
    tables, the SQLSTATE (55P03, a table held; 57014, too long -- held on
    and off, or a plan gone wrong; also a statement cancelled from outside,
    pg_cancel_backend), and how many times in a row -- hours, at a try an
    hour. Any other failure is a defect: said as every pass's, run again next
    cycle.

    A purge out of its time with rows left (PurgeBehindError) is None, too: the
    mark stays, the next cycle goes on. door_purge_behind says it, at the
    first such pass and once an hour while they go on: the tables, and the
    rows deleted since the line before -- a tail that does not end is a table
    written faster than it is purged. The line of a purge of other tables,
    named by `tables`, is purge_behind. The first pass that leaves no row says
    purge_caught_up, once, for either: the rows deleted since the tail was
    first seen, its own among them. A pass the limits ended is not one."""
    liveness.step()
    try:
        done = await run()
    except PurgeBehindError as tail:
        _door_refusals.pop(name, None)
        if of_the_door:
            _say_behind("door_purge_behind", name, of_the_door, tail.rows)
        else:
            _say_behind("purge_behind", name, tables, tail.rows)
        return None
    except Exception as exc:
        sqlstate = refused_by_limit(exc) if of_the_door else None
        if sqlstate is not None:
            _door_refusals[name] = _door_refusals.get(name, 0) + 1
            logger.error(
                "door_purge_refused",
                maintenance_pass=name,
                tables=list(of_the_door),
                sqlstate=sqlstate,
                in_a_row=_door_refusals[name],
                error=pipeline_error_of(exc),
            )
            return 0
        logger.error(
            "maintenance_pass_error",
            maintenance_pass=name,
            error=pipeline_error_of(exc),
        )
        return None
    _door_refusals.pop(name, None)
    lag = _behind.pop(name, None)
    if lag is not None:
        logger.info(
            "purge_caught_up",
            maintenance_pass=name,
            tables=list(of_the_door or tables),
            deleted=lag.total + done,
        )
    return done


def _say_behind(
    event: str, name: str, tables: tuple[str, ...], rows: int,
) -> None:
    """The line `event`, once an hour for a purge (_isolated)."""
    now = time.monotonic()
    lag = _behind.get(name)
    since_line = rows + (0 if lag is None else lag.since_line)
    total = rows + (0 if lag is None else lag.total)
    if lag is not None and now - lag.said_at < BEHIND_LINE_SECONDS:
        _behind[name] = _Lag(lag.said_at, since_line, total)
        return
    logger.warning(
        event,
        maintenance_pass=name,
        tables=list(tables),
        deleted=since_line,
    )
    _behind[name] = _Lag(now, 0, total)


def lane_step_bound(lane: Lane) -> float:
    """The longest a loop of `lane` may wait between two steps (LIVENESS,
    the header): an attempt's hold of its job's row
    (app/engine/service.py attempt_hold -- its places' attempts, one
    after another, each its longest call) and the database around it,
    liveness.STEP_MARGIN_SECONDS.
    """
    return attempt_hold(lane) + liveness.STEP_MARGIN_SECONDS


def _step_bound(log_fields: dict[str, str]) -> tuple[str, float]:
    """The name and the bound a loop is watched by: a lane's own, or the
    maintenance loop's -- the longest of the process's lanes, since its
    expiry waits for an attempt of any of them."""
    lane = log_fields.get("lane")
    if lane is not None:
        return lane, lane_step_bound(Lane(lane))
    return log_fields["loop"], max(
        lane_step_bound(each) for each in settings.worker_lanes
    )


async def _poll_loop(
    run_pass: Callable[[], Awaitable[int]],
    wake: asyncio.Event,
    **log_fields: str,
) -> None:
    """Run `run_pass` forever with this loop's own interval: back to the
    base after work, doubled after an empty pass (up to the maximum),
    the maximum after a pass that raised. Cancellation ends it.

    The sleep between passes ends early when `wake` is set; the event
    is cleared right before the pass, so a wake during the pass is kept
    for one pass after it, and any number of wakes is one.

    `log_fields` name the loop in its error log (lane=..., or
    loop=maintenance) and in its liveness (_step_bound): a pass is a
    step, the sleep after it a rest.
    """
    base_interval = settings.notification_poll_interval_seconds
    max_backoff = settings.notification_max_backoff_seconds
    interval = base_interval
    with liveness.watched(*_step_bound(log_fields)):
        while True:
            wake.clear()
            liveness.step()
            try:
                done = await run_pass()
                interval = (
                    base_interval if done > 0
                    else min(interval * 2, max_backoff)
                )
            except Exception as exc:
                logger.error(
                    "notification_worker_error",
                    **log_fields,
                    exception=sanitized_traceback(exc),
                )
                interval = max_backoff
            liveness.rest(interval)
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(interval):
                    await wake.wait()


def _lane_pass(
    lane: Lane, wake: asyncio.Event, jobs: LaneJobs,
) -> Callable[[], Awaitable[int]]:
    """One pass of `lane` over the lane's jobs in work (P5-L); an
    attempt that ended with a full portion sets the lane's own wake
    (H7), so the next portion goes at once -- the pass clears the event
    before it starts (_poll_loop), so a wake set while it runs or after
    it ends is kept for the sleep that follows."""

    async def run_pass() -> int:
        return await process_lane(lane, on_more=wake.set, jobs=jobs)

    return run_pass


async def _lane_loop(lane: Lane, wake: asyncio.Event) -> None:
    """The loop of `lane`: its passes (_poll_loop), and the task group
    the attempts they start run in -- with the lane's places and slots
    (engine.processor.LaneJobs), one set for the process's life.
    Cancelling the loop cancels its attempts and waits for their
    rollback. An attempt raises nothing else into the group: its last
    line (engine.processor._attempt) catches every Exception -- a
    rollback on a dead connection included, which until TX-3 escaped
    and ended the loop and the process."""
    async with asyncio.TaskGroup() as attempts:
        await _poll_loop(
            _lane_pass(lane, wake, LaneJobs(lane, attempts)),
            wake,
            lane=lane.value,
        )


async def run_worker_loop() -> None:
    """The worker's loops: one per lane of this process and one for
    maintenance, each with its own interval, the listener that
    wakes the lane loops (app/engine/wake.py), and, when the instance
    receives what people send its bot, the poll of it (app/inbound/poll.py),
    the copies of its files (app/inbound/transfer.py) and the changes of
    sent messages a press owes (app/telegram/changes.py). Runs until
    cancelled.

    In a task group: cancelling this cancels every loop; a loop that
    ends any other way (each catches Exception, so only a
    BaseException gets out) cancels the others and propagates.
    """
    lanes = settings.worker_lanes
    logger.info(
        "notification_worker_started",
        poll_interval=settings.notification_poll_interval_seconds,
        max_backoff=settings.notification_max_backoff_seconds,
        max_attempts=settings.notification_max_delivery_attempts,
        lanes=[lane.value for lane in lanes],
        lane_budgets={
            lane.value: {
                "batch_size": settings.lane_batch_size(lane),
                "jobs": LANE_JOBS[lane],
                "concurrency": LANE_CONCURRENCY[lane],
                "deliver_timeout": settings.lane_deliver_timeout(lane),
            }
            for lane in lanes
        },
        retention_days=settings.notification_retention_days,
        retention_interval_seconds=(
            settings.notification_retention_interval_seconds
        ),
        thread_auto_close_days=settings.thread_auto_close_days,
        thread_auto_close_interval_seconds=(
            settings.thread_auto_close_interval_seconds
        ),
    )
    if settings.notification_retention_days <= 0:
        # Fix I: disabling retention must be LOUD -- terminal rows now
        # accumulate forever.
        logger.warning(
            "retention_disabled",
            retention_days=settings.notification_retention_days,
        )
    if settings.thread_auto_close_days <= 0:
        # Same rule for auto-close: a stray THREAD_AUTO_CLOSE_DAYS=0
        # means threads never auto-close -- surface it at startup.
        logger.warning(
            "thread_auto_close_disabled",
            thread_auto_close_days=settings.thread_auto_close_days,
        )
    untaken = [lane.value for lane in Lane if lane not in lanes]
    if untaken:
        # H9: a valid subset is lawful -- another worker process of the
        # deploy may take the rest (spec §8.6) -- so it starts; but this
        # process neither delivers nor expires those lanes, and if no
        # other one does, their jobs wait for ever. A knob that stops
        # work is loud, like the two above: one line, naming them.
        logger.warning(
            "worker_lanes_partial",
            lanes_not_taken=untaken,
            hint=(
                "this process does not deliver or expire these lanes; "
                "another worker process of the deploy must take them "
                "(COMMS_WORKER_LANES), or their jobs stay pending -- "
                "GET /api/v1/lanes/depth shows them"
            ),
        )

    for mix in lanes_mixing_llm():
        # P5-1, P5-L: a model writes for up to LLM_DELIVER_TIMEOUT_SECONDS
        # per key set and holds one of its lane's places all that time;
        # as many models as the lane has places hold the lane, and the
        # types for people of the same lane wait behind them. A lawful
        # profile, so it starts; loud, one line per lane. KNOWN CEILING
        # (the places of a lane) on app/engine/service.py _deliver_single.
        jobs = LANE_JOBS[Lane(mix.lane)]
        logger.warning(
            "lane_mixes_llm",
            lane=mix.lane,
            jobs=jobs,
            llm_types=list(mix.llm_types),
            other_types=list(mix.other_types),
            hint=(
                f"this lane attempts {jobs} job(s) at a time: a model "
                "holds one of them while it writes (up to "
                "LLM_DELIVER_TIMEOUT_SECONDS per key set), and while "
                f"{jobs} model(s) write, every job of these other types "
                "waits behind them -- give the llm types a lane without "
                "types for people and with more than one job at a time"
            ),
        )

    if settings.telegram_inbound_enabled == "true" and not settings.telegram_inbound_on:
        # The option without the channel it needs: no poll, the rest works;
        # /health says it too (app/inbound/warnings.py).
        logger.warning("telegram_inbound_without_telegram")

    wakes = {lane.value: asyncio.Event() for lane in lanes}
    try:
        async with asyncio.TaskGroup() as group:
            for lane in lanes:
                group.create_task(_lane_loop(lane, wakes[lane.value]))
            group.create_task(
                _poll_loop(
                    run_maintenance_pass, asyncio.Event(), loop="maintenance",
                ),
            )
            group.create_task(listen_for_wakes(wakes))
            if settings.telegram_inbound_on:
                pressed = asyncio.Event()
                group.create_task(run_inbound(pressed))
                group.create_task(run_copies())
                group.create_task(run_changes(pressed))
    except asyncio.CancelledError:
        logger.info("notification_worker_stopped")
        return


async def _main() -> None:
    """Run the worker loop with graceful shutdown on signals; however it
    ends -- stopped, or raising -- close the formatters, then the engine
    (WK-3: before, both stood after `await task` with no finally, and a
    loop that raised left the bot's session and the connections open).
    A loop's error is said and raised on, after the closes: the process
    ends with it and the restart policy brings it back -- the form of
    app/consumer.py _main.

    First of all, before any loop, signal or pulse: a schema that is not
    the code's head refuses the start (app/core/schema.py, W6-2b)."""
    try:
        await refuse_foreign_schema()
    except BaseException:
        # Nothing started: what main() built is closed, as below.
        try:
            await close_formatters()
        finally:
            await dispose_engine()
        raise
    loop = asyncio.get_running_loop()
    task = asyncio.ensure_future(run_worker_loop())
    pulse = asyncio.ensure_future(
        liveness.keep_alive(liveness.pulse_path("worker")),
    )

    def _request_shutdown() -> None:
        logger.info("worker_shutdown_requested")
        task.cancel()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _request_shutdown)

    try:
        with contextlib.suppress(asyncio.CancelledError):
            await task
    except Exception as exc:
        logger.error(
            "worker_loop_failed", exception=sanitized_traceback(exc),
        )
        raise
    finally:
        pulse.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pulse
        # Review 1.1: close the aiogram session before dropping the
        # engine -- and drop the engine even if that close fails.
        try:
            await close_formatters()
        finally:
            await dispose_engine()


def main() -> None:
    """Console entrypoint: `python -m app.worker`."""
    setup_logging()
    set_process_role(ProcessRole.WORKER)
    # The worker renders templates -> it MUST have the profile. A
    # broken profile kills the process at startup (ProfileError).
    install_profile_from_settings()
    # The database's limits wait for an attempt as long as it may hold
    # its job's row -- read off the profile, so after it (W5-3).
    set_attempt_hold(longest_attempt_hold())
    # The worker is the only process that delivers -> it builds the
    # channel registry BEFORE its loop. A registry that cannot be built
    # kills the worker here, at startup, instead of surfacing on the
    # first delivery (the build logs the channel map).
    init_formatters()
    asyncio.run(_main())


if __name__ == "__main__":
    main()
