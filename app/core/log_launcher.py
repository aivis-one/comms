# =============================================================================
# COMMS Service -- uvicorn's own lines in the machine's form (W1-2)
# =============================================================================
#
# app/core/log_config.json, passed to uvicorn by the API's command
# (Dockerfile CMD, --log-config), names LauncherFormatter for uvicorn's
# loggers: its supervisor under --workers, which never runs the app's
# lifespan, and each worker's lines before the lifespan ("Started server
# process", "Waiting for application startup.") leave as the line of
# protocol 9.4 -- app/core/logging.py SanitizingFormatter, the one
# formatter and the one sanitizer.
#
# WHY THIS MODULE AND NOT SanitizingFormatter IN THE CONFIG: uvicorn
# configures logging in every worker BEFORE it starts the thread that
# answers its supervisor's healthcheck (uvicorn _subprocess
# subprocess_started, then supervisors/multiprocess.py Process.target).
# A formatter class in the config is imported there, and
# app.core.logging brings the settings, pydantic and structlog with it --
# seconds on a cold start (measured: a worker of the sandbox killed as
# hung by the 5 s healthcheck, and started again). This module imports
# nothing of comms; SanitizingFormatter is made at the first line, after
# the healthcheck answers -- the same order as without a log config.
#
# A process without PRIMER_RELEASE refuses at that first line
# (release_from_environment): SystemExit is no Exception, so logging's
# handleError does not swallow it, and the process exits naming the
# variable -- a red start, as every other entry point.
#
# THE ACCESS LINE CARRIES NO QUERY (R-C): QueryDropped, on the logger
# uvicorn.access of both processes (app/core/log_config.json), takes the
# query off the target of the line -- method, path and status stay. A
# query of comms-auth carries what must never be written: the token of a
# request (/signin?request=), a provider's code and state
# (/signin/telegram/return), and the sanitizer knows none of these names;
# the API's carries ids of persons and cursors, which a line of access
# needs no more. The line is laid out (getMessage) and the query cut from
# it: whatever the place uvicorn gives the target among its arguments, the
# target is the only part of the line with a `?` -- the path comes quoted
# (a `?` of it is %3F), a query carries no whitespace, and the client's
# address, the method and the version carry no `?`. The line then goes to
# SanitizingFormatter as any other: escaped, sanitized.
# =============================================================================

import logging
import re

# A query: from its `?` to the whitespace after the target.
_QUERY = re.compile(r"\?\S*")


class LauncherFormatter(logging.Formatter):
    """SanitizingFormatter, made at the first record it formats."""

    def __init__(self) -> None:
        super().__init__()
        self._formatter: logging.Formatter | None = None

    def format(self, record: logging.LogRecord) -> str:
        if self._formatter is None:
            from app.core.logging import SanitizingFormatter

            self._formatter = SanitizingFormatter()
        return self._formatter.format(record)


class QueryDropped(logging.Filter):
    """The line of access without the query of its target (the header)."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = _QUERY.sub("", record.getMessage())
        record.args = None
        return True
