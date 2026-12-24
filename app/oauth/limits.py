# =============================================================================
# COMMS Service -- the limit of the door by the client's address (O-6)
# =============================================================================
#
# GET /authorize is the first public address a stranger can call as often
# as they like, and each call may cost comms a request of a client's
# document (app/oauth/copies.py client_of). The form of 4.6 (section 1)
# holds it to a limit by the client's address, as the sign-in of 4.4 is:
# REQUESTS calls in WINDOW_SECONDS from one address, by the one key of a
# client's address (app/core/addresses.py client_address_key: an IPv6
# address by its /64, an IPv4-mapped one as the IPv4 it maps); one more is 429
# with Retry-After, the seconds until the oldest call of the window leaves
# it, at least 1. Every call within the limit counts, before any check of
# /authorize: a refused request costs comms what a good one does. A call
# over the limit is not counted, as the sign-in's (app/login/codes.py).
#
# THE ADDRESS is the one uvicorn gives the request: comms-auth runs with
# --proxy-headers --forwarded-allow-ips '*' (deploy/docker-compose.yml), and
# the machine's nginx -- the only way to it from outside -- sets
# X-Forwarded-For to the address it was called from and to nothing else
# (the machine 0.1.21, pridem/stacks/routes.py). Only a container of the
# same box could send another, and it would spend its own count. A value
# that is no address -- none comes from nginx -- counts under one key.
#
# IN THE MEMORY OF THE PROCESS, NOT THE DATABASE: comms-auth is one process
# (one uvicorn, no workers), and an address kept in the database would be
# a personal datum beyond the address book (the form, section 8) -- the
# sign-in keys its rows by an HMAC on its pepper, which comms-auth does not
# have. A restart forgets the counts: a bounded catch-up, as the worker's
# gates. The memory is bounded: the keys are kept in the order they were
# last called, and each call drops the first one if its window is empty;
# past MAX_KEYS keys the ones called least recently go -- a client with
# that many /64s escapes the limit, and the rest keep theirs. Each call
# costs a constant time, however many keys there are.
#
# NOTHING IS LOGGED HERE, and the address never leaves this module: the
# caller is told only how long to wait.
# =============================================================================

import math
from collections import OrderedDict, deque

from app.core.addresses import client_address_key

# 20 calls of /authorize in 10 minutes from one address (O-6, the
# dispatcher's gate): a person connects a client in one or two.
REQUESTS = 20
WINDOW_SECONDS = 600.0
# The steps of the sign-in (app/oauth/signin.py), a limit of their own --
# every page, form and step of it, 6 for a whole sign-in by Telegram, 8 by
# a code and 2 more for each wrong one: 30 in 10 minutes from one address
# (O-6b, the dispatcher's gate).
SIGNIN_STEPS = 30
# /token and /revoke together (O-8, the dispatcher's gate): 600 in 10
# minutes from one address. Their clients call from their servers, and one
# address of a platform carries every connection of the instance to it --
# a refresh per live connection every 10 minutes, and the exchanges.
# KNOWN CEILING: past about 600 connections of one platform in use at once
# its refreshes are refused with 429 and its people lose the tools until
# the window empties. A code or a token of 256 bits is not guessed; the
# limit spares the database, not a secret. To mend: a higher number, or a
# limit by the connection instead of the address.
TOKEN_CALLS = 600
# The keys kept at most.
MAX_KEYS = 50_000


class AddressLimit:
    """The calls of the window by key, the least recently called first."""

    def __init__(
        self, requests: int = REQUESTS, window: float = WINDOW_SECONDS,
        max_keys: int = MAX_KEYS,
    ) -> None:
        self.requests = requests
        self.window = window
        self.max_keys = max_keys
        self._calls: OrderedDict[str, deque[float]] = OrderedDict()

    def __len__(self) -> int:
        return len(self._calls)

    def call(self, host: str | None, now: float) -> int | None:
        """Count a call from `host` at `now` (seconds, monotonic): None
        when it is within the limit, else the seconds to wait -- and then
        it is not counted."""
        key = client_address_key(host)
        calls = self._calls.get(key)
        if calls is None:
            calls = deque()
        while calls and calls[0] <= now - self.window:
            calls.popleft()
        if len(calls) >= self.requests:
            self._calls[key] = calls
            self._calls.move_to_end(key)
            return max(1, math.ceil(calls[0] + self.window - now))
        calls.append(now)
        self._calls[key] = calls
        self._calls.move_to_end(key)
        self._drop(now)
        return None

    def _drop(self, now: float) -> None:
        """The first key if its window is empty; then, past max_keys, the
        least recently called."""
        first = next(iter(self._calls.values()))
        if first and first[-1] <= now - self.window:
            self._calls.popitem(last=False)
        while len(self._calls) > self.max_keys:
            self._calls.popitem(last=False)
