# =============================================================================
# COMMS Service -- GET /authorize: the start of a client's request (O-6)
# =============================================================================
#
# The form of 4.6, section 5 item 1, in this order:
#
# BEFORE THE CLIENT IS KNOWN -- `client_id` given once and known
# (app/oauth/copies.py client_of, with the instance's hosts), then
# `redirect_uri` given once and one of the client's (cimd.py
# redirect_uri_allowed). Every refusal here is a PAGE of comms
# (invalid_request, invalid_client): a redirect_uri nothing vouches for
# is never followed. A client whose document the network did not give, no
# copy of it left, is no refusal of it: the page to try again
# (AuthorizeLater). The page names the client by its document's name; a
# client not known, by the host of its address when that host is one of
# the instance's -- else by nothing (AuthorizePage.client).
#
# AFTER IT -- `response_type=code`; `code_challenge_method=S256` with a
# `code_challenge` of 43 characters (RFC 7636 4.2); `resource` the
# product's MCP, OAUTH_RESOURCE_URL, one trailing `/` taken off both (the
# seam comes with one, a client may add one to an address without a path:
# the MCP specification's canonical address has none) -- same_resource,
# THE ONE RULE of the three steps, here, at the exchange and at the
# refresh (app/oauth/tokens.py) -- and KEPT AS OAUTH_RESOURCE_URL IS, not
# as the client wrote it: the code carries it and the exchange signs it as
# the access token's aud, which the product's MCP checks exactly; `scope`
# only rights of the profile, each once -- none asked, every right of the
# profile: the consent page shows what of them the person may give (the
# form, section 4); `state` at most MAX_STATE_LEN printable ASCII
# characters. A refusal here is a REDIRECT to the redirect_uri with
# `error`, `error_description` -- a sentence of comms, never a value of
# the request, a person or an exception -- and the `state` as it came (none
# when the state itself is refused). The first refusal in that order wins.
#
# A PARAMETER GIVEN TWICE is a refusal (RFC 6749 3.1), invalid_request:
# by a page for `client_id` and `redirect_uri`, by a redirect for the rest;
# `resource` twice -- two resources -- is invalid_target, as one not ours.
#
# A GOOD REQUEST IS KEPT (app/oauth/models.py AuthorizationRequest) for
# REQUEST_LIFETIME, the life of the sign-in's session, by the SHA-256 of a
# random token of TOKEN_BYTES; the person is sent to the sign-in,
# `<issuer>/signin?request=<token>` (O-6b) -- the token is in the address,
# not a cookie, so the request lives through the round of the sign-in in
# any tab, and the page sends no Referer on (PAGE_HEADERS).
#
# THE WRITERS of a row, and why no cycle: this INSERTs a new row (a random
# key, no conflict to wait on); the worker's purge DELETEs the rows past
# their time in one statement, passing by a row a decision holds (SKIP
# LOCKED, purge_authorization_requests). Neither holds a row while it waits
# for another one; a purge never sees a row being inserted, and an insert
# never waits on the purge.
#
# ONE CLOCK: the database's now().
#
# NOTHING IS LOGGED HERE: the outcome is the caller's to answer. A request
# that passed and could not be kept raises RequestNotKept, carrying the
# redirect with server_error the caller answers once it has logged the
# cause (app/auth.py); any other failure -- of the client's copy, say --
# raises as it is, and the caller answers it with its page.
# =============================================================================

import hashlib
import re
import secrets
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import timedelta
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy import Interval, bindparam, text

from app.core.database import get_session_factory, wait_briefly_for_locks
from app.oauth.cimd import Client, NotAClient, check_client_id, redirect_uri_allowed
from app.oauth.copies import client_of

REQUEST_LIFETIME = timedelta(minutes=30)
TOKEN_BYTES = 32
MAX_STATE_LEN = 1024
# The sign-in, on comms-auth (O-6b).
SIGNIN_PATH = "/signin"
# The worker's purge, every so often (app/worker.py).
PURGE_INTERVAL_SECONDS = 3600

_CHALLENGE = re.compile(r"[A-Za-z0-9_-]{43}")
_STATE = re.compile(rf"[\x20-\x7e]{{1,{MAX_STATE_LEN}}}")

# The words of OAuth (RFC 6749 4.1.2.1, RFC 8707 2) and the sentences of
# comms beside them: fixed, ASCII, no value of the request in any.
INVALID_REQUEST = "invalid_request"
INVALID_CLIENT = "invalid_client"
UNSUPPORTED_RESPONSE_TYPE = "unsupported_response_type"
INVALID_TARGET = "invalid_target"
INVALID_SCOPE = "invalid_scope"
SERVER_ERROR = "server_error"
# The client's document was not had because its server was not reached,
# and no copy serves (app/oauth/copies.py): not a word about the client. An
# answer of its server that is no document -- a status, a redirect -- is.
NOT_REACHED = frozenset({
    NotAClient.UNRESOLVED, NotAClient.UNREACHABLE, NotAClient.TIMEOUT,
})


@dataclass(frozen=True)
class AuthorizePage:
    """A refusal before the client is known: comms' page, naming `client`
    (perhaps empty) and the word `error`."""

    error: str
    client: str


class AuthorizeLater:
    """The client's document was not had for the network (NOT_REACHED):
    whether it is a client nobody knows -- comms' page to try again."""


@dataclass(frozen=True)
class AuthorizeRedirect:
    """Where to send the browser: the client's redirect_uri with a refusal,
    or the sign-in with the kept request."""

    location: str


class RequestNotKept(Exception):  # noqa: N818 -- a word of the outcome, as NotAClient
    """A good request the database did not keep: `redirect` -- the
    client's redirect_uri with server_error -- is the answer; the cause is
    the exception it is raised from."""

    def __init__(self, redirect: AuthorizeRedirect) -> None:
        super().__init__("the request could not be kept")
        self.redirect = redirect


@dataclass(frozen=True)
class Door:
    """What /authorize checks against: comms' public address without its
    trailing `/`, the product's MCP, the profile's rights, the hosts."""

    issuer: str
    resource: str
    scopes: Sequence[str]
    hosts: Collection[str]


def _values(params: Sequence[tuple[str, str]], name: str) -> list[str]:
    """Every value of `name`, as given."""
    return [value for key, value in params if key == name]


def _one(params: Sequence[tuple[str, str]], name: str) -> str | None:
    """The value of `name` given once, else None -- absent or given twice
    (RFC 6749 3.1: a parameter is never given twice)."""
    values = _values(params, name)
    return values[0] if len(values) == 1 else None


def same_resource(given: str, ours: str) -> bool:
    """Whether `given` names the resource `ours`: equal with one trailing
    `/` taken off both -- the one rule of /authorize, the exchange and the
    refresh (the header)."""
    return given.removesuffix("/") == ours.removesuffix("/")


def with_query(uri: str, extra: Sequence[tuple[str, str]]) -> str:
    """`uri` with `extra` added to its query, its own kept."""
    parts = urlsplit(uri)
    query = parse_qsl(parts.query, keep_blank_values=True)
    return urlunsplit(parts._replace(query=urlencode([*query, *extra])))


def _refused(
    uri: str, error: str, description: str, state: str | None,
) -> AuthorizeRedirect:
    extra = [("error", error), ("error_description", description)]
    if state is not None:
        extra.append(("state", state))
    return AuthorizeRedirect(with_query(uri, extra))


def _name_of(client_id: str, hosts: Collection[str]) -> str:
    """How the page names a client it does not know: the host of its
    address when that host is one of the instance's, else nothing."""
    url = check_client_id(client_id, hosts)
    return "" if isinstance(url, NotAClient) else url.host


async def authorize(
    params: Sequence[tuple[str, str]], door: Door,
) -> AuthorizePage | AuthorizeLater | AuthorizeRedirect:
    """The answer to GET /authorize with the query `params` (the header)."""
    client_id = _one(params, "client_id")
    if not client_id:
        return AuthorizePage(INVALID_REQUEST, "")
    client = await client_of(client_id, door.hosts)
    if client in NOT_REACHED:
        return AuthorizeLater()
    if not isinstance(client, Client):
        return AuthorizePage(INVALID_CLIENT, _name_of(client_id, door.hosts))
    name = client.client_name or _name_of(client_id, door.hosts)
    redirect_uri = _one(params, "redirect_uri")
    if redirect_uri is None or not redirect_uri_allowed(client, redirect_uri):
        return AuthorizePage(INVALID_REQUEST, name)
    return await _after_the_client(params, door, client, redirect_uri)


async def _after_the_client(
    params: Sequence[tuple[str, str]], door: Door, client: Client,
    redirect_uri: str,
) -> AuthorizeRedirect:
    states = _values(params, "state")
    good_state = (
        states[0] if len(states) == 1 and _STATE.fullmatch(states[0]) else None
    )

    def refuse(error: str, description: str) -> AuthorizeRedirect:
        return _refused(redirect_uri, error, description, good_state)

    response_type = _one(params, "response_type")
    if response_type is None:
        return refuse(INVALID_REQUEST, "response_type must be given once")
    if response_type != "code":
        return refuse(UNSUPPORTED_RESPONSE_TYPE, "response_type must be code")
    method = _one(params, "code_challenge_method")
    challenge = _one(params, "code_challenge")
    if method != "S256":
        return refuse(INVALID_REQUEST, "code_challenge_method must be S256, given once")
    if challenge is None or not _CHALLENGE.fullmatch(challenge):
        return refuse(
            INVALID_REQUEST,
            "code_challenge must be given once, 43 characters of base64url",
        )
    resource = _one(params, "resource")
    if resource is None or not same_resource(resource, door.resource):
        return refuse(
            INVALID_TARGET, "resource must be this server's MCP, given once",
        )
    scopes = _values(params, "scope")
    if len(scopes) > 1:
        return refuse(INVALID_REQUEST, "scope must be given once")
    asked = set(scopes[0].split()) if scopes else set()
    if asked - set(door.scopes):
        return refuse(INVALID_SCOPE, "scope names a right the product does not declare")
    # Refused last, so that every refusal before it gives the state back.
    if len(states) > 1 or (states and states[0] and good_state is None):
        return _refused(
            redirect_uri, INVALID_REQUEST,
            f"state must be given once, 1..{MAX_STATE_LEN} printable ASCII characters",
            None,
        )
    token = secrets.token_urlsafe(TOKEN_BYTES)
    try:
        await keep_request(
            key_hash=hashlib.sha256(token.encode()).hexdigest(),
            client_id=client.client_id, redirect_uri=redirect_uri,
            code_challenge=challenge,
            scopes=sorted(asked) if asked else sorted(door.scopes),
            resource=door.resource, state=good_state,
        )
    except Exception as exc:
        raise RequestNotKept(
            refuse(SERVER_ERROR, "the request could not be kept"),
        ) from exc
    return AuthorizeRedirect(
        f"{door.issuer}{SIGNIN_PATH}?{urlencode([('request', token)])}",
    )


_KEEP = text(
    "INSERT INTO oauth_authorization_requests (key_hash, client_id,"
    " redirect_uri, code_challenge, scopes, resource, state, created_at,"
    " expires_at) VALUES (:key_hash, :client_id, :redirect_uri,"
    " :code_challenge, :scopes, :resource, :state, now(), now() + :lifetime)"
).bindparams(bindparam("lifetime", REQUEST_LIFETIME, type_=Interval()))

# = ANY(ARRAY(...)), not IN: app/core/database.py PURGES AND THEIR PLAN.
_PURGE = text(
    "DELETE FROM oauth_authorization_requests WHERE key_hash = ANY(ARRAY("
    " SELECT key_hash FROM oauth_authorization_requests WHERE expires_at <= now()"
    " FOR UPDATE SKIP LOCKED))"
)


async def keep_request(
    *, key_hash: str, client_id: str, redirect_uri: str, code_challenge: str,
    scopes: list[str], resource: str, state: str | None,
) -> None:
    """Keep a good request (the header), committed."""
    async with get_session_factory()() as session:
        await session.execute(_KEEP, {
            "key_hash": key_hash, "client_id": client_id,
            "redirect_uri": redirect_uri, "code_challenge": code_challenge,
            "scopes": scopes, "resource": resource, "state": state,
        })
        await session.commit()


async def purge_authorization_requests() -> int:
    """The worker's purge (app/worker.py): the requests past their time,
    in one statement, committed; how many. It passes by a row another
    transaction holds, and waits briefly for the table
    (wait_briefly_for_locks)."""
    async with get_session_factory()() as session:
        await wait_briefly_for_locks(session)
        result = await session.execute(_PURGE)
        await session.commit()
    count: int = getattr(result, "rowcount", 0) or 0
    return count
