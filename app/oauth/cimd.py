# =============================================================================
# COMMS Service -- an AI client's document: its address, the request, the
# document (O-5; the form of v4.6, section 3)
# =============================================================================
#
# A client's `client_id` is the address of its document (Client ID
# Metadata Documents, draft-ietf-oauth-client-id-metadata-document).
# Three steps, each a word when it refuses -- never a value:
#
#   check_client_id  the address: at most CLIENT_ID_MAX characters of
#                    RFC 3986, an https address (app/core/addresses.py
#                    https_address) with a path (not "/", no dot
#                    segment), no query, port 443 or none, and its host
#                    one of the instance's hosts -- equal, case aside;
#   fetch_document   the request: no redirect, FETCH_TIMEOUT_SECONDS for
#                    the whole of it, BODY_MAX_BYTES read at most, 200, a
#                    JSON object -- from a PUBLIC address only;
#   read_document    the document: its client_id the address byte for
#                    byte, its redirect_uris, the two optional fields --
#                    an address of them of RFC 3986's characters and an
#                    https address with a query lawful (a redirect_uri
#                    http too, on a loopback host), a logo at most
#                    CLIENT_ID_MAX characters; a name of 1..CLIENT_NAME_MAX
#                    code points, none of them a control, a format
#                    character (bidi's marks, embeddings and isolates, the
#                    zero-width ones), a surrogate or a line or paragraph
#                    separator (R-C): it is shown on comms' page and in the
#                    product's listing, and a NUL or a surrogate the
#                    database would refuse to keep. Either breached, the
#                    client is refused, as for a name that is no string.
#                    What it says of its way into /token
#                    (token_endpoint_auth_method) is no reason to refuse
#                    it, and comms does not read it (the form of 4.6, ed.
#                    7, section 3): comms lets only `none` with PKCE in at
#                    /token and declares only `none`, and the client
#                    chooses from what both name -- as ChatGPT's document,
#                    `private_key_jwt` with `none` among its methods, does.
# redirect_uri_allowed checks a requested redirect_uri against the
# document. The copy kept for a day is app/oauth/copies.py.
#
# THE ADDRESS IS RESOLVED ONCE, and the connection goes to an address that
# was checked (DNS rebinding): every address the name resolves to must be
# public (address_allowed), or nothing is connected; the request then goes
# to the address itself -- the URL's host replaced by it (copy_with, no
# scheme written here: scripts/check_domain_literals.py) -- with the name
# in `Host` and in the TLS handshake (httpx's extension `sni_hostname`:
# httpcore takes it as server_hostname, and the default context checks the
# certificate against it). The name is never resolved again. The addresses
# are tried in the resolver's order, inside the same bound.
#
# WHAT IS PUBLIC (address_allowed): an IPv4-mapped IPv6 address is judged
# as its IPv4 address; then the address is global by `ipaddress` and not
# multicast, an IPv4 one is not reserved, an IPv6 one is global unicast
# (2000::/3) outside the tunnels that carry an IPv4 address inside
# (_V6_TUNNELS). The library's tables differ between patch releases of
# 3.12 (`::ffff:8.8.8.8` is reserved on 3.12.3, `fec0::/10` global), so
# the rule does not lean on one property alone.
#
# THE BOUND IS THE WHOLE REQUEST -- resolving, connecting, every byte of
# the answer -- by asyncio.timeout (as app/login/telegram.py, R-3): the
# client's own timeouts bound each phase alone. The body is read from the
# stream and refused the moment it passes BODY_MAX_BYTES; only `identity`
# is asked for and taken -- an answer in any coding is `encoding`, nothing
# is inflated.
#
# THE TESTS reach a local server through three attributes of this module,
# as the sign-in's tests do (tests/test_api_login_complete.py): TLS_TRUST
# (what new_client trusts: the test's own authority there, the system's
# here -- new_client itself stays under test), DIAL_PORT and
# address_allowed (a loopback server is internal by the rule). Nothing
# else changes them.
#
# NOTHING OF A REQUEST, AN ANSWER OR AN ADDRESS is logged or raised here:
# a failure is a word of NotAClient.
# =============================================================================

import asyncio
import ipaddress
import json
import re
import socket
import ssl
import unicodedata
from collections.abc import Collection
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from urllib.parse import SplitResult

import httpx

from app.core.addresses import AddressFlaw, https_address

# The address, at most (the form, section 3).
CLIENT_ID_MAX = 2048
# A client's name, at most: code points (read_document).
CLIENT_NAME_MAX = 128
# The whole request, at most, and its answer, at most (the form, section 3).
FETCH_TIMEOUT_SECONDS = 5.0
BODY_MAX_BYTES = 64 * 1024
# The port a document is fetched from: an address names 443 or none.
DIAL_PORT = 443
# What the client trusts: httpx's default, the system's authorities.
TLS_TRUST: ssl.SSLContext | bool = True

# RFC 3986's characters: unreserved, reserved and `%`. Anything else -- a
# space, a backslash, a control character, a letter outside ASCII -- is
# refused before any parser reads the address.
_CHARACTERS = re.compile(r"[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+")
_DOT_SEGMENTS = frozenset({".", "..", "%2e", "%2e%2e", ".%2e", "%2e."})
_HEADERS = {"Accept": "application/json", "Accept-Encoding": "identity"}

# IPv6 ranges that carry or reach an IPv4 address: 6to4 and Teredo. NAT64
# (64:ff9b::/96, 64:ff9b:1::/48) and the old site-local fec0::/10 lie
# outside 2000::/3 and are refused by that.
_V6_GLOBAL_UNICAST = ipaddress.IPv6Network("2000::/3")
_V6_TUNNELS = (
    ipaddress.IPv6Network("2002::/16"),
    ipaddress.IPv6Network("2001::/32"),
)


class NotAClient(StrEnum):
    """Why a client_id is not a client. The word, never the value."""

    # The address (check_client_id).
    TOO_LONG = "too_long"
    CHARACTERS = "characters"
    SCHEME = "scheme"
    FRAGMENT = "fragment"
    QUERY = "query"
    USERINFO = "userinfo"
    PORT = "port"
    PATH = "path"
    DOT_SEGMENT = "dot_segment"
    HOST = "host"
    # The request (fetch_document).
    UNRESOLVED = "unresolved"
    INTERNAL_ADDRESS = "internal_address"
    UNREACHABLE = "unreachable"
    TIMEOUT = "timeout"
    REDIRECT = "redirect"
    STATUS = "status"
    TOO_LARGE = "too_large"
    ENCODING = "encoding"
    NOT_JSON = "not_json"
    NOT_OBJECT = "not_object"
    # The document (read_document).
    CLIENT_ID = "client_id"
    REDIRECT_URIS = "redirect_uris"
    CLIENT_NAME = "client_name"
    LOGO_URI = "logo_uri"


# The word of a client_id for the rule of an address it breaks
# (check_client_id); every other rule broken is of its characters.
_CLIENT_ID_WORDS: dict[AddressFlaw, NotAClient] = {
    AddressFlaw.PORT: NotAClient.PORT,
    AddressFlaw.SCHEME: NotAClient.SCHEME,
    AddressFlaw.HOST: NotAClient.HOST,
    AddressFlaw.USERINFO: NotAClient.USERINFO,
    AddressFlaw.QUERY: NotAClient.QUERY,
    AddressFlaw.FRAGMENT: NotAClient.FRAGMENT,
    AddressFlaw.PATH: NotAClient.PATH,
}

# The document could not be had: the network, the time, an answer other
# than 200. A copy of it still serves (app/oauth/copies.py). Every other
# word of the request is an answer -- one that is not a document, or a
# name that leads inside -- and no copy serves.
OUTAGES = frozenset({
    NotAClient.UNRESOLVED, NotAClient.UNREACHABLE, NotAClient.TIMEOUT,
    NotAClient.REDIRECT, NotAClient.STATUS,
})


@dataclass(frozen=True)
class Client:
    """A client's document, checked: what comms uses of it."""

    client_id: str
    redirect_uris: tuple[str, ...]
    client_name: str | None
    logo_uri: str | None


def check_client_id(
    client_id: str, hosts: Collection[str],
) -> httpx.URL | NotAClient:
    """The address of a client's document, parsed -- or why not."""
    if len(client_id) > CLIENT_ID_MAX:
        return NotAClient.TOO_LONG
    if not _CHARACTERS.fullmatch(client_id):
        return NotAClient.CHARACTERS
    found = https_address(client_id, root=False)
    if isinstance(found, AddressFlaw):
        return _CLIENT_ID_WORDS.get(found, NotAClient.CHARACTERS)
    if found.port not in (None, 443):
        return NotAClient.PORT
    # The path as written: httpx removes dot segments as it parses.
    if any(segment.lower() in _DOT_SEGMENTS for segment in found.path.split("/")):
        return NotAClient.DOT_SEGMENT
    try:
        url = httpx.URL(client_id)
    except httpx.InvalidURL:
        return NotAClient.CHARACTERS
    allowed = {host.strip().lower() for host in hosts if host.strip()}
    if url.host not in allowed:
        return NotAClient.HOST
    return url


def address_allowed(address: str) -> bool:
    """Whether a resolved address is public (the header)."""
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if not ip.is_global or ip.is_multicast:
        return False
    if isinstance(ip, ipaddress.IPv4Address):
        return not ip.is_reserved
    return ip in _V6_GLOBAL_UNICAST and not any(ip in net for net in _V6_TUNNELS)


def new_client() -> httpx.AsyncClient:
    """The client of one fetch: no environment, no redirect."""
    return httpx.AsyncClient(
        timeout=httpx.Timeout(FETCH_TIMEOUT_SECONDS),
        verify=TLS_TRUST,
        trust_env=False,
        follow_redirects=False,
    )


async def fetch_document(url: httpx.URL) -> dict[str, Any] | NotAClient:
    """The document at `url` (from check_client_id) as a JSON object --
    or why not. Bounded whole by FETCH_TIMEOUT_SECONDS."""
    try:
        async with asyncio.timeout(FETCH_TIMEOUT_SECONDS):
            return await _fetch(url)
    except TimeoutError:
        return NotAClient.TIMEOUT


async def _fetch(url: httpx.URL) -> dict[str, Any] | NotAClient:
    addresses = await _resolve(url.host)
    if isinstance(addresses, NotAClient):
        return addresses
    async with new_client() as http:
        for address in addresses:
            pinned = url.copy_with(host=address, port=DIAL_PORT)
            try:
                async with http.stream(
                    "GET",
                    pinned,
                    headers={**_HEADERS, "Host": url.host},
                    extensions={"sni_hostname": url.host},
                ) as response:
                    return await _answer(response)
            except httpx.ConnectError:
                # Not reached at this address (TLS included): the next.
                continue
            except httpx.TimeoutException:
                return NotAClient.TIMEOUT
            except httpx.HTTPError:
                return NotAClient.UNREACHABLE
    return NotAClient.UNREACHABLE


async def _resolve(host: str) -> list[str] | NotAClient:
    """Every address of `host`, once -- all public, or a word."""
    loop = asyncio.get_running_loop()
    try:
        found = await loop.getaddrinfo(host, DIAL_PORT, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError):
        # socket.gaierror is an OSError.
        return NotAClient.UNRESOLVED
    addresses = list(dict.fromkeys(str(entry[4][0]) for entry in found))
    if not addresses:
        return NotAClient.UNRESOLVED
    if not all(address_allowed(address) for address in addresses):
        return NotAClient.INTERNAL_ADDRESS
    return addresses


async def _answer(response: httpx.Response) -> dict[str, Any] | NotAClient:
    status = response.status_code
    if 300 <= status < 400:
        return NotAClient.REDIRECT
    if status != 200:
        return NotAClient.STATUS
    coding = response.headers.get("content-encoding", "").strip().lower()
    if coding not in ("", "identity"):
        return NotAClient.ENCODING
    raw = bytearray()
    async for chunk in response.aiter_raw():
        raw += chunk
        if len(raw) > BODY_MAX_BYTES:
            return NotAClient.TOO_LARGE
    try:
        document = json.loads(raw)
    except (ValueError, RecursionError):
        # RecursionError: valid JSON nested deeper than json reads.
        return NotAClient.NOT_JSON
    if not isinstance(document, dict):
        return NotAClient.NOT_OBJECT
    return document


def read_document(client_id: str, document: dict[str, Any]) -> Client | NotAClient:
    """A fetched document, checked against its address -- or why not."""
    if document.get("client_id") != client_id:
        return NotAClient.CLIENT_ID
    uris = document.get("redirect_uris")
    if (
        not isinstance(uris, list) or not uris
        or not all(isinstance(uri, str) and _redirect_form(uri) for uri in uris)
    ):
        return NotAClient.REDIRECT_URIS
    name = document.get("client_name")
    if "client_name" in document and not (isinstance(name, str) and _shown(name)):
        return NotAClient.CLIENT_NAME
    logo = document.get("logo_uri")
    if "logo_uri" in document and not (
        isinstance(logo, str) and len(logo) <= CLIENT_ID_MAX
        and _address(logo, loopback_http=False) is not None
    ):
        return NotAClient.LOGO_URI
    return Client(
        client_id=client_id,
        redirect_uris=tuple(uris),
        client_name=name,
        logo_uri=logo,
    )


# What a name never holds (the header): controls, format characters --
# the marks, embeddings and isolates of bidi, the zero-width ones, the
# BOM, the tags --, surrogates, line and paragraph separators.
_NOT_SHOWN = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})


def _shown(name: str) -> bool:
    """Whether `name` is a client's name to show (the header)."""
    return 0 < len(name) <= CLIENT_NAME_MAX and not any(
        unicodedata.category(character) in _NOT_SHOWN for character in name
    )


def redirect_uri_allowed(client: Client, requested: str) -> bool:
    """Whether `requested` is one of the client's redirect_uris: the same
    string -- or, for a loopback one (RFC 8252 section 7.3), the same but
    its port."""
    if requested in client.redirect_uris:
        return True
    asked = _loopback_key(requested)
    if asked is None:
        return False
    return any(_loopback_key(uri) == asked for uri in client.redirect_uris)


def _address(uri: str, *, loopback_http: bool) -> SplitResult | None:
    """The parts of a redirect or logo address -- RFC 3986's characters,
    then an https address with a query lawful (http on a loopback host
    too, when `loopback_http`) -- or None."""
    if not _CHARACTERS.fullmatch(uri):
        return None
    found = https_address(uri, query=True, loopback_http=loopback_http)
    return None if isinstance(found, AddressFlaw) else found


def _redirect_form(uri: str) -> bool:
    """https anywhere, or http on a loopback host with any port."""
    return _address(uri, loopback_http=True) is not None


def _loopback_key(uri: str) -> tuple[str | None, str, str] | None:
    """A loopback redirect_uri without its port: host, path, query."""
    parts = _address(uri, loopback_http=True)
    if parts is None or parts.scheme != "http":
        return None
    return parts.hostname, parts.path, parts.query
