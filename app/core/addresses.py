# =============================================================================
# COMMS Service -- an https address: the one rule
# =============================================================================
#
# Every https address comms is given -- a seam of the instance, a set's
# endpoint, the bot's link, the product's return address of a sign-in,
# Telegram's photo of a person, an AI client's document and the
# addresses inside it -- is read by https_address and by nothing else.
#
# ALWAYS (R-4): visible ASCII alone -- no space, no control character,
# nothing beyond ASCII (a host beyond it is written in punycode); none of
# \ " < > (inside an attribute of HTML the quote and the angle brackets
# end it; the backslash is a path to one client and a host's end to
# another); the address parsed, its host and its port read, under `try`
# -- a port, if any, of 1-65535; the scheme https; a host; no user or
# password; no fragment.
#
# BY THE PLACE -- what it allows beyond that, by its parameters:
#   query          a query (`?`) is lawful: the return address of a
#                  sign-in, a client's redirect_uris and logo, a photo;
#   root           False: the path must be more than "" or "/" (a
#                  client's document);
#   segments       exactly this many path segments, none empty, no
#                  trailing slash (the bot's link: one, its username);
#   loopback_http  http too, on a loopback host with any port (RFC 8252
#                  section 7.3: a client's redirect_uris).
#
# THE ANSWER is the address's parts, or the word of the first rule it
# breaks (AddressFlaw) -- never an exception, and never the value: each
# word's text (AddressFlaw.rule) is a constant. A place answers in its
# own words from the word: a refusal of the start naming the key, a 422
# naming the field, a client's NotAClient, a photo left out.
#
# A HOST NAME (is_host_name) -- a host given alone, no scheme, port or
# path: labels by RFC 1123 -- lower-case letters, digits and hyphens, 1 to
# 63, no hyphen at either end, none empty -- joined by dots, at most 253
# characters, no trailing dot; two labels or more, the last not of digits
# alone (a number is no name). By the place: `one_label` takes one word
# too (an alias of compose), `ipv4` an IPv4 address (four decimal octets
# of 0-255, no leading zero).
#
# THE KEY OF A CLIENT'S ADDRESS (client_address_key) -- an IP address, the
# one key every limit by a client's address counts under: the sign-in by a
# code's (app/login/codes.py, keyed further with the pepper) and the
# door's (app/oauth/limits.py). An IPv4 address itself; an IPv6 address its
# /64 -- one client holds a whole /64, and by its full address it had 2**64
# keys, so a limit never held (R-1; review 4.2); an IPv4-mapped IPv6
# address as the IPv4 it maps. One written form each: `2001:DB8::1` and
# `2001:db8:0::2` are one key. A value that is no address is one key of
# its own.
#
# Imports nothing of comms: app/core/channels.py, below app/core/modules.py,
# uses it too.
# =============================================================================

import ipaddress
import re
from enum import StrEnum
from urllib.parse import SplitResult, urlsplit

# The characters of an address: the visible ASCII.
_VISIBLE_ASCII = re.compile(r"[\x21-\x7e]+")
# Of them, the ones a link breaks on (the header).
_BREAKS_A_LINK = frozenset('\\"<>')
# The hosts of a loopback address (RFC 8252 section 7.3).
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


class AddressFlaw(StrEnum):
    """The first rule an address breaks. The word, never the value."""

    SPACE = "space"
    CHARACTERS = "characters"
    BREAKS_A_LINK = "breaks_a_link"
    NOT_AN_ADDRESS = "not_an_address"
    PORT = "port"
    SCHEME = "scheme"
    HOST = "host"
    USERINFO = "userinfo"
    QUERY = "query"
    FRAGMENT = "fragment"
    PATH = "path"
    SEGMENTS = "segments"

    @property
    def rule(self) -> str:
        """The rule broken, in words: a constant of the word."""
        return _RULES[self]


_RULES: dict[AddressFlaw, str] = {
    AddressFlaw.SPACE: "must have no space or line break",
    AddressFlaw.CHARACTERS: "must be of visible ASCII characters alone",
    AddressFlaw.BREAKS_A_LINK: 'must carry none of \\ " < >',
    AddressFlaw.NOT_AN_ADDRESS: "is not an address",
    AddressFlaw.PORT: "must name a port of 1-65535",
    AddressFlaw.SCHEME: "must use the scheme https",
    AddressFlaw.HOST: "must name a host",
    AddressFlaw.USERINFO: "must carry no user or password",
    AddressFlaw.QUERY: "must carry no query",
    AddressFlaw.FRAGMENT: "must carry no fragment",
    AddressFlaw.PATH: "must have a path beyond /",
    AddressFlaw.SEGMENTS: (
        "must have its number of path segments, none empty, no trailing slash"
    ),
}


def https_address(
    value: str,
    *,
    query: bool = False,
    root: bool = True,
    segments: int | None = None,
    loopback_http: bool = False,
) -> SplitResult | AddressFlaw:
    """`value` as an https address of its place -- its parts -- or the
    word of the first rule it breaks (the header). Raises nothing."""
    if any(character.isspace() for character in value):
        return AddressFlaw.SPACE
    if not _VISIBLE_ASCII.fullmatch(value):
        return AddressFlaw.CHARACTERS
    if any(character in _BREAKS_A_LINK for character in value):
        return AddressFlaw.BREAKS_A_LINK
    try:
        parts = urlsplit(value)
        host = parts.hostname
        port = parts.port
    except ValueError:
        return AddressFlaw.NOT_AN_ADDRESS
    if port == 0:
        return AddressFlaw.PORT
    loopback = loopback_http and parts.scheme == "http" and host in _LOOPBACK_HOSTS
    if parts.scheme != "https" and not loopback:
        return AddressFlaw.SCHEME
    if not host:
        return AddressFlaw.HOST
    if parts.username is not None or parts.password is not None:
        return AddressFlaw.USERINFO
    if not query and "?" in value:
        return AddressFlaw.QUERY
    if "#" in value:
        return AddressFlaw.FRAGMENT
    if not root and parts.path in ("", "/"):
        return AddressFlaw.PATH
    if segments is not None:
        pieces = parts.path.split("/")[1:]
        if len(pieces) != segments or not all(pieces):
            return AddressFlaw.SEGMENTS
    return parts


# A label of a host name (the header).
_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_HOST_NAME_MAX = 253


def is_host_name(value: str, *, one_label: bool = False, ipv4: bool = False) -> bool:
    """Whether `value` is a host name of its place (the header)."""
    if ipv4:
        try:
            ipaddress.IPv4Address(value)
        except ValueError:
            pass
        else:
            return True
    labels = value.split(".")
    return (
        len(value) <= _HOST_NAME_MAX
        and (one_label or len(labels) >= 2)
        and all(_HOST_LABEL.fullmatch(label) for label in labels)
        and not labels[-1].isdigit()
    )


# The key of every value that is no IP address (the header).
NO_ADDRESS_KEY = "-"


def client_address_key(host: str | None) -> str:
    """The key of a client's address for a limit (the header)."""
    try:
        address = ipaddress.ip_address(host or "")
    except ValueError:
        return NO_ADDRESS_KEY
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            return address.ipv4_mapped.compressed
        return ipaddress.ip_network(f"{address}/64", strict=False).compressed
    return address.compressed
