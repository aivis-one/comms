# =============================================================================
# COMMS Service -- Module Specification (options that are not channels)
# =============================================================================
#
# An option of the instance (primer.yaml `options`) is a channel
# (app/core/channels.py) or a MODULE: a capability of comms that is not
# a way to send -- the sign-in through Telegram (`login`), the sign-in by
# a code sent by e-mail (`login_email`), the link "Open" of a letter
# (`email_open`), the door of the AI clients' sign-in (`oauth`, v4.6). Each
# module is an option of its own and implies or excludes no other; one may
# need another -- `oauth` needs at least one of the two sign-ins
# (modules_any), the way a module needs a channel. A module is switched
# like a channel and by nothing else:
#
#     flag `false`     -> the module is off on this deploy; its keys are
#                         NOT read and NOT checked, whatever they hold
#     flag `true`      -> every channel the module needs must be switched
#                         on, one of the modules it needs (if it names
#                         any) switched on, every key of the module set
#                         (not empty, not whitespace alone), and every key
#                         the module reads must pass the module's own rule
#                         (channel_key_checks: `login` holds the bot's id
#                         in TELEGRAM_BOT_TOKEN to what it sends Telegram);
#                         otherwise startup is REFUSED, naming the option
#                         and every such key -- never a key's value: keys
#                         carry secrets
#     any other value, or no flag at all
#                      -> startup is REFUSED, naming the flag: exactly
#                         `true` or `false` (FLAG_VALUES, the channels'
#                         rule)
#
#   On a box the machine renders the flag `false` for an option the
#   passport does not switch on, and writes its own literal of a
#   switched-off option into every key under `when:` of it (the machine
#   v0.1.8, pridem/stacks/options.py: flag(), off() and LITERAL). That
#   value is not known here and never compared: the keys of a
#   switched-off module are simply not read.
#
# A module is NOT a channel: it is not in CHANNEL_SPECS, has no
# DeliveryChannel, no formatter and no state in the channel map of the
# startup log or of /health.
#
# WHY A SEPARATE MODULE OF ITS OWN: it imports no settings, as
# app/core/channels.py does not -- the test suite switches every module
# off and blanks its keys BEFORE the settings object exists
# (tests/conftest.py). Its refusals are collected with every other
# problem of the start (app/core/config.py Settings._validate): one
# message, fixed in one pass.
# =============================================================================

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

from app.core.channels import FLAG_VALUES, channel_spec, telegram_bot_id_problem


@dataclass(frozen=True)
class ModuleSpec:
    """An option of the instance that is not a channel."""

    # The option's name, as primer.yaml `options` and `when:` spell it.
    name: str
    # The variable that switches it: exactly `true` or `false`.
    flag: str
    # The keys a switched-on module needs, every one set. Not read at all
    # when it is off.
    keys: tuple[str, ...]
    # The channels a switched-on module needs switched on.
    channels: tuple[str, ...]
    # Keys the module reads -- of its channels, or its own -- each with
    # the module's rule over it (the problem, or None). Judged only when
    # every channel of the module is on and the key set: an off channel,
    # or a missing key, is the channel's or the keys' rule to name.
    channel_key_checks: tuple[tuple[str, Callable[[str], str | None]], ...] = ()
    # Modules a switched-on module needs AT LEAST ONE of switched on
    # (`oauth`: a person signs in through `login` or `login_email`). Judged
    # only when no flag of them is true and every one is exactly true or
    # false: a flag that is neither is that module's own refusal, and
    # whether it is on is then not known.
    modules_any: tuple[str, ...] = ()


# The characters an address of the link may carry (R-4): the visible
# ASCII -- no control character, no space, nothing outside ASCII (a host
# beyond it is written in punycode).
_VISIBLE_ASCII = re.compile(r"[\x21-\x7e]+")
# Of them, the ones a link breaks on: inside an attribute of a letter's
# HTML (the quote, the angle brackets) or read as a path by one client and
# as a host's end by another (the backslash).
_BREAKS_A_LINK = frozenset('\\"<>')


def https_address_problem(value: str) -> str | None:
    """The rule of an https address comms is given: the scheme https, a
    host, no query, no fragment, no user or password; a path is lawful.
    Since R-4 also: visible ASCII alone, none of \\ " < >, a port -- if
    any -- readable and of 1-65535. A trailing slash is neither asked nor
    refused. The problem names the rule, never the value. A value of
    whitespace alone is the keys' rule to name. Held by EMAIL_OPEN_URL (H)
    and by the two seams of `oauth` (OAUTH_ISSUER, OAUTH_RESOURCE_URL)."""
    if not value.strip():
        return None
    if any(character.isspace() for character in value):
        return "must have no space or line break"
    if not _VISIBLE_ASCII.fullmatch(value):
        return "must be of visible ASCII characters alone"
    if any(character in _BREAKS_A_LINK for character in value):
        return 'must carry none of \\ " < >'
    try:
        parts = urlsplit(value)
        host = parts.hostname
        port = parts.port
    except ValueError:
        return "is not an address"
    if port == 0:
        return "must name a port of 1-65535"
    if parts.scheme != "https":
        return "must use the scheme https"
    if not host:
        return "must name a host"
    if parts.username is not None or parts.password is not None:
        return "must carry no user or password"
    if "?" in value:
        return "must carry no query"
    if "#" in value:
        return "must carry no fragment"
    return None


def email_open_url_problem(value: str) -> str | None:
    """The rule of EMAIL_OPEN_URL (H): the address of the product's app a
    letter's link opens under -- https_address_problem (no user or
    password: they would go out in every letter)."""
    return https_address_problem(value)


# A label of a host name: lower-case letters, digits and hyphens, 1-63,
# no hyphen at either end.
_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_HOST_NAME_MAX = 253
_HOST_NAME_FORM = (
    "lower-case letters, digits and hyphens in labels joined by dots; no "
    "space, scheme, path, port or address"
)


def _is_host_name(item: str) -> bool:
    """A DNS name of two labels or more, the last not of digits alone (an
    IPv4 address is no name), at most 253 characters, no trailing dot."""
    labels = item.split(".")
    return (
        len(item) <= _HOST_NAME_MAX
        and len(labels) >= 2
        and all(_HOST_LABEL.fullmatch(label) for label in labels)
        and not labels[-1].isdigit()
    )


def client_hosts_problem(value: str) -> str | None:
    """The rule of OAUTH_CLIENT_HOSTS (O-1): the hosts an AI client's
    document (its `client_id`) may live on, names joined by commas -- no
    space, no scheme, path or port, lower-case, each once (one form, as
    LANGUAGES). Every broken item is named by its place, never by its
    value. A value of whitespace alone is the keys' rule to name."""
    if not value.strip():
        return None
    empty: list[int] = []
    not_names: list[int] = []
    repeats: list[str] = []
    seen: dict[str, int] = {}
    for number, item in enumerate(value.split(","), start=1):
        if item == "":
            empty.append(number)
        elif not _is_host_name(item):
            not_names.append(number)
        elif item in seen:
            repeats.append(f"item {number} repeats item {seen[item]}")
        else:
            seen[item] = number
    found = [
        *([_items(empty, "is empty", "are empty")] if empty else []),
        *(
            [_items(not_names, "is not a host name", "are not host names")
             + f" ({_HOST_NAME_FORM})"]
            if not_names else []
        ),
        *repeats,
    ]
    return "; ".join(found) or None


def _items(numbers: list[int], one: str, many: str) -> str:
    """`item 2 <one>` / `items 2, 4 <many>`: the places of broken items,
    never their values."""
    if len(numbers) == 1:
        return f"item {numbers[0]} {one}"
    return f"items {', '.join(str(n) for n in numbers)} {many}"


MODULE_SPECS: tuple[ModuleSpec, ...] = (
    # The sign-in through Telegram: the OIDC client's secret, from
    # BotFather; the sign-in is Telegram's, so the channel is needed --
    # and the bot's id in its token is the client id (R-3).
    ModuleSpec(
        name="login",
        flag="LOGIN_ENABLED",
        keys=("TELEGRAM_LOGIN_CLIENT_SECRET",),
        channels=("telegram",),
        channel_key_checks=(("TELEGRAM_BOT_TOKEN", telegram_bot_id_problem),),
    ),
    # The sign-in by a code sent by e-mail: the code goes out by the
    # channel `email`, so the channel is needed. Its one key is the
    # pepper of the stored codes, minted by the machine -- held by the
    # rule of every key (set, not whitespace alone), never by a form of
    # its own: comms checks the form of no minted secret.
    ModuleSpec(
        name="login_email",
        flag="LOGIN_EMAIL_ENABLED",
        keys=("LOGIN_CODE_PEPPER",),
        channels=("email",),
    ),
    # The link "Open" of a letter (H): <EMAIL_OPEN_URL>/open/<value>, the
    # value of the job's action_data by the rule of Telegram's deep link.
    # Off -- no link, the address not read; on -- the address is needed
    # and held to its form (email_open_url_problem). An option of its
    # own, not an empty value: the machine refuses an empty value of a
    # key of an option that is on (the contract's form 4.4, part H).
    ModuleSpec(
        name="email_open",
        flag="EMAIL_OPEN_ENABLED",
        keys=("EMAIL_OPEN_URL",),
        channels=("email",),
        channel_key_checks=(("EMAIL_OPEN_URL", email_open_url_problem),),
    ),
    # The door of the AI clients (O-1, v4.6): a person signs an AI client
    # in on comms' own page, by one of the sign-ins -- so it needs one of
    # them on, and no channel of its own. Its keys: the hosts a client's
    # document may live on (a parameter of the instance) and the two seams
    # of the product -- comms' public address and the address of the
    # product's MCP. Off -- not read, whatever the machine wrote.
    ModuleSpec(
        name="oauth",
        flag="OAUTH_ENABLED",
        keys=("OAUTH_CLIENT_HOSTS", "OAUTH_ISSUER", "OAUTH_RESOURCE_URL"),
        channels=(),
        channel_key_checks=(
            ("OAUTH_CLIENT_HOSTS", client_hosts_problem),
            ("OAUTH_ISSUER", https_address_problem),
            ("OAUTH_RESOURCE_URL", https_address_problem),
        ),
        modules_any=("login", "login_email"),
    ),
)


def module_flag_keys() -> tuple[str, ...]:
    """Every module's flag, in declaration order."""
    return tuple(spec.flag for spec in MODULE_SPECS)


def module_env_keys() -> tuple[str, ...]:
    """Every key of every module, in declaration order."""
    return tuple(key for spec in MODULE_SPECS for key in spec.keys)


def _flag_problem(spec: ModuleSpec, value: str | None) -> str:
    """The refusal of a flag that is not exactly true or false."""
    expected = " or ".join(FLAG_VALUES)
    if value is None:
        return (
            f"{spec.flag} is not set: it switches option '{spec.name}' "
            f"on or off and must be exactly {expected}"
        )
    return (
        f"{spec.flag}={value!r} is not a switch: option '{spec.name}' "
        f"is on or off by exactly {expected}"
    )


def module_spec(name: str) -> ModuleSpec:
    """The module of the option `name`."""
    (spec,) = [spec for spec in MODULE_SPECS if spec.name == name]
    return spec


def _modules_any_problem(
    spec: ModuleSpec, values: Mapping[str, str | None],
) -> list[str]:
    """The line of a switched-on module none of whose needed modules is on
    (modules_any) -- only when every flag of them is exactly false: one
    that is neither true nor false is refused by the modules' rule naming
    it, and whether that module is on is then not known."""
    if not spec.modules_any:
        return []
    flags = [module_spec(name).flag for name in spec.modules_any]
    if any(values.get(flag) == "true" for flag in flags):
        return []
    if not all(values.get(flag) == "false" for flag in flags):
        return []
    names = ", ".join(f"'{name}'" for name in spec.modules_any)
    off = ", ".join(f"{flag}=false" for flag in flags)
    return [f"  needs one of the options {names}, all switched off ({off})"]


def module_problems(values: Mapping[str, str | None]) -> list[str]:
    """Apply the rule to one deploy's flags and keys.

    Args:
        values: Variable name -> configured value, the module flags and
            keys and the flags of the channels the modules need. A key
            that is missing or "" is not set; a flag that is missing (or
            None) is not set either -- and that is a refusal.

    Returns:
        One human-readable problem per broken module -- all of them. A
        key is named, its value never is.

    A channel flag that is not exactly true or false is refused by the
    channels' rule, naming it; whether the channel is on is then not
    known, so a module's need of it is not judged -- nor a module's need
    of another module whose flag is such (_modules_any_problem).
    """
    return [
        problem for spec in MODULE_SPECS for problem in _spec_problems(spec, values)
    ]


def module_problems_of(name: str, values: Mapping[str, str | None]) -> list[str]:
    """The rule of the module `name` alone, and of the flags of the modules
    it needs (modules_any) -- each exactly true or false -- but not of
    their keys or channels: the start of comms-auth (O-1b), which reads
    `oauth` and, of the sign-ins, only whether each is on. The rest of
    the instance is held by the start of the shared processes."""
    spec = module_spec(name)
    needed = [module_spec(other) for other in spec.modules_any]
    return [
        *(
            _flag_problem(other, values.get(other.flag))
            for other in needed
            if values.get(other.flag) not in FLAG_VALUES
        ),
        *_spec_problems(spec, values),
    ]


def _spec_problems(spec: ModuleSpec, values: Mapping[str, str | None]) -> list[str]:
    """The problem of one module -- none, or one: its flag's, or every line
    of what it needs and holds (module_problems)."""
    flag = values.get(spec.flag)
    if flag not in FLAG_VALUES:
        return [_flag_problem(spec, flag)]
    if flag == "false":
        # Switched off: nothing of the module is read.
        return []

    lines: list[str] = []
    channels_on = True
    for channel in spec.channels:
        channel_flag = channel_spec(channel).flag
        if values.get(channel_flag or "") != "true":
            channels_on = False
        if values.get(channel_flag or "") == "false":
            lines.append(
                f"  needs channel '{channel}', which is switched off "
                f"({channel_flag}=false)"
            )
    lines.extend(_modules_any_problem(spec, values))
    for key, check in spec.channel_key_checks if channels_on else ():
        value = values.get(key) or ""
        problem = check(value) if value else None
        if problem is not None:
            lines.append(f"  {key}: {problem}")
    missing = [key for key in spec.keys if (values.get(key) or "") == ""]
    if missing:
        lines.append(f"  missing: {', '.join(missing)}")
    lines.extend(
        f"  {key} consists only of whitespace"
        for key in spec.keys
        if key not in missing and (values.get(key) or "").strip() == ""
    )
    if not lines:
        return []
    needs = ", ".join(
        f"{channel_spec(channel).flag}=true" for channel in spec.channels
    )
    if spec.modules_any:
        either = ", ".join(
            f"{module_spec(name).flag}=true" for name in spec.modules_any
        )
        needs = " and ".join(part for part in (needs, f"one of {either}") if part)
    return ["\n".join([
        f"option '{spec.name}' is misconfigured:",
        *lines,
        f"  {spec.flag}=true: set {needs} and every key of "
        f"'{spec.name}' ({', '.join(spec.keys)}), or set "
        f"{spec.flag}=false if this deploy has no {spec.name}.",
    ])]
