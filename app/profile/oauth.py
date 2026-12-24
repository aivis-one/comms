# =============================================================================
# COMMS Service -- the door of the AI clients in a profile and its texts (O-2)
# =============================================================================
#
# The form of 4.6, sections 4 and 5. What the PRODUCT declares of the door,
# and what comms checks of it -- never what a right opens: that is the
# product's, in its own tools.
#
# THE RIGHTS AND THE ROLES -- the section `oauth` of types.yaml, beside
# `version` and `types` (schema version 2; optional):
#
#     oauth:
#       scopes: [read, diary:write, bookings:write]   # the rights of its MCP
#       roles:                                        # role -> what it may give
#         user: [read, diary:write, bookings:write]
#
# A closed record: `scopes` a list of names, at least one, each once;
# `roles` a mapping, at least one role, each a list of names of declared
# rights, at least one, each once. A name of a right or a role is is_name's --
# lower-case letters, digits and _ . : - , at most 64 (velo has
# diary:write). A right no role gives is lawful. Whether the instance has
# the door is the option `oauth`: the start refuses the section with the
# option off and the option without the section (app/profile/loader.py
# install_profile_from_settings); `comms validate` knows no instance.
#
# THE TEXTS OF THE PAGE -- the section `oauth:` of a sheet ({locale}.yaml of
# the set of texts, or of the profile's templates/), as `email_frame:`: no
# type takes the name. A closed set: every key of PAGE_TEXTS, and `scopes`
# -- right -> the text of what it opens. A text is a string with words in
# it; the texts of the page may name {client} -- the name of the AI client,
# from its document -- with no format; the text of a right names nothing.
# The texts are text: comms escapes them when it draws the page
# (app/oauth/page.py, O-6). The page is in the person's language, so with the option on
# every key and the text of every right the profile declares are in every
# language of LANGUAGES (oauth_texts_problems) -- comms has no texts of its
# own to fall back on. A set of texts may lack one all the same (TX-1);
# without those of the consent in the default language the door shows no
# page (consent_texts_missing): the person would be asked by the names of
# the texts, not by their words.
#
# THE FRAME OF THE PAGE -- oauth_page.html beside the sheets, optional: HTML
# by the rule of the frame of a letter (app/profile/email_html.py
# email_html_problem: it parses, balances, carries no <script>, <iframe>
# or <form>, its addresses https: or mailto:, at most 100000 bytes), with
# exactly one {content} -- where comms puts the page -- and besides it
# only {title} and {lang}, with no format. None -- comms draws a plain page.
# =============================================================================

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeGuard

from app.core.constants import MAX_OAUTH_NAME_LEN
from app.core.contract import number, the
from app.core.profile_contract import names, profile_def
from app.profile.email_html import CONTENT, email_html_problem, placeholders
from app.profile.findings import complaint, cut_key, cut_key_repr

# The section's name: of types.yaml, of a sheet -- no type takes it.
# The section and its keys, the texts and the page: the profile
# contract's (deploy/contract/profile.schema.json $defs/oauthSection,
# oauthTexts, oauthPage; CT-3).
_SECTION = profile_def("oauthSection")
_TEXTS = profile_def("oauthTexts")
_PAGE = profile_def("oauthPage")
OAUTH_KEY = "oauth"
SCOPES, ROLES = tuple(_SECTION["properties"])
# The frame of the page, beside the sheets.
PAGE_FILE: str = _PAGE["x-fileName"]
# A name of a right or of a role -- in the profile, and of a role in a
# recipient's snapshot (O-3, app/transport/events.py): its characters
# and its length are the event contract's `roleName`
# (deploy/contract/events.schema.json) -- is_name.
_NAME = re.compile(the("roleName")["pattern"])
_MIN_NAME_LEN = number(the("roleName"), "minLength")


def is_name(value: object) -> TypeGuard[str]:
    """Whether `value` is a name of a right or a role: a string of
    _MIN_NAME_LEN..MAX_OAUTH_NAME_LEN characters of roleName's form."""
    return (
        isinstance(value, str)
        and _MIN_NAME_LEN <= len(value) <= MAX_OAUTH_NAME_LEN
        and _NAME.fullmatch(value) is not None
    )
# The texts of the page, each required with the option on, in every
# language: its title; signing in (Telegram, the code by a letter); the
# consent; the pages that give nothing.
PAGE_TEXTS: tuple[str, ...] = tuple(
    key for key in _TEXTS["properties"] if key != SCOPES
)
# What a text of the page may name: the AI client's name.
(CLIENT,) = names(_TEXTS, "x-placeholders")
# What the frame of the page names besides {content}.
PAGE_PLACEHOLDERS = frozenset(names(_PAGE, "x-placeholders"))


@dataclass(frozen=True)
class OAuthGrants:
    """The rights of the product's MCP and what each role may give."""

    scopes: tuple[str, ...]
    roles: Mapping[str, tuple[str, ...]]


@dataclass(frozen=True)
class OAuthTexts:
    """The texts of the page in one language: key -> text, right -> text."""

    page: Mapping[str, str] = field(default_factory=dict)
    scopes: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class OAuthDoor:
    """What the installed profile gives whoever draws the page and gives
    the tokens (app/profile/registry.py register_oauth): the rights and
    roles, the texts by language, the frame of the page or None."""

    grants: OAuthGrants
    texts: Mapping[str, OAuthTexts]
    page: str | None


def _names(value: Any, what: str) -> tuple[list[str], list[str]]:
    """A list of names: the good ones, and the problems of the rest."""
    if not isinstance(value, list) or not value:
        return [], [f"{what} must be a list of at least one name"]
    good: list[str] = []
    problems: list[str] = []
    for item in value:
        if not is_name(item):
            problems.append(
                f"{what}: {item!r} is no name -- lower-case letters, digits "
                f"and _ . : -, at most {MAX_OAUTH_NAME_LEN}"
            )
        elif item in good:
            problems.append(f"{what}: {item!r} is named twice")
        else:
            good.append(item)
    return good, problems


def grants_problems(section: Any) -> tuple[OAuthGrants | None, list[str]]:
    """The section `oauth` of types.yaml: the grants, or None, and every
    problem of it (the header) -- each names its place, `oauth.<...>`."""
    if not isinstance(section, dict):
        return None, [
            f"{OAUTH_KEY} must be a mapping {{{SCOPES}: [...], {ROLES}: "
            f"{{...}}}}, got {type(section).__name__}"
        ]
    problems = [
        f"{OAUTH_KEY}: unknown key {key!r}; expected only: {SCOPES}, {ROLES}"
        for key in section if key not in (SCOPES, ROLES)
    ]
    scopes, found = _names(section.get(SCOPES), f"{OAUTH_KEY}.{SCOPES}")
    problems += found
    roles: dict[str, tuple[str, ...]] = {}
    given = section.get(ROLES)
    if not isinstance(given, dict) or not given:
        problems.append(
            f"{OAUTH_KEY}.{ROLES} must map at least one role to the rights it "
            f"may give"
        )
        given = {}
    for role, rights in given.items():
        if not is_name(role):
            problems.append(
                f"{OAUTH_KEY}.{ROLES}: {role!r} is no name -- lower-case "
                f"letters, digits and _ . : -, at most {MAX_OAUTH_NAME_LEN}"
            )
            continue
        names, found = _names(rights, f"{OAUTH_KEY}.{ROLES}.{role}")
        problems += found
        problems += [
            f"{OAUTH_KEY}.{ROLES}.{role}: {name!r} is no right of "
            f"{OAUTH_KEY}.{SCOPES}"
            for name in names if name not in scopes
        ]
        roles[role] = tuple(names)
    if problems:
        return None, problems
    return OAuthGrants(scopes=tuple(scopes), roles=roles), []


def _text_problem(value: Any, names: frozenset[str]) -> str | None:
    """Why a text of the page is refused: not a string, or no such text
    (_words_problem) -- asked once in a load for one text and `names`."""
    if not isinstance(value, str):
        return f"must be a string, got {type(value).__name__}"
    return complaint(_words_problem, value, names)


def _words_problem(value: str, names: frozenset[str]) -> str | None:
    """No words, a brace that does not parse, a name the text may not
    take, a format."""
    if not value.strip():
        return "is blank"
    try:
        named = placeholders(value)
    except ValueError:
        return "has a brace that is no placeholder -- a literal brace is doubled"
    for name, spec, conversion in named:
        if name not in names:
            allowed = ", ".join(f"{{{n}}}" for n in sorted(names)) or "nothing"
            return f"names {{{name}}}: it may name {allowed}"
        if spec or conversion:
            return f"gives {{{name}}} a format: a text takes none"
    return None


def texts_problems(
    section: Any,
) -> tuple[OAuthTexts, list[tuple[tuple[Any, ...], str]]]:
    """The section `oauth:` of one sheet: its good texts, and every problem
    as (the keys that lead to its piece from the root of the sheet, the
    problem) -- the keys themselves, never joined: a key may hold a dot."""
    if not isinstance(section, dict):
        return OAuthTexts(), [(
            (OAUTH_KEY,),
            f"{OAUTH_KEY} must map the keys of the page to texts, got "
            f"{type(section).__name__}",
        )]
    problems: list[tuple[tuple[Any, ...], str]] = []
    page: dict[str, str] = {}
    scopes: dict[str, str] = {}
    for key, value in section.items():
        path = (OAUTH_KEY, key)
        where = f"{OAUTH_KEY}.{cut_key(key)}"
        if key == SCOPES:
            if not isinstance(value, dict):
                problems.append((path, f"{where} must map rights to texts"))
                continue
            for right, text in value.items():
                at = f"{where}.{cut_key(right)}"
                if not is_name(right):
                    problems.append((
                        (*path, right),
                        f"{at}: {cut_key_repr(right)} is no name of a right",
                    ))
                elif (problem := _text_problem(text, frozenset())) is not None:
                    problems.append(((*path, right), f"{at} {problem}"))
                else:
                    scopes[right] = text
        elif key not in PAGE_TEXTS:
            problems.append((
                path,
                f"{OAUTH_KEY}: unknown key {cut_key_repr(key)}; expected only: "
                f"{', '.join((*PAGE_TEXTS, SCOPES))}",
            ))
        elif (problem := _text_problem(value, frozenset({CLIENT}))) is not None:
            problems.append((path, f"{where} {problem}"))
        else:
            page[key] = value
    return OAuthTexts(page=page, scopes=scopes), problems


def page_problems(frame: str) -> list[str]:
    """Why the frame of the page is refused, each: its HTML (the rule of
    the frame of a letter, as a page's), its {content} -- exactly one --,
    a placeholder it may not name or with a format."""
    problem = email_html_problem(frame, kind="page")
    if problem is not None:
        return [problem]
    named = placeholders(frame)
    problems: list[str] = []
    contents = sum(1 for name, _spec, _conversion in named if name == CONTENT)
    if contents != 1:
        problems.append(
            f"holds {{{CONTENT}}} {contents} times -- exactly once: where "
            f"the page goes"
        )
    for name, spec, conversion in named:
        if name not in PAGE_PLACEHOLDERS:
            problems.append(
                f"names {{{name}}}: the frame of the page names only "
                f"{', '.join(sorted(PAGE_PLACEHOLDERS))}"
            )
        elif spec or conversion:
            problems.append(f"gives {{{name}}} a format: the frame takes none")
    return problems


def missing_texts(
    texts: Mapping[str, OAuthTexts],
    languages: Sequence[str],
    scopes: Sequence[str] | None,
) -> list[tuple[str, str]]:
    """What the texts of the page miss for `languages`: (language, key) of
    every key of the page and of the text of every right of `scopes` --
    the profile's -- that a language lacks. `scopes` None: no profile
    (`comms validate --texts`): the texts of the rights that any language
    has, in each; and texts with no section anywhere ask nothing -- a set
    may serve a product without the door."""
    if scopes is None and not texts:
        return []
    rights = sorted(
        set(scopes) if scopes is not None
        else {right for each in texts.values() for right in each.scopes}
    )
    missing: list[tuple[str, str]] = []
    for language in languages:
        given = texts.get(language, OAuthTexts())
        missing += [
            (language, key) for key in PAGE_TEXTS if key not in given.page
        ] + [
            (language, f"{SCOPES}.{right}")
            for right in rights if right not in given.scopes
        ]
    return missing


def oauth_texts_problems(
    texts: Mapping[str, OAuthTexts],
    languages: Sequence[str],
    scopes: Sequence[str] | None,
    label: str,
) -> list[str]:
    """What the texts of the page miss for `languages` (missing_texts),
    one problem per language and key. The one rule of the start and of
    `comms validate --languages`, for LANGUAGES."""
    return [
        f"{label}/{language}.yaml: {OAUTH_KEY}.{key} is missing -- the "
        f"page of the AI clients' door is in every language of LANGUAGES"
        for language, key in missing_texts(texts, languages, scopes)
    ]


# The texts without which a person cannot be asked: what the consent says,
# and its two buttons.
_CONSENT_TEXTS = ("consent_heading", "consent_allow", "consent_deny")


def consent_texts_missing(door: OAuthDoor, default: str) -> list[str]:
    """What the consent lacks in the language `default`: those texts and
    the text of every right that a role of the profile gives -- which of
    them a client will ask is not known before it asks; a right of no role
    is on no consent --, each by its name. The default alone
    is looked at: the chain of every page ends in it (app/core/languages.py
    chain), so a text it has every page has."""
    given = door.texts.get(default, OAuthTexts())
    rights = rights_of(door.grants.roles, door)
    return [
        f"{OAUTH_KEY}.{key}" for key in _CONSENT_TEXTS if key not in given.page
    ] + [
        f"{OAUTH_KEY}.{SCOPES}.{right}"
        for right in door.grants.scopes
        if right in rights and right not in given.scopes
    ]


def rights_of(roles: Iterable[str], door: OAuthDoor | None) -> frozenset[str]:
    """The rights a person may give (O-3, the form of 4.6 section 4): the
    union of the rights of their roles, by the door the profile declares.
    A role the door does not know gives nothing (it may be one the
    product has taken out of its profile: the person's roles are kept as
    sent, app/audience/sync.py); no door, nothing."""
    if door is None:
        return frozenset()
    return frozenset(
        right for role in roles for right in door.grants.roles.get(role, ())
    )
