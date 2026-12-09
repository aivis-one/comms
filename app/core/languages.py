# =============================================================================
# app/core/languages.py -- the instance's languages: one rule (W4-1, M-4)
# =============================================================================
#
# LANGUAGES, as the passport names the instance's languages: codes joined
# by commas, no spaces, at least one, each once. Held at comms' start
# (app/core/config.py language_problems, beside DEFAULT_LANGUAGE) and by
# `comms validate --languages` (app/cli.py), which runs with no instance:
# this module reads no settings, so the check of the start and the CLI's
# is one, importable where the settings are not built.
#
# A CODE OF THE PRODUCT IS EXACT -- `ru`, never `ru-RU` or `RU`: the form
# is LANGUAGE_CODE, the passport's (its pattern the event contract's).
# Read here, and nowhere else:
#   language_list         the codes of a list in the form of LANGUAGES --
#                         every reader of the instance's languages takes
#                         them from it (Settings.language_codes);
#   is_instance_language  whether a code is one of them -- exactly: the
#                         language of the sign-in's letter and of a
#                         letter to an address, a recipient's language
#                         when a text is chosen, the page of the AI
#                         clients' door (its browser's tag read by the
#                         primary subtag first, app/oauth/page.py);
#   chain                 the languages a text is looked up in: the one
#                         asked, then the default -- a language not of
#                         the instance is asked as no language at all
#                         (app/engine/template_engine.py), and a text
#                         none of them has is the request's own.
# =============================================================================

import re
from collections.abc import Sequence

from app.core.contract import prop

# A language as the passport names it (protocol 5.2.2): the primary
# subtag alone, lower case -- `en`, `uk`, `haw`; never a region. The form
# is written once, as the `locale` of a recipient's snapshot in the event
# contract (deploy/contract/events.schema.json): a recipient's language
# is a language of this form, so the two are one rule. Read with
# fullmatch.
LANGUAGE_CODE = re.compile(prop("user_upserted", "locale")["pattern"])


def language_list(value: str) -> tuple[str, ...]:
    """The codes of a list in the form of LANGUAGES, as written and in
    its order -- `en,ru` -> (en, ru); nothing for an empty value. Its
    form is languages_problems' to hold."""
    return tuple(value.split(",")) if value else ()


def is_instance_language(code: object, languages: Sequence[str]) -> bool:
    """Whether `code` is one of `languages` -- byte for byte: `ru-RU` and
    `RU` are no `ru`."""
    return isinstance(code, str) and code in languages


def chain(code: str | None, default: str) -> tuple[str, ...]:
    """The languages a text is looked up in, in order: `code`, then
    `default`; `default` alone when `code` is None or is it."""
    if code is None or code == default:
        return (default,)
    return (code, default)


def languages_problems(languages: str) -> list[str]:
    """What is wrong with a list of languages in the form of LANGUAGES,
    each problem naming the variable: not set, a code that is no language
    code, a code named twice. Empty when the list is good."""
    problems: list[str] = []
    codes = language_list(languages)
    if not codes:
        problems.append(
            "LANGUAGES is not set: the instance's languages, codes joined "
            "by commas (`en,ru`), from the passport."
        )
    bad = sorted({code for code in codes if not LANGUAGE_CODE.fullmatch(code)})
    if bad:
        problems.append(
            f"LANGUAGES={languages!r}: {', '.join(repr(code) for code in bad)} "
            f"is not a language code -- two or three lower-case letters, no "
            f"region, no spaces, joined by commas."
        )
    twice = sorted({code for code in codes if codes.count(code) > 1})
    if twice:
        problems.append(
            f"LANGUAGES={languages!r}: {', '.join(twice)} is named twice."
        )
    return problems
