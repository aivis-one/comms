# =============================================================================
# app/core/languages.py -- the form of a list of languages (W4-1, M-4)
# =============================================================================
#
# LANGUAGES, as the passport names the instance's languages: codes joined
# by commas, no spaces, at least one, each once. Held at comms' start
# (app/core/config.py language_problems, beside DEFAULT_LANGUAGE) and by
# `comms validate --languages` (app/cli.py), which runs with no instance:
# this module reads no settings, so the check of the start and the CLI's
# is one, importable where the settings are not built.
# =============================================================================

import re

LANGUAGE_CODE = re.compile(r"[a-z]{2,3}")
"""A language as the passport names it (protocol 5.2.2): the primary
subtag alone, lower case -- `en`, `uk`, `haw`; never a region."""


def languages_problems(languages: str) -> list[str]:
    """What is wrong with a list of languages in the form of LANGUAGES,
    each problem naming the variable: not set, a code that is no language
    code, a code named twice. Empty when the list is good."""
    problems: list[str] = []
    codes = languages.split(",") if languages else []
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
