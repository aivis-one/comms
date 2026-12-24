# =============================================================================
# COMMS Service -- what a finding of the profile says, and its price (TX-3)
# =============================================================================
#
# YAML hands one text, or one key, to every place an alias names it: a
# file of a megabyte may name it tens of thousands of times. Checked at each
# place, that is minutes of a start for one text. So a check is asked of a
# text ONCE in a load (one_load), and its answer stands for every place the
# text is in; the finding itself is made at each place, so a piece is left
# out of every one of them.
#
# THE MEMORY'S KEY IS THE CHECK AND EVERYTHING GIVEN TO IT. A check asked
# through `complaint` reads its arguments and the constants of the code,
# nothing else: what its answer hangs on -- the kind of the text, the names
# it may carry -- is another function or another argument, never a thing the
# caller knows and does not say. Two places with two rules ask two checks of
# one text, and each answers.
# =============================================================================

from collections.abc import Callable, Hashable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from app.core.sanitize import cut_text

# The longest line of a finding, and the longest a key of a sheet stands in
# one (TX-2): a key is the brand's, of any length, and is named in every
# finding under it.
SAID_LINE_MAX = 1000
_SAID_KEY_MAX = 80

# The answers of the load going on, or None outside one: they hold the
# brand's texts, so they go with the load, never with the process.
_ANSWERS: ContextVar[dict[Hashable, str | None] | None] = ContextVar(
    "profile_answers", default=None,
)


@contextmanager
def one_load() -> Iterator[None]:
    """One load of a profile: a check asked again of the same is answered
    from memory. A load inside a load is the same one."""
    if _ANSWERS.get() is not None:
        yield
        return
    token = _ANSWERS.set({})
    try:
        yield
    finally:
        _ANSWERS.reset(token)


def complaint(
    check: Callable[..., str | None], *given: str | frozenset[str] | None,
) -> str | None:
    """What `check` says of what it is given, or None -- at most a line
    long: an answer may quote the text, and goes into a finding at every
    place the text is in."""
    answers = _ANSWERS.get()
    asked = (check, given)
    if answers is not None and asked in answers:
        return answers[asked]
    said = check(*given)
    if said is not None:
        said = cut_text(said, SAID_LINE_MAX)
    if answers is not None:
        answers[asked] = said
    return said


def cut_key(key: object) -> str:
    """A key of a sheet as a finding names it."""
    # A key that is no string is short, and 1 is True to a memory.
    return complaint(_said_key, key) or "" if isinstance(key, str) else _said_key(key)


def cut_key_repr(key: object) -> str:
    """A key of a sheet as a finding quotes it, its repr."""
    if isinstance(key, str):
        return complaint(_said_key_repr, key) or ""
    return _said_key_repr(key)


def _said_key(key: object) -> str:
    return cut_text(str(key), _SAID_KEY_MAX)


def _said_key_repr(key: object) -> str:
    return cut_text(repr(key), _SAID_KEY_MAX)
