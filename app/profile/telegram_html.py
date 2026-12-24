# =============================================================================
# COMMS Service -- the Telegram HTML a template may carry (TPL-2)
# =============================================================================
#
# The telegram text goes out with ParseMode.HTML, and Telegram refuses the
# whole message ("can't parse entities") when the markup does not parse --
# on EVERY letter of the type, since the markup is the template's: the
# values, the placeholders and the stored text are escaped
# (app/engine/formatters.py). So the profile is refused at load instead.
#
# THE RULES ARE TELEGRAM'S PARSER, ported: the Bot API turns parse_mode
# "html" into td_api::parseTextEntities (tdlib/telegram-bot-api,
# telegram-bot-api/Client.cpp), which TDLib answers with parse_html
# (td/telegram/SynchronousRequests.cpp -> td/telegram/MessageEntity.cpp
# parse_html, read at tdlib/td@4c6377a). Its SYNTAX refusals only:
#   - a start tag not closed by ">" before the end;
#   - a tag other than a b strong i em s strike del u ins tg-spoiler
#     tg-emoji tg-time span pre code blockquote;
#   - an empty attribute name; a bare attribute value (a name token:
#     letters, digits, "." and "-") not followed by a space or ">";
#   - <span> without class="tg-spoiler";
#   - an end tag with nothing open, not closed by ">", or naming another
#     tag than the one open ("</>" closes whatever is open);
#   - a tag still open at the end.
# A raw "<" always begins a tag -- "a < b" is refused. An unknown "&...;"
# is text, not an error. NOT ported -- refusals that depend on an
# attribute's VALUE: a tg-emoji id that is not a positive integer, a
# tg-time format, a link Telegram will not take. A template field stands
# as "1" when the text is checked (a valid id, a valid name token), so a
# field there is never refused for its value; a literal one is left to the
# send, where "can't parse entities" stays a refusal of the one letter.
# =============================================================================

import re
import string
from html import unescape

from app.core.profile_contract import names, number, profile_def

# The tags Telegram supports: the profile contract's (deploy/contract/
# profile.schema.json $defs/channelSheet x-telegramTags, CT-3).
TELEGRAM_HTML_TAGS = frozenset(names(profile_def("channelSheet"), "x-telegramTags"))

# THE TELEGRAM LETTER'S LIMITS, and the one count of a letter (CH-1), for
# the two places that hold them: the send, on the letter as rendered
# (app/engine/formatters.py _telegram_text_refusal), and the load, on the
# templates (never_fits, TX-2; always_empty, TX-3). Here, not beside the
# send: the loader runs with no settings (`comms validate`).
#
# KNOWN CEILING -- the limits are Telegram's, copied.
#   1. Mechanics: TELEGRAM_MAX_TEXT_CHARS is the server option
#      message_text_length_max (TDLib OptionManager.cpp, default 4096)
#      and TELEGRAM_MAX_TEXT_BYTES the Bot API's 1 << 15 (Client.cpp
#      get_formatted_text). If Telegram raises either, comms refuses
#      letters Telegram would now take; if it lowers either, the letters
#      between go to Telegram and come back refused -- its answers
#      (app/engine/formatters.py _PERMANENT_ERRORS) make that a
#      message_rejected on the first attempt.
#   2. Status: acknowledged by design.
#   3. Task: none -- the Bot API does not report the option to a bot.
#   4. Unfreeze trigger: a Telegram delivery refused here while the same
#      text goes through the Bot API by hand, or a "message is too long"
#      answer for a letter this check let through by more than the
#      lower-bound gap described in telegram_text_length.
#   5. Agreed fix: the new numbers in deploy/contract/profile.schema.json
#      ($defs/channelSheet).
#   6. Rejected: refusing at profile load a telegram type whose
#      max_body_chars is above the limit (the template adds text, so it
#      proves nothing, and every profile without max_body_chars -- 5000
#      by default -- would refuse the start); splitting a long letter
#      into several messages (how a text is cut is the product's call).
TELEGRAM_MAX_TEXT_CHARS: int = number(
    profile_def("channelSheet"), "x-telegramMaxChars",
)
# The text of a message with a file (TI-5): TDLib's message_caption_length_max.
TELEGRAM_MAX_CAPTION_CHARS: int = number(
    profile_def("channelSheet"), "x-telegramMaxCaptionChars",
)
TELEGRAM_MAX_TEXT_BYTES: int = number(
    profile_def("channelSheet"), "x-telegramMaxUtf8Bytes",
)
# A tag of the HTML parse mode; a quoted attribute may hold ">".
_TAG_RE = re.compile(r"<(?:[^>\"']|\"[^\"]*\"|'[^']*')*>")
# What TDLib deletes from a text (tdutils misc.cpp clean_input_string):
# \r, U+2028..U+202E, and the combining U+0333, U+033F, U+030A ...
_DROPPED_RE = re.compile("[\r\u2028-\u202e\u0333\u033f\u030a]")
# ... and the control characters it turns into a space (\n stays).
_CONTROL_RE = re.compile("[\x00-\x09\x0b\x0c\x0e-\x1f]")


def telegram_read_text(text: str) -> str:
    """The text as Telegram is left with once the markup is read and the
    text cleaned -- before trimming: tags out, entities in (unescape
    reads every entity Telegram reads, and more), the dropped characters
    out, the control characters a space."""
    read = unescape(_TAG_RE.sub("", text))
    return _CONTROL_RE.sub(" ", _DROPPED_RE.sub("", read))


def telegram_is_empty(text: str) -> bool:
    """Nothing but spaces and newlines once read -- what Telegram trims,
    and then finds nothing."""
    return not telegram_read_text(text).strip(" \n")


def telegram_text_length(text: str) -> int:
    """A LOWER BOUND of the characters Telegram counts for `text` (code
    points, TDLib utf8_length -- not UTF-16): every step can only make
    it shorter than Telegram's count -- str.strip trims a superset of
    the spaces and newlines Telegram trims, and an entity Telegram does
    not know stays longer there. So a count above the limit is certain,
    and a letter refused for it is one Telegram refuses too; the gap
    goes to Telegram and its own answer (_PERMANENT_ERRORS)."""
    return len(telegram_read_text(text).strip())


# Where a variable stands in a template being counted, and an entity it
# may complete: `&{x};` is one character when x is "amp", so all that may
# belong to the entity counts as one.
_FIELD = "\x00"
_MAYBE_ENTITY_RE = re.compile(rf"&[^\t\n\f <&;]*{_FIELD}[^\t\n\f <&;]*;?")


def _marked(templates: tuple[str, ...]) -> str:
    """The templates joined as the send joins them, _FIELD where each
    variable stands."""
    return "\n\n".join(
        "".join(
            literal.replace(_FIELD, " ") + ("" if name is None else _FIELD)
            for literal, name, _, _ in string.Formatter().parse(template)
        )
        for template in templates
    )


def always_empty(title: str, body: str) -> str | None:
    """Why Telegram refuses EVERY letter with this title and body, or None:
    nothing is left of them once the markup is read (TX-3) -- no word and
    no variable outside the tags; a variable in an address prints nothing.
    A field alone is not judged: the other comes with the request."""
    seen = _TAG_RE.sub("", _marked((title, body)))
    if _FIELD in seen or not telegram_is_empty(seen):
        return None
    return (
        "Telegram would refuse every letter -- the text is empty once its "
        "markup is read"
    )


def never_fits(*templates: str) -> str | None:
    """Why Telegram refuses EVERY letter with these templates -- a title,
    a body, or both, joined as the send joins them --, or None: their own
    text alone, each variable empty, is over a limit, and no value makes
    it shorter. A length that hangs on a variable is the send's to judge.

    KNOWN CEILING: two texts nobody writes are counted a little longer
    than they may be sent -- a tag opened in the title and closed by the
    body's own ">", a variable cut by a precision in the middle of its
    escaped character (`{x:.1}amp;`). Fix it when a brand has one; until
    then the count stays the send's, one for both."""
    marked = _marked(templates)
    size = len(marked.replace(_FIELD, "").encode("utf-8"))
    if size > TELEGRAM_MAX_TEXT_BYTES:
        return (
            f"Telegram would refuse every letter -- the text is {size} bytes "
            f"before any variable, the limit is {TELEGRAM_MAX_TEXT_BYTES}"
        )
    # The tags first: a variable of an address (`?a=1&{x}`) is no entity
    # of the text.
    read = _MAYBE_ENTITY_RE.sub("x", _TAG_RE.sub("", marked))
    length = telegram_text_length(read.replace(_FIELD, ""))
    if length > TELEGRAM_MAX_TEXT_CHARS:
        return (
            f"Telegram would refuse every letter -- the text is at least "
            f"{length} characters once its markup is read, before any "
            f"variable, the limit is {TELEGRAM_MAX_TEXT_CHARS}"
        )
    return None


# TDLib's is_space (tdutils/td/utils/misc.h); the end of the text is its
# terminating NUL, which is_space counts too.
_SPACE = frozenset(" \t\r\n\0\v")


def _is_alnum(char: str) -> bool:
    """TDLib's is_alnum: ASCII letters and digits only."""
    return char.isascii() and char.isalnum()


def telegram_html_problem(text: str) -> str | None:
    """Why Telegram's HTML parser refuses `text`, in its own words but for
    the offset, or None."""
    # The text with its terminating NUL, as the parser reads it.
    t = text + "\0"
    n = len(text)
    open_tags: list[str] = []
    i = 0
    while i < n:
        if t[i] != "<":
            i += 1
            continue
        i += 1
        if t[i] != "/":
            problem, i = _start_tag(t, i, open_tags)
        else:
            problem, i = _end_tag(t, i, open_tags)
        if problem is not None:
            return problem
    if open_tags:
        return f'no end tag for the start tag "{open_tags[-1]}"'
    return None


def _start_tag(t: str, i: int, open_tags: list[str]) -> tuple[str | None, int]:
    begin = i
    while t[i] not in _SPACE and t[i] != ">":
        i += 1
    if t[i] == "\0":
        return "a start tag is not closed", i
    tag = t[begin:i].lower()
    if tag not in TELEGRAM_HTML_TAGS:
        return f'the start tag "{tag}" is not one Telegram supports', i
    argument = ""
    while t[i] != ">":
        while t[i] != "\0" and t[i] in _SPACE:
            i += 1
        if t[i] == ">":
            break
        name_begin = i
        while t[i] not in _SPACE and t[i] not in "=>/\"'":
            i += 1
        attribute = t[name_begin:i]
        if not attribute:
            return f'an empty attribute name in the tag "{tag}"', i
        while t[i] != "\0" and t[i] in _SPACE:
            i += 1
        if t[i] != "=":
            if t[i] == "\0":
                return f'the start tag "{tag}" is not closed', i
            continue
        i += 1
        while t[i] != "\0" and t[i] in _SPACE:
            i += 1
        if t[i] == "\0":
            return f'the start tag "{tag}" is not closed', i
        if t[i] not in "'\"":
            value_begin = i
            while _is_alnum(t[i]) or t[i] in ".-":
                i += 1
            value = t[value_begin:i].lower()
            if t[i] not in _SPACE and t[i] != ">":
                return (
                    f'an unquoted value in the tag "{tag}" ends in a '
                    f"character a name token does not take", i
                )
        else:
            quote = t[i]
            i += 1
            value_begin = i
            while t[i] != quote and t[i] != "\0":
                i += 1
            value = t[value_begin:i]
            if t[i] == quote:
                i += 1
        if t[i] == "\0":
            return "a start tag is not closed", i
        if tag == "span" and attribute == "class" and value.startswith("tg-"):
            argument = value[3:]
    if tag == "span" and argument != "spoiler":
        return 'the tag "span" must have class "tg-spoiler"', i
    open_tags.append(tag)
    return None, i + 1


def _end_tag(t: str, i: int, open_tags: list[str]) -> tuple[str | None, int]:
    if not open_tags:
        return "an end tag closes no open tag", i
    begin = i + 1
    while t[i] not in _SPACE and t[i] != ">":
        i += 1
    end = t[begin:i].lower()
    while t[i] in _SPACE and t[i] != "\0":
        i += 1
    if t[i] != ">":
        return "an end tag is not closed", i
    if end and end != open_tags[-1]:
        return f'the end tag "{end}" closes the start tag "{open_tags[-1]}"', i
    open_tags.pop()
    return None, i + 1
