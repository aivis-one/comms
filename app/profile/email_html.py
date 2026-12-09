# =============================================================================
# COMMS Service -- the HTML of a letter a profile may carry (M-1)
# =============================================================================
#
# The contract's form 4.5, parts A and B. A set of texts -- or a profile's
# templates/ -- may carry THE FRAME of a letter, the file email_frame.html
# beside the <locale>.yaml sheets; THE STRINGS of the frame, the section
# `email_frame:` of a sheet (name -> string with markup); and a field
# `html` in a sheet's `email`. All three are HTML, checked here once, at
# load -- the start and `comms validate` alike (app/profile/loader.py):
#   - it parses: no tag left unclosed at its end (a "<" never closed);
#   - its tags balance: every element is closed explicitly, the void ones
#     of HTML (br, img, hr, meta...) never -- strict on purpose: the end
#     tags HTML lets go unwritten (</p>, </li>, </td>) are written here,
#     so a mistake has one place to be named at;
#   - no <script>, <iframe> or <form>, in any case;
#   - every ADDRESS it holds is https: or mailto:, or has no scheme (a
#     path, an #anchor, a value a placeholder begins) -- any other scheme
#     (http:, javascript:, data:, tel:...) and "//host", whose scheme the
#     client would choose, are refused with their place. An address is
#     where a client reads one: the attributes of a link of any tag
#     (_URL_ATTRS), each candidate of srcset, url(...) and @import of the
#     CSS of a style attribute or a <style>, the url= of a meta refresh;
#     read after the parser has decoded its entities, its tabs, line
#     breaks and C0 controls taken out, in lower case -- as a browser
#     reads "&#106;ava&#9;script:". Text outside them is no address.
#     The fence of domains of the texts (app/profile/loader.py
#     _domain_literal) is not the HTML's: a brand's constant addresses
#     -- its site, its policy, its support -- are literal https: or
#     mailto:, the instance's own app {app_url} / {open_link} (the form
#     4.5, §4; the owner's decision 03.12);
#   - at most MAX_EMAIL_HTML_BYTES in UTF-8.
# Its placeholders are templates of the Python format, as every text of a
# profile: a literal brace -- a rule of CSS -- is doubled, {{ and }}. To
# check the markup each placeholder stands as "x" (as a value would).
# The FRAME holds exactly one {content} -- where the letter goes -- and
# beside it only {subject}, {open_link}, {button_text}, {app_url} and
# {frame_<name>} (a string of the frame, its name [a-z0-9_]+), with no
# format spec or conversion. No variable of the letter: the frame is the
# brand's, one for every letter. The letter is assembled in it by the
# send (M-2, app/engine/formatters.py EmailFormatter).
# =============================================================================

import re
import string
from html.parser import HTMLParser

from app.core.profile_contract import names, number, profile_def

# The frame's rules are the profile contract's (deploy/contract/
# profile.schema.json $defs/emailFrame, CT-3): its file, what it may
# name, the tags and the schemes of a letter, its bound.
_FRAME = profile_def("emailFrame")
# The file of the frame, beside the sheets; the section of its strings in
# a sheet -- no type takes either name.
FRAME_FILE: str = _FRAME["x-fileName"]
FRAME_KEY = "email_frame"
# The field of a sheet's email that holds HTML (M-1); its letter needs the
# frame.
HTML_FIELD = "html"
# Each HTML -- the frame, a string of it, a field -- at most this many
# bytes of UTF-8 (the form 4.5): a letter is no page. The number is the
# event contract's bound of a request's `content_html`
# (deploy/contract/events.schema.json), one for every HTML of a letter --
# the profile contract names it there (x-boundFrom).
MAX_EMAIL_HTML_BYTES = number(_FRAME, "x-maxUtf8Bytes")
# What the frame may name besides its strings, and where the letter goes.
CONTENT = "content"
FRAME_PLACEHOLDERS = frozenset(names(_FRAME, "x-placeholders"))
# A name of a string of the frame: the contract's form of a key of the
# section `email_frame` (its pattern, anchored there, fullmatched here).
_NAME_FORM = (
    profile_def("frameStrings")["propertyNames"]["pattern"]
    .removeprefix("^").removesuffix("$")
)
FRAME_STRING = re.compile(rf"frame_({_NAME_FORM})")
FRAME_NAME = re.compile(_NAME_FORM)
# Tags a letter never carries.
FORBIDDEN_TAGS = frozenset(names(_FRAME, "x-forbiddenTags"))
# The schemes an address of a letter may carry (the form 4.5, §4), in the
# contract's order -- as a refusal names them.
_SCHEMES: tuple[str, ...] = names(_FRAME, "x-allowedSchemes")
ALLOWED_SCHEMES = frozenset(_SCHEMES)
_SCHEMES_SAID = " or ".join(f"{scheme}:" for scheme in _SCHEMES)
# The attributes that hold an address, of any tag; srcset holds several.
_URL_ATTRS = frozenset(names(_FRAME, "x-urlAttributes"))
_SCHEME = re.compile(r"([a-z][a-z0-9+.-]*):")
_NOT_READ = re.compile(r"[\t\n\r]")
_EDGES = "".join(chr(code) for code in range(0x21))  # C0 controls and space
_CSS_URL = re.compile(r"url\(\s*(['\"]?)(.*?)\1\s*\)", re.I | re.S)
_CSS_IMPORT = re.compile(r"@import\s+(['\"])(.*?)\1", re.I)
_REFRESH_URL = re.compile(r"url\s*=\s*(['\"]?)(.*?)\1\s*$", re.I | re.S)


def address_problem(value: str) -> str | None:
    """Why `value`, read as an address, is refused -- its scheme --, or
    None (the rules of the header)."""
    read = _NOT_READ.sub("", value).strip(_EDGES).lower()
    if read.startswith("//"):
        return "an address with no scheme of its own (//)"
    match = _SCHEME.match(read)
    if match is not None and match.group(1) not in ALLOWED_SCHEMES:
        return f"the address scheme '{match.group(1)}:'"
    return None


def _css_addresses(css: str) -> list[str]:
    return [m.group(2) for m in _CSS_URL.finditer(css)] + [
        m.group(2) for m in _CSS_IMPORT.finditer(css)
    ]


# The void elements of HTML: never closed.
VOID_TAGS = frozenset({
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link",
    "meta", "source", "track", "wbr",
})


def placeholders(template: str) -> list[tuple[str, str | None, str | None]]:
    """The placeholders of `template` -- (field, spec, conversion) each --
    in order; ValueError when its braces do not parse."""
    return [
        (field, spec, conversion)
        for _literal, field, spec, conversion in string.Formatter().parse(template)
        if field is not None
    ]


def _as_markup(template: str) -> str:
    """`template` with each placeholder standing as "x" and each doubled
    brace as one: the markup a letter's values would sit in."""
    return "".join(
        literal + ("x" if field is not None else "")
        for literal, field, _spec, _conversion in string.Formatter().parse(template)
    )


class _Balance(HTMLParser):
    """The tags of a text, held to the rules of the header; `kind` -- what
    the HTML is, as a refusal names it: a letter, or the page of the door
    of the AI clients (app/profile/oauth.py, O-2)."""

    def __init__(self, kind: str = "letter") -> None:
        super().__init__(convert_charrefs=True)
        self.open: list[tuple[str, tuple[int, int]]] = []
        self.problem: str | None = None
        self.in_style = False
        self.kind = kind

    def _refuse(self, problem: str) -> None:
        if self.problem is None:
            line, column = self.getpos()
            self.problem = f"{problem} (line {line}, column {column + 1})"

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in FORBIDDEN_TAGS:
            self._refuse(f"carries <{tag}>, which no {self.kind} does")
        elif tag not in VOID_TAGS:
            self.open.append((tag, self.getpos()))
            self.in_style = tag == "style"
        self._addresses(tag, attrs)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in FORBIDDEN_TAGS:
            self._refuse(f"carries <{tag}>, which no {self.kind} does")
        self._addresses(tag, attrs)

    def handle_data(self, data: str) -> None:
        if self.in_style:
            for address in _css_addresses(data):
                self._address(address, "the CSS of <style>")

    def _address(self, value: str, where: str) -> None:
        problem = address_problem(value)
        if problem is not None:
            self._refuse(
                f"carries {problem} in {where} -- an address of a {self.kind} "
                f"is {_SCHEMES_SAID}"
            )

    def _addresses(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Every address of the tag's attributes (the header)."""
        values = {name: value or "" for name, value in attrs}
        for name, value in values.items():
            if name in _URL_ATTRS:
                self._address(value, f"{name} of <{tag}>")
            elif name == "srcset":
                for candidate in value.split(","):
                    address = candidate.strip().split(" ", 1)[0]
                    self._address(address, f"srcset of <{tag}>")
            elif name == "style":
                for address in _css_addresses(value):
                    self._address(address, f"the style of <{tag}>")
        if tag == "meta" and values.get("http-equiv", "").lower() == "refresh":
            content = values.get("content", "")
            for part in content.split(";")[1:]:
                match = _REFRESH_URL.match(part.strip())
                if match is not None:
                    self._address(match.group(2), "the refresh of <meta>")

    def handle_endtag(self, tag: str) -> None:
        if tag == "style":
            self.in_style = False
        if tag in VOID_TAGS:
            self._refuse(f"closes <{tag}>, which is never closed")
        elif not self.open:
            self._refuse(f"closes </{tag}> with nothing open")
        elif self.open[-1][0] != tag:
            self._refuse(f"closes </{tag}> while <{self.open[-1][0]}> is open")
        else:
            self.open.pop()


def email_html_problem(template: str, kind: str = "letter") -> str | None:
    """Why the HTML of `template` is refused (the rules of the header), or
    None: its size, its placeholders' braces, its markup. `kind` -- what
    the HTML is, as the refusal names it (_Balance)."""
    if len(template.encode("utf-8")) > MAX_EMAIL_HTML_BYTES:
        return f"is more than {MAX_EMAIL_HTML_BYTES} bytes of UTF-8"
    try:
        markup = _as_markup(template)
    except ValueError:
        return (
            "has a brace that is no placeholder -- a literal brace, a rule "
            "of CSS among them, is doubled: {{ and }}"
        )
    parser = _Balance(kind)
    parser.feed(markup)
    # What the parser holds back after the whole text is an unfinished
    # construct; close() would take it for text.
    unfinished = "<" in parser.rawdata
    parser.close()
    if parser.problem is not None:
        return parser.problem
    if unfinished:
        return "ends inside a tag: a < is never closed"
    if parser.open:
        tag, (line, column) = parser.open[-1]
        return f"leaves <{tag}> open (line {line}, column {column + 1})"
    return None


def frame_problems(frame: str) -> list[str]:
    """Why the frame is refused, each: its HTML, its {content} -- exactly
    one --, a placeholder it may not name or with a format."""
    problem = email_html_problem(frame)
    if problem is not None:
        return [problem]
    problems: list[str] = []
    named = placeholders(frame)
    contents = sum(1 for field, _spec, _conversion in named if field == CONTENT)
    if contents != 1:
        problems.append(
            f"holds {{{CONTENT}}} {contents} times -- exactly once: where "
            f"the letter goes"
        )
    for field, spec, conversion in named:
        if field not in FRAME_PLACEHOLDERS and not FRAME_STRING.fullmatch(field):
            problems.append(
                f"names {{{field}}}: the frame names only "
                f"{', '.join(sorted(FRAME_PLACEHOLDERS))} and its strings "
                f"frame_<name> -- no variable of a letter"
            )
        elif spec or conversion:
            problems.append(f"gives {{{field}}} a format: the frame takes none")
    return problems


def frame_strings_named(frame: str) -> set[str]:
    """The names of the strings the frame takes: <name> of each
    {frame_<name>}."""
    return {
        match.group(1)
        for field, _spec, _conversion in placeholders(frame)
        if (match := FRAME_STRING.fullmatch(field)) is not None
    }


def frame_string_problem(template: str) -> str | None:
    """Why a string of the frame is refused beside its HTML: it names
    {content} or another string of the frame -- strings hold neither the
    letter nor each other."""
    for field, _spec, _conversion in placeholders(template):
        root = re.split(r"[.\[]", field, maxsplit=1)[0]
        if root == CONTENT or FRAME_STRING.fullmatch(root):
            return (
                f"names {{{field}}}: a string of the frame holds neither "
                f"{{{CONTENT}}} nor another string"
            )
    return None
