# =============================================================================
# COMMS Service -- the page of the door: its language and how it is drawn (O-6)
# =============================================================================
#
# The pages comms-auth shows a person's browser are drawn from the brand's
# texts (the profile's `oauth:` of each language) and its frame
# (oauth_page.html), both held at the start by the rules of
# app/profile/oauth.py (app/profile/loader.py install_profile_from_settings).
# Here the two steps every page takes:
#
# ITS LANGUAGE before the person is known (the form of 4.6, section 5): the
# browser's, by Accept-Language (RFC 9110 12.5.4) -- the tag of the highest
# weight whose language is one of LANGUAGES, by its primary subtag (`ru-RU`
# is `ru`); among equal weights, the first written; `*` and a weight 0 name
# none -- else DEFAULT_LANGUAGE. A header that does not parse names none,
# never a refusal: the page is still drawn.
#
# ITS DRAWING: the content comms writes -- every text of the brand escaped
# (the texts are text, the header of app/profile/oauth.py), `{client}` in a
# text the AI client's name -- put into the frame at its one {content},
# with {title} the brand's title of the page and {lang} the language; no
# frame -- a plain page of comms around the content. The frame is HTML the
# start already held to the rule of a letter's frame (no script, no form,
# https: or mailto: addresses); the answer's Content-Security-Policy
# (PAGE_HEADERS) holds the browser to it again.
# =============================================================================

import html
import re
from collections.abc import Mapping, Sequence

from app.core.languages import is_instance_language
from app.profile.email_html import CONTENT
from app.profile.oauth import CLIENT, OAuthDoor

# The headers of every page of the door: never kept by a cache, never in
# another site's frame, no address of it given to the next site, nothing
# but what the frame may load -- images, styles and fonts from https:, its
# own inline styles; no script, no form (the error page sends nothing).
PAGE_HEADERS: Mapping[str, str] = {
    "Cache-Control": "no-store",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": (
        "default-src 'none'; img-src https:; style-src 'unsafe-inline' https:;"
        " font-src https:; base-uri 'none'; form-action 'none';"
        " frame-ancestors 'none'"
    ),
}

# One range of Accept-Language: a tag, then its parameters.
_RANGE = re.compile(r"[A-Za-z]{1,8}(?:-[A-Za-z0-9]{1,8})*|\*")
_WEIGHT = re.compile(r"q=(0(?:\.\d{0,3})?|1(?:\.0{0,3})?)")


def page_language(
    header: str | None, languages: Sequence[str], default: str,
) -> str:
    """The language of a page for the browser that sent `header` (the
    header): one of `languages`, else `default`."""
    best: tuple[float, int, str] | None = None
    for index, part in enumerate((header or "").split(",")):
        tag, *parameters = (piece.strip() for piece in part.split(";"))
        if not _RANGE.fullmatch(tag) or tag == "*":
            continue
        weight = 1.0
        for parameter in parameters:
            match = _WEIGHT.fullmatch(parameter.replace(" ", ""))
            if match is None:
                weight = 0.0
                break
            weight = float(match.group(1))
        language = tag.split("-")[0].lower()
        if weight <= 0 or not is_instance_language(language, languages):
            continue
        if best is None or weight > best[0]:
            best = (weight, index, language)
    return default if best is None else best[2]


def page_text(door: OAuthDoor, language: str, key: str, client: str = "") -> str:
    """The brand's text `key` of the page in `language`, `{client}` the AI
    client's name, escaped -- HTML to put in a page."""
    text = door.texts[language].page[key]
    return html.escape(text.format_map({CLIENT: client}))


def draw_page(door: OAuthDoor, language: str, content: str) -> str:
    """The whole page: `content` (HTML comms wrote, its texts escaped) in
    the brand's frame, or in a plain page of comms without one."""
    title = page_text(door, language, "title")
    lang = html.escape(language)
    if door.page is not None:
        return door.page.format_map({CONTENT: content, "title": title, "lang": lang})
    return (
        f'<!DOCTYPE html>\n<html lang="{lang}">\n<head>\n<meta charset="utf-8">\n'
        f'<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        f"<title>{title}</title>\n</head>\n<body>\n{content}\n</body>\n</html>\n"
    )


def error_content(door: OAuthDoor, language: str, error: str, client: str) -> str:
    """The content of the error page: the brand's `client_error`, then the
    word of OAuth that names the refusal -- a word of the protocol, not a
    text to translate."""
    return (
        f"<p>{page_text(door, language, 'client_error', client)}</p>\n"
        f"<p><code>{html.escape(error)}</code></p>"
    )
