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
# ITS TEXTS by the chain of every text of the brand (app/core/languages.py
# chain): the page's language, then DEFAULT_LANGUAGE -- and a text neither
# has is its name, {oauth.<key>} ({oauth.scopes.<right>} of a right): a
# set of texts may lack one (TX-1, app/profile/loader.py
# set_at_the_start), and the page shows the hole rather than hide it.
#
# ITS DRAWING: the content comms writes -- every text of the brand escaped
# (the texts are text, the header of app/profile/oauth.py), `{client}` in a
# text the AI client's name -- put into the frame at its one {content},
# with {title} the brand's title of the page and {lang} the language; no
# frame -- a plain page of comms around the content. The frame is HTML the
# start already held to the rule of a letter's frame (no script, no form,
# https: or mailto: addresses); the answer's Content-Security-Policy
# (PAGE_HEADERS) holds the browser to it again.
#
# WHERE ITS FORMS MAY END: a browser holds to the policy's `form-action`
# every redirect after a form too. Of the sign-in, comms-auth and Telegram
# (FORM_PAGE_HEADERS); of the consent, whose decision goes to the client,
# comms-auth, any https address and the origin of a loopback client
# (consent_page_headers).
#   KNOWN CEILING: any https address, not the origin of the request's
# redirect_uri. The redirects are held to the policy to the last, the
# client's own among them: a client whose callback sends the browser on to
# another origin would leave the person before a page that stands still,
# its code already given, and comms cannot know where a client sends on.
# It weakens nothing: `form-action` is against a form put into the page,
# and nothing can put one into this one -- no script runs in it
# (default-src 'none'), whatever the client gave is escaped --; comms
# itself redirects to the kept redirect_uri alone.
#   KNOWN CEILING: a redirect_uri on http://[::1] gets no source -- the
# grammar of a policy has no IPv6 address, and a browser ignores one -- so
# the browser does not follow the decision there. A loopback client names
# localhost or 127.0.0.1.
# =============================================================================

import html
import re
from collections.abc import Mapping, Sequence
from urllib.parse import urlsplit

from app.core.config import TELEGRAM_LOGIN_ISSUER, settings
from app.core.languages import chain, is_instance_language
from app.profile.email_html import CONTENT
from app.profile.oauth import CLIENT, OAUTH_KEY, SCOPES, OAuthDoor

# The headers of every page of the door: never kept by a cache, never in
# another site's frame, no address of it given to the next site, nothing
# but what the frame may load -- images, styles and fonts from https:, its
# own inline styles; no script, no form (the error page sends nothing).
_POLICY = (
    "default-src 'none'; img-src https:; style-src 'unsafe-inline' https:;"
    " font-src https:; base-uri 'none'; form-action {forms};"
    " frame-ancestors 'none'"
)
PAGE_HEADERS: Mapping[str, str] = {
    "Cache-Control": "no-store",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": _POLICY.format(forms="'none'"),
}
# The headers of a page of the sign-in (O-6b): its forms go to comms-auth
# itself, and the form of Telegram's sign-in is answered by a redirect to
# Telegram, which the policy of a form follows too. The consent's page has
# its own (consent_page_headers).
FORM_PAGE_HEADERS: Mapping[str, str] = {
    **PAGE_HEADERS,
    "Content-Security-Policy": _POLICY.format(
        forms=f"'self' {TELEGRAM_LOGIN_ISSUER}",
    ),
}
# The hosts of a loopback redirect_uri a policy can name.
_LOOPBACK_SOURCES = frozenset({"localhost", "127.0.0.1"})


def consent_page_headers(redirect_uri: str) -> Mapping[str, str]:
    """The headers of the consent's page (O-7) of a request with
    `redirect_uri`: its form goes to comms-auth itself, and both decisions
    are answered by a redirect to the client, which the policy of a form
    follows too -- to any https address, and to the client's own origin
    when it is on the person's machine (http, RFC 8252 section 7.3). Why any
    https address, and what is left out: the header."""
    forms = "'self' https:"
    parts = urlsplit(redirect_uri)
    if parts.scheme == "http" and parts.hostname in _LOOPBACK_SOURCES:
        port = "" if parts.port is None else f":{parts.port}"
        forms += f" {parts.scheme}://{parts.hostname}{port}"
    return {**PAGE_HEADERS, "Content-Security-Policy": _POLICY.format(forms=forms)}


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
    client's name, escaped -- HTML to put in a page; by the chain, else
    its name (the header)."""
    return _brand_text(door, language, key, None, client)


def scope_text(door: OAuthDoor, language: str, right: str, client: str = "") -> str:
    """The brand's text of the right `right`, as page_text."""
    return _brand_text(door, language, right, SCOPES, client)


def _brand_text(
    door: OAuthDoor, language: str, key: str, section: str | None, client: str,
) -> str:
    """page_text and scope_text: the first step of the chain that has the
    text, formatted and escaped; none -- the text's name, escaped and
    never formatted (its braces are the name's)."""
    for step in chain(language, settings.default_language):
        given = door.texts.get(step)
        texts = (
            None if given is None
            else given.scopes if section == SCOPES else given.page
        )
        if texts is not None and key in texts:
            return html.escape(texts[key].format_map({CLIENT: client}))
    name = ".".join(part for part in (OAUTH_KEY, section, key) if part)
    return html.escape(f"{{{name}}}")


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


# The forms of the sign-in (O-6b, app/auth.py): where each one goes, and
# the field of the form token in each (app/oauth/signin.py).
SIGNIN_TELEGRAM_ACTION = "/signin/telegram"
SIGNIN_EMAIL_ACTION = "/signin/email"
SIGNIN_CODE_ACTION = "/signin/email/code"
FORM_FIELD = "form"


def _form(action: str, form_token: str, fields: str, button: str) -> str:
    return _form_of(
        action, form_token, fields, f'<button type="submit">{button}</button>',
    )


def _form_of(action: str, form_token: str, fields: str, buttons: str) -> str:
    return (
        f'<form method="post" action="{action}">\n'
        f'<input type="hidden" name="{FORM_FIELD}" value="{html.escape(form_token)}">\n'
        f"{fields}{buttons}\n</form>"
    )


def choose_content(
    door: OAuthDoor, language: str, form_token: str, *,
    telegram: bool, email: bool, retry: bool = False,
) -> str:
    """The first page of the sign-in: the heading, the brand's word to try
    again after an address refused, and a form of each sign-in on."""
    parts = [f"<h1>{page_text(door, language, 'signin_heading')}</h1>"]
    if retry:
        parts.append(f"<p>{page_text(door, language, 'signin_retry')}</p>")
    if telegram:
        parts.append(_form(
            SIGNIN_TELEGRAM_ACTION, form_token, "",
            page_text(door, language, "signin_telegram"),
        ))
    if email:
        parts.append(_form(
            SIGNIN_EMAIL_ACTION, form_token,
            f'<label>{page_text(door, language, "signin_email_label")}\n'
            '<input type="email" name="address" autocomplete="email" required>'
            "</label>\n",
            page_text(door, language, "signin_email_button"),
        ))
    return "\n".join(parts)


def code_content(
    door: OAuthDoor, language: str, form_token: str, *, retry: bool = False,
) -> str:
    """The page of the code: that it was sent -- or, after a wrong one,
    the brand's word to try again -- and its form."""
    said = "signin_retry" if retry else "signin_code_sent"
    return "\n".join([
        f"<h1>{page_text(door, language, 'signin_heading')}</h1>",
        f"<p>{page_text(door, language, said)}</p>",
        _form(
            SIGNIN_CODE_ACTION, form_token,
            f'<label>{page_text(door, language, "signin_code_label")}\n'
            '<input name="code" inputmode="numeric" pattern="[0-9]{6}"'
            ' maxlength="6" autocomplete="one-time-code" required></label>\n',
            page_text(door, language, "signin_code_button"),
        ),
    ])


def text_content(door: OAuthDoor, language: str, key: str) -> str:
    """A page of one text of the brand's (`not_in_product`; of a consent
    decided or past its time, `signin_retry`)."""
    return f"<p>{page_text(door, language, key)}</p>"


# The form of the consent (O-7, app/auth.py): where it goes, the button's
# field and its two values, the field of each right shown.
CONSENT_ACTION = "/consent"
DECISION_FIELD = "decision"
ALLOW = "allow"
DENY = "deny"
RIGHT_FIELD = "right"


def consent_content(
    door: OAuthDoor, language: str, form_token: str, *, client: str,
    logo: str | None, rights: Sequence[str],
) -> str:
    """The page of the consent: the client by its name and logo, the rights
    it would be given with their texts, Allow and Deny -- or, no right to
    give, the brand's word that there is nothing, and Deny alone."""
    deny = (
        f'<button type="submit" name="{DECISION_FIELD}" value="{DENY}">'
        f"{page_text(door, language, 'consent_deny', client)}</button>"
    )
    parts = [f"<h1>{page_text(door, language, 'consent_heading', client)}</h1>"]
    if logo is not None:
        parts.append(
            f'<img src="{html.escape(logo)}" alt="" referrerpolicy="no-referrer">'
        )
    if not rights:
        parts.append(f"<p>{page_text(door, language, 'nothing_to_grant', client)}</p>")
        parts.append(_form_of(CONSENT_ACTION, form_token, "", deny))
        return "\n".join(parts)
    items = "".join(
        f"<li>{scope_text(door, language, right, client)}</li>\n"
        for right in rights
    )
    hidden = "".join(
        f'<input type="hidden" name="{RIGHT_FIELD}" value="{html.escape(right)}">\n'
        for right in rights
    )
    allow = (
        f'<button type="submit" name="{DECISION_FIELD}" value="{ALLOW}">'
        f"{page_text(door, language, 'consent_allow', client)}</button>\n"
    )
    parts.append(f"<ul>\n{items}</ul>")
    parts.append(_form_of(CONSENT_ACTION, form_token, hidden, allow + deny))
    return "\n".join(parts)
