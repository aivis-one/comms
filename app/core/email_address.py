# =============================================================================
# COMMS Service -- an e-mail address: the one rule
# =============================================================================
#
# Every e-mail address comms is given is read by email_address and by
# nothing else: the sign-in's `address` and a request's target `address`,
# a recipient's address of the book, the sender of the instance
# (EMAIL_FROM_ADDRESS), and the value of `{x:mask_email}`.
#
# THE STRICT RULE (R-1; review 4.3) -- the default: one address and
# nothing that could read as another, read alike by every reader. At most
# MAX_EMAIL_LEN characters; no whitespace; no character that does not
# print (control, format, separators); none of < > ( ) " \ : , ; [ ];
# exactly one @, a name before it and a domain after it; the domain of
# labels joined by dots, none empty. It refuses forms RFC 5321 allows -- a
# quoted local part, a domain as an IP literal -- by decision: what a
# letter goes to and what is proved must be read the same way by all.
#
# BY THE PLACE, its parameters:
#   book           a recipient's address (G14): its SYNTAX is the
#                  provider's, who judges it better than comms does. Only
#                  what the provider cannot judge for comms is refused --
#                  no address (no @, an empty part); a space, CR or LF (a
#                  header-injection shape); a list separator, `,` or `;`
#                  (the provider reads `to` as a list: one value would be
#                  two addressees, and a confirmation's body opens with a
#                  one-time code). A tab, a no-break space, a double @, a
#                  dotless domain, a quote or a bracket reach the provider
#                  and land in its 400 class -- one message, nobody's
#                  privacy (the owner's decision, review 3.14.0 item 4.9:
#                  neither the headers nor the number of addressees
#                  change). The value's length is the column's
#                  (recipients.email, MAX_EMAIL_LEN) and is not asked;
#   display_name   the sender: `Name <address>` too -- a non-empty name,
#                  one pair of angle brackets closing the value -- with no
#                  CR or LF anywhere, asked of the whole value BEFORE it is
#                  split: a header injection must not depend on how the
#                  brackets happened to split it;
#   dotted_domain  the sender: a dot in the domain.
#
# THE ANSWER is the address's parts, or the word of the first rule it
# breaks (EmailFlaw) -- never an exception, and never the value: each
# word's text (EmailFlaw.rule) is a constant. The address is a person's.
# =============================================================================

from dataclasses import dataclass
from enum import StrEnum

from app.core.constants import MAX_EMAIL_LEN

# The characters of no address by the strict rule.
_STRICT_FORBIDDEN = frozenset('<>()"\\:,;[]')
# The book's: what makes one value more than one addressee.
_LIST_SEPARATORS = frozenset(",;")
# The book's whitespace: a space, and the line breaks of a header.
_BOOK_SPACES = frozenset(" \r\n")
_LINE_BREAKS = frozenset("\r\n")


class EmailFlaw(StrEnum):
    """The first rule an address breaks. The word, never the value."""

    TYPE = "type"
    LENGTH = "length"
    LINE_BREAK = "line_break"
    NAME = "name"
    SPACE = "space"
    UNPRINTABLE = "unprintable"
    CHARACTERS = "characters"
    SEPARATOR = "separator"
    AT = "at"
    PARTS = "parts"
    DOMAIN = "domain"
    DOT = "dot"

    @property
    def rule(self) -> str:
        """The rule broken, in words: a constant of the word."""
        return _RULES[self]


_RULES: dict[EmailFlaw, str] = {
    EmailFlaw.TYPE: "must be a string",
    EmailFlaw.LENGTH: f"must be at most {MAX_EMAIL_LEN} characters",
    EmailFlaw.LINE_BREAK: "must have no line break",
    EmailFlaw.NAME: (
        "must be an address, or a non-empty name and the address in one "
        "pair of angle brackets at the end"
    ),
    EmailFlaw.SPACE: "must have no space or line break",
    EmailFlaw.UNPRINTABLE: "must have no character that does not print",
    EmailFlaw.CHARACTERS: 'must have none of < > ( ) " \\ : , ; [ ]',
    EmailFlaw.SEPARATOR: "must have no list separator, , or ;",
    EmailFlaw.AT: "must have exactly one @",
    EmailFlaw.PARTS: "must have a name before the @ and a domain after it",
    EmailFlaw.DOMAIN: "must have a domain of labels joined by dots, none empty",
    EmailFlaw.DOT: "must have a dot in its domain",
}


@dataclass(frozen=True)
class EmailAddress:
    """An address read: the name before the @ and the domain after it --
    the book's after the first @; a sender's without its display name."""

    local: str
    domain: str


def email_address(
    value: object,
    *,
    book: bool = False,
    display_name: bool = False,
    dotted_domain: bool = False,
) -> EmailAddress | EmailFlaw:
    """`value` as an e-mail address of its place -- its parts -- or the
    word of the first rule it breaks (the header). Raises nothing."""
    if not isinstance(value, str):
        return EmailFlaw.TYPE
    address = value
    if display_name:
        if any(character in _LINE_BREAKS for character in value):
            return EmailFlaw.LINE_BREAK
        if value.endswith(">"):
            name, bracket, rest = value.partition("<")
            if not bracket or not name.strip() or ">" in rest[:-1]:
                return EmailFlaw.NAME
            address = rest[:-1]
    if not book and len(address) > MAX_EMAIL_LEN:
        return EmailFlaw.LENGTH
    if book:
        if any(character in _BOOK_SPACES for character in address):
            return EmailFlaw.SPACE
        if any(character in _LIST_SEPARATORS for character in address):
            return EmailFlaw.SEPARATOR
    else:
        if any(character.isspace() for character in address):
            return EmailFlaw.SPACE
        if not address.isprintable():
            return EmailFlaw.UNPRINTABLE
        if any(character in _STRICT_FORBIDDEN for character in address):
            return EmailFlaw.CHARACTERS
    local, at, domain = address.partition("@")
    if not at or (not book and "@" in domain):
        return EmailFlaw.AT
    if not local or not domain or domain.endswith("@"):
        return EmailFlaw.PARTS
    if not book and "" in domain.split("."):
        return EmailFlaw.DOMAIN
    if dotted_domain and "." not in domain:
        return EmailFlaw.DOT
    return EmailAddress(local=local, domain=domain)
