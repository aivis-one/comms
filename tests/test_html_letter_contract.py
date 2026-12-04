"""M-5: section 3b of the contract -- letters in HTML, the frame of a
letter -- held to the code, both ways, by the numbers and the names a
product writes or reads: the frame's file and its section, the sheet's
field and the request's, the frame's placeholders, the three tags, the
schemes of an address, the bound in bytes, comms' lines of log the
section names, and `--languages` of `comms validate`. Its wording is not
held here.

Mutations, each red here: a placeholder of the frame added to the code
and not to the document (H1); the bound in the document another number
(H2); a tag of FORBIDDEN_TAGS left out of the document (H3); `mailto:`
left out (H4); a line of log renamed in the code (H5).
"""

import re
from pathlib import Path

from app.cli import _parser
from app.profile.email_html import (
    ALLOWED_SCHEMES,
    FORBIDDEN_TAGS,
    FRAME_FILE,
    FRAME_KEY,
    FRAME_PLACEHOLDERS,
    HTML_FIELD,
    MAX_EMAIL_HTML_BYTES,
)
from app.transport.events import CONTENT_HTML_FIELD

_ROOT = Path(__file__).resolve().parents[1]
_DOC = (_ROOT / "deploy" / "INTEGRATION.md").read_text(encoding="utf-8")
_START = _DOC.index("\n## 3b. ")
_S3B = _DOC[_START:_DOC.index("\n## ", _START + 1)]
_APP = "\n".join(
    path.read_text(encoding="utf-8") for path in sorted((_ROOT / "app").rglob("*.py"))
)


def _paragraph(lead: str) -> str:
    """The paragraph -- or the bullet -- of section 3b that begins with
    `lead`, its lines joined."""
    rest = _S3B[_S3B.index(lead):]
    end = min(i for i in (rest.find("\n\n"), rest.find("\n- **", 1)) if i > 0)
    return " ".join(rest[:end].split())


class TestTheNames:
    def test_the_files_and_the_fields(self) -> None:
        assert f"`{FRAME_FILE}`" in _S3B
        assert f"`{FRAME_KEY}:`" in _S3B
        assert f"\n    {FRAME_KEY}:\n" in _S3B  # the example's section
        assert f"**`{HTML_FIELD}`**" in _S3B
        assert f"**`{CONTENT_HTML_FIELD}`**" in _S3B

    def test_the_placeholders_of_the_frame(self) -> None:
        """Both ways: the placeholders the paragraph names, but the
        strings', are the code's."""
        said = _paragraph("**Its placeholders.**")
        named = set(re.findall(r"`\{([a-z_]+)\}`", said))
        assert "{frame_<name>}" in said
        assert named == set(FRAME_PLACEHOLDERS)

    def test_the_three_tags(self) -> None:
        """Both ways, in the rule of every HTML and in the refusals of
        content_html."""
        for lead in ("- **No `<script>`", "- **Refused at intake"):
            said = _paragraph(lead)
            assert set(re.findall(r"`<([a-z]+)>`", said)) == set(FORBIDDEN_TAGS)

    def test_the_schemes_of_an_address(self) -> None:
        said = _paragraph("- **Addresses:**")
        allowed = said.split(" is `", 1)[1].split(", or has no scheme", 1)[0]
        assert set(re.findall(r"([a-z]+):", allowed)) == set(ALLOWED_SCHEMES)

    def test_the_bound(self) -> None:
        """Every number of five digits or more the section writes is the
        bound -- and it is written."""
        numbers = {int(n) for n in re.findall(r"\b\d{5,}\b", _S3B)}
        assert numbers == {MAX_EMAIL_HTML_BYTES}

    def test_the_lines_of_log(self) -> None:
        """Both ways: each line of comms' log the section names is an
        event the code writes; each event of the code about a frame or
        a content is named."""
        named = set(re.findall(r"`(email_(?:frame|content)_[a-z_]+)`", _S3B))
        written = set(re.findall(r'"(email_(?:frame|content)_[a-z_]+)"', _APP))
        assert named == {"email_content_without_frame",
                         "email_frame_string_render_error"}
        for event in named:
            assert f'"{event}"' in _APP, event
        assert written == named

    def test_languages_is_an_option_of_validate(self) -> None:
        assert "`comms validate --texts <dir> --languages <list>`" in _S3B
        validate = _parser()._subparsers._group_actions[0].choices["validate"]
        options = {s for a in validate._actions for s in a.option_strings}
        assert {"--texts", "--languages", "--profile"} <= options
