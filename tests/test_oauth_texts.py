"""O-2: the texts and the frame of the page of the AI clients' door.

The section `oauth:` of a sheet (app/profile/oauth.py): a closed set of
keys of the page, each a string with words that may name {client}, and
`scopes` -- right -> a text that names nothing. It is a section of the
sheet, never a type. With the option on, every key and the text of every
right of the profile are in every language of LANGUAGES -- one rule,
oauth_texts_problems, of the start and of `comms validate --languages`.
The frame of the page, oauth_page.html beside the sheets: the rule of the
HTML of the frame of a letter, as a page's, exactly one {content}, and
{title} and {lang} besides.

Mutations (one run, each red here): the text of a right out of the
coverage (Mo3), the section read as a type (Mo4), the frame of the page
not held to the HTML rule (Mo5), an unknown key taken (Mo10), a name
other than {client} taken (Mo11), the rule of one {content} dropped
(Mo12), `validate --languages` without the coverage of the page (Mo13).
"""

from pathlib import Path
from typing import Any

import pytest
from structlog.testing import capture_logs

from app.core.config import settings
from app.core.exceptions import ProfileError
from app.oauth.page import consent_content, page_text, scope_text
from app.profile.email_html import email_html_problem
from app.profile.loader import (
    FileProfileSource,
    install_profile_from_settings,
    load_profile,
    validate_profile,
    validate_texts,
)
from app.profile.oauth import PAGE_TEXTS, OAuthDoor, OAuthGrants, OAuthTexts
from app.profile.registry import registry
from tests.test_oauth_profile import VELO, VELO_SCOPES, make_profile, page_texts, sheets
from tests.test_profile_texts import _gaps

_LANGUAGES = ["en", "ru"]
# Assembled at run time: an address the fence of domains knows.
_DOMAIN = "https" + "://brand.invalid/"


def _set_findings(
    tmp_path: Path, texts: dict[str, Any], languages: list[str] | None = None,
    page: str | None = None,
) -> tuple[str, ...]:
    """What `comms validate --texts [--languages]` says of the fixture's
    sheets with `texts` -- of the door alone: the fixture's sheets do not
    cover ru for every type, which is the letters' rule, not this one."""
    directory = sheets(tmp_path / "texts", texts)
    if page is not None:
        (directory / "oauth_page.html").write_text(page, encoding="utf-8")
    return _door(validate_texts(directory, languages=languages))


def _door(findings: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(line for line in findings if "oauth" in line)


class TestTheSection:
    def test_good_texts_in_both_languages(self, tmp_path: Path) -> None:
        """The pair of the refusals below: a whole section is good, and
        no type `oauth` is asked of the profile (Mo4)."""
        texts = {language: page_texts(language) for language in _LANGUAGES}
        assert _set_findings(tmp_path, texts, _LANGUAGES) == ()
        root = make_profile(tmp_path / "p", VELO, texts)
        assert validate_profile(root) == ()
        profile = load_profile(FileProfileSource(root))
        assert "oauth" not in profile.templates["en"]
        assert profile.oauth_texts["en"].page["title"] == "en title {client}"

    @pytest.mark.parametrize(("change", "problem"), [
        ({"titel": "x"}, "oauth: unknown key 'titel'; expected only: title,"),
        ({"title": ""}, "oauth.title is blank"),
        ({"title": "   "}, "oauth.title is blank"),
        ({"title": 7}, "oauth.title must be a string, got int"),
        ({"title": "{product}"}, "oauth.title names {product}: it may name {client}"),
        ({"title": "{client:>9}"}, "oauth.title gives {client} a format"),
        ({"title": "{client!r}"}, "oauth.title gives {client} a format"),
        ({"title": "a { b"}, "oauth.title has a brace that is no placeholder"),
        ({"title": f"see {_DOMAIN}"}, "contains an external domain literal"),
        ({"scopes": ["read"]}, "oauth.scopes must map rights to texts"),
        ({"scopes": {"read": "{client} reads"}},
         "oauth.scopes.read names {client}: it may name nothing"),
        ({"scopes": {"Read": "reads"}}, "oauth.scopes.Read: 'Read' is no name"),
    ], ids=lambda value: str(value)[:30])
    def test_every_rule(
        self, tmp_path: Path, change: dict[str, Any], problem: str,
    ) -> None:
        """Mo10, Mo11. Each refused with its place, the set read alone."""
        section = {**page_texts("en"), **change}
        found = _set_findings(tmp_path, {"en": section})
        assert any(problem in line for line in found), found
        assert all("TEMPLATES_TEXTS_DIR/en.yaml" in line for line in found), found

    def test_not_a_mapping(self, tmp_path: Path) -> None:
        found = _set_findings(tmp_path, {"en": ["title"]})
        assert any("oauth must map the keys of the page to texts" in f for f in found)

    def test_a_text_of_an_undeclared_right(self, tmp_path: Path) -> None:
        """With the profile known, a right it does not declare is a typo;
        the set alone does not know the profile's rights."""
        texts = {"en": page_texts("en", [*VELO_SCOPES, "diary:wirte"])}
        root = make_profile(tmp_path / "p", VELO, texts)
        assert any(
            "oauth.scopes.diary:wirte: no right of types.yaml oauth.scopes" in line
            for line in validate_profile(root)
        )
        assert _set_findings(tmp_path, texts) == ()


class TestTheCoverage:
    def test_every_key_and_right_in_every_language(self, tmp_path: Path) -> None:
        """Mo3. One language lacks a key and a right: each named."""
        ru = page_texts("ru")
        del ru["consent_deny"]
        del ru["scopes"]["bookings:write"]
        found = _set_findings(tmp_path, {"en": page_texts("en"), "ru": ru}, _LANGUAGES)
        assert found == (
            "TEMPLATES_TEXTS_DIR/ru.yaml: oauth.consent_deny is missing -- the "
            "page of the AI clients' door is in every language of LANGUAGES",
            "TEMPLATES_TEXTS_DIR/ru.yaml: oauth.scopes.bookings:write is "
            "missing -- the page of the AI clients' door is in every language "
            "of LANGUAGES",
        )

    def test_a_language_without_the_section(self, tmp_path: Path) -> None:
        """LACK: a language of LANGUAGES with no section -- every key and
        every right of the others."""
        found = _set_findings(tmp_path, {"en": page_texts("en")}, _LANGUAGES)
        assert len(found) == len(PAGE_TEXTS) + len(VELO_SCOPES)
        assert all(
            line.startswith("TEMPLATES_TEXTS_DIR/ru.yaml: oauth.") for line in found
        )

    def test_a_language_of_the_profile_without_the_page(
        self, tmp_path: Path,
    ) -> None:
        """R-E2. The page in en and not in ru of the profile itself: every
        key and every right of ru named -- by `comms validate --profile`
        as by the start, one rule of the loader. LANGUAGES is not asked:
        the machine's container holds nothing of the instance; the
        profile's own languages are."""
        root = make_profile(tmp_path / "p", VELO, {"en": page_texts("en")})
        keys = [*PAGE_TEXTS, *(f"scopes.{right}" for right in VELO_SCOPES)]
        expected = {
            f"templates/ru.yaml: oauth.{key} is missing -- the page of the "
            f"AI clients' door is in every language of the profile"
            for key in keys
        }
        found = _door(validate_profile(root))
        assert set(found) == expected and len(found) == len(keys), found
        with pytest.raises(ProfileError) as caught:
            load_profile(FileProfileSource(root))
        assert expected <= set(caught.value.findings)

    def test_a_profile_whose_page_comes_apart_asks_nothing(
        self, tmp_path: Path,
    ) -> None:
        """R-E2, the other side: the section and no text of the page in any
        language of the profile -- a set of texts may bring them
        (TEMPLATES_TEXTS_DIR), held to LANGUAGES at the start."""
        root = make_profile(tmp_path / "p", VELO)
        assert _door(validate_profile(root)) == ()

    def test_a_set_without_the_door_asks_nothing(self, tmp_path: Path) -> None:
        """A set may serve a product without the door."""
        assert _set_findings(tmp_path, {}, _LANGUAGES) == ()

    def test_with_the_profile_its_rights_are_asked(self, tmp_path: Path) -> None:
        """`--profile --texts --languages`: the profile's rights, even one
        no language has a text of."""
        root = make_profile(tmp_path / "p", {
            "scopes": [*VELO_SCOPES, "export"], "roles": {"user": ["read"]},
        }, templates=False)
        texts = sheets(
            tmp_path / "texts",
            {language: page_texts(language) for language in _LANGUAGES},
        )
        found = _door(validate_profile(root, texts, languages=_LANGUAGES))
        # Since R-E2 the load names it, by the profile's rule over the
        # set's languages, before the coverage of LANGUAGES is asked.
        assert found == tuple(
            f"TEMPLATES_TEXTS_DIR/{language}.yaml: oauth.scopes.export is "
            f"missing -- the page of the AI clients' door is in every language "
            f"of the profile"
            for language in _LANGUAGES
        )

    def test_the_start_and_validate_say_the_same(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Mo13. One rule: the start on a set of texts with the option on
        names what `comms validate --profile --texts --languages` names --
        in its log, and starts (TX-1); validate refuses. The same piece,
        the file and the key: validate by the profile's rule (R-E2), which
        the start leaves to LANGUAGES, the start by LANGUAGES."""
        root = make_profile(tmp_path / "p", VELO, templates=False)
        ru = page_texts("ru")
        del ru["title"]
        texts = sheets(tmp_path / "texts", {"en": page_texts("en"), "ru": ru})
        validated = validate_profile(root, texts, languages=_LANGUAGES)
        assert validated  # the pair: something to say
        monkeypatch.setattr(settings, "templates_dir", str(root))
        monkeypatch.setattr(settings, "templates_texts_dir", str(texts))
        monkeypatch.setattr(settings, "languages", "en,ru")
        monkeypatch.setattr(settings, "oauth_enabled", "true")
        try:
            with capture_logs() as logs:
                assert install_profile_from_settings()
        finally:
            registry.reset()
        def pieces(lines: Any) -> set[str]:
            return {line.split(" -- ")[0] for line in lines if ": oauth." in line}

        assert pieces(validated) == pieces(_gaps(logs)) == {
            "TEMPLATES_TEXTS_DIR/ru.yaml: oauth.title is missing",
        }

    def test_the_start_on_templates_asks_it_too(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The page is in every language whichever place the sheets come
        from: the profile's templates/ too."""
        ru = page_texts("ru")
        del ru["title"]
        root = make_profile(tmp_path / "p", VELO, {"en": page_texts("en"), "ru": ru})
        monkeypatch.setattr(settings, "templates_dir", str(root))
        monkeypatch.setattr(settings, "templates_texts_dir", "")
        monkeypatch.setattr(settings, "languages", "en,ru")
        monkeypatch.setattr(settings, "oauth_enabled", "true")
        try:
            with pytest.raises(ProfileError) as caught:
                install_profile_from_settings()
        finally:
            registry.reset()
        # Since R-E2 the profile's own rule says it first, at its load --
        # the one `comms validate` says too (was the LANGUAGES coverage's
        # line, after the load).
        assert caught.value.findings == (
            "templates/ru.yaml: oauth.title is missing -- the page of the AI "
            "clients' door is in every language of the profile",
        )

    def test_a_language_the_profile_has_not_is_the_starts_alone(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """R-E2, what `comms validate` cannot see: LANGUAGES holds ru, the
        profile has no ru at all -- the start alone names it."""
        root = make_profile(tmp_path / "p", VELO, {"en": page_texts("en")})
        (root / "templates" / "ru.yaml").unlink()
        assert _door(validate_profile(root)) == ()
        monkeypatch.setattr(settings, "templates_dir", str(root))
        monkeypatch.setattr(settings, "templates_texts_dir", "")
        monkeypatch.setattr(settings, "languages", "en,ru")
        monkeypatch.setattr(settings, "oauth_enabled", "true")
        try:
            with pytest.raises(ProfileError) as caught:
                install_profile_from_settings()
        finally:
            registry.reset()
        assert "templates/ru.yaml: oauth.title is missing -- the page of the AI " \
            "clients' door is in every language of LANGUAGES" in caught.value.findings


_PAGE = (
    '<html lang="{lang}"><head><title>{title}</title></head>'
    "<body><main>{content}</main>"
    '<a href="https://brand.invalid/privacy">Privacy</a></body></html>'
)


class TestTheFrameOfThePage:
    def test_a_good_frame(self, tmp_path: Path) -> None:
        """The pair: a frame by the rules -- no finding, and the profile
        holds it; the file is no templates file refused."""
        assert _set_findings(tmp_path, {}, page=_PAGE) == ()
        root = make_profile(tmp_path / "p")
        (root / "templates" / "oauth_page.html").write_text(_PAGE, encoding="utf-8")
        assert validate_profile(root) == ()
        assert load_profile(FileProfileSource(root)).oauth_page == _PAGE

    @pytest.mark.parametrize(("page", "problem"), [
        ("<html><body></body></html>", "holds {content} 0 times"),
        ("<div>{content}</div><div>{content}</div>", "holds {content} 2 times"),
        ("<div>{content}<script>x</script></div>",
         "carries <script>, which no page does (line 1, column 7)"),
        ('<div>{content}<a href="http://x.invalid/">a</a></div>',
         "carries the address scheme 'http:' in href of <a> -- an address of "
         "a page is https: or mailto: (line 1, column 7)"),
        ("<div>{content}<p>open</div>", "closes </div> while <p> is open"),
        ("<div>{content} {subject}</div>",
         "names {subject}: the frame of the page names only content, lang, title"),
        ("<div>{content} {title:>3}</div>", "gives {title} a format"),
        ("<div>{content}</div>" + "x" * 100_001, "is more than 100000 bytes"),
    ], ids=lambda value: str(value)[:30])
    def test_every_rule(self, tmp_path: Path, page: str, problem: str) -> None:
        """Mo5, Mo12. Each refused, named by the file and its place."""
        found = _set_findings(tmp_path, {}, page=page)
        assert any(
            line.startswith("TEMPLATES_TEXTS_DIR/oauth_page.html: oauth_page.html ")
            and problem in line
            for line in found
        ), found

    def test_the_letter_keeps_its_words(self) -> None:
        """The rule is the letter's; its refusals still name a letter."""
        assert email_html_problem("<script></script>") == (
            "carries <script>, which no letter does (line 1, column 1)"
        )


# =============================================================================
# TX-1 -- a text the page lacks: the default language's, else its name
# =============================================================================


def _page_door(texts: dict[str, OAuthTexts]) -> OAuthDoor:
    return OAuthDoor(
        grants=OAuthGrants(scopes=("read",), roles={"user": ("read",)}),
        texts=texts, page=None,
    )


class TestATextTheSetLacks:
    @pytest.fixture(autouse=True)
    def _languages(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings, "languages", "en,ru")
        monkeypatch.setattr(settings, "default_language", "en")

    def test_the_default_languages_text(self) -> None:
        """ru has no title: the page in ru takes en's -- the chain of every
        text of the brand."""
        door = _page_door({
            "en": OAuthTexts(page={"title": "Sign in to {client}"},
                             scopes={"read": "Read <all>"}),
            "ru": OAuthTexts(page={"consent_heading": "ru heading"}),
        })
        assert page_text(door, "ru", "title", "C&o") == "Sign in to C&amp;o"
        assert page_text(door, "ru", "consent_heading") == "ru heading"
        assert scope_text(door, "ru", "read") == "Read &lt;all&gt;"

    def test_none_has_it_its_name(self) -> None:
        """Neither the page's language nor the default has it: the name,
        escaped, never formatted (its braces are the name's)."""
        door = _page_door({"en": OAuthTexts(), "ru": OAuthTexts()})
        assert page_text(door, "ru", "title", "C") == "{oauth.title}"
        assert scope_text(door, "en", "read", "C") == "{oauth.scopes.read}"
        rights = consent_content(
            door, "ru", "f" * 10, client="C", logo=None, rights=["read"],
        )
        assert "<li>{oauth.scopes.read}</li>" in rights
        assert "<h1>{oauth.consent_heading}</h1>" in rights

    def test_a_language_of_no_texts_at_all(self) -> None:
        """ru has no section: en's texts, as for a letter."""
        door = _page_door({"en": OAuthTexts(page={"title": "T"})})
        assert page_text(door, "ru", "title") == "T"

    def test_a_set_with_texts_wrong_starts_without_them(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The start on a set (TX-1, L2-L4): a key of the page this comms
        does not know, a text of a right the profile does not declare, a
        text with a domain -- each left out alone and logged; the door's
        other texts installed."""
        root = make_profile(tmp_path / "p", VELO, templates=False)
        ru = page_texts("ru")
        ru["titel"] = "typo"
        ru["scopes"]["nope"] = "ru may nope"
        ru["title"] = "see t.me/brand"
        texts = sheets(tmp_path / "texts", {"en": page_texts("en"), "ru": ru})
        monkeypatch.setattr(settings, "templates_dir", str(root))
        monkeypatch.setattr(settings, "templates_texts_dir", str(texts))
        monkeypatch.setattr(settings, "languages", "en,ru")
        monkeypatch.setattr(settings, "default_language", "en")
        monkeypatch.setattr(settings, "oauth_enabled", "true")
        try:
            with capture_logs() as logs:
                assert install_profile_from_settings()
            door = registry.oauth_door()
        finally:
            registry.reset()
        assert door is not None
        given = door.texts["ru"]
        assert "title" not in given.page and "titel" not in given.page
        assert given.page["consent_heading"] == "ru consent_heading {client}"
        assert "nope" not in given.scopes and given.scopes["read"] == "ru may read"
        found = " ".join(_gaps(logs))
        for words in (
            "oauth: unknown key 'titel'", "oauth.scopes.nope: no right",
            "oauth.title contains an external domain",
            "ru.yaml: oauth.title is missing",
        ):
            assert words in found, found
        assert page_text(door, "ru", "title", "C") == "en title C"
