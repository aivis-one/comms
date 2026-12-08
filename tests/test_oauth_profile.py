"""O-2: the rights and roles of the AI clients' door in the profile.

The section `oauth` of types.yaml (app/profile/oauth.py): `scopes`, the
rights of the product's MCP; `roles`, role -> the rights it may give. A
closed record, names [a-z0-9_.:-]{1,64}, each once, a role on declared
rights alone, a right of no role lawful -- velo's live data (the form of
4.6, section 4) among the good. At the start (install_profile_from_settings)
the section and the option go together: the section with OAUTH_ENABLED
false and the option without the section are refused. The installed
profile gives the door to the registry (register_oauth); reset forgets it.

Mutations (one run, each red here): a role on an undeclared right taken
(Mo1), the section taken with the option off (Mo2), the option taken
without the section (Mo7), a name in upper case taken (Mo8), a right named
twice taken (Mo9), the door not installed (Mo14), reset that keeps it
(Mo6), a type named `oauth` taken (Mo15).
"""

import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.core.config import settings
from app.core.constants import MSG_TYPE_THREAD_CLOSED
from app.core.exceptions import ProfileError
from app.profile.loader import (
    FileOverlaySource,
    FileProfileSource,
    install_profile,
    install_profile_from_settings,
    load_overlay,
    load_profile,
    validate_profile,
)
from app.profile.oauth import PAGE_TEXTS, OAuthGrants
from app.profile.registry import ProfileRegistry, registry
from tests.conftest import FIXTURE_PROFILE_DIR

# velo's live rights and roles (the form of 4.6, section 4; velo 07.12 and
# 08.12): every role gives every right.
VELO_SCOPES = ["read", "diary:write", "bookings:write"]
VELO = {
    "scopes": VELO_SCOPES,
    "roles": {role: VELO_SCOPES for role in ("user", "master", "admin", "owner")},
}
_LANGUAGES = ("en", "ru")


def page_texts(language: str, scopes: list[str] = VELO_SCOPES) -> dict[str, Any]:
    """Every text of the page in `language`, and the text of each right."""
    return {
        **{key: f"{language} {key} {{client}}" for key in PAGE_TEXTS},
        "scopes": {right: f"{language} may {right}" for right in scopes},
    }


def make_profile(
    root: Path,
    oauth: Any = None,
    texts: dict[str, Any] | None = None,
    *,
    templates: bool = True,
) -> Path:
    """The fixture profile at `root` -- its types.yaml with `oauth` added
    when given, its templates/ when `templates`, each sheet with the
    section `oauth:` of `texts[locale]` when given."""
    root.mkdir(parents=True)
    types = (FIXTURE_PROFILE_DIR / "types.yaml").read_text(encoding="utf-8")
    if oauth is not None:
        types += "\n" + yaml.safe_dump({"oauth": oauth}, sort_keys=False)
    (root / "types.yaml").write_text(types, encoding="utf-8")
    if templates:
        sheets(root / "templates", texts)
    return root


def sheets(directory: Path, texts: dict[str, Any] | None = None) -> Path:
    """The fixture's sheets in `directory`, each with `texts[locale]` as
    its section `oauth:` when given."""
    shutil.copytree(FIXTURE_PROFILE_DIR / "templates", directory)
    for locale, section in (texts or {}).items():
        path = directory / f"{locale}.yaml"
        path.write_text(
            path.read_text(encoding="utf-8") + "\n"
            + yaml.safe_dump({"oauth": section}, allow_unicode=True),
            encoding="utf-8",
        )
    return directory


def _findings(root: Path) -> tuple[str, ...]:
    return validate_profile(root)


class TestTheSection:
    def test_velos_live_data_is_good(self, tmp_path: Path) -> None:
        """done-when 1: the form's data of velo, as it is."""
        root = make_profile(tmp_path / "p", VELO)
        assert _findings(root) == ()
        profile = load_profile(FileProfileSource(root))
        assert profile.oauth == OAuthGrants(
            scopes=tuple(VELO_SCOPES),
            roles={role: tuple(VELO_SCOPES) for role in VELO["roles"]},
        )

    def test_no_section_is_no_door(self, tmp_path: Path) -> None:
        """The pair: the fixture profile has none -- and stays good."""
        root = make_profile(tmp_path / "p")
        assert _findings(root) == ()
        assert load_profile(FileProfileSource(root)).oauth is None

    def test_a_right_of_no_role_is_lawful(self, tmp_path: Path) -> None:
        root = make_profile(tmp_path / "p", {
            "scopes": ["read", "admin.export"], "roles": {"user": ["read"]},
        })
        assert _findings(root) == ()

    @pytest.mark.parametrize(("oauth", "problem"), [
        ("read", "oauth must be a mapping"),
        ({"roles": {"user": ["read"]}}, "oauth.scopes must be a list"),
        ({"scopes": [], "roles": {"user": []}}, "oauth.scopes must be a list"),
        ({"scopes": "read", "roles": {"user": ["read"]}},
         "oauth.scopes must be a list"),
        ({"scopes": ["Read"], "roles": {"user": ["Read"]}},
         "oauth.scopes: 'Read' is no name"),
        ({"scopes": ["a" * 65], "roles": {"user": ["read"]}},
         f"oauth.scopes: {'a' * 65!r} is no name"),
        ({"scopes": ["read write"], "roles": {"user": ["read"]}},
         "oauth.scopes: 'read write' is no name"),
        ({"scopes": [7], "roles": {"user": ["read"]}},
         "oauth.scopes: 7 is no name"),
        ({"scopes": ["read", "read"], "roles": {"user": ["read"]}},
         "oauth.scopes: 'read' is named twice"),
        ({"scopes": ["read"]}, "oauth.roles must map at least one role"),
        ({"scopes": ["read"], "roles": {}}, "oauth.roles must map at least one role"),
        ({"scopes": ["read"], "roles": {"User": ["read"]}},
         "oauth.roles: 'User' is no name"),
        ({"scopes": ["read"], "roles": {"user": []}},
         "oauth.roles.user must be a list of at least one name"),
        ({"scopes": ["read"], "roles": {"user": ["read", "read"]}},
         "oauth.roles.user: 'read' is named twice"),
        ({"scopes": ["read"], "roles": {"user": ["read", "diary:write"]}},
         "oauth.roles.user: 'diary:write' is no right of oauth.scopes"),
        ({"scopes": ["read"], "roles": {"user": ["read"]}, "resources": []},
         "oauth: unknown key 'resources'; expected only: scopes, roles"),
    ], ids=lambda value: str(value)[:40])
    def test_every_rule(self, tmp_path: Path, oauth: Any, problem: str) -> None:
        """Mo1, Mo8, Mo9. Each refused with its place in types.yaml."""
        found = _findings(make_profile(tmp_path / "p", oauth))
        assert any(problem in line for line in found), found
        assert all(line.startswith("types.yaml: ") for line in found), found

    def test_a_role_twice_is_the_loaders_finding(self, tmp_path: Path) -> None:
        """REPEAT: a role declared twice -- YAML would keep the last one."""
        root = make_profile(tmp_path / "p")
        (root / "types.yaml").write_text(
            (root / "types.yaml").read_text(encoding="utf-8")
            + "\noauth:\n  scopes: [read]\n  roles:\n    user: [read]\n"
            "    user: [read]\n",
            encoding="utf-8",
        )
        assert any("declared a second time" in line for line in _findings(root))

    def test_a_type_named_oauth_is_refused(self, tmp_path: Path) -> None:
        """Mo15. The name is the section of a sheet."""
        root = make_profile(tmp_path / "p")
        types = (root / "types.yaml").read_text(encoding="utf-8")
        (root / "types.yaml").write_text(
            types.replace("types:\n", "types:\n  oauth: {category: door}\n", 1),
            encoding="utf-8",
        )
        assert any(
            "type 'oauth': the name is the section of a sheet" in line
            for line in _findings(root)
        )


@pytest.fixture
def start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    """The start of the profile, on this instance's LANGUAGES en,ru and the
    option as given; the registry reset before and after."""
    def run(root: Path, door: str, texts: Path | None = None) -> bool:
        monkeypatch.setattr(settings, "templates_dir", str(root))
        monkeypatch.setattr(
            settings, "templates_texts_dir", str(texts) if texts else "",
        )
        monkeypatch.setattr(settings, "templates_overlay_dir", "")
        monkeypatch.setattr(settings, "languages", ",".join(_LANGUAGES))
        monkeypatch.setattr(settings, "oauth_enabled", door)
        registry.reset()
        return install_profile_from_settings()

    yield run
    registry.reset()


_ALL_TEXTS = {language: page_texts(language) for language in _LANGUAGES}


class TestTheOption:
    def test_the_section_with_the_option_off_is_refused(
        self, tmp_path: Path, start: Any,
    ) -> None:
        """Mo2. With a hint to switch the option on."""
        with pytest.raises(ProfileError) as caught:
            start(make_profile(tmp_path / "p", VELO, _ALL_TEXTS), "false")
        assert "OAUTH_ENABLED=false: switch the option oauth on" in str(caught.value)

    def test_the_option_without_the_section_is_refused(
        self, tmp_path: Path, start: Any,
    ) -> None:
        """Mo7. The door would have no rights to give."""
        with pytest.raises(ProfileError) as caught:
            start(make_profile(tmp_path / "p"), "true")
        assert (
            "OAUTH_ENABLED=true, and the profile declares no oauth in "
            "types.yaml" in str(caught.value)
        )

    def test_neither_starts_as_before(self, tmp_path: Path, start: Any) -> None:
        """The pair of both: no section, the option off -- no door."""
        assert start(make_profile(tmp_path / "p"), "false") is True
        assert registry.oauth_door() is None
        assert registry.record_of(MSG_TYPE_THREAD_CLOSED) is not None

    def test_both_install_the_door(self, tmp_path: Path, start: Any) -> None:
        """Mo14. done-when 4: the rights, the roles, the texts by locale and
        the frame of the page reach the registry."""
        root = make_profile(tmp_path / "p", VELO, _ALL_TEXTS)
        page = "<html lang=\"{lang}\"><body>{content}</body></html>"
        (root / "templates" / "oauth_page.html").write_text(page, encoding="utf-8")
        assert start(root, "true") is True
        door = registry.oauth_door()
        assert door is not None
        assert door.grants.scopes == tuple(VELO_SCOPES)
        assert set(door.grants.roles) == {"user", "master", "admin", "owner"}
        assert sorted(door.texts) == ["en", "ru"]
        assert door.texts["ru"].page["consent_allow"] == "ru consent_allow {client}"
        assert door.texts["en"].scopes["diary:write"] == "en may diary:write"
        assert door.page == page


class TestTheRegistry:
    def test_reset_forgets_the_door(self, tmp_path: Path) -> None:
        """Mo6."""
        target = ProfileRegistry()
        install_profile(
            load_profile(FileProfileSource(make_profile(tmp_path / "p", VELO))),
            target,
        )
        assert target.oauth_door() is not None
        target.reset()
        assert target.oauth_door() is None

    def test_a_profile_without_a_door_replaces_one(self, tmp_path: Path) -> None:
        """A profile installed over another holds its own door: none."""
        target = ProfileRegistry()
        install_profile(
            load_profile(FileProfileSource(make_profile(tmp_path / "a", VELO))),
            target,
        )
        install_profile(
            load_profile(FileProfileSource(make_profile(tmp_path / "b"))), target,
        )
        assert target.oauth_door() is None


class TestTheOverlay:
    def test_the_overlay_carries_no_text_of_the_page(self, tmp_path: Path) -> None:
        """The overlay changes the letters' wording alone: `oauth:` in one
        of its files is a type the base does not have -- refused."""
        root = make_profile(tmp_path / "p", VELO, _ALL_TEXTS)
        base = load_profile(FileProfileSource(root))
        overlay = tmp_path / "overlay"
        overlay.mkdir()
        (overlay / "en.yaml").write_text(
            yaml.safe_dump({"oauth": {"title": "Another title"}}),
            encoding="utf-8",
        )
        with pytest.raises(ProfileError) as caught:
            load_overlay(FileOverlaySource(overlay), base)
        assert "type 'oauth' is not declared in types.yaml" in str(caught.value)
