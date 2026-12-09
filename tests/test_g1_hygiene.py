# =============================================================================
# G1 -- hygiene of app/: items 4-9 (item 1: tests/test_g1_forgetting_in_
# flight.py)
# =============================================================================
#
#   4 a base profile's in_app sheet refused the start -- until E, which
#     gave the inbox its sheet: now it loads, checked as any other
#   5 get_db_reader's transaction is READ ONLY
#   6 the email and llm HTTP clients take nothing from the environment
#   7 template_render_error logs the class, never the text
#   8 a query key given twice is refused
#   9 sections and their rosters run the insert race's one rule
#
# MUTATIONS (one run, every one red here):
#   M7  (G1) in_app back in TEMPLATE_CHANNELS -> TestInAppSheetInTheBase;
#       E made that the rule: the class holds the load and its checks
#   M8  SET TRANSACTION READ ONLY removed      -> test_a_write_is_refused
#   M9  trust_env removed from either client   -> TestNoProxyFromThe
#                                                Environment
#   M10 error=str(exc) back                    -> test_the_letter_stays_out_
#                                                of_the_log
#   M11 the repeated-query dependency removed  -> TestRepeatedQueryKey
#   M12 sections / membership back to a plain  -> TestTheInsertRace
#       insert (no race handling)
# =============================================================================

import asyncio
import shutil
from pathlib import Path
from typing import Any

import httpx
import pytest
from httpx import AsyncClient
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from structlog.testing import capture_logs

from app.core.database import get_db_reader, get_db_session, get_session_factory
from app.core.exceptions import ProfileError
from app.engine import formatters
from app.engine.template_engine import render
from app.messaging.membership import set_membership
from app.messaging.models import Section, SectionMember
from app.messaging.sections import get_or_create_section
from app.profile.loader import (
    FileProfileSource,
    load_profile,
)
from app.profile.registry import registry
from tests.conftest import FIXTURE_PROFILE_DIR
from tests.helpers import create_recipient

_BOUND = 10.0


# ---------------------------------------------------------------------------
# Item 4 -- an in_app sheet in the base: refused until E, loaded since
# ---------------------------------------------------------------------------


def _base(tmp_path: Path, en: str) -> Path:
    root = tmp_path / "profile"
    (root / "templates").mkdir(parents=True)
    shutil.copy(FIXTURE_PROFILE_DIR / "types.yaml", root / "types.yaml")
    (root / "templates" / "en.yaml").write_text(en, encoding="utf-8")
    return root


class TestInAppSheetInTheBase:
    """G1 item 4 refused an in_app sheet by name: the inbox showed the
    stored title/body. E gave the inbox its sheet (title and body,
    rendered per recipient), so the refusal is gone and the sheet loads
    -- under the very checks every channel's sheet passes."""

    @pytest.mark.parametrize(
        "sheet", ['{title: "{title}", body: "{body}"}', "{}"],
        ids=["texts", "empty"],
    )
    def test_loads(self, tmp_path: Path, sheet: str) -> None:
        root = _base(tmp_path, f"unit_event:\n  in_app: {sheet}\n")
        templates = load_profile(FileProfileSource(root)).templates["en"]
        assert "in_app" in templates["unit_event"]

    def test_checked_as_every_channel(self, tmp_path: Path) -> None:
        """A blank in_app field and a misspelt channel: both named, in
        one refusal -- the blank is the rule of every channel's field."""
        root = _base(tmp_path, (
            'unit_event:\n  in_app: {title: "  "}\n'
            "unit_presented:\n  telegramm: {body: z}\n"
        ))
        with pytest.raises(ProfileError) as caught:
            load_profile(FileProfileSource(root))
        message = str(caught.value)
        assert "(2 problems)" in message
        assert "unit_event.in_app.title is blank" in message
        assert "channel key 'telegramm'" in message


# ---------------------------------------------------------------------------
# Item 5 -- the reader's transaction is READ ONLY
# ---------------------------------------------------------------------------


class TestTheReaderReadsOnly:
    async def test_a_write_is_refused(self) -> None:
        """SQLSTATE 25006 for a write inside the reader; the pair: a
        read works and the transaction says read only."""
        reader = get_db_reader()
        session = await reader.__anext__()
        try:
            assert (await session.execute(text("SELECT 1"))).scalar_one() == 1
            assert (await session.execute(
                text("SHOW transaction_read_only"),
            )).scalar_one() == "on"
            with pytest.raises(DBAPIError) as caught:
                await session.execute(text(
                    "UPDATE recipients SET locale = locale WHERE false"
                ))
            assert getattr(caught.value.orig, "pgcode", None) == "25006"
        finally:
            await reader.aclose()

    async def test_the_writer_is_not_read_only(self) -> None:
        """The twin: the read-write session is untouched."""
        writer = get_db_session()
        session = await writer.__anext__()
        try:
            assert (await session.execute(
                text("SHOW transaction_read_only"),
            )).scalar_one() == "off"
        finally:
            await writer.aclose()


# ---------------------------------------------------------------------------
# Item 6 -- no proxy from the environment
# ---------------------------------------------------------------------------


class TestNoProxyFromTheEnvironment:
    @pytest.mark.parametrize(
        "factory",
        ["_real_http_client_factory", "_real_llm_http_client_factory"],
    )
    async def test_the_client_ignores_proxy_variables(
        self, monkeypatch: pytest.MonkeyPatch, factory: str,
    ) -> None:
        """The pair: under the same environment a client that trusts it
        does mount the proxy -- the variables are live."""
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.invalid:3128")
        monkeypatch.setenv("ALL_PROXY", "http://proxy.invalid:3128")
        client = getattr(formatters, factory)()
        trusting = httpx.AsyncClient(trust_env=True)
        try:
            assert client._trust_env is False
            assert dict(client._mounts) == {}
            assert dict(trusting._mounts) != {}
        finally:
            await client.aclose()
            await trusting.aclose()


# ---------------------------------------------------------------------------
# Item 7 -- the render error logs the class, never the text
# ---------------------------------------------------------------------------

_SECRET_WORD = "kumquat-4471"


class TestTheRenderErrorLog:
    def test_the_letter_stays_out_of_the_log(self) -> None:
        """A nested spec taken from the payload puts the value into the
        exception's text ("Invalid format specifier '<value>' ..."). The
        log carries the class and the coordinates; the pair: the class is
        there and non-empty."""
        registry.register_templates(
            "en", {"unit_event": {"telegram": {"title": "{x:{w}}"}}},
        )
        with capture_logs() as logs:
            rendered = render(
                "unit_event", "telegram", "title", "en",
                {"x": "a", "w": _SECRET_WORD},
            )
        assert rendered is None
        (entry,) = [e for e in logs if e["event"] == "template_render_error"]
        assert entry["error_class"] == "ValueError"
        assert (entry["type"], entry["channel"], entry["field"]) == (
            "unit_event", "telegram", "title",
        )
        assert _SECRET_WORD not in repr(entry)


# ---------------------------------------------------------------------------
# Item 8 -- a query key given twice is refused
# ---------------------------------------------------------------------------


class TestRepeatedQueryKey:
    @pytest.mark.parametrize(
        ("url", "key"),
        [
            ("/api/v1/recipients?limit=5&limit=50", "limit"),
            ("/api/v1/recipients?cursor=a&cursor=b", "cursor"),
            ("/api/v1/channels/health?window_minutes=5&window_minutes=6",
             "window_minutes"),
            ("/api/v1/recipients?zzz=1&zzz=2", "zzz"),
        ],
    )
    async def test_refused(self, client: AsyncClient, url: str, key: str) -> None:
        response = await client.get(url)
        assert response.status_code == 422
        error = response.json()["error"]
        assert error["class"] == "validation"
        assert f"given more than once: {key}" in error["message"]

    @pytest.mark.parametrize(
        "url",
        ["/api/v1/recipients?limit=5", "/api/v1/recipients?limit=5&zzz=1"],
    )
    async def test_once_each_passes(self, client: AsyncClient, url: str) -> None:
        """The pair: one value per key is read as before."""
        response = await client.get(url)
        assert response.status_code == 200
        assert "items" in response.json()


# ---------------------------------------------------------------------------
# Item 9 -- the insert race's one rule in messaging
# ---------------------------------------------------------------------------


async def _until_waiting(pid: list[int]) -> None:
    """Until THE session with this backend pid waits on a lock -- not
    any session of the database."""
    for _ in range(int(_BOUND / 0.02)):
        if pid:
            async with get_session_factory()() as session:
                waiting = (await session.execute(text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE pid = :pid AND wait_event_type = 'Lock' "
                    "AND datname = current_database()"
                ), {"pid": pid[0]})).scalar_one()
            if waiting:
                return
        await asyncio.sleep(0.02)
    raise AssertionError("the second session never waited on a lock")


async def _pid(session: Any) -> int:
    pid: int = (await session.execute(text("SELECT pg_backend_pid()"))).scalar_one()
    return pid


class TestTheInsertRace:
    async def test_two_creators_of_one_section(self) -> None:
        """The first creator's insert is uncommitted; the second finds
        nothing, inserts, waits on the key, loses -- and gets the first
        one's row, logged as the race. One row in the end."""
        factory = get_session_factory()
        async with factory() as first:
            first.add(Section(key="sec-race", label="A"))
            await first.flush()

            pid: list[int] = []

            async def second() -> Any:
                async with factory() as session:
                    pid.append(await _pid(session))
                    section = await get_or_create_section(
                        session, key="sec-race", label="B",
                    )
                    await session.commit()
                    return section.id

            with capture_logs() as logs:
                task = asyncio.create_task(second())
                await _until_waiting(pid)
                await first.commit()
                won = await asyncio.wait_for(task, _BOUND)
        async with factory() as session:
            rows = (await session.execute(
                select(Section.id, Section.label).where(Section.key == "sec-race"),
            )).all()
        assert rows == [(won, "A")]
        assert [e["event"] for e in logs].count("section_create_lost_race") == 1

    async def test_two_identical_roster_events(self) -> None:
        factory = get_session_factory()
        async with factory() as session:
            operator = await create_recipient(session)
            section = await get_or_create_section(session, key="sec-m", label="M")
            # A declared roster (API-1): the race is two inserts of one
            # member row. On an undeclared section the first event's
            # declaration would serialize the two before either inserts.
            section.roster_declared = True
            await session.commit()
        async with factory() as first:
            first.add(SectionMember(section_id=section.id, operator_id=operator.id))
            await first.flush()

            pid: list[int] = []

            async def second() -> None:
                async with factory() as session:
                    pid.append(await _pid(session))
                    await set_membership(
                        session, section_key="sec-m", section_label="M",
                        operator_id=operator.id, member=True,
                    )
                    await session.commit()

            with capture_logs() as logs:
                task = asyncio.create_task(second())
                await _until_waiting(pid)
                await first.commit()
                await asyncio.wait_for(task, _BOUND)
        async with factory() as session:
            count = (await session.execute(
                select(func.count()).select_from(SectionMember).where(
                    SectionMember.section_id == section.id,
                ),
            )).scalar_one()
        assert count == 1
        events = [e["event"] for e in logs]
        assert events.count("section_member_add_raced") == 1
        assert "section_member_added" not in events

    async def test_another_integrity_error_is_not_a_race(self) -> None:
        """A NOT NULL violation is raised at once, with no race line:
        only a unique violation is the race."""
        factory = get_session_factory()
        async with factory() as session:
            with capture_logs() as logs, pytest.raises(IntegrityError) as caught:
                await get_or_create_section(
                    session, key="sec-null", label=None,  # type: ignore[arg-type]
                )
        assert getattr(caught.value.orig, "pgcode", None) == "23502"
        assert "section_create_lost_race" not in [e["event"] for e in logs]
