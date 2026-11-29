# =============================================================================
# E -- the inbox's own sheet: in_app title and body, per recipient
# =============================================================================
#
# The loader takes an in_app sheet (base and overlay), checked as every
# channel's; app/engine/formatters.py InAppFormatter renders it for the
# recipient at the send, kept in in_app_texts (migration 0047) in the
# transaction of the SENT -- and again when the delivery is closed from
# the journal (TX-3); the inbox page reads the texts by primary key, its
# own statement unchanged; intake lets a request leave out a title or a
# body the default language's templates give in every channel.
#
# MUTATIONS these tests were written against (each turns one red):
#   E1  the base refuses an in_app sheet again       -> TestTheSheet
#   E2  the overlay refuses an in_app sheet          -> TestTheSheet
#   E3  an in_app leaf goes unchecked                -> TestTheSheet
#       (the set of texts of D reads it as the profile does: TestTheSheet)
#   E4  rendered in the default language, not theirs -> TestTheInbox
#   E5  the request's text over the template's       -> TestTheInbox
#   E6  a field without a template rendered empty    -> TestTheInbox
#   E7  a row written for a type without a sheet     -> TestTheInbox
#   E8  the inbox ignores the row                    -> TestTheInbox
#   E9  no row when closed from the journal          -> TestTheTornAttempt
#   E10 the unresolved paths not journaled           -> TestTheInbox
#   E11 the texts read one delivery at a time        -> TestThePage
#   E12 the page's statement joins in_app_texts      -> TestThePage
#   E13 intake lets a title go one channel lacks     -> TestIntake
#   E14 intake asks for a title every channel gives  -> TestIntake
#   E15 intake reads another language than default   -> TestIntake
#   E16 the CHECK of the row dropped                 -> TestTheTable
#   E17 the row's foreign key without CASCADE        -> TestTheTable
# FIX E #2:
#   FM1 the email closes a field despite its block   -> TestIntake
#   FM2 a type without a sheet rendered (and logged) -> TestTheLog
#   FM3 a field without a template rendered (logged) -> TestTheLog
# =============================================================================

import json
import shutil
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
import yaml
from httpx import AsyncClient
from sqlalchemy import delete, event, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from app.audience.models import Recipient
from app.audience.sync import snapshot_fingerprint
from app.core.database import get_engine, get_session_factory
from app.core.exceptions import ProfileError, ValidationError
from app.engine import processor
from app.engine.constants import (
    ChannelAnswer,
    JournalSubject,
    TargetType,
)
from app.engine.formatters import InAppFormatter, render_in_app
from app.engine.models import (
    InAppText,
    Notification,
    NotificationDelivery,
    NotificationTransition,
)
from app.engine.processor import process_pending_notifications
from app.engine.service import create_notification, list_recipient_deliveries
from app.engine.template_engine import explain_texts
from app.profile.loader import (
    FileOverlaySource,
    FileProfileSource,
    install_overlay,
    install_profile,
    load_overlay,
    load_profile,
    texts_coverage_problems,
    validate_texts,
)
from app.profile.registry import TextLayer, registry
from tests.conftest import FIXTURE_PROFILE_DIR
from tests.helpers import add_to_group, intake_fields, sql_shape
from tests.test_transition_journal import _open_gates, _poisoned_rollup

# The types of this file, beside the fixture's (category unit_updates).
_TYPES = {
    # the inbox's whole sheet
    "e_inbox": ["in_app"],
    # a sheet with a body alone
    "e_inbox_body": ["in_app"],
    # every channel of a person, each with its title and body
    "e_all": ["in_app", "telegram", "email"],
    # the email without a subject
    "e_no_subject": ["in_app", "email"],
    # the inbox's title in ru alone
    "e_partial": ["in_app"],
}
_SHEETS = {
    "en": {
        "e_inbox": {"in_app": {"title": "{who} -- en title", "body": "en body"}},
        "e_inbox_body": {"in_app": {"body": "en body of {who}"}},
        "e_all": {
            "in_app": {"title": "t", "body": "b"},
            "telegram": {"title": "t", "body": "b"},
            "email": {"subject": "s", "body": "b"},
        },
        "e_no_subject": {
            "in_app": {"title": "t", "body": "b"},
            "email": {"body": "b"},
        },
        "e_partial": {"in_app": {"body": "b"}},
    },
    "ru": {
        "e_inbox": {"in_app": {"title": "{who} -- ru title", "body": "ru body"}},
        "e_inbox_body": {"in_app": {"body": "ru body of {who}"}},
        "e_all": {
            "in_app": {"title": "t", "body": "b"},
            "telegram": {"title": "t", "body": "b"},
            "email": {"subject": "s", "body": "b"},
        },
        "e_no_subject": {
            "in_app": {"title": "t", "body": "b"},
            "email": {"body": "b"},
        },
        "e_partial": {"in_app": {"title": "ru only", "body": "b"}},
    },
}


def _profile(tmp_path: Path, sheets: dict[str, Any] = _SHEETS) -> Path:
    """The fixture profile plus this file's types and sheets."""
    root = tmp_path / "profile"
    shutil.copytree(FIXTURE_PROFILE_DIR, root)
    types = root / "types.yaml"
    doc = yaml.safe_load(types.read_text(encoding="utf-8"))
    for key, channels in _TYPES.items():
        doc["types"][key] = {"category": "unit_updates", "channels": channels}
    types.write_text(yaml.safe_dump(doc), encoding="utf-8")
    for locale, extra in sheets.items():
        path = root / "templates" / f"{locale}.yaml"
        with path.open("a", encoding="utf-8") as out:
            out.write("\n" + yaml.safe_dump(extra))
    return root


@pytest.fixture
def e_profile(tmp_path: Path) -> Any:
    registry.reset()
    install_profile(load_profile(FileProfileSource(_profile(tmp_path))))
    yield
    registry.reset()


async def _person(
    session: AsyncSession, locale: str | None, *, group: str | None = None,
) -> UUID:
    recipient = Recipient(
        id=uuid4(), version=1,
        snapshot_fingerprint=snapshot_fingerprint(
            telegram_id=None, email=None, locale=locale,
            timezone=None, active=True,
        ),
        telegram_id=None, email=None, locale=locale, active=True,
    )
    session.add(recipient)
    await session.commit()
    if group is not None:
        await add_to_group(session, group, recipient.id)
        await session.commit()
    return recipient.id


async def _job(
    session: AsyncSession, type: str, target_type: str, target_value: str,
    **letter: Any,
) -> UUID:
    fields: dict[str, Any] = {"title": "REQ title", "body": "REQ body"}
    fields.update(letter)
    job = await create_notification(
        session, **intake_fields(), type=type,
        target_type=target_type, target_value=target_value,
        action_data={"who": "Anna"}, **fields,
    )
    await session.commit()
    return job.id


async def _inbox(client: AsyncClient, recipient: UUID) -> list[tuple[str, str]]:
    answer = await client.get(f"/api/v1/recipients/{recipient}/inbox")
    assert answer.status_code == 200, answer.text
    return [(item["title"], item["body"]) for item in answer.json()["items"]]


async def _rows(nid: UUID) -> list[InAppText]:
    async with get_session_factory()() as session:
        return list((await session.execute(
            select(InAppText).join(
                NotificationDelivery,
                NotificationDelivery.id == InAppText.delivery_id,
            ).where(NotificationDelivery.notification_id == nid)
        )).scalars().all())


# -----------------------------------------------------------------------------
# item 1 -- the sheet
# -----------------------------------------------------------------------------


class TestTheSheet:
    def test_a_base_sheet_loads(self, tmp_path: Path) -> None:
        templates = load_profile(FileProfileSource(_profile(tmp_path))).templates
        assert templates["ru"]["e_inbox"]["in_app"] == {
            "title": "{who} -- ru title", "body": "ru body",
        }

    @pytest.mark.parametrize("leaf,said", [
        ("{who:Z}", "e_inbox.in_app.title"),
        ("   ", "e_inbox.in_app.title is blank"),
    ])
    def test_a_broken_leaf_is_refused(
        self, tmp_path: Path, leaf: str, said: str,
    ) -> None:
        sheets = json.loads(json.dumps(_SHEETS))
        sheets["en"]["e_inbox"]["in_app"]["title"] = leaf
        with pytest.raises(ProfileError) as caught:
            load_profile(FileProfileSource(_profile(tmp_path, sheets)))
        assert said in str(caught.value)

    def test_a_set_of_texts_takes_it_and_covers_it(self, tmp_path: Path) -> None:
        """The set of texts (D) reads sheets the way the profile does:
        an in_app sheet is taken, and every language of LANGUAGES has
        to carry it once the set has one."""
        texts = tmp_path / "texts"
        texts.mkdir()
        for locale in ("en", "ru"):
            (texts / f"{locale}.yaml").write_text(
                yaml.safe_dump({"e_inbox": _SHEETS[locale]["e_inbox"]}),
                encoding="utf-8",
            )
        assert validate_texts(texts) == ()
        templates = {"en": {"e_inbox": {"in_app": {"title": "t"}}}}
        (missing,) = texts_coverage_problems(templates, ["en", "ru"])
        assert "ru.yaml: e_inbox.in_app is missing" in missing

    def test_the_overlay_replaces_an_in_app_leaf(self, tmp_path: Path) -> None:
        base_dir = _profile(tmp_path)
        overlay_dir = tmp_path / "overlay"
        overlay_dir.mkdir()
        (overlay_dir / "en.yaml").write_text(
            'e_inbox: {in_app: {title: "OVL {who}"}}', encoding="utf-8",
        )
        base = load_profile(FileProfileSource(base_dir))
        overlay = load_overlay(FileOverlaySource(overlay_dir), base)
        registry.reset()
        try:
            install_profile(base)
            install_overlay(overlay)
            texts = explain_texts("e_inbox", "in_app")
            assert texts["title"].layer is TextLayer.OVERLAY
            assert texts["body"].layer is TextLayer.PROFILE
        finally:
            registry.reset()


# -----------------------------------------------------------------------------
# item 2 -- rendered per recipient, kept, shown
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("e_profile")
class TestTheInbox:
    async def test_each_recipient_reads_it_in_their_language(
        self, db_session: AsyncSession, client: AsyncClient,
    ) -> None:
        """One job, two recipients: en and ru -- each their own text,
        the template's over the request's."""
        group = f"e-{uuid4()}"
        en = await _person(db_session, "en", group=group)
        ru = await _person(db_session, "ru", group=group)
        nid = await _job(db_session, "e_inbox", TargetType.GROUP, group)
        await process_pending_notifications()
        assert await _inbox(client, en) == [("Anna -- en title", "en body")]
        assert await _inbox(client, ru) == [("Anna -- ru title", "ru body")]
        assert len(await _rows(nid)) == 2

    @pytest.mark.parametrize("locale", ["uk", None])
    async def test_a_language_without_a_sheet_takes_the_default(
        self, db_session: AsyncSession, client: AsyncClient,
        locale: str | None,
    ) -> None:
        rid = await _person(db_session, locale)
        await _job(db_session, "e_inbox", TargetType.USER, str(rid))
        await process_pending_notifications()
        assert await _inbox(client, rid) == [("Anna -- en title", "en body")]

    async def test_a_field_without_a_template_is_the_request_s(
        self, db_session: AsyncSession, client: AsyncClient,
    ) -> None:
        rid = await _person(db_session, "ru")
        nid = await _job(db_session, "e_inbox_body", TargetType.USER, str(rid))
        await process_pending_notifications()
        assert await _inbox(client, rid) == [("REQ title", "ru body of Anna")]
        (row,) = await _rows(nid)
        assert (row.title, row.body) == (None, "ru body of Anna")

    async def test_a_type_without_a_sheet_is_as_before(
        self, db_session: AsyncSession, client: AsyncClient,
    ) -> None:
        rid = await _person(db_session, "ru")
        nid = await _job(db_session, "unit_event_in_app", TargetType.USER, str(rid))
        await process_pending_notifications()
        assert await _inbox(client, rid) == [("REQ title", "REQ body")]
        assert await _rows(nid) == []

    async def test_a_variable_not_sent_is_its_placeholder_and_journaled(
        self, db_session: AsyncSession, client: AsyncClient,
    ) -> None:
        rid = await _person(db_session, "en")
        job = await create_notification(
            db_session, **intake_fields(), type="e_inbox",
            target_type=TargetType.USER, target_value=str(rid),
            title="T", body="B", action_data={"other": 1},
        )
        await db_session.commit()
        await process_pending_notifications()
        assert await _inbox(client, rid) == [("{who} -- en title", "en body")]
        async with get_session_factory()() as session:
            (answer,) = (await session.execute(
                select(NotificationTransition).where(
                    NotificationTransition.notification_id == job.id,
                    NotificationTransition.subject == JournalSubject.CHANNEL,
                )
            )).scalars().all()
        assert answer.outcome == ChannelAnswer.ACCEPTED
        assert answer.template_unresolved == ["who"]


@pytest.mark.usefixtures("e_profile")
class TestTheTornAttempt:
    async def test_closed_from_the_journal_it_keeps_its_text(
        self, db_session: AsyncSession, client: AsyncClient,
    ) -> None:
        """The attempt that rendered the text tore after the channel's
        answer: its row went with the rollback. The next attempt closes
        the delivery from the journal and renders the text again."""
        rid = await _person(db_session, "ru")
        nid = await _job(db_session, "e_inbox", TargetType.USER, str(rid))
        with patch.object(processor, "rollup_notification", _poisoned_rollup):
            await process_pending_notifications()
        assert await _rows(nid) == []
        await _open_gates()
        await process_pending_notifications()
        assert await _inbox(client, rid) == [("Anna -- ru title", "ru body")]
        assert len(await _rows(nid)) == 1


@pytest.mark.usefixtures("e_profile")
class TestThePage:
    async def test_one_read_of_the_texts_and_the_page_as_it_was(
        self, db_session: AsyncSession,
    ) -> None:
        """Three entries: the page's own statement names no in_app_texts,
        and their texts come in one more statement, the ids one array."""
        rid = await _person(db_session, "en")
        for _ in range(3):
            await _job(db_session, "e_inbox", TargetType.USER, str(rid))
        await process_pending_notifications()
        seen: list[tuple[str, Any]] = []

        def record(conn: Any, cursor: Any, statement: str, parameters: Any,
                   context: Any, executemany: bool) -> None:
            seen.append((statement, parameters))

        engine = get_engine().sync_engine
        async with get_session_factory()() as session:
            event.listen(engine, "before_cursor_execute", record)
            try:
                items, _ = await list_recipient_deliveries(
                    session, rid, channel_filter="in_app",
                )
            finally:
                event.remove(engine, "before_cursor_execute", record)
        assert [item["title"] for item in items] == ["Anna -- en title"] * 3
        assert len(seen) == 2
        (page, _), (texts, parameters) = seen
        assert "in_app_texts" not in page
        assert sql_shape(page).table == "notification_deliveries"
        assert sql_shape(texts).table == "in_app_texts"
        (ids,) = parameters
        assert sorted(ids) == sorted(item["id"] for item in items)

    @pytest.mark.usefixtures("pristine_tables")
    async def test_the_texts_are_read_by_their_primary_key(
        self, db_session: AsyncSession,
    ) -> None:
        """On a table of thousands of rows, analyzed: the read of a
        page's texts is an index scan of in_app_texts_pkey, no scan of
        the table."""
        rid = await _person(db_session, "en")
        for _ in range(3):
            await _job(db_session, "e_inbox", TargetType.USER, str(rid))
        await process_pending_notifications()
        async with get_session_factory()() as session:
            await session.execute(text(
                "INSERT INTO notification_deliveries "
                "(id, notification_id, recipient_id, channel, status, attempts, "
                "rate_limit_deferrals, created_at) "
                "SELECT gen_random_uuid(), d.notification_id, d.recipient_id, "
                "'in_app', 'suppressed', 0, 0, now() "
                "FROM notification_deliveries d, generate_series(1, 2000)"
            ))
            await session.execute(text(
                "INSERT INTO in_app_texts (delivery_id, body) "
                "SELECT id, 'x' FROM notification_deliveries "
                "WHERE id NOT IN (SELECT delivery_id FROM in_app_texts)"
            ))
            await session.execute(text("ANALYZE in_app_texts"))
            await session.commit()
        seen: list[tuple[str, Any]] = []

        def record(conn: Any, cursor: Any, statement: str, parameters: Any,
                   context: Any, executemany: bool) -> None:
            seen.append((statement, parameters))

        engine = get_engine().sync_engine
        async with get_session_factory()() as session:
            event.listen(engine, "before_cursor_execute", record)
            try:
                await list_recipient_deliveries(session, rid, channel_filter="in_app")
            finally:
                event.remove(engine, "before_cursor_execute", record)
            statement, parameters = seen[-1]
            raw = await session.connection()
            plan = (await raw.exec_driver_sql(
                "EXPLAIN (FORMAT JSON) " + statement, parameters,
            )).scalar_one()
        root = (json.loads(plan) if isinstance(plan, str) else plan)[0]["Plan"]

        def nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
            out = [node]
            for child in node.get("Plans", []):
                out.extend(nodes(child))
            return out

        on_texts = [n for n in nodes(root) if n.get("Relation Name") == "in_app_texts"]
        assert on_texts
        assert {n["Node Type"] for n in on_texts} <= {
            "Index Scan", "Index Only Scan", "Bitmap Heap Scan",
        }
        index_names = {
            n.get("Index Name") for n in nodes(root) if n.get("Index Name")
        }
        assert index_names == {"in_app_texts_pkey"}


# -----------------------------------------------------------------------------
# item 2 -- the table
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("e_profile")
class TestTheTable:
    async def test_a_row_holds_one_field_at_least(
        self, db_session: AsyncSession,
    ) -> None:
        """The twin with NULL: one field NULL is a row, both is not."""
        rid = await _person(db_session, "en")
        nid = await _job(db_session, "unit_event_in_app", TargetType.USER, str(rid))
        await process_pending_notifications()
        (delivery_id,) = (await db_session.execute(
            select(NotificationDelivery.id)
            .where(NotificationDelivery.notification_id == nid)
        )).scalars().all()
        db_session.add(InAppText(delivery_id=delivery_id, title=None, body="b"))
        await db_session.commit()
        await db_session.execute(delete(InAppText))
        await db_session.commit()
        db_session.add(InAppText(delivery_id=delivery_id, title=None, body=None))
        with pytest.raises(IntegrityError, match="ck_in_app_texts_some"):
            await db_session.commit()

    async def test_the_row_goes_with_its_job(
        self, db_session: AsyncSession,
    ) -> None:
        rid = await _person(db_session, "en")
        nid = await _job(db_session, "e_inbox", TargetType.USER, str(rid))
        await process_pending_notifications()
        assert len(await _rows(nid)) == 1
        await db_session.execute(delete(Notification).where(Notification.id == nid))
        await db_session.commit()
        assert (await db_session.execute(select(InAppText))).all() == []


# -----------------------------------------------------------------------------
# item 3 -- intake
# -----------------------------------------------------------------------------


@pytest.mark.usefixtures("e_profile")
class TestIntake:
    async def test_every_channel_closed_takes_neither(
        self, db_session: AsyncSession,
    ) -> None:
        rid = await _person(db_session, "en")
        job = await create_notification(
            db_session, **intake_fields(), type="e_all",
            target_type=TargetType.USER, target_value=str(rid),
            title=None, body=None,
        )
        await db_session.commit()
        assert (job.title, job.body) == ("", "")

    async def test_the_email_without_a_subject_needs_the_title(
        self, db_session: AsyncSession,
    ) -> None:
        """The body is closed in both channels: left out, taken. The
        title is not (no email subject): left out, refused by name."""
        rid = await _person(db_session, "en")
        job = await create_notification(
            db_session, **intake_fields(), type="e_no_subject",
            target_type=TargetType.USER, target_value=str(rid), title="T",
            body=None,
        )
        assert (job.title, job.body) == ("T", "")
        with pytest.raises(ValidationError, match=r"the request needs title$"):
            await create_notification(
                db_session, **intake_fields(), type="e_no_subject",
                target_type=TargetType.USER, target_value=str(rid),
                title=None, body="B",
            )

    async def test_a_field_of_another_language_closes_nothing(
        self, db_session: AsyncSession,
    ) -> None:
        """The title is in ru alone; the default language is en."""
        rid = await _person(db_session, "ru")
        with pytest.raises(ValidationError, match=r"the request needs title$"):
            await create_notification(
                db_session, **intake_fields(), type="e_partial",
                target_type=TargetType.USER, target_value=str(rid),
                title=None, body="B",
            )

    async def test_a_type_without_a_sheet_needs_both_as_before(
        self, db_session: AsyncSession,
    ) -> None:
        rid = await _person(db_session, "en")
        with pytest.raises(
            ValidationError, match=r"the request needs title, body$",
        ):
            await create_notification(
                db_session, **intake_fields(), type="unit_event_in_app",
                target_type=TargetType.USER, target_value=str(rid),
                title=None, body=None,
            )


    async def test_an_email_block_closes_nothing(
        self, db_session: AsyncSession,
    ) -> None:
        """With its own email block the request's email renders no
        template, so the email closes neither field: both stay required,
        as the contract says. The pair: without the block the same type
        takes neither (test_every_channel_closed_takes_neither)."""
        rid = await _person(db_session, "en")
        block = {"subject": "S", "text": "T"}
        with pytest.raises(
            ValidationError, match=r"the request needs title, body$",
        ):
            await create_notification(
                db_session, **intake_fields(), type="e_all",
                target_type=TargetType.USER, target_value=str(rid),
                title=None, body=None, email=block,
            )
        with pytest.raises(ValidationError, match=r"the request needs body$"):
            await create_notification(
                db_session, **intake_fields(), type="e_all",
                target_type=TargetType.USER, target_value=str(rid),
                title="T", body=None, email=block,
            )


def _letter(type: str) -> tuple[Notification, NotificationDelivery, Recipient]:
    notification = Notification(
        id=uuid4(), type=type, title="REQ title", body="REQ body",
        action_data={"who": "Anna"},
    )
    delivery = NotificationDelivery(
        id=uuid4(), notification_id=notification.id, recipient_id=uuid4(),
        channel="in_app",
    )
    recipient = Recipient(id=delivery.recipient_id, locale="ru", active=True)
    return notification, delivery, recipient


@pytest.mark.usefixtures("e_profile")
class TestTheLog:
    """An in_app sheet is optional, field by field: a type without one
    (every type of velo and aivis today) and a field one lacks are no
    event -- no render, no line in the log but the delivery's own."""

    @pytest.mark.parametrize("type,letter", [
        ("unit_event_in_app", None),
        ("e_inbox_body", (None, "ru body of Anna")),
        ("e_inbox", ("Anna -- ru title", "ru body")),
    ])
    async def test_one_line_whatever_the_sheet(
        self, type: str, letter: tuple[str | None, str] | None,
    ) -> None:
        notification, delivery, recipient = _letter(type)
        with capture_logs() as logs:
            answer = await InAppFormatter().deliver(
                notification, delivery, recipient,
            )
        assert [e["event"] for e in logs] == ["in_app_delivery"]
        rendered = render_in_app(notification, recipient)
        if letter is None:
            assert answer is True and rendered is None
        else:
            assert rendered is not None
            assert (rendered.title, rendered.body) == letter
