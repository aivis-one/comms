"""O-3: the roles of a person in the address book.

A recipient's snapshot -- the user_upserted event and PUT
/api/v1/recipients/{id} alike -- may carry `roles`: at most 16 names of
roles of the AI clients' door, each once; the one field it may leave out,
and leaving it out (or []) is no role. An applied snapshot REPLACES the
stored roles (recipient_roles, migration 0052) under the recipient's row;
a replay writes nothing; the roles are in the snapshot's digest only when
there are any, so a snapshot of before O-3 digests as it did. A role is
kept as sent (the owner's decision, 08.12): one the profile's door does
not know gives no right and one line of the log. Forgetting deletes them.
The rights a person may give are the union of their roles' (rights_of).

Mutations (one run, each red here): a role named twice taken (Mr1), a
role not of the form of a name taken (Mr2), a snapshot without the field
that keeps the roles (Mr3), an unknown role that gives rights (Mr4), the
intersection for the union (Mr5), the roles out of the digest (Mr6), the
key in the digest with no role (Mr7), forgetting that keeps them (Mr8),
PUT that does not pass them (Mr9), the count's bound by one (Mr10, in
tests/test_event_bounds.py), no line of an unknown role (Mr11), the roles
deleted before the tombstone (Mr12 -- the race below builds its
deadlock), the CHECK of the form taken out (Mr13).
"""

import asyncio
import hashlib
import json
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from app.audience.models import Recipient, RecipientRole
from app.audience.sync import (
    apply_snapshot,
    recipient_roles,
    roles_of_snapshot,
    snapshot_fingerprint,
)
from app.core.constants import MAX_RECIPIENT_ROLES
from app.core.database import get_session_factory
from app.core.exceptions import (
    RecipientDeletedError,
    SnapshotConflictError,
    StaleSnapshotError,
    ValidationError,
)
from app.forgetting import forget_recipient
from app.profile.oauth import OAuthDoor, OAuthGrants, rights_of
from app.profile.registry import registry
from app.transport.events import UserUpserted, parse_event
from app.transport.handlers import handle_event

_DOOR = OAuthDoor(
    grants=OAuthGrants(
        scopes=("read", "diary:write", "export"),
        roles={"user": ("read", "diary:write"), "admin": ("read", "export")},
    ),
    texts={},
    page=None,
)


def _event(recipient_id: UUID, version: int, **extra: Any) -> dict[str, Any]:
    return {
        "event": "user_upserted",
        "data": json.dumps({
            "v": 1, "recipient_id": str(recipient_id), "version": version,
            "telegram_id": None, "email": None, "locale": "en",
            "timezone": None, "active": True, **extra,
        }),
    }


def _fields(**roles: Any) -> dict[str, Any]:
    return {
        "telegram_id": None, "email": None, "locale": "en", "timezone": None,
        "active": True, **roles,
    }


async def _roles(recipient_id: UUID) -> tuple[str, ...]:
    async with get_session_factory()() as session:
        return await recipient_roles(session, recipient_id)


@pytest.fixture
def door() -> Any:
    """The profile's door installed beside the fixture profile."""
    registry.register_oauth(_DOOR)
    yield _DOOR
    registry.register_oauth(None)


# ---------------------------------------------------------------------------
# the field: the event and PUT, one rule
# ---------------------------------------------------------------------------


class TestTheField:
    def test_absent_and_empty_are_no_role(self) -> None:
        rid = uuid4()
        absent = parse_event(_event(rid, 1))
        empty = parse_event(_event(rid, 1, roles=[]))
        assert isinstance(absent, UserUpserted) and isinstance(empty, UserUpserted)
        assert absent.roles == empty.roles == ()

    def test_a_set_sorted(self) -> None:
        parsed = parse_event(_event(uuid4(), 1, roles=["user", "admin", "a.b:c-d_1"]))
        assert isinstance(parsed, UserUpserted)
        assert parsed.roles == ("a.b:c-d_1", "admin", "user")

    @pytest.mark.parametrize(("roles", "problem"), [
        (None, "field 'roles' must be a list"),
        ("user", "field 'roles' must be a list"),
        ({"user": True}, "field 'roles' must be a list"),
        ([7], "field 'roles[]' is no name of a role"),
        (["User"], "field 'roles[]' is no name of a role"),
        (["a role"], "field 'roles[]' is no name of a role"),
        ([""], "field 'roles[]' is no name of a role"),
        (["user", "user"], "field 'roles' names a role twice"),
        ([f"r{i}" for i in range(MAX_RECIPIENT_ROLES + 1)],
         f"field 'roles' holds more than {MAX_RECIPIENT_ROLES} roles"),
    ], ids=lambda value: str(value)[:24])
    def test_the_event_refuses(self, roles: Any, problem: str) -> None:
        """Mr1, Mr2. The product's input: the event refused, naming the
        field."""
        with pytest.raises(ValidationError) as caught:
            parse_event(_event(uuid4(), 1, roles=roles))
        assert problem in str(caught.value)

    def test_the_rule_is_one(self) -> None:
        """Both paths call it: the same value refused the same way."""
        with pytest.raises(ValidationError, match="names a role twice"):
            roles_of_snapshot(["a", "a"], "here")
        assert roles_of_snapshot(["b", "a"], "here") == ("a", "b")

    async def test_put_takes_them_and_refuses_alike(self, client: AsyncClient) -> None:
        """Mr9. PUT carries the roles, by the same rule; its answer is the
        contact's as before -- no `roles` in it."""
        rid = uuid4()
        body = {"version": 1, **_fields(), "roles": ["user", "admin"]}
        answer = await client.put(f"/api/v1/recipients/{rid}", json=body)
        assert answer.status_code == 200, answer.text
        assert "roles" not in answer.json()
        assert await _roles(rid) == ("admin", "user")
        refused = await client.put(
            f"/api/v1/recipients/{rid}",
            json={**body, "version": 2, "roles": ["user", "user"]},
        )
        assert refused.status_code == 422
        assert "names a role twice" in refused.text
        bad_null = await client.put(
            f"/api/v1/recipients/{rid}", json={**body, "version": 2, "roles": None},
        )
        assert bad_null.status_code == 422
        assert await _roles(rid) == ("admin", "user")

    @pytest.mark.parametrize(("roles", "text"), [
        (None, "field 'roles' must be a list"),
        ([f"r{i}" for i in range(MAX_RECIPIENT_ROLES + 1)],
         f"field 'roles' holds more than {MAX_RECIPIENT_ROLES} roles"),
        (["User"], "field 'roles[]' is no name of a role -- lower-case letters, "
                   "digits and _ . : -, 1..64"),
        (["user", "user"], "field 'roles' names a role twice"),
    ], ids=["no-list", "too-many", "no-name", "twice"])
    async def test_put_refuses_with_the_rules_text(
        self, client: AsyncClient, roles: Any, text: str,
    ) -> None:
        """FIX O-3: the refusal of PUT carries the rule's text of the
        exception (exception_text, DB-1), byte for byte the text the rule
        writes -- the sanitizer finds nothing in any of the four forms.
        Mutation Mf2: another text in the validator."""
        answer = await client.put(
            f"/api/v1/recipients/{uuid4()}",
            json={"version": 1, **_fields(), "roles": roles},
        )
        assert answer.status_code == 422
        assert answer.json()["error"]["fields"] == [{
            "loc": ["body", "roles"],
            "message": f"Value error, PUT /api/v1/recipients: {text}",
        }]

    async def test_put_without_them_is_no_role(self, client: AsyncClient) -> None:
        """Mr3 on the synchronous path: a newer snapshot without the field
        replaces the roles with none."""
        rid = uuid4()
        await client.put(
            f"/api/v1/recipients/{rid}",
            json={"version": 1, **_fields(), "roles": ["user"]},
        )
        answer = await client.put(
            f"/api/v1/recipients/{rid}", json={"version": 2, **_fields()},
        )
        assert answer.status_code == 200
        assert await _roles(rid) == ()


# ---------------------------------------------------------------------------
# the store: replaced by every applied snapshot
# ---------------------------------------------------------------------------


class TestTheStore:
    async def test_the_event_stores_and_replaces(
        self, db_session: AsyncSession,
    ) -> None:
        """Mr3. v1 two roles, v2 another, v3 none (the field absent), v4
        [] after v4's one."""
        rid = uuid4()
        steps: list[tuple[dict[str, Any], tuple[str, ...]]] = [
            ({"roles": ["user", "admin"]}, ("admin", "user")),
            ({"roles": ["user"]}, ("user",)),
            ({}, ()),
            ({"roles": ["admin"]}, ("admin",)),
            ({"roles": []}, ()),
        ]
        for version, (extra, stored) in enumerate(steps, start=1):
            await handle_event(db_session, parse_event(_event(rid, version, **extra)))
            assert await recipient_roles(db_session, rid) == stored, version

    async def test_a_replay_in_another_order_is_a_replay(
        self, db_session: AsyncSession,
    ) -> None:
        """REPEAT: the same version, the same roles in another order."""
        rid = uuid4()
        await apply_snapshot(
            db_session, recipient_id=rid, version=1, **_fields(roles=("a", "b")),
        )
        with capture_logs() as logs:
            await apply_snapshot(
                db_session, recipient_id=rid, version=1,
                **_fields(roles=roles_of_snapshot(["b", "a"], "x")),
            )
        assert [e["event"] for e in logs] == ["recipient_snapshot_replayed"]

    async def test_the_same_version_with_other_roles_is_a_conflict(
        self, db_session: AsyncSession,
    ) -> None:
        """Mr6. The roles are in the digest."""
        rid = uuid4()
        await apply_snapshot(
            db_session, recipient_id=rid, version=1, **_fields(roles=("a",)),
        )
        with pytest.raises(SnapshotConflictError):
            await apply_snapshot(
                db_session, recipient_id=rid, version=1, **_fields(roles=("b",)),
            )
        assert await recipient_roles(db_session, rid) == ("a",)

    async def test_a_stale_snapshot_leaves_them(self, db_session: AsyncSession) -> None:
        rid = uuid4()
        await apply_snapshot(
            db_session, recipient_id=rid, version=2, **_fields(roles=("a",)),
        )
        with pytest.raises(StaleSnapshotError):
            await apply_snapshot(
                db_session, recipient_id=rid, version=1, **_fields(roles=()),
            )
        assert await recipient_roles(db_session, rid) == ("a",)

    def test_no_role_digests_as_before(self) -> None:
        """Mr7. A snapshot with no role digests as one written before O-3
        -- its replay is a replay, never a conflict; with roles, other."""
        fields = _fields()
        # The digest as it was written before O-3, by hand: the five
        # fields, canonically encoded -- not this function asked twice.
        before = hashlib.sha256(json.dumps(
            fields, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        ).encode("utf-8")).hexdigest()
        assert snapshot_fingerprint(**fields) == before
        assert snapshot_fingerprint(**fields, roles=()) == before
        assert snapshot_fingerprint(**fields, roles=("a",)) != before
        assert snapshot_fingerprint(**fields, roles=("a", "b")) == (
            snapshot_fingerprint(**fields, roles=("b", "a"))
        )

    async def test_forgetting_deletes_them(self, db_session: AsyncSession) -> None:
        """Mr8. The tombstone stays; the roles go, and come back by no
        snapshot."""
        rid = uuid4()
        await apply_snapshot(
            db_session, recipient_id=rid, version=1, **_fields(roles=("a", "b")),
        )
        assert await forget_recipient(db_session, recipient_id=rid, version=2)
        assert await recipient_roles(db_session, rid) == ()
        assert (await db_session.get(Recipient, rid)) is not None
        with pytest.raises(RecipientDeletedError):
            await apply_snapshot(
                db_session, recipient_id=rid, version=3, **_fields(roles=("a",)),
            )

    async def test_inactive_keeps_them(self, db_session: AsyncSession) -> None:
        """`active: false` is a snapshot like another: its roles stored as
        sent (what the door does with an inactive person is O-9's)."""
        rid = uuid4()
        await apply_snapshot(
            db_session, recipient_id=rid, version=1,
            **{**_fields(roles=("a",)), "active": False},
        )
        assert await recipient_roles(db_session, rid) == ("a",)

    async def test_the_database_holds_the_form(self, db_session: AsyncSession) -> None:
        """Mr13. CHECK ck_recipient_roles_role: a role not of the form is
        refused by the database itself. The pair: a good one is taken."""
        rid = uuid4()
        await apply_snapshot(
            db_session, recipient_id=rid, version=1, **_fields(roles=()),
        )
        db_session.add(RecipientRole(recipient_id=rid, role="good:role"))
        await db_session.flush()
        db_session.add(RecipientRole(recipient_id=rid, role="Bad Role"))
        with pytest.raises(IntegrityError, match="ck_recipient_roles_role"):
            await db_session.flush()
        await db_session.rollback()


# ---------------------------------------------------------------------------
# the unknown role and the rights
# ---------------------------------------------------------------------------


class TestTheRights:
    def test_the_union(self) -> None:
        """Mr5. Two roles: every right of either, each once."""
        assert rights_of(("user", "admin"), _DOOR) == {"read", "diary:write", "export"}
        assert rights_of(("user",), _DOOR) == {"read", "diary:write"}

    def test_an_unknown_role_gives_nothing(self) -> None:
        """Mr4."""
        assert rights_of(("ghost",), _DOOR) == frozenset()
        assert rights_of(("ghost", "admin"), _DOOR) == {"read", "export"}

    def test_no_door_nothing(self) -> None:
        assert rights_of(("user", "admin"), None) == frozenset()
        assert rights_of((), _DOOR) == frozenset()

    async def test_the_role_taken_out_of_the_profile(
        self, db_session: AsyncSession, door: OAuthDoor,
    ) -> None:
        """Mr11. done-when 3, the owner's decision (b): the product's
        profile no longer has the role its person still has -- the
        snapshot is taken, the contact updated, the roles kept as sent, the
        unknown one said in one line and giving no right."""
        rid = uuid4()
        await apply_snapshot(
            db_session, recipient_id=rid, version=1, **_fields(roles=("user",)),
        )
        with capture_logs() as logs:
            updated = await apply_snapshot(
                db_session, recipient_id=rid, version=2,
                **{**_fields(roles=("ghost", "user")), "email": "new@example.test",
                   "active": False},
            )
        assert (updated.email, updated.active) == ("new@example.test", False)
        stored = await recipient_roles(db_session, rid)
        assert stored == ("ghost", "user")
        unknown = [e for e in logs if e["event"] == "recipient_role_unknown"]
        assert unknown == [{
            "event": "recipient_role_unknown", "log_level": "warning",
            "recipient_id": str(rid), "roles": ["ghost"],
        }]
        assert rights_of(stored, registry.oauth_door()) == {"read", "diary:write"}

    async def test_without_a_door_no_line(self, db_session: AsyncSession) -> None:
        """The option off: no door, nothing to judge -- the roles stored,
        no line, no right."""
        assert registry.oauth_door() is None
        rid = uuid4()
        with capture_logs() as logs:
            await apply_snapshot(
                db_session, recipient_id=rid, version=1, **_fields(roles=("ghost",)),
            )
        assert "recipient_role_unknown" not in [e["event"] for e in logs]
        assert await recipient_roles(db_session, rid) == ("ghost",)
        assert rights_of(("ghost",), registry.oauth_door()) == frozenset()


# ---------------------------------------------------------------------------
# the races, on real sessions
# ---------------------------------------------------------------------------


async def _until_waiting_on(pid: int, task: asyncio.Task[Any]) -> None:
    """Until a backend waits on `pid` -- by pg_blocking_pids, not a sleep."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 10.0
    while True:
        async with get_session_factory()() as s:
            waiting = await s.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "AND CAST(:holder AS integer) = ANY(pg_blocking_pids(pid))"
                ),
                {"holder": pid},
            )
        if waiting:
            return
        assert not task.done(), f"the second ended without waiting: {task.result()!r}"
        assert loop.time() < deadline, "the second never waited"
        await asyncio.sleep(0.02)


async def _committed_person(roles: tuple[str, ...]) -> UUID:
    rid = uuid4()
    async with get_session_factory()() as s:
        await apply_snapshot(s, recipient_id=rid, version=1, **_fields(roles=roles))
        await s.commit()
    return rid


async def _holding_the_row(
    rid: UUID,
    second: Callable[[AsyncSession], Awaitable[Any]],
    then: Callable[[AsyncSession], Awaitable[Any]],
) -> Any:
    """Session A takes the recipient's row as a snapshot does; session B
    runs `second` and waits on A; A runs `then` and commits; B's result."""
    factory = get_session_factory()
    async with factory() as a, factory() as b:
        await a.get(Recipient, rid, with_for_update={"key_share": True})
        pid = await a.scalar(text("SELECT pg_backend_pid()"))

        async def run_b() -> Any:
            result = await second(b)
            await b.commit()
            return result

        task = asyncio.create_task(run_b())
        await _until_waiting_on(pid, task)
        await then(a)
        await a.commit()
        return await task


class TestTheRaces:
    async def test_a_snapshot_and_a_forgetting(self) -> None:
        """Mr12. A holds the row and replaces the roles; B, forgetting,
        waits on the row -- before it touches a role -- and then deletes
        them: the tombstone with no role, and no deadlock. With the roles
        deleted before the tombstone, B would hold the roles' rows while
        waiting on the row A holds, and A, replacing them, on B: a cycle
        of waits, cut by whichever of lock_timeout (55P03) and the
        deadlock check (40P01) comes first -- either way an error here."""
        rid = await _committed_person(("a", "b"))
        forgotten = await _holding_the_row(
            rid,
            lambda b: forget_recipient(b, recipient_id=rid, version=3),
            lambda a: apply_snapshot(
                a, recipient_id=rid, version=2, **_fields(roles=("c",)),
            ),
        )
        assert forgotten is True
        assert await _roles(rid) == ()
        async with get_session_factory()() as s:
            row = await s.get(Recipient, rid)
            assert row is not None and row.deleted_at is not None

    async def test_two_snapshots_of_one_person(self) -> None:
        """Two writers of one person queue on its row: the newer roles
        stand, whichever came second -- the older is stale."""
        rid = await _committed_person(("a",))
        with pytest.raises(StaleSnapshotError):
            await _holding_the_row(
                rid,
                lambda b: apply_snapshot(
                    b, recipient_id=rid, version=2, **_fields(roles=("b",)),
                ),
                lambda a: apply_snapshot(
                    a, recipient_id=rid, version=3, **_fields(roles=("c", "d")),
                ),
            )
        assert await _roles(rid) == ("c", "d")

    async def test_two_snapshots_of_a_new_id(self) -> None:
        """The insert race: two first snapshots of one id at once -- the
        roles of the newer stand, one set, in either order."""
        rid = uuid4()
        factory = get_session_factory()

        async def write(version: int, roles: tuple[str, ...]) -> None:
            async with factory() as s:
                try:
                    await apply_snapshot(
                        s, recipient_id=rid, version=version, **_fields(roles=roles),
                    )
                    await s.commit()
                except StaleSnapshotError:
                    await s.rollback()

        await asyncio.gather(write(1, ("old",)), write(2, ("new", "two")))
        assert await _roles(rid) == ("new", "two")
        async with factory() as s:
            count = len((await s.scalars(
                select(RecipientRole).where(RecipientRole.recipient_id == rid),
            )).all())
        assert count == 2
