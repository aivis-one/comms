"""O-9: the connections of the AI clients for the product -- the listing,
the revocation by the API, the revocation and the erasure by the address
book's two write paths, the purge.

The API's routes of the option `oauth` are put in the suite's application
for each test, as app/main.py includes them with the option on; the
address book is written as the product writes it -- the events through
the consumer's handler, PUT and DELETE through the API. The suite runs
with the option off: the events revoke and erase whatever it is.

A connection is made as /token makes one (app/oauth/tokens.py exchange)
from a code of the consent's form.

Mutations (one run, each red here):
  Mo1  a revoked connection listed          Mo8  the forgotten keep their rows
  Mo1b a dead connection listed             Mo9  a dead connection not marked
  Mo2  the revocation by a client takes     Mo10 the exchange reads the person
       another                                   without FOR SHARE
  Mo3  a repeat counts again                Mo11 another person's connection
  Mo4  active: false revokes nothing             listed
  Mo5  user_deleted erases nothing          Mo12 the name and logo not the copy's
  Mo6  the event leaves the refresh tokens  Mo13 refreshed_at not the live
  Mo7  the purge deletes one revoked              token's
       less than 30 days ago                Mo14 PUT past take_snapshot
"""

import asyncio
import hashlib
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import text

from app import worker
from app.api import oauth as oauth_api
from app.core.database import get_session_factory
from app.core.exceptions import StaleSnapshotError
from app.forgetting import forget_recipient, take_snapshot
from app.main import app
from app.oauth import tokens
from app.oauth.cimd import Client
from app.oauth.copies import store_copy
from app.oauth.keys import ensure_keys
from app.oauth.tokens import revoke_of_person
from app.profile.registry import registry
from app.transport.events import UserDeleted, UserUpserted
from app.transport.handlers import handle_event
from tests.helpers import next_snapshot_version, upsert_snapshot
from tests.test_oauth_tokens import (
    _CALLBACK,
    _CHALLENGE,
    _CLIENT_ID,
    _DOOR,
    _ISSUER,
    _RESOURCE,
    _VERIFIER,
)

_OTHER = "https://other.unit.example/c.json"
_LOGO = "https://client.unit.example/logo.png"


@pytest.fixture(autouse=True)
async def door() -> AsyncIterator[None]:
    """The door installed, the keys made, the routes of `oauth` in the
    suite's application; all taken back after."""
    registry.register_oauth(_DOOR)
    await ensure_keys()
    routes = app.router.routes
    before = list(routes)
    app.include_router(oauth_api.router)
    yield
    routes[:] = before
    registry.register_oauth(None)


async def _person(roles: tuple[str, ...] = ("user",)) -> UUID:
    rid = uuid4()
    async with get_session_factory()() as session:
        await upsert_snapshot(session, **{
            "recipient_id": rid, "telegram_id": None, "email": None,
            "locale": "en", "timezone": None, "active": True, "roles": roles,
        })
        await session.commit()
    return rid


async def _code(rid: UUID, client: str) -> str:
    code = uuid4().hex + uuid4().hex
    async with get_session_factory()() as session:
        await session.execute(text(
            "INSERT INTO oauth_authorization_codes (key_hash, client_id,"
            " redirect_uri, code_challenge, scopes, resource, recipient_id,"
            " created_at, expires_at) VALUES (:key, :client, :callback,"
            " :challenge, ARRAY['read', 'diary:write'], :resource, :rid, now(),"
            " now() + interval '60 seconds')"
        ), {
            "key": hashlib.sha256(code.encode()).hexdigest(), "client": client,
            "callback": _CALLBACK, "challenge": _CHALLENGE, "resource": _RESOURCE,
            "rid": rid,
        })
        await session.commit()
    return code


async def _exchange(rid: UUID, client: str = _CLIENT_ID) -> Any:
    return await tokens.exchange(
        code=await _code(rid, client), verifier=_VERIFIER, client_id=client,
        redirect_uri=_CALLBACK, resource=None, door=_DOOR, issuer=_ISSUER,
    )


async def _connect(rid: UUID, client: str = _CLIENT_ID) -> tokens.Issued:
    issued = await _exchange(rid, client)
    assert isinstance(issued, tokens.Issued)
    return issued


async def _refresh(token: str, client: str = _CLIENT_ID) -> Any:
    return await tokens.refresh(
        token=token, client_id=client, scope=None, resource=None, door=_DOOR,
        issuer=_ISSUER, resource_url=_RESOURCE,
    )


_REFUSED = tokens.Refused("invalid_grant")


async def _rows(table: str) -> list[Any]:
    async with get_session_factory()() as session:
        return list((await session.execute(text(
            f"SELECT * FROM {table} ORDER BY created_at",
        ))).all())


async def _sql(statement: str, **values: Any) -> None:
    async with get_session_factory()() as session:
        await session.execute(text(statement), values)
        await session.commit()


async def _version(rid: UUID) -> int:
    async with get_session_factory()() as session:
        found: int = await session.scalar(
            text("SELECT version FROM recipients WHERE id = :id"), {"id": rid},
        )
    return found


async def _event(event: Any) -> None:
    async with get_session_factory()() as session:
        await handle_event(session, event)
        await session.commit()


def _upserted(rid: UUID, version: int, *, active: bool) -> UserUpserted:
    return UserUpserted(rid, version, None, None, "en", None, active, ("user",))


async def _listed(client: AsyncClient, rid: UUID, **query: Any) -> Any:
    answer = await client.get(
        "/api/v1/oauth/connections", params={"recipient_id": str(rid), **query},
    )
    assert answer.status_code == 200, answer.text
    return answer.json()


async def _revoked(
    client: AsyncClient, body: dict[str, Any], status: int = 200,
) -> Any:
    answer = await client.post("/api/v1/oauth/connections/revoke", json=body)
    assert answer.status_code == status, answer.text
    return answer.json()


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


async def _until_waiting(count: int) -> None:
    async with get_session_factory()() as watcher:
        for _ in range(200):
            waiting = await watcher.scalar(text(
                "SELECT count(*) FROM pg_stat_activity WHERE datname ="
                " current_database() AND wait_event_type = 'Lock'"
            ))
            if waiting >= count:
                return
            await watcher.rollback()
            await asyncio.sleep(0.05)
    pytest.fail(f"{count} never waited for a lock")


# ---------------------------------------------------------------------------
# the listing
# ---------------------------------------------------------------------------


class TestTheListing:
    async def test_the_live_ones(self, client: AsyncClient) -> None:
        """Mo1, Mo1b, Mo11, Mo12, Mo13. Live: not revoked and a live
        refresh token -- newest first, the client by its copy (none --
        null), the rights, the grant's time, the last refresh's."""
        rid, stranger = await _person(), await _person()
        async with get_session_factory()() as session:
            await store_copy(session, Client(_CLIENT_ID, (_CALLBACK,), "Unit", _LOGO))
            await session.commit()
        first = await _connect(rid)
        revoked = await _connect(rid)
        dead = await _connect(rid)
        await _connect(rid, _OTHER)
        await _connect(stranger)
        await _sql(
            "UPDATE oauth_connections SET revoked_at = now() WHERE id = ("
            " SELECT connection_id FROM oauth_refresh_tokens WHERE key_hash = :k)",
            k=hashlib.sha256(revoked.refresh_token.encode()).hexdigest(),
        )
        await _sql(
            "UPDATE oauth_refresh_tokens SET created_at = created_at -"
            " interval '31 days', expires_at = expires_at - interval '31 days'"
            " WHERE key_hash = :k",
            k=hashlib.sha256(dead.refresh_token.encode()).hexdigest(),
        )
        again = await _refresh(first.refresh_token)
        assert isinstance(again, tokens.Issued)
        listed = await _listed(client, rid)
        assert listed["next_cursor"] is None
        newest, oldest = listed["items"]
        assert newest["client_id"] == _OTHER
        assert (newest["client_name"], newest["logo_uri"]) == (None, None)
        assert newest["refreshed_at"] == newest["created_at"]
        assert (oldest["client_id"], oldest["client_name"], oldest["logo_uri"]) == (
            _CLIENT_ID, "Unit", _LOGO,
        )
        assert oldest["scopes"] == ["diary:write", "read"]
        live = {
            row.key_hash: row for row in await _rows("oauth_refresh_tokens")
        }[hashlib.sha256(again.refresh_token.encode()).hexdigest()]
        assert _instant(oldest["refreshed_at"]) == live.created_at
        assert oldest["refreshed_at"] != oldest["created_at"]

    @pytest.mark.parametrize("who", ["unknown", "forgotten"])
    async def test_none(self, client: AsyncClient, who: str) -> None:
        """A person comms does not know, or one forgotten: none -- beside a
        person who has one."""
        rid, keeper = await _person(), await _person()
        await _connect(rid)
        await _connect(keeper)
        if who == "forgotten":
            await _event(UserDeleted(rid, next_snapshot_version()))
        else:
            rid = uuid4()
        assert await _listed(client, rid) == {"items": [], "next_cursor": None}
        assert len((await _listed(client, keeper))["items"]) == 1

    async def test_by_pages(self, client: AsyncClient) -> None:
        rid = await _person()
        for _ in range(3):
            await _connect(rid)
        first = await _listed(client, rid, limit=2)
        assert len(first["items"]) == 2 and first["next_cursor"]
        rest = await _listed(client, rid, limit=2, cursor=first["next_cursor"])
        assert len(rest["items"]) == 1 and rest["next_cursor"] is None
        assert rest["items"][0] not in first["items"]

    @pytest.mark.parametrize("query", [
        {"limit": 0}, {"cursor": "not-a-cursor"}, {"recipient_id": "x"}, {},
    ], ids=["limit", "cursor", "id", "no-id"])
    async def test_refused(self, client: AsyncClient, query: dict[str, Any]) -> None:
        params = {"recipient_id": str(uuid4()), **query}
        if not query:
            params = {}
        answer = await client.get("/api/v1/oauth/connections", params=params)
        assert answer.status_code == 422
        assert answer.json()["error"]["class"] == "validation"


# ---------------------------------------------------------------------------
# the revocation by the API
# ---------------------------------------------------------------------------


class TestTheRevocation:
    async def test_of_one_client(self, client: AsyncClient) -> None:
        """Mo2, Mo3. The client's connections revoked, their tokens
        refused; the other client's alive -- it refreshes; a repeat is 0."""
        rid = await _person()
        mine = [await _connect(rid), await _connect(rid)]
        theirs = await _connect(rid, _OTHER)
        body = {"recipient_id": str(rid), "client_id": _CLIENT_ID}
        assert await _revoked(client, body) == {"revoked": 2}
        for issued in mine:
            assert await _refresh(issued.refresh_token) == _REFUSED
        assert isinstance(await _refresh(theirs.refresh_token, _OTHER), tokens.Issued)
        assert await _revoked(client, body) == {"revoked": 0}
        listed = await _listed(client, rid)
        assert [item["client_id"] for item in listed["items"]] == [_OTHER]

    async def test_of_every_client(self, client: AsyncClient) -> None:
        rid, keeper = await _person(), await _person()
        given = [await _connect(rid), await _connect(rid, _OTHER)]
        kept = await _connect(keeper)
        assert await _revoked(client, {"recipient_id": str(rid)}) == {"revoked": 2}
        for issued, client_id in zip(given, (_CLIENT_ID, _OTHER), strict=True):
            assert await _refresh(issued.refresh_token, client_id) == _REFUSED
        assert await _rows("oauth_refresh_tokens") != []
        assert isinstance(await _refresh(kept.refresh_token), tokens.Issued)
        assert await _revoked(client, {"recipient_id": str(rid)}) == {"revoked": 0}
        assert await _revoked(client, {"recipient_id": str(uuid4())}) == {"revoked": 0}

    @pytest.mark.parametrize("body", [
        {"recipient_id": "x"}, {}, {"recipient_id": "R", "client_id": ""},
        {"recipient_id": "R", "client_id": "c" * 2049},
        {"recipient_id": "R", "extra": 1},
    ], ids=["id", "no-id", "empty-client", "long-client", "extra"])
    async def test_refused(self, client: AsyncClient, body: dict[str, Any]) -> None:
        rid = await _person()
        await _connect(rid)
        body = {key: str(rid) if value == "R" else value for key, value in body.items()}
        refused = await _revoked(client, body, 422)
        assert refused["error"]["class"] == "validation"
        assert len((await _listed(client, rid))["items"]) == 1

    async def test_while_a_refresh_holds_it(self) -> None:
        """The revocation waits for a refresh in flight on the connection's
        row; after both, the connection revoked and the token the refresh
        gave refused."""
        rid = await _person()
        given = await _connect(rid)
        async with get_session_factory()() as holder:
            await holder.execute(text(
                "SELECT id FROM oauth_connections FOR NO KEY UPDATE",
            ))
            refreshing = asyncio.create_task(_refresh(given.refresh_token))
            await _until_waiting(1)
            revoking = asyncio.create_task(_revoke_all(rid))
            await _until_waiting(2)
            await holder.commit()
        refreshed, revoked = await asyncio.wait_for(
            asyncio.gather(refreshing, revoking), 20,
        )
        assert isinstance(refreshed, tokens.Issued) and revoked == 1
        assert await _refresh(refreshed.refresh_token) == _REFUSED

    async def test_two_at_once(self) -> None:
        """Two revocations of every connection of one person, at once, the
        connections taken by id: no deadlock, each revoked once."""
        rid = await _person()
        await _connect(rid)
        await _connect(rid, _OTHER)
        async with get_session_factory()() as holder:
            await holder.execute(text(
                "SELECT id FROM oauth_connections ORDER BY id DESC LIMIT 1"
                " FOR NO KEY UPDATE",
            ))
            racing = [asyncio.create_task(_revoke_all(rid)) for _ in range(2)]
            await _until_waiting(2)
            await holder.commit()
        counts = await asyncio.wait_for(asyncio.gather(*racing), 20)
        assert sorted(counts) in ([0, 2], [1, 1])
        assert all(row.revoked_at for row in await _rows("oauth_connections"))


async def _revoke_all(rid: UUID) -> int:
    async with get_session_factory()() as session:
        revoked = await revoke_of_person(session, rid)
        await session.commit()
    return revoked


# ---------------------------------------------------------------------------
# the person gone: the address book's two write paths
# ---------------------------------------------------------------------------


class TestThePersonGone:
    async def test_inactive_by_the_event(self, client: AsyncClient) -> None:
        """Mo4, Mo6. user_upserted with active: false revokes every
        connection of the person in the event's transaction -- rolled back,
        nothing; committed, revoked and their tokens deleted; another
        person's untouched."""
        rid, keeper = await _person(), await _person()
        given = await _connect(rid)
        kept = await _connect(keeper)
        version = await _version(rid) + 1
        async with get_session_factory()() as session:
            await handle_event(session, _upserted(rid, version, active=False))
            await session.rollback()
        assert len((await _listed(client, rid))["items"]) == 1
        await _event(_upserted(rid, version, active=False))
        assert (await _listed(client, rid))["items"] == []
        (mine,) = [row for row in await _rows("oauth_connections")
                   if row.recipient_id == rid]
        assert mine.revoked_at is not None
        assert {row.connection_id for row in await _rows("oauth_refresh_tokens")} == {
            row.id for row in await _rows("oauth_connections")
            if row.recipient_id == keeper
        }
        assert await _refresh(given.refresh_token) == _REFUSED
        assert isinstance(await _refresh(kept.refresh_token), tokens.Issued)
        await _event(_upserted(rid, version, active=False))
        await _event(_upserted(rid, version + 1, active=True))
        assert (await _listed(client, rid))["items"] == []

    async def test_active_revokes_nothing(self, client: AsyncClient) -> None:
        """The pair: a snapshot of an active person keeps their
        connections."""
        rid = await _person()
        given = await _connect(rid)
        await _event(_upserted(rid, await _version(rid) + 1, active=True))
        assert len((await _listed(client, rid))["items"]) == 1
        assert isinstance(await _refresh(given.refresh_token), tokens.Issued)

    async def test_a_snapshot_refused_revokes_nothing(self) -> None:
        rid = await _person()
        given = await _connect(rid)
        with pytest.raises(StaleSnapshotError):
            await _event(_upserted(rid, 1, active=False))
        assert isinstance(await _refresh(given.refresh_token), tokens.Issued)

    async def test_inactive_by_put(self, client: AsyncClient) -> None:
        """Mo14. PUT /api/v1/recipients/{id}: the same rule."""
        rid = await _person()
        given = await _connect(rid)
        answer = await client.put(f"/api/v1/recipients/{rid}", json={
            "version": await _version(rid) + 1, "telegram_id": None,
            "email": None, "locale": "en", "timezone": None, "active": False,
            "roles": ["user"],
        })
        assert answer.status_code == 200, answer.text
        assert (await _listed(client, rid))["items"] == []
        assert await _refresh(given.refresh_token) == _REFUSED

    @pytest.mark.parametrize("path", ["event", "delete"])
    async def test_forgotten(self, client: AsyncClient, path: str) -> None:
        """Mo5, Mo8. user_deleted and DELETE /api/v1/recipients/{id}: the
        connections, revoked or not, and their tokens erased; another
        person's kept."""
        rid, keeper = await _person(), await _person()
        await _connect(rid)
        await _connect(rid, _OTHER)
        await _revoke_all(rid)
        await _connect(rid)
        await _connect(keeper)
        version = await _version(rid) + 1
        if path == "event":
            await _event(UserDeleted(rid, version))
        else:
            answer = await client.request(
                "DELETE", f"/api/v1/recipients/{rid}", json={"version": version},
            )
            assert answer.status_code == 200, answer.text
        connections = await _rows("oauth_connections")
        assert {row.recipient_id for row in connections} == {keeper}
        assert {row.connection_id for row in await _rows("oauth_refresh_tokens")} == {
            row.id for row in connections
        }

    async def test_an_exchange_against_an_inactive_snapshot(self) -> None:
        """Mo10, on real sessions: the snapshot holds the person's row; the
        exchange waits for it, reads the person inactive and gives
        nothing -- no live connection of a person no longer active."""
        rid = await _person()
        code = await _code(rid, _CLIENT_ID)
        async with get_session_factory()() as holder:
            await take_snapshot(
                holder, recipient_id=rid, version=await _version(rid) + 1,
                telegram_id=None, email=None, locale="en", timezone=None,
                active=False, roles=("user",),
            )
            exchanging = asyncio.create_task(tokens.exchange(
                code=code, verifier=_VERIFIER, client_id=_CLIENT_ID,
                redirect_uri=_CALLBACK, resource=None, door=_DOOR, issuer=_ISSUER,
            ))
            await _until_waiting(1)
            await holder.commit()
        assert await asyncio.wait_for(exchanging, 20) == _REFUSED
        assert await _rows("oauth_connections") == []

    async def test_an_exchange_against_a_tombstone(self) -> None:
        """Mo10, the forgetting: the exchange waits for the tombstone and
        gives nothing."""
        rid = await _person()
        code = await _code(rid, _CLIENT_ID)
        async with get_session_factory()() as holder:
            await forget_recipient(
                holder, recipient_id=rid, version=await _version(rid) + 1,
            )
            exchanging = asyncio.create_task(tokens.exchange(
                code=code, verifier=_VERIFIER, client_id=_CLIENT_ID,
                redirect_uri=_CALLBACK, resource=None, door=_DOOR, issuer=_ISSUER,
            ))
            await _until_waiting(1)
            await holder.commit()
        assert await asyncio.wait_for(exchanging, 20) == _REFUSED
        assert await _rows("oauth_connections") == []

    async def test_an_inactive_snapshot_against_a_refresh(self) -> None:
        """The snapshot waits for a refresh holding the connection; after
        both, the connection revoked and the token the refresh gave
        refused."""
        rid = await _person()
        given = await _connect(rid)
        async with get_session_factory()() as holder:
            await holder.execute(text(
                "SELECT id FROM oauth_connections FOR NO KEY UPDATE",
            ))
            refreshing = asyncio.create_task(_refresh(given.refresh_token))
            await _until_waiting(1)
            snapshot = asyncio.create_task(
                _event(_upserted(rid, await _version(rid) + 1, active=False)),
            )
            await _until_waiting(2)
            await holder.commit()
        refreshed, _ = await asyncio.wait_for(
            asyncio.gather(refreshing, snapshot), 20,
        )
        assert isinstance(refreshed, tokens.Issued)
        assert await _refresh(refreshed.refresh_token) == _REFUSED
        assert all(row.revoked_at for row in await _rows("oauth_connections"))


# ---------------------------------------------------------------------------
# the purge
# ---------------------------------------------------------------------------


class TestThePurge:
    async def test_marked_and_deleted(self, client: AsyncClient) -> None:
        """Mo7, Mo9. A dead connection is marked revoked; one revoked 30
        days ago and more is deleted with its tokens; one revoked less than
        30 days ago stays; a live one is untouched."""
        rid = await _person()
        live, dead, old, young = [await _connect(rid) for _ in range(4)]

        def key(issued: tokens.Issued) -> str:
            return hashlib.sha256(issued.refresh_token.encode()).hexdigest()

        await _sql(
            "UPDATE oauth_refresh_tokens SET created_at = created_at -"
            " interval '31 days', expires_at = expires_at - interval '31 days'"
            " WHERE key_hash = :k", k=key(dead),
        )
        for issued, days in ((old, 31), (young, 29)):
            await _sql(
                "UPDATE oauth_connections SET created_at = now() -"
                " make_interval(days => :days + 1), revoked_at = now() -"
                " make_interval(days => :days) WHERE id = (SELECT connection_id"
                " FROM oauth_refresh_tokens WHERE key_hash = :k)",
                days=days, k=key(issued),
            )
        worker.reset_connection_purge_gate()
        try:
            await worker.run_maintenance_pass()
        finally:
            worker.reset_connection_purge_gate()
        tokens_left = {row.key_hash: row.connection_id
                       for row in await _rows("oauth_refresh_tokens")}
        connections = {row.id: row for row in await _rows("oauth_connections")}
        assert len(connections) == 3
        assert key(old) not in tokens_left
        assert connections[tokens_left[key(live)]].revoked_at is None
        assert connections[tokens_left[key(young)]].revoked_at is not None
        marked = [row for row in connections.values()
                  if row.id not in {tokens_left[key(live)], tokens_left[key(young)]}]
        assert len(marked) == 1 and marked[0].revoked_at is not None
        assert len((await _listed(client, rid))["items"]) == 1
