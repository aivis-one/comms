"""O-10: the forgetting of a person erases their codes of authorization and
their sessions of the door's page, in the tombstone's transaction
(app/forgetting.py), on both write paths -- the event user_deleted and
DELETE /api/v1/recipients/{id} -- and never waits for the code an exchange
holds, nor for the session a consent holds, while each waits for the
person's row the tombstone holds (FOR UPDATE SKIP LOCKED): no 40P01.

Mutations (one run, each red here):
  Mf1  the codes left                 Mf3  the codes taken without SKIP LOCKED
  Mf2  the sessions left              Mf4  the sessions taken without SKIP
                                           LOCKED
"""

import asyncio
import hashlib
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID

import pytest
from httpx import AsyncClient
from sqlalchemy import text

from app.forgetting import forget_recipient
from app.oauth import tokens
from app.oauth.authorize import keep_request
from app.oauth.consent import LiveSession, decide
from app.oauth.keys import ensure_keys
from app.oauth.signin import open_session
from app.profile.registry import registry
from app.transport.events import UserDeleted
from tests.helpers import owner_session_factory
from tests.test_oauth_connections import (
    _code,
    _event,
    _person,
    _rows,
    _sql,
    _until_waiting,
    _version,
)
from tests.test_oauth_tokens import (
    _CALLBACK,
    _CHALLENGE,
    _CLIENT_ID,
    _DOOR,
    _ISSUER,
    _RESOURCE,
    _VERIFIER,
)


@pytest.fixture(autouse=True)
async def door() -> AsyncIterator[None]:
    registry.register_oauth(_DOOR)
    await ensure_keys()
    yield
    registry.register_oauth(None)


async def _session_of(rid: UUID) -> tuple[str, str]:
    """A request kept and a session of the person for it: the session's
    value and the request's key."""
    request_key = hashlib.sha256(str(rid).encode()).hexdigest()
    await keep_request(
        key_hash=request_key, client_id=_CLIENT_ID, redirect_uri=_CALLBACK,
        code_challenge=_CHALLENGE, scopes=["read"], resource=_RESOURCE,
        state=None,
    )
    token = await open_session(
        recipient_id=rid, request_key_hash=request_key, language="en",
    )
    assert token is not None
    return token, request_key


def _of(rows: list[Any]) -> set[UUID]:
    return {row.recipient_id for row in rows}


@pytest.mark.other_process("comms-app")
@pytest.mark.parametrize("path", ["event", "delete"])
async def test_codes_and_sessions_erased(client: AsyncClient, path: str) -> None:
    """Mf1, Mf2. Live and dead, the person's codes and sessions are gone;
    another person's stay."""
    rid, keeper = await _person(), await _person()
    for person in (rid, keeper):
        await _code(person, _CLIENT_ID)
        await _session_of(person)
    await _code(rid, _CLIENT_ID)
    await _sql(
        "UPDATE oauth_authorization_codes SET created_at = created_at -"
        " interval '1 hour', expires_at = expires_at - interval '1 hour'"
        " WHERE recipient_id = :rid", rid=rid,
    )
    await _sql(
        "UPDATE oauth_sessions SET created_at = created_at - interval '1 hour',"
        " expires_at = expires_at - interval '1 hour' WHERE recipient_id = :rid",
        rid=rid,
    )
    version = await _version(rid) + 1
    if path == "event":
        await _event(UserDeleted(rid, version))
    else:
        answer = await client.request(
            "DELETE", f"/api/v1/recipients/{rid}", json={"version": version},
        )
        assert answer.status_code == 200, answer.text
    assert _of(await _rows("oauth_authorization_codes")) == {keeper}
    assert _of(await _rows("oauth_sessions")) == {keeper}


async def test_against_an_exchange_holding_its_code() -> None:
    """Mf3. An exchange holds its code and waits for the person's row the
    forgetting holds: the forgetting passes the code by, commits; the
    exchange reads the person forgotten and refuses -- no code, no
    connection left."""
    rid = await _person()
    code = await _code(rid, _CLIENT_ID)
    async with owner_session_factory()() as forgetting:
        await forgetting.execute(text(
            "SELECT id FROM recipients WHERE id = :id FOR UPDATE",
        ), {"id": rid})
        exchanging = asyncio.create_task(tokens.exchange(
            code=code, verifier=_VERIFIER, client_id=_CLIENT_ID,
            redirect_uri=_CALLBACK, resource=None, door=_DOOR, issuer=_ISSUER,
        ))
        await _until_waiting(1)
        await forget_recipient(
            forgetting, recipient_id=rid, version=await _version(rid) + 1,
        )
        await forgetting.commit()
    assert await asyncio.wait_for(exchanging, 20) == tokens.Refused("invalid_grant")
    assert await _rows("oauth_authorization_codes") == []
    assert await _rows("oauth_connections") == []


async def test_against_a_consent_holding_its_session() -> None:
    """Mf4. A consent holds its session and waits for the person's row the
    forgetting holds: the forgetting passes the session by, commits; the
    consent deletes its session itself. The code it may write after the
    tombstone (KNOWN CEILING, app/forgetting.py) is good for nothing."""
    rid = await _person()
    token, request_key = await _session_of(rid)
    live = LiveSession(
        key_hash=hashlib.sha256(token.encode()).hexdigest(), recipient_id=rid,
        request_key_hash=request_key, language="en",
    )
    async with owner_session_factory()() as forgetting:
        await forgetting.execute(text(
            "SELECT id FROM recipients WHERE id = :id FOR UPDATE",
        ), {"id": rid})
        deciding = asyncio.create_task(
            decide(live, allow=True, shown=["read"], door=_DOOR),
        )
        await _until_waiting(1)
        await forget_recipient(
            forgetting, recipient_id=rid, version=await _version(rid) + 1,
        )
        await forgetting.commit()
    decided = await asyncio.wait_for(deciding, 20)
    assert decided is not None
    assert await _rows("oauth_sessions") == []
    for row in await _rows("oauth_authorization_codes"):
        assert row.recipient_id == rid
    if decided.granted:
        code = decided.location.split("code=")[1].split("&")[0]
        assert await tokens.exchange(
            code=code, verifier=_VERIFIER, client_id=_CLIENT_ID,
            redirect_uri=_CALLBACK, resource=None, door=_DOOR, issuer=_ISSUER,
        ) == tokens.Refused("invalid_grant")
