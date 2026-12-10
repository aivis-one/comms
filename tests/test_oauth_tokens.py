"""O-8: the tokens of the AI clients -- the exchange of a code, the refresh,
the revocation.

comms-auth's routes of the tokens and its keys' address (app/auth.py),
mounted with its one handler of errors on an application of the test: the
door installed -- two roles of different rights --, the option's values,
the keys made as its start makes them. A person is in the address book by
a snapshot with roles; a code is a row as the consent gives it. An access
token is verified by its signature with the key /.well-known/jwks.json
publishes -- as the product's MCP verifies it.

Mutations (one run, each red here; Mt14b by hand):
  Mt1  a code exchanged twice              Mt12 an answer without no-store
  Mt2  a dead code taken                   Mt13 /revoke revokes nothing
  Mt3  a wrong code_verifier taken         Mt14 a refresh token of 31 days
  Mt4  another redirect_uri taken          Mt15 the purge of a live token
  Mt5  the aud not the resource            Mt16 a scope beyond the connection's
  Mt6  an access token of 11 minutes       Mt17 a revoked connection refreshed
  Mt7  a used refresh token taken again    Mt18 another client_id refreshes
  Mt8  a replay revokes nothing            Mt19 /token past its limit
  Mt9  a right a role lost still given     Mt20 the signature after the commit
  Mt10 an inactive person given a token    Mt21 the revocation's locks reversed
  Mt11 a refresh token kept as itself      Mt22 the signature in a session of
                                                its own
  Mt23 the current key read once           Mt24 the exchange's resource compared
  Mt25 the refresh's resource compared          as written
       as written
"""

import asyncio
import base64
import hashlib
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urlencode
from uuid import UUID, uuid4

import jwt
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient, Response
from sqlalchemy import Interval, bindparam, text
from sqlalchemy.exc import IntegrityError

import app.auth as auth
from app import worker
from app.core import database
from app.core.config import settings
from app.core.database import ProcessRole, dispose_engine
from app.oauth import tokens
from app.oauth.keys import KEY_LIFETIME, ensure_keys, keep_keys
from app.oauth.limits import AddressLimit
from app.oauth.tokens import purge_refresh_tokens
from app.profile.oauth import OAuthDoor, OAuthGrants
from app.profile.registry import registry
from tests.helpers import owner_session_factory, upsert_snapshot
from tests.test_oauth_authorize import _texts

_ISSUER = "https://auth.unit.example"
_RESOURCE = "https://api.unit.example/mcp/"
_CLIENT_ID = "https://client.unit.example/c.json"
_CALLBACK = "https://client.unit.example/cb"
_VERIFIER = "v" * 43 + "-._~0"
_CHALLENGE = base64.urlsafe_b64encode(
    hashlib.sha256(_VERIFIER.encode()).digest(),
).decode().rstrip("=")
# Two roles of different rights: `user` reads and writes the diary, `admin`
# reads and exports.
_DOOR = OAuthDoor(
    grants=OAuthGrants(
        scopes=("read", "diary:write", "export"),
        roles={"user": ("read", "diary:write"), "admin": ("read", "export")},
    ),
    texts={language: _texts(language) for language in ("en", "ru")},
    page=None,
)


@pytest.fixture(autouse=True)
async def box(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    for name, value in {
        "oauth_issuer": _ISSUER + "/", "oauth_resource_url": _RESOURCE,
    }.items():
        monkeypatch.setattr(settings, name, value)
    monkeypatch.setattr(auth, "TOKEN_LIMIT", AddressLimit(requests=600))
    registry.register_oauth(_DOOR)
    await ensure_keys()
    yield
    registry.register_oauth(None)


def _application() -> FastAPI:
    application = FastAPI()
    application.middleware("http")(auth.one_handler_of_errors)
    application.add_api_route("/token", auth.token_route, methods=["POST"])
    application.add_api_route("/revoke", auth.revoke_route, methods=["POST"])
    application.add_api_route("/.well-known/jwks.json", auth.jwks, methods=["GET"])
    return application


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    async with AsyncClient(
        transport=ASGITransport(app=_application(), client=("203.0.113.7", 1)),
        base_url="https://auth.unit.example",
    ) as http:
        yield http


async def _person(roles: tuple[str, ...] = ("user",), *, active: bool = True,
                  rid: UUID | None = None) -> UUID:
    rid = rid or uuid4()
    async with owner_session_factory()() as session:
        await upsert_snapshot(session, **{
            "recipient_id": rid, "telegram_id": None, "email": None,
            "locale": "en", "timezone": None, "active": active, "roles": roles,
        })
        await session.commit()
    return rid


async def _code(
    rid: UUID, *, scopes: tuple[str, ...] = ("diary:write", "read"),
    age: int = 0, resource: str = _RESOURCE,
) -> str:
    """A code of the consent's form, given `age` seconds ago."""
    code = uuid4().hex + uuid4().hex
    async with owner_session_factory()() as session:
        await session.execute(text(
            "INSERT INTO oauth_authorization_codes (key_hash, client_id,"
            " redirect_uri, code_challenge, scopes, resource, recipient_id,"
            " created_at, expires_at) VALUES (:key, :client, :callback,"
            " :challenge, :scopes, :resource, :rid,"
            " now() - make_interval(secs => :age),"
            " now() - make_interval(secs => :age) + interval '60 seconds')"
        ), {
            "key": hashlib.sha256(code.encode()).hexdigest(), "client": _CLIENT_ID,
            "callback": _CALLBACK, "challenge": _CHALLENGE, "scopes": list(scopes),
            "resource": resource, "rid": rid, "age": age,
        })
        await session.commit()
    return code


async def _post(
    http: AsyncClient, path: str, fields: list[tuple[str, str]],
    headers: dict[str, str] | None = None,
) -> Response:
    return await http.post(path, content=urlencode(fields), headers={
        "Content-Type": "application/x-www-form-urlencoded", **(headers or {}),
    })


def _exchange_fields(
    code: str, /, **changes: str | None,
) -> list[tuple[str, str]]:
    fields: dict[str, str | None] = {
        "grant_type": "authorization_code", "code": code,
        "code_verifier": _VERIFIER, "redirect_uri": _CALLBACK,
        "client_id": _CLIENT_ID, **changes,
    }
    return [(key, value) for key, value in fields.items() if value is not None]


def _refresh_fields(
    token: str, /, **changes: str | None,
) -> list[tuple[str, str]]:
    fields: dict[str, str | None] = {
        "grant_type": "refresh_token", "refresh_token": token,
        "client_id": _CLIENT_ID, **changes,
    }
    return [(key, value) for key, value in fields.items() if value is not None]


async def _exchanged(http: AsyncClient, code: str) -> dict[str, Any]:
    answer = await _post(http, "/token", _exchange_fields(code))
    assert answer.status_code == 200, answer.text
    given: dict[str, Any] = answer.json()
    return given


async def _connected(
    http: AsyncClient, roles: tuple[str, ...] = ("user",),
) -> tuple[UUID, dict[str, Any]]:
    rid = await _person(roles)
    return rid, await _exchanged(http, await _code(rid))


async def _refreshed(http: AsyncClient, token: str, **changes: str) -> Response:
    return await _post(http, "/token", _refresh_fields(token, **changes))


async def _verified(
    http: AsyncClient, token: str, audience: str = _RESOURCE,
) -> dict[str, Any]:
    """The access token verified as the product's MCP verifies it: by the
    key of its kid in the published set, its audience, its issuer."""
    published = (await http.get("/.well-known/jwks.json")).json()
    kid = jwt.get_unverified_header(token)["kid"]
    (key,) = [key for key in published["keys"] if key["kid"] == kid]
    claims: dict[str, Any] = jwt.decode(
        token, jwt.PyJWK(key).key, algorithms=["ES256"], audience=audience,
        issuer=_ISSUER,
    )
    return claims


async def _rows(table: str) -> list[Any]:
    async with owner_session_factory()() as session:
        return list((await session.execute(text(
            f"SELECT * FROM {table} ORDER BY created_at",
        ))).all())


async def _refused(answer: Response, error: str, status: int = 400) -> None:
    assert answer.status_code == status, answer.text
    assert answer.json() == {"error": error}
    assert answer.headers["cache-control"] == "no-store"
    assert answer.headers["pragma"] == "no-cache"


async def _set_person(rid: UUID, roles: tuple[str, ...], active: bool = True) -> None:
    await _person(roles, active=active, rid=rid)


# ---------------------------------------------------------------------------
# the exchange
# ---------------------------------------------------------------------------


class TestTheExchange:
    async def test_a_code_for_the_tokens(self, client: AsyncClient) -> None:
        """Mt5, Mt6, Mt11, Mt12. RFC 6749 section 5.1, never kept; the
        access token verified by the published key, for the code's
        resource, 10 minutes; a connection of what was granted; the refresh
        token kept as its SHA-256 for 30 days; the code spent."""
        rid = await _person()
        code = await _code(rid)
        answer = await _post(client, "/token", _exchange_fields(code))
        assert answer.status_code == 200, answer.text
        assert answer.headers["cache-control"] == "no-store"
        assert answer.headers["pragma"] == "no-cache"
        given = answer.json()
        assert set(given) == {
            "access_token", "token_type", "expires_in", "refresh_token", "scope",
        }
        assert (given["token_type"], given["expires_in"]) == ("Bearer", 600)
        assert given["scope"] == "diary:write read"
        claims = await _verified(client, given["access_token"])
        assert claims["exp"] - claims["iat"] == 600
        assert (claims["sub"], claims["client_id"], claims["scope"]) == (
            str(rid), _CLIENT_ID, "diary:write read",
        )
        assert claims["aud"] == _RESOURCE and claims["jti"]
        (connection,) = await _rows("oauth_connections")
        assert (connection.recipient_id, connection.client_id) == (rid, _CLIENT_ID)
        assert connection.scopes == ["diary:write", "read"]
        assert connection.revoked_at is None
        (token,) = await _rows("oauth_refresh_tokens")
        assert token.key_hash == hashlib.sha256(
            given["refresh_token"].encode(),
        ).hexdigest()
        assert token.connection_id == connection.id and token.used_at is None
        assert (token.expires_at - token.created_at).days == 30
        assert await _rows("oauth_authorization_codes") == []

    async def test_once(self, client: AsyncClient) -> None:
        """Mt1. The second exchange of a code is refused; one connection."""
        rid = await _person()
        code = await _code(rid)
        await _exchanged(client, code)
        await _refused(
            await _post(client, "/token", _exchange_fields(code)), "invalid_grant",
        )
        assert len(await _rows("oauth_connections")) == 1

    async def test_a_dead_code(self, client: AsyncClient) -> None:
        """Mt2. A code past its 60 seconds is no code."""
        code = await _code(await _person(), age=61)
        await _refused(
            await _post(client, "/token", _exchange_fields(code)), "invalid_grant",
        )
        assert await _rows("oauth_connections") == []

    @pytest.mark.parametrize(("field", "value", "error"), [
        ("client_id", "https://other.unit.example/c.json", "invalid_grant"),
        ("redirect_uri", _CALLBACK + "/x", "invalid_grant"),
        ("code_verifier", "w" * 48, "invalid_grant"),
        ("code_verifier", "v" * 42, "invalid_grant"),
        ("code_verifier", _VERIFIER + "!", "invalid_grant"),
        ("resource", "https://api.unit.example/other/", "invalid_target"),
    ], ids=["client", "redirect_uri", "verifier", "short", "unreserved", "resource"])
    async def test_not_what_it_was_given_for(
        self, client: AsyncClient, field: str, value: str, error: str,
    ) -> None:
        """Mt3, Mt4. A mismatch refuses -- and spends the code: the right
        exchange after it is refused too."""
        code = await _code(await _person())
        answer = await _post(client, "/token", _exchange_fields(code, **{field: value}))
        await _refused(answer, error)
        assert await _rows("oauth_authorization_codes") == []
        await _refused(
            await _post(client, "/token", _exchange_fields(code)), "invalid_grant",
        )
        assert await _rows("oauth_connections") == []

    async def test_the_resource_named(self, client: AsyncClient) -> None:
        """The resource, when the client names it, is the code's."""
        code = await _code(await _person())
        answer = await _post(
            client, "/token", _exchange_fields(code, resource=_RESOURCE),
        )
        assert answer.status_code == 200, answer.text

    @pytest.mark.parametrize("field", ["code", "code_verifier", "redirect_uri"])
    async def test_a_field_missing(self, client: AsyncClient, field: str) -> None:
        """Nothing is taken: the code stays for the right request."""
        code = await _code(await _person())
        await _refused(
            await _post(client, "/token", _exchange_fields(code, **{field: None})),
            "invalid_request",
        )
        assert len(await _rows("oauth_authorization_codes")) == 1
        await _exchanged(client, code)

    async def test_an_inactive_person(self, client: AsyncClient) -> None:
        """Mt10. Inactive since the consent: refused, the code spent, no
        connection."""
        rid = await _person()
        code = await _code(rid)
        await _set_person(rid, ("user",), active=False)
        await _refused(
            await _post(client, "/token", _exchange_fields(code)), "invalid_grant",
        )
        assert await _rows("oauth_connections") == []
        assert await _rows("oauth_authorization_codes") == []

    async def test_the_roles_now(self, client: AsyncClient) -> None:
        """Mt9. A role changed since the consent: what is left of the
        code's rights; nothing -- refused."""
        rid = await _person()
        code = await _code(rid)
        await _set_person(rid, ("admin",))
        given = await _exchanged(client, code)
        assert given["scope"] == "read"
        assert (await _verified(client, given["access_token"]))["scope"] == "read"
        code = await _code(rid, scopes=("diary:write",))
        await _refused(
            await _post(client, "/token", _exchange_fields(code)), "invalid_grant",
        )
        assert len(await _rows("oauth_connections")) == 1

    async def test_no_key_no_code_lost(self, client: AsyncClient) -> None:
        """Mt20. The signature fails (no key): the one handler's 500, and
        everything rolled back -- the code alive, no connection, no token."""
        code = await _code(await _person())
        async with owner_session_factory()() as session:
            await session.execute(text("DELETE FROM oauth_signing_keys"))
            await session.commit()
        answer = await _post(client, "/token", _exchange_fields(code))
        assert answer.status_code == 500
        assert answer.content == auth.FALLBACK_PAGE
        assert len(await _rows("oauth_authorization_codes")) == 1
        assert await _rows("oauth_connections") == []
        assert await _rows("oauth_refresh_tokens") == []
        await ensure_keys()
        await _exchanged(client, code)

    @pytest.mark.parametrize("grant", ["authorization_code", "refresh_token"])
    async def test_during_a_change_of_the_key(
        self, client: AsyncClient, grant: str,
    ) -> None:
        """Mt23, on real sessions. The change of the signing key holds the
        current row; the signature waits for it, and after its commit that
        row is previous -- the signature reads the current key once more
        and signs by the new one: 200, not the one handler's 500."""
        rid = await _person()
        if grant == "authorization_code":
            fields = _exchange_fields(await _code(rid))
        else:
            fields = _refresh_fields((await _exchanged(
                client, await _code(rid),
            ))["refresh_token"])
        async with owner_session_factory()() as session:
            await session.execute(text(
                "UPDATE oauth_signing_keys SET activated_at = clock_timestamp()"
                " - :age WHERE state = 'current'",
            ).bindparams(bindparam("age", KEY_LIFETIME, type_=Interval())))
            await session.commit()
        async with owner_session_factory()() as changing:
            await keep_keys(changing)
            asked = asyncio.create_task(_post(client, "/token", fields))
            await _until_waiting(1)
            await changing.commit()
        answer = await asyncio.wait_for(asked, 20)
        assert answer.status_code == 200, answer.text
        (current,) = [row for row in await _rows("oauth_signing_keys")
                      if row.state == "current"]
        access_token = answer.json()["access_token"]
        assert jwt.get_unverified_header(access_token)["kid"] == current.kid
        assert (await _verified(client, access_token))["sub"] == str(rid)

    async def test_two_exchanges_at_once(self) -> None:
        """Mt1 on real sessions: the second exchange waits on the code's row
        the first holds, then finds it taken."""
        rid = await _person()
        code = await _code(rid)
        factory = owner_session_factory()
        async with factory() as holder:
            await holder.execute(text(
                "DELETE FROM oauth_authorization_codes WHERE key_hash = :k",
            ), {"k": hashlib.sha256(code.encode()).hexdigest()})
            second = asyncio.create_task(tokens.exchange(
                code=code, verifier=_VERIFIER, client_id=_CLIENT_ID,
                redirect_uri=_CALLBACK, resource=None, door=_DOOR, issuer=_ISSUER,
            ))
            await _until_waiting(1)
            assert not second.done()
            await holder.commit()
        assert await second == tokens.Refused("invalid_grant")
        assert await _rows("oauth_connections") == []

    async def test_many_at_once_on_a_small_pool(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Mt22. As many exchanges at once as the pool has connections --
        comms-auth's 2 + 2: each in one session, its signature with it.
        A signature in a session of its own would want a second connection
        while each holds the first, and they would wait on one another
        until the pool gave up."""
        pool = database.POOLS[ProcessRole.AUTH]
        monkeypatch.setitem(database.POOLS, ProcessRole.WORKER, pool)
        rid = await _person()
        codes = [await _code(rid) for _ in range(pool.size + pool.overflow)]
        await dispose_engine()
        try:
            outcomes = await asyncio.wait_for(asyncio.gather(*[
                tokens.exchange(
                    code=code, verifier=_VERIFIER, client_id=_CLIENT_ID,
                    redirect_uri=_CALLBACK, resource=None, door=_DOOR,
                    issuer=_ISSUER,
                ) for code in codes
            ]), 20)
            assert all(isinstance(out, tokens.Issued) for out in outcomes)
            assert len(await _rows("oauth_connections")) == len(codes)
        finally:
            await dispose_engine()


# ---------------------------------------------------------------------------
# the form and the client
# ---------------------------------------------------------------------------


class TestTheForm:
    @pytest.mark.parametrize("given", [
        "authorization", "client_secret", "client_assertion", "no-client-id",
        "empty-client-id",
    ])
    @pytest.mark.parametrize("path", ["/token", "/revoke"])
    async def test_a_public_client_only(
        self, client: AsyncClient, given: str, path: str,
    ) -> None:
        """Mw1, Mw2. A client that tries another authentication is refused,
        nothing taken; to the Authorization header with WWW-Authenticate,
        to the others without (RFC 6749 section 5.2 -- was without it to
        every one until O-10)."""
        code = await _code(await _person())
        fields = [*_exchange_fields(code), ("token", "t")]
        headers: dict[str, str] = {}
        if given == "authorization":
            headers["Authorization"] = "Basic " + base64.b64encode(
                f"{_CLIENT_ID}:".encode(),
            ).decode()
        elif given in ("client_secret", "client_assertion"):
            fields.append((given, "x"))
        elif given == "no-client-id":
            fields = [(key, value) for key, value in fields if key != "client_id"]
        else:
            fields = [
                (key, "" if key == "client_id" else value) for key, value in fields
            ]
        answer = await _post(client, path, fields, headers)
        await _refused(answer, "invalid_client", 401)
        assert len(await _rows("oauth_authorization_codes")) == 1
        if given == "authorization":
            assert answer.headers["www-authenticate"] == f'Basic realm="{_ISSUER}"'
        else:
            assert "www-authenticate" not in answer.headers

    @pytest.mark.parametrize(("sent", "scheme"), [
        ("Bearer abc", "Bearer"), ("basic Zm9vOg==", "basic"), ("", "Basic"),
        ("(x) y", "Basic"),
    ], ids=["bearer", "its-case", "empty", "no-token"])
    @pytest.mark.parametrize("path", ["/token", "/revoke"])
    async def test_the_scheme_it_used(
        self, client: AsyncClient, path: str, sent: str, scheme: str,
    ) -> None:
        """Mw1, Mw3. RFC 6749 section 5.2: the scheme the client used,
        comms' issuer the realm; Basic when what it sent names none."""
        answer = await _post(
            client, path, [("client_id", _CLIENT_ID), ("token", "t")],
            {"Authorization": sent},
        )
        await _refused(answer, "invalid_client", 401)
        assert answer.headers["www-authenticate"] == f'{scheme} realm="{_ISSUER}"'

    @pytest.mark.parametrize("path", ["/token", "/revoke"])
    async def test_not_a_form(self, client: AsyncClient, path: str) -> None:
        for answer in (
            await client.post(path, json={"client_id": _CLIENT_ID}),
            await _post(client, path, [("client_id", _CLIENT_ID)] * 2),
            await _post(client, path, [
                ("client_id", _CLIENT_ID), ("x", "y" * 17_000),
            ]),
        ):
            await _refused(answer, "invalid_request")

    @pytest.mark.parametrize(("grant", "error"), [
        (None, "invalid_request"), ("password", "unsupported_grant_type"),
        ("client_credentials", "unsupported_grant_type"),
    ])
    async def test_the_grant(
        self, client: AsyncClient, grant: str | None, error: str,
    ) -> None:
        fields = [("client_id", _CLIENT_ID)]
        if grant is not None:
            fields.append(("grant_type", grant))
        await _refused(await _post(client, "/token", fields), error)

    async def test_the_limit(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Mt19. /token and /revoke counted together, by the client's
        address: one too many is 429 with Retry-After, never kept."""
        monkeypatch.setattr(auth, "TOKEN_LIMIT", AddressLimit(requests=2))
        await _post(client, "/token", [("client_id", _CLIENT_ID)])
        await _post(client, "/revoke", [("client_id", _CLIENT_ID)])
        answer = await _post(client, "/token", [("client_id", _CLIENT_ID)])
        await _refused(answer, "temporarily_unavailable", 429)
        assert int(answer.headers["retry-after"]) >= 1
        await _refused(
            await _post(client, "/revoke", [("client_id", _CLIENT_ID)]),
            "temporarily_unavailable", 429,
        )


# ---------------------------------------------------------------------------
# the refresh
# ---------------------------------------------------------------------------


class TestTheRefresh:
    async def test_rotated(self, client: AsyncClient) -> None:
        """A new pair; the token presented used, the new one 30 days; the
        access token for the instance's resource."""
        rid, given = await _connected(client)
        answer = await _refreshed(client, given["refresh_token"])
        assert answer.status_code == 200, answer.text
        assert answer.headers["cache-control"] == "no-store"
        again = answer.json()
        assert again["refresh_token"] != given["refresh_token"]
        claims = await _verified(client, again["access_token"])
        assert (claims["sub"], claims["scope"]) == (str(rid), "diary:write read")
        assert claims["exp"] - claims["iat"] == 600
        old, new = await _rows("oauth_refresh_tokens")
        assert old.used_at is not None and new.used_at is None
        assert new.key_hash == hashlib.sha256(
            again["refresh_token"].encode(),
        ).hexdigest()
        assert (new.expires_at - new.created_at).days == 30
        assert (await _refreshed(client, again["refresh_token"])).status_code == 200

    async def test_a_used_token_again(self, client: AsyncClient) -> None:
        """Mt7, Mt8. A used token presented again is a theft: refused, and
        the whole connection revoked -- the token that replaced it too."""
        _, given = await _connected(client)
        again = (await _refreshed(client, given["refresh_token"])).json()
        await _refused(
            await _refreshed(client, given["refresh_token"]), "invalid_grant",
        )
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is not None
        assert await _rows("oauth_refresh_tokens") == []
        await _refused(
            await _refreshed(client, again["refresh_token"]), "invalid_grant",
        )

    async def test_the_roles_now(self, client: AsyncClient) -> None:
        """Mt9. A right the roles lost is not given; given back, it comes
        back -- the connection keeps what the person granted."""
        rid, given = await _connected(client)
        await _set_person(rid, ("admin",))
        answer = (await _refreshed(client, given["refresh_token"])).json()
        assert answer["scope"] == "read"
        assert (await _verified(client, answer["access_token"]))["scope"] == "read"
        await _set_person(rid, ("user",))
        back = (await _refreshed(client, answer["refresh_token"])).json()
        assert back["scope"] == "diary:write read"

    @pytest.mark.parametrize("given", ["inactive", "no-right-left"])
    async def test_nothing_left(self, client: AsyncClient, given: str) -> None:
        """Mt10. The person inactive, or none of the connection's rights
        among their roles: refused, and the connection revoked."""
        rid = await _person()
        given_tokens = await _exchanged(
            client, await _code(rid, scopes=("diary:write",)),
        )
        if given == "inactive":
            await _set_person(rid, ("user",), active=False)
        else:
            await _set_person(rid, ("admin",))
        await _refused(
            await _refreshed(client, given_tokens["refresh_token"]), "invalid_grant",
        )
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is not None
        assert await _rows("oauth_refresh_tokens") == []

    async def test_a_narrower_scope(self, client: AsyncClient) -> None:
        """The scope asked narrows the token, not the connection."""
        _, given = await _connected(client)
        narrow = (await _refreshed(
            client, given["refresh_token"], scope="read",
        )).json()
        assert narrow["scope"] == "read"
        assert (await _verified(client, narrow["access_token"]))["scope"] == "read"
        wide = (await _refreshed(client, narrow["refresh_token"])).json()
        assert wide["scope"] == "diary:write read"

    @pytest.mark.parametrize("scope", ["read export", "export", "", "read  read"])
    async def test_a_scope_beyond(self, client: AsyncClient, scope: str) -> None:
        """Mt16. A scope beyond the connection's, or not a scope: refused,
        the token not spent."""
        _, given = await _connected(client)
        await _refused(
            await _refreshed(client, given["refresh_token"], scope=scope),
            "invalid_scope",
        )
        assert (await _refreshed(client, given["refresh_token"])).status_code == 200

    async def test_a_scope_the_roles_lost(self, client: AsyncClient) -> None:
        """The scope asked is the connection's but the roles lost it, other
        rights left: invalid_scope, the connection alive."""
        rid, given = await _connected(client)
        await _set_person(rid, ("admin",))
        await _refused(
            await _refreshed(client, given["refresh_token"], scope="diary:write"),
            "invalid_scope",
        )
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is None
        assert (await _refreshed(client, given["refresh_token"])).status_code == 200

    async def test_the_resource(self, client: AsyncClient) -> None:
        """Named, the resource is the instance's: else invalid_target, the
        token not spent."""
        _, given = await _connected(client)
        await _refused(
            await _refreshed(
                client, given["refresh_token"], resource="https://x.example/mcp",
            ),
            "invalid_target",
        )
        answer = await _refreshed(
            client, given["refresh_token"], resource=_RESOURCE,
        )
        assert answer.status_code == 200, answer.text

    async def test_another_client(self, client: AsyncClient) -> None:
        """Mt18. Another client_id: refused, nothing spent or revoked."""
        _, given = await _connected(client)
        await _refused(
            await _refreshed(
                client, given["refresh_token"],
                client_id="https://other.unit.example/c.json",
            ),
            "invalid_grant",
        )
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is None
        assert (await _refreshed(client, given["refresh_token"])).status_code == 200

    async def test_a_revoked_connection(self, client: AsyncClient) -> None:
        """Mt17. A token left of a connection revoked (a refresh that raced
        the revocation leaves one) refreshes nothing."""
        _, given = await _connected(client)
        async with owner_session_factory()() as session:
            await session.execute(text(
                "UPDATE oauth_connections SET revoked_at = now()",
            ))
            await session.commit()
        await _refused(
            await _refreshed(client, given["refresh_token"]), "invalid_grant",
        )
        assert len(await _rows("oauth_refresh_tokens")) == 1

    @pytest.mark.parametrize("given", ["unknown", "dead", "missing"])
    async def test_no_token(self, client: AsyncClient, given: str) -> None:
        _, tokens_given = await _connected(client)
        token = tokens_given["refresh_token"]
        if given == "dead":
            async with owner_session_factory()() as session:
                await session.execute(text(
                    "UPDATE oauth_refresh_tokens SET created_at = created_at -"
                    " interval '31 days', expires_at = expires_at -"
                    " interval '31 days'",
                ))
                await session.commit()
        answer = await _post(client, "/token", _refresh_fields(
            "u" * 43 if given == "unknown" else token,
            **({"refresh_token": None} if given == "missing" else {}),
        ))
        await _refused(
            answer, "invalid_request" if given == "missing" else "invalid_grant",
        )
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is None

    async def test_two_refreshes_at_once(self) -> None:
        """Mt7, Mt8 on real sessions: two refreshes by one token wait on the
        connection's row; one is given a pair, the other is a replay -- the
        connection revoked, no token left that refreshes."""
        rid = await _person()
        code = await _code(rid)
        first = await tokens.exchange(
            code=code, verifier=_VERIFIER, client_id=_CLIENT_ID,
            redirect_uri=_CALLBACK, resource=None, door=_DOOR, issuer=_ISSUER,
        )
        assert isinstance(first, tokens.Issued)
        async with owner_session_factory()() as holder:
            await holder.execute(text(
                "SELECT id FROM oauth_connections FOR NO KEY UPDATE",
            ))
            racing = [asyncio.create_task(_refresh(first.refresh_token))
                      for _ in range(2)]
            await _until_waiting(2)
            await holder.commit()
        outcomes = await asyncio.wait_for(asyncio.gather(*racing), 20)
        issued = [out for out in outcomes if isinstance(out, tokens.Issued)]
        assert len(issued) == 1
        assert tokens.Refused("invalid_grant") in outcomes
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is not None
        assert await _refresh(issued[0].refresh_token) == tokens.Refused(
            "invalid_grant",
        )

    async def test_a_refresh_and_a_revocation_at_once(self) -> None:
        """Mt21. A refresh and then the revocation of one connection queue
        on its row, held: the revocation takes the connection before its
        tokens, as the refresh does -- no deadlock (taking the tokens first,
        it would hold the one the refresh wants next while it waits for the
        connection the refresh holds). After them the connection is revoked
        and no token refreshes it."""
        rid = await _person()
        first = await tokens.exchange(
            code=await _code(rid), verifier=_VERIFIER, client_id=_CLIENT_ID,
            redirect_uri=_CALLBACK, resource=None, door=_DOOR, issuer=_ISSUER,
        )
        assert isinstance(first, tokens.Issued)
        async with owner_session_factory()() as holder:
            await holder.execute(text(
                "SELECT id FROM oauth_connections FOR NO KEY UPDATE",
            ))
            refreshing = asyncio.create_task(_refresh(first.refresh_token))
            await _until_waiting(1)
            revoking = asyncio.create_task(
                tokens.revoke(token=first.refresh_token, client_id=_CLIENT_ID),
            )
            await _until_waiting(2)
            await holder.commit()
        refreshed, revoked = await asyncio.wait_for(
            asyncio.gather(refreshing, revoking), 20,
        )
        assert revoked is True and isinstance(refreshed, tokens.Issued)
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is not None
        assert await _refresh(refreshed.refresh_token) == tokens.Refused(
            "invalid_grant",
        )


# ---------------------------------------------------------------------------
# the resource: one rule of comparison, one aud
# ---------------------------------------------------------------------------


def _other_form(address: str) -> str:
    """The address with its one trailing `/` taken off, or one added."""
    return address[:-1] if address.endswith("/") else address + "/"


class TestTheResource:
    @pytest.mark.parametrize("configured", [_RESOURCE, _RESOURCE.rstrip("/")])
    @pytest.mark.parametrize("form", ["absent", "as configured", "other"])
    async def test_with_or_without_its_slash(
        self, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
        configured: str, form: str,
    ) -> None:
        """Mt24, Mt25. OAUTH_RESOURCE_URL with its `/` or without it, the
        client naming the resource as configured, in the other form or not
        at all, at the exchange and at every refresh: one connection, every
        refresh passes, and every access token's aud is OAUTH_RESOURCE_URL
        as it is -- the code keeps it so (app/oauth/authorize.py) -- one
        trailing `/` taken off both sides of every comparison."""
        monkeypatch.setattr(settings, "oauth_resource_url", configured)
        named = {
            "absent": None, "as configured": configured,
            "other": _other_form(configured),
        }[form]
        rid = await _person()
        answer = await _post(client, "/token", _exchange_fields(
            await _code(rid, resource=configured), resource=named,
        ))
        assert answer.status_code == 200, answer.text
        given = answer.json()
        audiences = [(await _verified(
            client, given["access_token"], configured,
        ))["aud"]]
        for again in (named, configured, _other_form(configured), None):
            answer = await _refreshed(
                client, given["refresh_token"],
                **({} if again is None else {"resource": again}),
            )
            assert answer.status_code == 200, answer.text
            given = answer.json()
            audiences.append((await _verified(
                client, given["access_token"], configured,
            ))["aud"])
        assert audiences == [configured] * 5
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is None

    @pytest.mark.parametrize("named", [
        "https://api.unit.example", "https://api.unit.example/mcp//",
        "https://api.unit.example/mc", "", "/",
    ])
    async def test_another_resource(self, client: AsyncClient, named: str) -> None:
        """Mt24, Mt25. Not the resource, by one `/` taken off or not: the
        exchange refuses it, the code spent; the refresh refuses it, the
        token not spent."""
        rid = await _person()
        await _refused(
            await _post(client, "/token", _exchange_fields(
                await _code(rid), resource=named,
            )),
            "invalid_target",
        )
        assert await _rows("oauth_authorization_codes") == []
        given = await _exchanged(client, await _code(rid))
        await _refused(
            await _refreshed(client, given["refresh_token"], resource=named),
            "invalid_target",
        )
        assert (await _refreshed(client, given["refresh_token"])).status_code == 200


async def _refresh(token: str) -> tokens.Issued | tokens.Refused:
    return await tokens.refresh(
        token=token, client_id=_CLIENT_ID, scope=None, resource=None,
        door=_DOOR, issuer=_ISSUER, resource_url=_RESOURCE,
    )


async def _until_waiting(count: int) -> None:
    """Until `count` sessions wait for a lock (pg_stat_activity)."""
    async with owner_session_factory()() as watcher:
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
# the revocation
# ---------------------------------------------------------------------------


class TestTheRevocation:
    @pytest.mark.parametrize("which", ["live", "used"])
    async def test_by_a_refresh_token(self, client: AsyncClient, which: str) -> None:
        """Mt13. A refresh token of the client's own, live or used, revokes
        its connection: 200, nothing in the body, never kept."""
        _, given = await _connected(client)
        again = (await _refreshed(client, given["refresh_token"])).json()
        token = again["refresh_token"] if which == "live" else given["refresh_token"]
        answer = await _post(
            client, "/revoke", [("token", token), ("client_id", _CLIENT_ID)],
        )
        assert (answer.status_code, answer.content) == (200, b"")
        assert answer.headers["cache-control"] == "no-store"
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is not None
        assert await _rows("oauth_refresh_tokens") == []
        await _refused(
            await _refreshed(client, again["refresh_token"]), "invalid_grant",
        )
        again_answer = await _post(
            client, "/revoke", [("token", token), ("client_id", _CLIENT_ID)],
        )
        assert again_answer.status_code == 200

    @pytest.mark.parametrize("which", ["access", "unknown", "other-client"])
    async def test_nothing_revoked(self, client: AsyncClient, which: str) -> None:
        """An access token, a token unknown, another client's: 200, the
        connection alive."""
        _, given = await _connected(client)
        token, client_id = {
            "access": (given["access_token"], _CLIENT_ID),
            "unknown": ("u" * 43, _CLIENT_ID),
            "other-client": (
                given["refresh_token"], "https://other.unit.example/c.json",
            ),
        }[which]
        answer = await _post(
            client, "/revoke", [("token", token), ("client_id", client_id)],
        )
        assert answer.status_code == 200
        (connection,) = await _rows("oauth_connections")
        assert connection.revoked_at is None
        assert (await _refreshed(client, given["refresh_token"])).status_code == 200

    async def test_no_token(self, client: AsyncClient) -> None:
        await _refused(
            await _post(client, "/revoke", [("client_id", _CLIENT_ID)]),
            "invalid_request",
        )


# ---------------------------------------------------------------------------
# the rows: their form, their purge
# ---------------------------------------------------------------------------


class TestTheRows:
    async def _connection(self, **fields: Any) -> UUID:
        cid = uuid4()
        values = {"scopes": ["read"], "revoked": None, **fields}
        async with owner_session_factory()() as session:
            await session.execute(text(
                "INSERT INTO oauth_connections (id, recipient_id, client_id,"
                " scopes, created_at, revoked_at) VALUES (:id, :rid, 'c',"
                " :scopes, now(), :revoked)"
            ), {"id": cid, "rid": await _person(), **values})
            await session.commit()
        return cid

    async def _token(
        self, cid: UUID, key: str, *, days: int = 30, age: int = 0,
        used: str | None = None,
    ) -> None:
        async with owner_session_factory()() as session:
            await session.execute(text(
                "INSERT INTO oauth_refresh_tokens (key_hash, connection_id,"
                " created_at, expires_at, used_at) VALUES (:key, :cid,"
                " now() - make_interval(days => :age),"
                " now() - make_interval(days => :age) + make_interval(days => :days),"
                f" {used or 'NULL'})"
            ), {"key": key, "cid": cid, "days": days, "age": age})
            await session.commit()

    async def test_thirty_days_held_by_the_database(self) -> None:
        """Mt14. The pair: 30 is taken."""
        cid = await self._connection()
        with pytest.raises(IntegrityError, match="ck_oauth_refresh_tokens_lifetime"):
            await self._token(cid, "a" * 64, days=31)
        await self._token(cid, "b" * 64)

    async def test_the_forms(self) -> None:
        """The key; used after it was made (NULL its pair); a connection of
        a right at least; revoked after it was made (NULL its pair)."""
        cid = await self._connection()
        with pytest.raises(IntegrityError, match="ck_oauth_refresh_tokens_key"):
            await self._token(cid, "A" * 64)
        with pytest.raises(IntegrityError, match="ck_oauth_refresh_tokens_used"):
            await self._token(cid, "c" * 64, used="now() - interval '1 day'")
        await self._token(cid, "d" * 64, used="now()")
        with pytest.raises(IntegrityError, match="ck_oauth_connections_scopes"):
            await self._connection(scopes=[])
        with pytest.raises(IntegrityError, match="ck_oauth_connections_revoked"):
            async with owner_session_factory()() as session:
                await session.execute(text(
                    "UPDATE oauth_connections SET revoked_at = created_at -"
                    " interval '1 second' WHERE id = :id",
                ), {"id": cid})
                await session.commit()
        assert len(await _rows("oauth_connections")) == 1

    @pytest.mark.other_process("comms-worker")
    async def test_the_purge(self) -> None:
        """Mt15. The worker deletes the tokens past their time, used or
        not; the live ones stay, used or not."""
        cid = await self._connection()
        await self._token(cid, "a" * 64)
        await self._token(cid, "b" * 64, used="now()")
        await self._token(cid, "c" * 64, age=31)
        await self._token(cid, "d" * 64, age=31, used="now()")
        worker.reset_token_purge_gate()
        try:
            await worker.run_maintenance_pass()
        finally:
            worker.reset_token_purge_gate()
        kept = {row.key_hash for row in await _rows("oauth_refresh_tokens")}
        assert kept == {"a" * 64, "b" * 64}
        assert await purge_refresh_tokens() == 0

