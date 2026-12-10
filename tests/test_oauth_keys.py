"""O-4: the signing keys of comms-auth -- the table, their making and their
change, the signature of an access token, their publication
(app/oauth/keys.py, app/api/oauth.py; comms-auth's own address and its
start: tests/test_comms_auth.py).

A key's age is set in the database (its one clock). The races run on real
sessions; a wait is seen in pg_stat_activity, not by time.

Mutations of the gate, each red here:
  K1  the index of the live keys gone (two current) -> TestTheTable
  K2  the signature by the previous key            -> TestTheSignature
  K3  `d` in the JWKS                              -> TestThePublication
  K4  the previous key deleted before its time     -> TestTheChange
  K6  the API's route without the service token    -> TestTheApi
  K7  the advisory lock gone                       -> TestTheRace
  K8  the signer's read without FOR SHARE          -> TestTheRace
  K9  no change at the key's age                   -> TestTheChange
  K10 no kid in the header                         -> TestTheSignature
  K12 an exp past the token's lifetime signed      -> TestTheSignature
  K12b the edge refused (>= for >)                 -> TestTheSignature
  K12c the limit off another clock than the call's -> TestTheSignature
  K13 the CHECK of the times gone                  -> TestTheTable
  K14 a previous key published past its time       -> TestThePublication
(K5, K11: tests/test_comms_auth.py; K15: tests/test_connection_budget.py.)
"""

import asyncio
import time
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec
from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.api import oauth as oauth_api
from app.main import app
from app.oauth import keys
from app.oauth.keys import (
    ACCESS_TOKEN_LIFETIME,
    KEY_LIFETIME,
    NoSigningKeyError,
    ensure_keys,
    keep_keys,
    public_jwks,
    sign_access_token,
)
from tests.helpers import owner_session_factory

_ISSUER = "https://auth.unit.example"
_AUDIENCE = "https://api.unit.example/mcp"


async def _rows() -> dict[str, dict[str, Any]]:
    async with owner_session_factory()() as session:
        found = (await session.execute(text(
            "SELECT kid, state, activated_at, retired_at,"
            " clock_timestamp() - activated_at AS age"
            " FROM oauth_signing_keys",
        ))).mappings().all()
    return {row["kid"]: dict(row) for row in found}


def _by_state(rows: dict[str, dict[str, Any]]) -> dict[str, list[str]]:
    states: dict[str, list[str]] = {}
    for kid, row in rows.items():
        states.setdefault(row["state"], []).append(kid)
    return states


async def _sql(statement: str, **params: Any) -> None:
    async with owner_session_factory()() as session:
        await session.execute(text(statement), params)
        await session.commit()


async def _age_current(age: timedelta) -> None:
    await _sql(
        "UPDATE oauth_signing_keys"
        " SET activated_at = clock_timestamp() - CAST(:age AS interval)"
        " WHERE state = 'current'",
        age=age,
    )


async def _retire_ago(age: timedelta) -> None:
    await _sql(
        "UPDATE oauth_signing_keys"
        " SET retired_at = clock_timestamp() - CAST(:age AS interval)"
        " WHERE state = 'previous'",
        age=age,
    )


def _claims(**changes: Any) -> dict[str, Any]:
    now = int(time.time())
    claims: dict[str, Any] = {
        "iss": _ISSUER, "aud": _AUDIENCE, "sub": "r-1",
        "client_id": "https://client.test/oauth/client.json",
        "scope": "read diary:write", "iat": now,
        "exp": now + int(ACCESS_TOKEN_LIFETIME.total_seconds()), "jti": "j-1",
    }
    claims.update(changes)
    return claims


async def _signed(claims: dict[str, Any]) -> str:
    """A token signed as comms-auth signs one: in the session of the
    request, committed after (app/oauth/keys.py sign_access_token)."""
    async with owner_session_factory()() as session:
        token = await sign_access_token(session, claims)
        await session.commit()
    return token


async def _published() -> dict[str, Any]:
    async with owner_session_factory()() as session:
        found = await public_jwks(session)
        await session.rollback()
    return found


def _verify(token: str, jwk: dict[str, Any]) -> dict[str, Any]:
    verified: dict[str, Any] = jwt.decode(
        token, jwt.PyJWK(jwk).key, algorithms=["ES256"], audience=_AUDIENCE,
        issuer=_ISSUER,
    )
    return verified


# -----------------------------------------------------------------------------
# 1 -- the table
# -----------------------------------------------------------------------------

_INSERT = (
    "INSERT INTO oauth_signing_keys (kid, state, private_key, public_x,"
    " public_y, created_at, activated_at, retired_at) VALUES"
    " (:kid, :state, '\\x00', :point, :point, now(), :activated, :retired)"
)
_POINT = "p" * 43


def _row(kid: str, state: str, activated: bool, retired: bool) -> dict[str, Any]:
    from datetime import UTC, datetime
    now = datetime.now(UTC)
    return {
        "kid": kid.ljust(43, "k"), "state": state, "point": _POINT,
        "activated": now if activated else None,
        "retired": now if retired else None,
    }


class TestTheTable:
    @pytest.mark.parametrize("state", ["current", "next"])
    async def test_at_most_one_live_key_of_a_state(self, state: str) -> None:
        """K1: the database keeps one current and one next, whatever wrote
        them."""
        activated = state == "current"
        await _sql(_INSERT, **_row("a", state, activated, False))
        with pytest.raises(IntegrityError, match="uq_oauth_signing_keys_live"):
            await _sql(_INSERT, **_row("b", state, activated, False))

    async def test_the_pair_previous_keys_are_many(self) -> None:
        for kid in ("a", "b", "c"):
            await _sql(_INSERT, **_row(kid, "previous", True, True))
        await _sql(_INSERT, **_row("d", "current", True, False))
        await _sql(_INSERT, **_row("e", "next", False, False))
        assert len(await _rows()) == 5

    @pytest.mark.parametrize(("state", "activated", "retired"), [
        ("next", True, False), ("next", False, True),
        ("current", False, False), ("current", True, True),
        ("previous", True, False), ("previous", False, True),
    ])
    async def test_the_times_are_the_states(
        self, state: str, activated: bool, retired: bool,
    ) -> None:
        """K13, each with its NULL twin: a time missing or one too many."""
        with pytest.raises(IntegrityError, match="ck_oauth_signing_keys_times"):
            await _sql(_INSERT, **_row("a", state, activated, retired))

    @pytest.mark.parametrize("state", ["", "Current", "retired"])
    async def test_only_the_three_states(self, state: str) -> None:
        with pytest.raises(IntegrityError, match="ck_oauth_signing_keys_state"):
            await _sql(_INSERT, **_row("a", state, True, True))

    async def test_the_kid_and_the_point(self) -> None:
        with pytest.raises(IntegrityError, match="ck_oauth_signing_keys_public"):
            await _sql(_INSERT, **{**_row("a", "next", False, False), "point": "p"})
        with pytest.raises(IntegrityError, match="ck_oauth_signing_keys_public"):
            await _sql(_INSERT, **{**_row("a", "next", False, False), "kid": "short"})

    def test_the_private_part_is_not_in_a_repr(self) -> None:
        from app.oauth.models import SigningKey

        mark = b"unit-o4-private-" + b"mark"
        row = SigningKey(kid="k" * 43, state="next", private_key=mark,
                         public_x=_POINT, public_y=_POINT)
        assert "unit-o4-private" not in repr(row)


# -----------------------------------------------------------------------------
# 2 -- making and changing
# -----------------------------------------------------------------------------


class TestTheChange:
    async def test_none_makes_current_and_next(self) -> None:
        await ensure_keys()
        rows = await _rows()
        assert sorted(_by_state(rows)) == ["current", "next"]
        assert all(len(kid) == 43 for kid in rows)

    async def test_again_changes_nothing(self) -> None:
        await ensure_keys()
        before = await _rows()
        await ensure_keys()
        assert {k: r["state"] for k, r in (await _rows()).items()} == {
            k: r["state"] for k, r in before.items()
        }

    async def test_short_of_its_age_it_stays(self) -> None:
        await ensure_keys()
        await _age_current(KEY_LIFETIME - timedelta(minutes=1))
        before = _by_state(await _rows())
        await ensure_keys()
        assert _by_state(await _rows()) == before

    async def test_at_its_age_the_next_becomes_current(self) -> None:
        """K9: the current key past KEY_LIFETIME is previous, the next is
        current, a new next is made -- and the previous one is published."""
        await ensure_keys()
        old = _by_state(await _rows())
        await _age_current(KEY_LIFETIME + timedelta(minutes=1))
        await ensure_keys()
        rows = await _rows()
        now = _by_state(rows)
        assert now["previous"] == old["current"]
        assert now["current"] == old["next"]
        assert len(now["next"]) == 1 and now["next"] != old["next"]
        assert rows[now["current"][0]]["age"] < timedelta(seconds=10)
        published = [key["kid"] for key in (await _published())["keys"]]
        assert published == [*now["current"], *now["next"], *now["previous"]]

    async def test_the_previous_lives_its_time_then_goes(self) -> None:
        """K4: ACCESS_TOKEN_LIFETIME after its retirement it is kept --
        a minute short of it, still there; a minute past, deleted."""
        await ensure_keys()
        await _age_current(KEY_LIFETIME + timedelta(minutes=1))
        await ensure_keys()
        await _retire_ago(ACCESS_TOKEN_LIFETIME - timedelta(minutes=1))
        await ensure_keys()
        assert "previous" in _by_state(await _rows())
        await _retire_ago(ACCESS_TOKEN_LIFETIME + timedelta(minutes=1))
        await ensure_keys()
        assert sorted(_by_state(await _rows())) == ["current", "next"]

    async def test_a_lone_next_becomes_current(self) -> None:
        await ensure_keys()
        await _sql("DELETE FROM oauth_signing_keys WHERE state = 'current'")
        (lone,) = _by_state(await _rows())["next"]
        await ensure_keys()
        states = _by_state(await _rows())
        assert states["current"] == [lone] and len(states["next"]) == 1

    async def test_a_lone_current_gets_its_next(self) -> None:
        await ensure_keys()
        await _sql("DELETE FROM oauth_signing_keys WHERE state = 'next'")
        (lone,) = _by_state(await _rows())["current"]
        await ensure_keys()
        states = _by_state(await _rows())
        assert states["current"] == [lone] and len(states["next"]) == 1


# -----------------------------------------------------------------------------
# 3 -- the signature
# -----------------------------------------------------------------------------


def _jwk_of(published: dict[str, Any], kid: str) -> dict[str, Any]:
    (found,) = [key for key in published["keys"] if key["kid"] == kid]
    return dict(found)


class TestTheSignature:
    async def test_by_the_current_key_verified_by_its_published_jwk(self) -> None:
        """K2, K10: the header names the current key; its published JWK
        verifies the token, the claims as given."""
        await ensure_keys()
        (current,) = _by_state(await _rows())["current"]
        token = await _signed(_claims())
        header = jwt.get_unverified_header(token)
        assert header["kid"] == current and header["alg"] == "ES256"
        assert _verify(token, _jwk_of(await _published(), current)) == _claims(
            iat=jwt.decode(token, options={"verify_signature": False})["iat"],
            exp=jwt.decode(token, options={"verify_signature": False})["exp"],
        )

    async def test_another_key_does_not_verify_it(self) -> None:
        await ensure_keys()
        (upcoming,) = _by_state(await _rows())["next"]
        token = await _signed(_claims())
        with pytest.raises(jwt.InvalidSignatureError):
            _verify(token, _jwk_of(await _published(), upcoming))
        stranger = jwt.PyJWK.from_dict(
            jwt.algorithms.ECAlgorithm.to_jwk(
                ec.generate_private_key(ec.SECP256R1()).public_key(), as_dict=True,
            ),
        )
        with pytest.raises(jwt.InvalidSignatureError):
            jwt.decode(token, stranger.key, algorithms=["ES256"],
                       audience=_AUDIENCE)

    async def test_after_the_change_by_the_new_current(self) -> None:
        """K2: after a change the previous key signs nothing."""
        await ensure_keys()
        await _age_current(KEY_LIFETIME + timedelta(minutes=1))
        await ensure_keys()
        states = _by_state(await _rows())
        token = await _signed(_claims())
        assert jwt.get_unverified_header(token)["kid"] == states["current"][0]

    @pytest.mark.parametrize("exp", ["later", None, 1.5, True], ids=repr)
    async def test_an_exp_not_of_seconds_is_refused(self, exp: Any) -> None:
        """An exp that is no integer number of seconds. The values hold no
        time: the parametrization is read at collection."""
        await ensure_keys()
        with pytest.raises(ValueError, match="ACCESS_TOKEN_LIFETIME"):
            await _signed(_claims(exp=exp))

    @pytest.mark.parametrize(
        "past", [60, 86_400], ids=["a-minute-past", "a-day-past"],
    )
    async def test_an_exp_past_the_lifetime_is_refused(self, past: int) -> None:
        """K12, on the real clock: a token lives at most
        ACCESS_TOKEN_LIFETIME -- what keeps every token inside its key's
        life. The exp is read off the clock HERE, at the call: the
        parametrization holds only how far past (FIX: an exp computed in
        the parametrization was read at collection, 15-17 minutes before
        this test ran on the stand, and was no longer past the lifetime)."""
        await ensure_keys()
        exp = int(time.time() + ACCESS_TOKEN_LIFETIME.total_seconds()) + past
        with pytest.raises(ValueError, match="ACCESS_TOKEN_LIFETIME"):
            await _signed(_claims(exp=exp))

    async def test_the_edge_of_the_lifetime_on_a_still_clock(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """K12b, K12c: the clock of app/oauth/keys.py stopped at T, an hour
        from now -- an exp at T + ACCESS_TOKEN_LIFETIME exactly is signed
        and verified by the published key; one second more is refused.
        Only a stopped clock reaches the edge: on the real one an exp is
        always a little before it. T lies ahead, so a limit taken off any
        other clock than the call's refuses the edge."""
        await ensure_keys()
        still = int(time.time()) + 3600

        class _Clock:
            @staticmethod
            def time() -> float:
                return float(still)
        monkeypatch.setattr(keys, "time", _Clock)
        edge = still + int(ACCESS_TOKEN_LIFETIME.total_seconds())
        token = await _signed(_claims(iat=still, exp=edge))
        kid = jwt.get_unverified_header(token)["kid"]
        verified = jwt.decode(
            token, jwt.PyJWK(_jwk_of(await _published(), kid)).key,
            algorithms=["ES256"], audience=_AUDIENCE, issuer=_ISSUER,
            options={"verify_exp": False, "verify_iat": False},
        )
        assert verified["exp"] == edge
        with pytest.raises(ValueError, match="ACCESS_TOKEN_LIFETIME"):
            await _signed(_claims(iat=still, exp=edge + 1))

    async def test_no_exp_is_refused(self) -> None:
        claims = _claims()
        del claims["exp"]
        with pytest.raises(ValueError):
            await _signed(claims)

    async def test_without_a_current_key(self) -> None:
        with pytest.raises(NoSigningKeyError):
            await _signed(_claims())

    async def test_the_private_key_is_not_in_the_refusal(self) -> None:
        await ensure_keys()
        with pytest.raises(ValueError) as refused:
            await _signed(_claims(exp="x"))
        assert "PRIVATE" not in str(refused.value)


# -----------------------------------------------------------------------------
# 4 -- the publication
# -----------------------------------------------------------------------------

_MEMBERS = {"kty", "crv", "x", "y", "kid", "use", "alg"}


class TestThePublication:
    async def test_public_members_only(self) -> None:
        """K3: no `d`, no private member -- the members of a public EC
        key and nothing else; current first."""
        await ensure_keys()
        published = await _published()
        states = _by_state(await _rows())
        assert [key["kid"] for key in published["keys"]] == [
            *states["current"], *states["next"],
        ]
        for key in published["keys"]:
            assert set(key) == _MEMBERS
            assert (key["kty"], key["crv"], key["use"], key["alg"]) == (
                "EC", "P-256", "sig", "ES256",
            )

    async def test_none_is_an_empty_set(self) -> None:
        assert await _published() == {"keys": []}

    async def test_a_previous_key_while_it_may_verify(self) -> None:
        """K14: published while a token it signed may live, not after."""
        await ensure_keys()
        await _age_current(KEY_LIFETIME + timedelta(minutes=1))
        await ensure_keys()
        (previous,) = _by_state(await _rows())["previous"]
        await _retire_ago(ACCESS_TOKEN_LIFETIME - timedelta(minutes=1))
        assert previous in [key["kid"] for key in (await _published())["keys"]]
        await _retire_ago(ACCESS_TOKEN_LIFETIME + timedelta(minutes=1))
        assert previous not in [key["kid"] for key in (await _published())["keys"]]


@pytest.fixture
def keys_route() -> Iterator[None]:
    """The option on for one test: the API's router in the application,
    taken back after (the application is built with the suite's option
    off)."""
    routes = app.router.routes
    before = list(routes)
    app.include_router(oauth_api.router)
    yield
    routes[:] = before


@pytest.mark.usefixtures("keys_route")
class TestTheApi:
    @pytest.mark.other_process("comms-app")
    async def test_with_the_token_the_keys(self, client: AsyncClient) -> None:
        await ensure_keys()
        answer = await client.get("/api/v1/oauth/keys")
        assert answer.status_code == 200
        assert answer.json() == await _published()
        assert len(answer.json()["keys"]) == 2

    @pytest.mark.other_process("comms-app")
    async def test_without_the_token_401(self, anonymous_client: AsyncClient) -> None:
        """K6: behind the service token like the whole API."""
        await ensure_keys()
        answer = await anonymous_client.get("/api/v1/oauth/keys")
        assert answer.status_code == 401
        assert "keys" not in answer.text


@pytest.mark.other_process("comms-app")
async def test_off_the_api_has_no_such_route(client: AsyncClient) -> None:
    """The suite's application, built with the option off: no route
    (tests/test_options_off.py holds every route of the option)."""
    assert (await client.get("/api/v1/oauth/keys")).status_code == 404


# -----------------------------------------------------------------------------
# 5 -- the races
# -----------------------------------------------------------------------------

_WAITING = text(
    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
    " AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()"
)


async def _until_one_waits() -> None:
    async with owner_session_factory()() as watcher:
        for _ in range(100):
            if (await watcher.execute(_WAITING)).scalar_one() >= 1:
                return
            await watcher.rollback()
            await asyncio.sleep(0.05)
    pytest.fail("nobody waited for a lock")


class TestTheRace:
    async def test_two_makers_one_current(self) -> None:
        """K7: the first maker holds its transaction open; the second waits
        for the advisory lock, then finds the keys -- one current, one
        next. Without the lock the second would make its own and the
        index would refuse it."""
        factory = owner_session_factory()
        async with factory() as first, factory() as second:
            await keep_keys(first)

            async def make() -> None:
                await keep_keys(second)
                await second.commit()
            making = asyncio.create_task(make())
            await _until_one_waits()
            assert not making.done()
            await first.commit()
            await asyncio.wait_for(making, 10)
        states = _by_state(await _rows())
        assert sorted(states) == ["current", "next"]
        assert len(states["current"]) == len(states["next"]) == 1

    async def test_the_change_waits_for_a_signature_in_flight(self) -> None:
        """K8: a signer holds the current key (its signature in its
        caller's transaction, FOR SHARE, the transaction open); the change
        waits for it, so the key retires after the signature -- and the
        previous key outlives the token by its lifetime. Was the signer's
        read alone (keys._SIGNER) until O-8 put the signature in its
        caller's session: now the signature itself."""
        await ensure_keys()
        await _age_current(KEY_LIFETIME + timedelta(minutes=1))
        factory = owner_session_factory()
        async with factory() as signer:
            await sign_access_token(signer, _claims())
            changing = asyncio.create_task(ensure_keys())
            await _until_one_waits()
            assert not changing.done()
            signed_at = (await signer.execute(text(
                "SELECT clock_timestamp()",
            ))).scalar_one()
            await signer.commit()
        await asyncio.wait_for(changing, 10)
        rows = await _rows()
        (previous,) = _by_state(rows)["previous"]
        assert rows[previous]["retired_at"] > signed_at
