# =============================================================================
# COMMS Service -- the signing keys for the product (O-4; the form of v4.6,
# section 7)
# =============================================================================
#
# GET /api/v1/oauth/keys: the public keys that sign the access tokens of
# the AI clients (app/oauth/keys.py public_jwks) -- the current one, the
# next one and a previous one while it may still verify a token -- as a
# JWK Set. The product's MCP takes them at its start and when a token
# names a kid it does not know, never for every call.
#
# Behind the service token like the whole API (app/api/service_auth.py).
# The route exists only with the option `oauth` on (app/main.py,
# tests/test_options_off.py). It reads the public columns only, in a
# read-only snapshot.
# =============================================================================

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.jobs import read_only_snapshot
from app.oauth.keys import public_jwks

router = APIRouter(prefix="/api/v1/oauth", tags=["oauth"], route_class=ContractRoute)


class SigningKey(BaseModel):
    """One public key, a JWK: public members only."""

    kty: str
    crv: str
    x: str
    y: str
    kid: str
    use: str
    alg: str


class SigningKeys(BaseModel):
    """A JWK Set."""

    keys: list[SigningKey] = Field(
        description="The current key, the next one and each previous one "
        "while it may still verify a token.",
    )


@router.get("/keys", response_model=SigningKeys, description=(
    "The public keys that sign the access tokens of the AI clients, as a "
    "JWK Set. Take them at the product's start and when a token names a "
    "kid you do not know -- never for every call. Reads only. Only with "
    "the option `oauth` on."
))
async def get_signing_keys(
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """The public signing keys, as a JWK Set; reads only."""
    return await public_jwks(session)
