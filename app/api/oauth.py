# =============================================================================
# COMMS Service -- the door of the AI clients for the product: the signing
# keys (O-4), the connections (O-9) -- the form of v4.6, section 7
# =============================================================================
#
# GET /api/v1/oauth/keys: the public keys that sign the access tokens of
# the AI clients (app/oauth/keys.py public_jwks) -- the current one, the
# next one and a previous one while it may still verify a token -- as a
# JWK Set. The product's MCP takes them at its start and when a token
# names a kid it does not know, never for every call.
#
# GET /api/v1/oauth/connections?recipient_id=: the person's live
# connections, a page at a time (app/oauth/connections.py live_connections)
# -- what the product shows the person beside a button to disconnect.
# POST /api/v1/oauth/connections/revoke {recipient_id, client_id?}: that
# button -- the person's connections of the client, or all of them,
# revoked by the one revocation of the door (app/oauth/tokens.py
# revoke_of_person); how many, 0 for a repeat. A person comms does not
# know has none: [] and 0, as the inbox of one is empty. A lock of those
# tables is waited for half a second (app/core/database.py waiting_briefly),
# then 503: comms-auth's role may hold them (app/core/auth_role.py KNOWN
# CEILING: LOCK TABLE).
#
# Behind the service token like the whole API (app/api/service_auth.py).
# The routes exist only with the option `oauth` on (app/main.py,
# tests/test_options_off.py). The keys are read from the public columns
# only, in a read-only snapshot.
# =============================================================================

from datetime import datetime
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Query
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.contract import ContractRoute
from app.api.deps import DbSession
from app.api.jobs import read_only_snapshot
from app.api.paging import Page, decode_cursor, page, page_limit_query
from app.core.database import get_db_reader, waiting_briefly
from app.oauth.connections import live_connections
from app.oauth.keys import public_jwks
from app.oauth.tokens import revoke_of_person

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
    "JWK Set. Reads only. Only with the option `oauth` on.\n\n"
    "HOW THE PRODUCT'S MCP CHECKS AN ACCESS TOKEN -- every call, by itself, "
    "without a call to comms:\n"
    "- the token is a JWT signed ES256: refuse any other `alg`, `none` "
    "included; verify the signature with the key of its header's `kid` from "
    "this set;\n"
    "- take the set at the MCP's start and again when a token names a `kid` "
    "it does not hold -- once; a `kid` still unknown after that read: the "
    "token is no good. Never for every call. The set holds the current key, "
    "the next one and each previous one while it may still verify a token;\n"
    "- `iss` is OAUTH_ISSUER without its trailing `/`;\n"
    "- `aud` is the MCP's own address, OAUTH_RESOURCE_URL exactly;\n"
    "- `exp` is in the future (a token lives 10 minutes; `iat` is when it "
    "was signed);\n"
    "- `sub` is the product's id of the person; `client_id` the address of "
    "the AI client's document; `scope` the rights granted, separated by "
    "spaces -- a tool runs only when its right is among them.\n"
    "An access token is never revoked before its `exp`: a revoked "
    "connection (POST /api/v1/oauth/connections/revoke, a person no longer "
    "active, a person forgotten) gets no new token, and the last one given "
    "works out its 10 minutes.\n\n"
    "THE MCP'S OWN METADATA (RFC 9728): it publishes "
    "/.well-known/oauth-protected-resource -- `resource` its address, "
    "`authorization_servers` [OAUTH_ISSUER] -- and answers a call without a "
    "good token with 401 and `WWW-Authenticate: Bearer "
    "resource_metadata=\"<that metadata's address>\"`; with a token "
    "lacking the tool's right, 403 and `error=\"insufficient_scope\"`."
))
async def get_signing_keys(
    session: AsyncSession = Depends(read_only_snapshot),
) -> dict[str, Any]:
    """The public signing keys, as a JWK Set; reads only."""
    return await public_jwks(session)


class Connection(BaseModel):
    """A live connection of an AI client to the person."""

    client_id: str = Field(description="The address of the client's document.")
    client_name: str | None = Field(
        description="The client's name from its document; null when comms "
        "keeps no copy of it.",
    )
    logo_uri: str | None = Field(
        description="The client's logo (https) from its document; null when "
        "it has none or comms keeps no copy.",
    )
    scopes: list[str] = Field(description="The rights the person granted.")
    created_at: datetime = Field(description="When the person granted them.")
    refreshed_at: datetime = Field(
        description="When the client last refreshed its tokens -- the time "
        "of the grant when it never did.",
    )


class Connections(Page[Connection]):
    """A page of the person's live connections, newest first."""


class ConnectionsRevoke(BaseModel):
    """Whose connections to revoke: the person's of one client, or all."""

    model_config = ConfigDict(extra="forbid")

    recipient_id: UUID = Field(description="The product's user id.")
    client_id: str | None = Field(
        default=None, min_length=1, max_length=2048,
        description="The client's document address; absent -- every client.",
    )


class ConnectionsRevoked(BaseModel):
    """What the call revoked."""

    revoked: int = Field(
        description="How many connections this call revoked; 0 when there "
        "was none left to revoke.",
    )


@router.get("/connections", response_model=Connections, description=(
    "The person's live connections of the AI clients, newest first: each a "
    "grant of rights the client may still use -- not revoked, its refresh "
    "token alive. A connection the client left unrefreshed for 30 days is "
    "gone from the list. A person comms does not know, or one forgotten, "
    "has none. Reads only. Only with the option `oauth` on."
))
async def list_connections(
    recipient_id: UUID = Query(),
    limit: int = page_limit_query(),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db_reader),
) -> dict[str, Any]:
    """One page of the person's live connections."""
    items, next_cursor = await live_connections(
        session, recipient_id=recipient_id, limit=limit,
        cursor=decode_cursor(cursor),
    )
    return page(items, next_cursor, dict)


@router.post("/connections/revoke", response_model=ConnectionsRevoked, description=(
    "Disconnect: every connection of the person to the client named, or "
    "to every client without one, revoked -- its refresh token refused from "
    "now on; an access token it was given lives out its 10 minutes. "
    "Answered with how many this call revoked: a repeat revokes 0, so it "
    "is safe to repeat. A person comms does not know has none: 0. A "
    "snapshot of the person with `active: false` and their deletion revoke "
    "them too. 503 `unavailable` also when another transaction holds the "
    "connections -- nothing was revoked then; repeat the request after "
    "`Retry-After`. Only with the option `oauth` on."
))
async def revoke_connections(
    session: DbSession,
    asked: ConnectionsRevoke = Body(...),
) -> dict[str, Any]:
    """Revoke the person's connections; how many."""
    async with waiting_briefly(session):
        revoked = await revoke_of_person(
            session, asked.recipient_id, asked.client_id,
        )
    return {"revoked": revoked}
