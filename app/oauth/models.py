# =============================================================================
# COMMS Service -- the models of the door: a client's document kept (O-5),
# the signing keys (O-4), a request of /authorize kept (O-6), a session
# (O-6b), a code (O-7), a connection and its refresh tokens (O-8)
# =============================================================================
#
# ClientDocument -- the copy of an AI client's document, by its address:
# what comms uses of it, and when it was last fetched. The columns and the
# primary key; the CHECK is the migration's
# (migrations/versions/2026_12_08_0050_oauth_client_documents.py,
# app/core/schema_objects.py MIGRATION_OWNED_CHECKS), as everywhere in
# comms. Its writers -- the fetch (insert or update), the refusal of a
# crooked document (delete), the worker's purge (delete) -- are in
# app/oauth/copies.py.
#
# SigningKey -- one key pair of comms-auth (ES256, P-256), by its kid: its
# state (next, current, previous), its private part as PKCS8 DER, its
# public point, and the times of its states. Its CHECKs and its index --
# at most one current and one next -- are the migration's
# (migrations/versions/2026_12_08_0051_oauth_signing_keys.py,
# app/core/schema_objects.py). Its writers are in app/oauth/keys.py.
#
# AuthorizationRequest -- a request of GET /authorize that passed every
# check, kept while the person signs in (O-6b) and consents (O-7): by the
# SHA-256 of the token its sign-in address carries, never the token
# itself; for 30 minutes, the life of the sign-in's session. Its CHECKs are
# the migration's (migrations/versions/2026_12_08_0053_oauth_auth_requests.py,
# app/core/schema_objects.py); its writers are in app/oauth/authorize.py.
#
# OAuthSession -- a person signed in on the door's page (O-6b): by the
# SHA-256 of its cookie's value, never the value; the person (a recipient of
# the product, the address book's), the request of /authorize it serves,
# the person's language for the next pages; for 30 minutes from the
# sign-in. Its CHECKs are the migration's
# (migrations/versions/2026_12_09_0054_oauth_sessions.py); its writers are
# in app/oauth/signin.py.
#
# AuthorizationCode -- a code of authorization given on the consent (O-7):
# by the SHA-256 of the code, never the code; what it was given for -- the
# client, its redirect_uri, the PKCE challenge, the rights granted, the
# resource, the person -- for 60 seconds. Its CHECKs are the migration's
# (migrations/versions/2026_12_09_0055_oauth_codes.py); its writers are in
# app/oauth/consent.py; it is exchanged once by /token (O-8).
#
# Connection -- an AI client connected to a person by the exchange of a
# code (O-8): the person, the client, the rights the person granted, when
# it was made and when it was revoked. RefreshToken -- a refresh token of a
# connection, by the SHA-256 of the token: the live one, and the used ones
# until their time, by which a used one presented again is known. Their
# CHECKs are the migration's
# (migrations/versions/2026_12_09_0056_oauth_tokens.py); their writers are
# in app/oauth/tokens.py.
# =============================================================================

from datetime import datetime
from uuid import UUID

from sqlalchemy import ARRAY, DateTime, ForeignKey, LargeBinary, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.constants import MAX_LOCALE_LEN
from app.core.database import Base


class ClientDocument(Base):
    """The copy of one client's document, for 48 hours at most from the
    last fetch that gave it (app/oauth/copies.py)."""

    __tablename__ = "oauth_client_documents"

    # The address of the document, as the client gave it (CLIENT_ID_MAX
    # of app/oauth/cimd.py).
    client_id: Mapped[str] = mapped_column(String(2048), primary_key=True)
    client_name: Mapped[str | None] = mapped_column(Text, nullable=True)
    logo_uri: Mapped[str | None] = mapped_column(Text, nullable=True)
    redirect_uris: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False)
    # The database's now() of the last fetch that gave the document.
    fetched_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )


class SigningKey(Base):
    """A signing key of the instance (app/oauth/keys.py). The private part
    is a column like any other: SQLAlchemy's default repr names the class
    and the object, not a column."""

    __tablename__ = "oauth_signing_keys"

    # RFC 7638's thumbprint of the public key: 43 characters of base64url.
    kid: Mapped[str] = mapped_column(String(43), primary_key=True)
    # next, current or previous (app/oauth/keys.py KeyState).
    state: Mapped[str] = mapped_column(String(8), nullable=False)
    # PKCS8 DER of the private key, unencrypted (the form of 4.6, section 8:
    # a dump of comms is kept as a secret).
    private_key: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    # The public point, base64url of 32 bytes each.
    public_x: Mapped[str] = mapped_column(String(43), nullable=False)
    public_y: Mapped[str] = mapped_column(String(43), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    # When it became current; NULL while it is the next one.
    activated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )
    # When it stopped being current; NULL until it is the previous one.
    retired_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )


class AuthorizationRequest(Base):
    """A request of /authorize kept (app/oauth/authorize.py): what the
    sign-in and the consent need of it, and how long it serves."""

    __tablename__ = "oauth_authorization_requests"

    # SHA-256, hex, of the token of the sign-in's address.
    key_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    # The address of the client's document (CLIENT_ID_MAX of
    # app/oauth/cimd.py).
    client_id: Mapped[str] = mapped_column(String(2048), nullable=False)
    redirect_uri: Mapped[str] = mapped_column(Text, nullable=False)
    # BASE64URL(SHA256(code_verifier)): 43 characters (RFC 7636 4.2).
    code_challenge: Mapped[str] = mapped_column(String(43), nullable=False)
    # The rights asked for, each once, sorted -- every right of the
    # profile when the client asked for none.
    scopes: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False)
    # The address of the product's MCP the client asked a token for, as
    # it came.
    resource: Mapped[str] = mapped_column(Text, nullable=False)
    # The client's state, to give back as it came; NULL when it sent none.
    state: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )


class OAuthSession(Base):
    """A person signed in on the door's page (app/oauth/signin.py)."""

    __tablename__ = "oauth_sessions"

    # SHA-256, hex, of the cookie's value.
    key_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    recipient_id: Mapped[UUID] = mapped_column(
        ForeignKey("recipients.id", ondelete="CASCADE"), nullable=False,
    )
    # The key of the request of /authorize the session serves -- no foreign
    # key: a request purged leaves its session to its own time, and the
    # next page reads the request only alive.
    request_key_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    # The person's language, for the pages after the sign-in (O-7).
    language: Mapped[str] = mapped_column(String(MAX_LOCALE_LEN), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )


class AuthorizationCode(Base):
    """A code of authorization (app/oauth/consent.py)."""

    __tablename__ = "oauth_authorization_codes"

    # SHA-256, hex, of the code.
    key_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    # The address of the client's document (CLIENT_ID_MAX of
    # app/oauth/cimd.py).
    client_id: Mapped[str] = mapped_column(String(2048), nullable=False)
    redirect_uri: Mapped[str] = mapped_column(Text, nullable=False)
    code_challenge: Mapped[str] = mapped_column(String(43), nullable=False)
    # The rights granted, each once, sorted.
    scopes: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False)
    resource: Mapped[str] = mapped_column(Text, nullable=False)
    recipient_id: Mapped[UUID] = mapped_column(
        ForeignKey("recipients.id", ondelete="CASCADE"), nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )


class Connection(Base):
    """An AI client connected to a person (app/oauth/tokens.py)."""

    __tablename__ = "oauth_connections"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    recipient_id: Mapped[UUID] = mapped_column(
        ForeignKey("recipients.id", ondelete="CASCADE"), nullable=False,
        index=True,
    )
    client_id: Mapped[str] = mapped_column(String(2048), nullable=False)
    # The rights the person granted, each once, sorted.
    scopes: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class RefreshToken(Base):
    """A refresh token of a connection (app/oauth/tokens.py)."""

    __tablename__ = "oauth_refresh_tokens"

    # SHA-256, hex, of the token.
    key_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    connection_id: Mapped[UUID] = mapped_column(
        ForeignKey("oauth_connections.id", ondelete="CASCADE"), nullable=False,
        index=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
    )
    used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
