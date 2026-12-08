# =============================================================================
# COMMS Service -- the model of a client's document kept (O-5)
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
# =============================================================================

from datetime import datetime

from sqlalchemy import ARRAY, DateTime, String, Text
from sqlalchemy.orm import Mapped, mapped_column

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
