"""O-5: the copy of an AI client's document (app/oauth/copies.py), the
worker's purge of it (app/worker.py) and its table (migration 0050).

The fetch is replaced here (copies.fetch_document): what is held is what
the copy does with each outcome of it -- the request itself is held by
tests/test_oauth_cimd.py. A copy's age is set in the database (one clock,
now()).

Mutations of the gate, each red here:
  M6  a crooked document with a live copy -> the copy serves
                                           -> TestTheCopy crooked
  M6b a crooked document leaves the copy   -> TestTheCopy crooked (later
                                              outage)
  M10 a fresh copy not used                -> TestTheCopy fresh
  M11 the copy serves past SERVES          -> TestTheCopy outage, past
  M12 the purge cuts at FRESH              -> TestThePurge
  M15 the CHECK of redirect_uris gone      -> TestTheTable
And the race of a fetch and the purge on one row, both orders: the
invariant -- a fresh copy is there after both -- not a winner.
"""

import asyncio
from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

import app.worker as worker
from app.oauth import copies
from app.oauth.cimd import OUTAGES, Client, NotAClient
from app.oauth.copies import (
    FRESH,
    SERVES,
    client_of,
    purge_client_documents,
    purge_copies,
    store_copy,
)
from app.oauth.models import ClientDocument
from tests.helpers import owner_session_factory

CLIENT_ID = "https://client.test/oauth/client.json"
HOSTS = ["client.test"]
_OLD = Client(
    client_id=CLIENT_ID, redirect_uris=("https://client.test/old",),
    client_name="Old", logo_uri=None,
)


def _document(**changes: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "client_id": CLIENT_ID,
        "client_name": "New",
        "logo_uri": "https://client.test/logo.png",
        "redirect_uris": ["https://client.test/new", "http://localhost/cb"],
    }
    document.update(changes)
    return document


_NEW = Client(
    client_id=CLIENT_ID,
    redirect_uris=("https://client.test/new", "http://localhost/cb"),
    client_name="New", logo_uri="https://client.test/logo.png",
)


class Fetch:
    """copies.fetch_document, replaced: each call gives the next outcome."""

    def __init__(self, *outcomes: dict[str, Any] | NotAClient) -> None:
        self.outcomes = list(outcomes)
        self.calls = 0

    async def __call__(self, url: Any) -> dict[str, Any] | NotAClient:
        self.calls += 1
        return self.outcomes.pop(0)


@pytest.fixture
def fetch(monkeypatch: pytest.MonkeyPatch) -> Any:
    def install(*outcomes: dict[str, Any] | NotAClient) -> Fetch:
        replaced = Fetch(*outcomes)
        monkeypatch.setattr(copies, "fetch_document", replaced)
        return replaced
    return install


async def _keep(client: Client, age: timedelta = timedelta(0)) -> None:
    async with owner_session_factory()() as session:
        await store_copy(session, client)
        await session.commit()
    if age:
        await _age(client.client_id, age)


async def _age(client_id: str, age: timedelta) -> None:
    async with owner_session_factory()() as session:
        await session.execute(
            text(
                "UPDATE oauth_client_documents"
                " SET fetched_at = now() - CAST(:age AS interval)"
                " WHERE client_id = :client_id"
            ),
            {"age": age, "client_id": client_id},
        )
        await session.commit()


async def _rows() -> dict[str, tuple[Any, ...]]:
    async with owner_session_factory()() as session:
        found = (await session.execute(
            text(
                "SELECT client_id, client_name, logo_uri, redirect_uris,"
                " now() - fetched_at AS age FROM oauth_client_documents"
            ),
        )).all()
    return {row.client_id: tuple(row) for row in found}


class TestTheCopy:
    async def test_none_fetched_kept(self, fetch: Any) -> None:
        fetched = fetch(_document())
        assert await client_of(CLIENT_ID, HOSTS) == _NEW
        assert fetched.calls == 1
        row = (await _rows())[CLIENT_ID]
        assert row[1:4] == ("New", "https://client.test/logo.png",
                            ["https://client.test/new", "http://localhost/cb"])
        assert row[4] < timedelta(seconds=10)

    async def test_a_fresh_copy_serves_without_a_fetch(self, fetch: Any) -> None:
        """M10."""
        await _keep(_OLD, FRESH - timedelta(minutes=1))
        fetched = fetch()
        assert await client_of(CLIENT_ID, HOSTS) == _OLD
        assert fetched.calls == 0

    async def test_the_copy_is_by_the_address_as_given(self, fetch: Any) -> None:
        """Another spelling of the address is another copy: it is fetched,
        and its document must name it byte for byte."""
        await _keep(_OLD)
        fetched = fetch(_document())
        other = "https://Client.test/oauth/client.json"
        assert await client_of(other, HOSTS) is NotAClient.CLIENT_ID
        assert fetched.calls == 1

    async def test_after_its_day_it_is_fetched_again(self, fetch: Any) -> None:
        await _keep(_OLD, FRESH + timedelta(minutes=1))
        fetched = fetch(_document())
        assert await client_of(CLIENT_ID, HOSTS) == _NEW
        assert fetched.calls == 1
        row = (await _rows())[CLIENT_ID]
        assert row[1] == "New" and row[4] < timedelta(seconds=10)

    @pytest.mark.parametrize("word", sorted(OUTAGES))
    async def test_an_outage_the_copy_serves_to_its_end(
        self, fetch: Any, word: NotAClient,
    ) -> None:
        """Fork 1: past FRESH and short of SERVES, the copy serves -- and
        stays as it was."""
        await _keep(_OLD, SERVES - timedelta(minutes=1))
        fetch(word)
        assert await client_of(CLIENT_ID, HOSTS) == _OLD
        assert (await _rows())[CLIENT_ID][1] == "Old"

    @pytest.mark.parametrize("word", sorted(OUTAGES))
    async def test_an_outage_past_its_end_is_the_word(
        self, fetch: Any, word: NotAClient,
    ) -> None:
        """M11: past SERVES the copy is none, purged or not."""
        await _keep(_OLD, SERVES + timedelta(minutes=1))
        fetch(word)
        assert await client_of(CLIENT_ID, HOSTS) is word

    @pytest.mark.parametrize("word", sorted(OUTAGES))
    async def test_an_outage_without_a_copy_is_the_word(
        self, fetch: Any, word: NotAClient,
    ) -> None:
        fetch(word)
        assert await client_of(CLIENT_ID, HOSTS) is word
        assert await _rows() == {}

    @pytest.mark.parametrize(("outcome", "word"), [
        (NotAClient.NOT_JSON, NotAClient.NOT_JSON),
        (NotAClient.NOT_OBJECT, NotAClient.NOT_OBJECT),
        (NotAClient.TOO_LARGE, NotAClient.TOO_LARGE),
        (NotAClient.ENCODING, NotAClient.ENCODING),
        (NotAClient.INTERNAL_ADDRESS, NotAClient.INTERNAL_ADDRESS),
        (_document(client_id="https://client.test/other"), NotAClient.CLIENT_ID),
        (_document(redirect_uris=[]), NotAClient.REDIRECT_URIS),
    ])
    async def test_crooked_the_copy_does_not_serve_and_goes(
        self, fetch: Any, outcome: Any, word: NotAClient,
    ) -> None:
        """M6, M6b: a crooked answer with a live copy is refused, the copy
        deleted -- so the outage after it does not bring it back."""
        await _keep(_OLD, FRESH + timedelta(hours=1))
        fetch(outcome, NotAClient.UNREACHABLE)
        assert await client_of(CLIENT_ID, HOSTS) is word
        assert await _rows() == {}
        assert await client_of(CLIENT_ID, HOSTS) is NotAClient.UNREACHABLE

    @pytest.mark.parametrize("method", ["private_key_jwt", "client_secret_basic"])
    async def test_a_method_other_than_none_is_kept_and_serves(
        self, fetch: Any, method: str,
    ) -> None:
        """O-5b: a document naming another way into /token is a document --
        kept over the stale copy, and served from it the next time without
        a fetch. Was "crooked: refused, the copy deleted" (O-5) until the
        form's ed. 7, section 3."""
        await _keep(_OLD, FRESH + timedelta(hours=1))
        fetched = fetch(_document(token_endpoint_auth_method=method))
        assert await client_of(CLIENT_ID, HOSTS) == _NEW
        assert (await _rows())[CLIENT_ID][1] == "New"
        assert await client_of(CLIENT_ID, HOSTS) == _NEW
        assert fetched.calls == 1

    async def test_crooked_does_not_delete_a_newer_copy(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A fetch that wrote a copy while this one was out: the crooked
        answer deletes only the copy it read."""
        await _keep(_OLD, FRESH + timedelta(hours=1))

        async def meanwhile(url: Any) -> NotAClient:
            await _keep(_NEW)
            return NotAClient.NOT_JSON
        monkeypatch.setattr(copies, "fetch_document", meanwhile)
        assert await client_of(CLIENT_ID, HOSTS) is NotAClient.NOT_JSON
        assert (await _rows())[CLIENT_ID][1] == "New"

    @pytest.mark.parametrize(("client_id", "word"), [
        ("https://evil.test/x", NotAClient.HOST),
        ("http://client.test/x", NotAClient.SCHEME),
        ("https://client.test/", NotAClient.PATH),
    ])
    async def test_a_refused_address_reads_and_fetches_nothing(
        self, fetch: Any, client_id: str, word: NotAClient,
    ) -> None:
        fetched = fetch()
        assert await client_of(client_id, HOSTS) is word
        assert fetched.calls == 0


# -----------------------------------------------------------------------------
# The purge
# -----------------------------------------------------------------------------


@pytest.fixture
def gates() -> Iterator[None]:
    worker.reset_document_purge_gate()
    worker.reset_login_purge_gate()
    worker.reset_login_code_purge_gate()
    worker.reset_retention_gate()
    worker.reset_auto_close_gate()
    yield
    worker.reset_document_purge_gate()


def _named(name: str) -> Client:
    return Client(f"https://client.test/{name}", ("https://client.test/cb",),
                  None, None)


@pytest.mark.usefixtures("gates")
class TestThePurge:
    @pytest.mark.other_process("comms-worker")
    async def test_past_serves_go_the_rest_stay(self) -> None:
        """M12: a copy past FRESH but short of SERVES still serves -- it
        stays."""
        for name, age in (("past", SERVES + timedelta(minutes=1)),
                          ("serving", SERVES - timedelta(minutes=1)),
                          ("stale", FRESH + timedelta(minutes=1)),
                          ("fresh", timedelta(0))):
            await _keep(_named(name), age)
        assert await purge_client_documents() == 1
        assert set(await _rows()) == {
            "https://client.test/serving", "https://client.test/stale",
            "https://client.test/fresh",
        }

    @pytest.mark.other_process("comms-worker")
    async def test_the_worker_runs_it_behind_its_own_gate(self) -> None:
        """Whatever `oauth` (off in the suite): once an interval; the gate
        reset, it runs again."""
        await worker.run_maintenance_pass()
        await _keep(_named("past"), SERVES + timedelta(minutes=1))
        await worker.run_maintenance_pass()
        assert set(await _rows()) == {"https://client.test/past"}
        worker.reset_document_purge_gate()
        await worker.run_maintenance_pass()
        assert await _rows() == {}

    @pytest.mark.other_process("comms-worker")
    async def test_a_failed_purge_runs_again_next_cycle(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls = 0

        async def broken() -> int:
            nonlocal calls
            calls += 1
            raise RuntimeError("down")
        monkeypatch.setattr(worker, "purge_client_documents", broken)
        await worker.run_maintenance_pass()
        await worker.run_maintenance_pass()
        assert calls == 2


# -----------------------------------------------------------------------------
# The race of a fetch and the purge on one row
# -----------------------------------------------------------------------------

_WAITING = text(
    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
    " AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()"
)


async def _until_one_waits() -> None:
    async with owner_session_factory()() as watcher:
        for _ in range(100):
            if (await watcher.execute(_WAITING)).scalar_one() == 1:
                return
            await watcher.rollback()
            await asyncio.sleep(0.05)
    pytest.fail("nobody waited for the lock")


class TestTheRace:
    @pytest.mark.other_process("comms-worker")
    async def test_the_purge_passes_by_the_fetch(self) -> None:
        """The fetch holds the row, not committed: the purge ends at once,
        the row untouched -- and a row beside it, as old, is deleted. The
        fetch commits it fresh. (Until FIX-E2 the purge waited for the
        fetch and re-read the row: right by its end, but a row held for
        long held every purge.)"""
        await _keep(_OLD, SERVES + timedelta(minutes=1))
        beside = f"{CLIENT_ID}/beside"
        await _keep(replace(_OLD, client_id=beside), SERVES + timedelta(minutes=1))
        factory = owner_session_factory()
        async with factory() as fetcher, factory() as purger:
            await store_copy(fetcher, _NEW)
            assert (await asyncio.wait_for(purge_copies(purger, 10), 5)).rows == 1
            await purger.commit()
            await fetcher.commit()
        rows = await _rows()
        assert set(rows) == {CLIENT_ID}
        assert rows[CLIENT_ID][1] == "New"
        assert rows[CLIENT_ID][4] < timedelta(seconds=10)

    @pytest.mark.other_process("comms-worker")
    async def test_the_fetch_waits_for_the_purge_and_writes_anew(self) -> None:
        """The purge holds the old row; the fetch waits, then inserts the
        copy anew once the row is gone."""
        await _keep(_OLD, SERVES + timedelta(minutes=1))
        factory = owner_session_factory()
        async with factory() as purger, factory() as fetcher:
            assert (await purge_copies(purger, 10)).rows == 1

            async def keep() -> None:
                await store_copy(fetcher, _NEW)
                await fetcher.commit()
            keeping = asyncio.create_task(keep())
            await _until_one_waits()
            assert not keeping.done()
            await purger.commit()
            await asyncio.wait_for(keeping, 10)
        row = (await _rows())[CLIENT_ID]
        assert row[1] == "New" and row[4] < timedelta(seconds=10)


# -----------------------------------------------------------------------------
# The table (migration 0050)
# -----------------------------------------------------------------------------


class TestTheTable:
    async def test_no_redirect_uri_is_refused(self) -> None:
        """M15: the CHECK, by its name in the catalog."""
        async with owner_session_factory()() as session:
            with pytest.raises(IntegrityError, match="redirect_uris"):
                await session.execute(text(
                    "INSERT INTO oauth_client_documents"
                    " (client_id, redirect_uris, fetched_at)"
                    " VALUES ('https://client.test/x', '{}', now())"
                ))
            await session.rollback()
            name = (await session.execute(text(
                "SELECT conname FROM pg_constraint"
                " WHERE conrelid = 'oauth_client_documents'::regclass"
                " AND contype = 'c'"
            ))).scalars().all()
        assert name == ["ck_oauth_client_documents_redirect_uris"]

    async def test_the_pair_one_is_enough(self) -> None:
        await _keep(_named("one"))
        async with owner_session_factory()() as session:
            kept = (await session.execute(select(ClientDocument))).scalars().all()
        assert [row.redirect_uris for row in kept] == [["https://client.test/cb"]]
