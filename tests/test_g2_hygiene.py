# =============================================================================
# G2 -- hygiene: the type record in the contract, the reader of a
# statement's shape
# =============================================================================
#
#   2 deploy/INTEGRATION.md section 3 holds the type record, field by
#     field, and the loader holds the table (both ways)
#   3 (gone with the old installer in W1-2: its `test` verb; the suite
#     on the image is CI's job `image` and the deploy machine's `tests`)
#   4 tests/helpers.py sql_shape is the one reader of a statement's
#     shape, with its own twins
#
# (Items 5 and 6 are prose and a premise: tests/helpers.py's header,
# tests/test_h9_release.py _sends_ids and its premise check.)
#
# MUTATIONS (one run, every one red here):
#   M3 the lane default changed in the loader           -> test_the_defaults_
#                                                           are_the_loaders
#   M4 a row removed from the table                     -> test_the_rows_are_
#                                                           the_record
#   M7 sql_shape takes the first FROM at any depth       -> TestSqlShape
#   M8 (tests/test_h9_release.py) the greater id given   -> the premise check
#      to the other send                                    there
# =============================================================================

import re
from pathlib import Path
from typing import Any

import pytest

from app.core.config import NUMERIC_BOUNDS, Settings
from app.core.constants import MAX_BODY_LEN, MAX_CATEGORY_LEN, MSG_TYPE_KEYS
from app.core.exceptions import ProfileError
from app.profile import loader
from app.profile.loader import (
    CHANNEL_NAMES,
    DELIVERY,
    LANES,
    PUSH_ON,
    RECIPIENT_SCHEDULE,
    RECORD_FIELDS,
    SCHEMA_VERSION,
    RawProfile,
    parse_profile,
)
from tests.helpers import sql_shape

_REPO = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------------------
# Item 2 -- the type record, field by field
# ---------------------------------------------------------------------------

_DOC = (_REPO / "deploy" / "INTEGRATION.md").read_text(encoding="utf-8")


def _record_rows() -> dict[str, list[str]]:
    section = _DOC[_DOC.index("\n## 3. "):_DOC.index("\n## 3a. ")]
    block = section.split("\n### The type record -- every field", 1)[1]
    block = block.split("\n### ", 1)[0]
    lines = [line for line in block.splitlines() if line.startswith("|")]
    header = [cell.strip() for cell in lines[0].split("|")[1:-1]]
    assert header == ["field", "value", "when not declared", "what it does"]
    rows: dict[str, list[str]] = {}
    for line in lines[2:]:
        cells = [cell.strip() for cell in line.split("|")[1:-1]]
        (name,) = re.findall(r"^`([a-z_]+)`$", cells[0])
        assert name not in rows, f"{name} twice in the table"
        rows[name] = cells
    return rows


def _ticked(cell: str) -> set[str]:
    return set(re.findall(r"`([^`]+)`", cell))


class TestTheTypeRecordTable:
    def test_the_rows_are_the_record(self) -> None:
        """Every field of the loader has its row, and no row is not a
        field. The pair: there are rows."""
        rows = _record_rows()
        assert len(rows) == len(RECORD_FIELDS) > 0
        assert set(rows) == set(RECORD_FIELDS)

    def test_the_defaults_are_the_loaders(self) -> None:
        """'when not declared' is what the loader hands out: the value,
        or -- for one it reads from a setting -- that setting's default.

        Until DOC-1 the cell named the setting; no such setting is a key
        of primer.yaml `env`, so nobody sets it on a box, and the cell
        gives the number the product gets."""
        rows = _record_rows()
        for name in RECORD_FIELDS:
            value, source = loader._FIELDS[name].default()
            cell = rows[name][2]
            if source.startswith("settings: "):
                field = source.removeprefix("settings: ").lower()
                default = Settings.model_fields[field].default
                assert cell == f"`{default}` by default", name
            elif isinstance(value, bool):
                # G2: a YAML boolean, written as the profile writes it.
                assert cell == f"`{str(value).lower()}`", name
            elif value in (None, ()):
                assert cell == "none", name
            elif isinstance(value, tuple):
                assert cell == f"`[{', '.join(value)}]`", name
            elif name == "answer_keep":
                assert cell == f"`{loader._DEFAULT_ANSWER_KEEP}`", name
            else:
                assert cell == f"`{value}`", name

    def test_the_closed_sets_are_the_codes(self) -> None:
        rows = _record_rows()
        assert _ticked(rows["lane"][1]) == set(LANES)
        assert _ticked(rows["push_on"][1]) == set(PUSH_ON)
        assert _ticked(rows["recipient_schedule"][1]) == set(RECIPIENT_SCHEDULE)
        assert _ticked(rows["delivery"][1]) == set(DELIVERY)
        assert _ticked(rows["channels"][1]) == set(CHANNEL_NAMES)

    def test_the_bounds_are_the_codes(self) -> None:
        rows = _record_rows()
        attempts = NUMERIC_BOUNDS["notification_max_delivery_attempts"]
        backoff = NUMERIC_BOUNDS["notification_retry_backoff_base_seconds"]
        assert f"{attempts.lo}..{attempts.hi}" in rows["retry_max_attempts"][1]
        assert f"{backoff.lo}..{backoff.hi}" in rows["retry_backoff_seconds"][1]
        assert f"1..{MAX_BODY_LEN}" in rows["max_body_chars"][1]
        assert f"1..{loader.MAX_LLM_AUDIO_BYTES}" in rows["max_audio_bytes"][1]
        assert f"at most {MAX_CATEGORY_LEN} characters" in rows["category"][1]
        for unit in loader._DURATION_UNITS:
            assert f"`{unit}`" in rows["expires_after"][1]

    def test_the_kinds_are_what_the_loader_refuses(self) -> None:
        """Which fields only an llm type takes, and which an llm type
        refuses, asked of the loader -- declared on a type for people
        and on an llm type in turn -- and compared with the marks."""
        samples: dict[str, Any] = {
            "category": "c", "lane": "bulk", "push_on": "outcome",
            "recipient_schedule": "bypass", "delivery": "every",
            "address_target": False,
            "expires_after": "10m",
            "retry_max_attempts": 2, "retry_backoff_seconds": 1,
            "answer_keep": "1h", "max_body_chars": 10, "max_audio_bytes": 10,
        }
        rows = _record_rows()

        def accepted(record: dict[str, Any]) -> bool:
            types = {key: {"category": "msg_cat"} for key in MSG_TYPE_KEYS}
            types["t"] = record
            raw = RawProfile(types={"version": SCHEMA_VERSION, "types": types})
            try:
                parse_profile(raw, llm_set_names=("llm.text",))
            except ProfileError:
                return False
            return True

        person = {"channels": ["telegram"]}
        model = {"channels": ["llm"], "llm_sets": ["llm.text"]}
        assert accepted(person) and accepted(model)  # the pair
        assert not accepted({**person, "llm_sets": ["llm.text"]})
        assert "(the llm kind only, required there)" in rows["llm_sets"][1]
        for name, sample in samples.items():
            on_person = accepted({**person, name: sample})
            on_model = accepted({**model, name: sample})
            assert on_person or on_model, name
            assert ("(the llm kind only" in rows[name][1]) == (not on_person), name
            assert ("(not on an llm type)" in rows[name][1]) == (not on_model), name


# ---------------------------------------------------------------------------
# Item 4 -- statements are found by their shape
# ---------------------------------------------------------------------------


class TestSqlShape:
    def test_the_top_level_not_the_subquery(self) -> None:
        shape = sql_shape(
            "SELECT notifications.id FROM notifications WHERE "
            "notifications.lane = $1 AND EXISTS (SELECT 1 FROM "
            "notification_deliveries WHERE x ORDER BY y LIMIT 1) "
            "FOR NO KEY UPDATE SKIP LOCKED"
        )
        assert (shape.verb, shape.table) == ("SELECT", "notifications")
        assert shape.order_by == "" and shape.limit is False
        assert shape.lock == "FOR NO KEY UPDATE SKIP LOCKED"
        assert "notifications.lane = $1" in shape.where
        assert shape.sources == {"notifications", "notification_deliveries"}
        # A subquery's FROM BEFORE the statement's own: the top level wins.
        shape = sql_shape(
            "SELECT (SELECT count(*) FROM notification_deliveries) AS n "
            "FROM notifications ORDER BY notifications.id"
        )
        assert (shape.table, shape.order_by) == (
            "notifications", "notifications.id",
        )

    def test_quotes_hide_keywords(self) -> None:
        shape = sql_shape(
            "SELECT 'FROM nowhere ORDER BY x' FROM recipients ORDER BY id"
        )
        assert (shape.table, shape.order_by) == ("recipients", "id")

    @pytest.mark.parametrize(
        ("statement", "verb", "table"),
        [
            ("DELETE FROM notifications WHERE id = 1", "DELETE FROM",
             "notifications"),
            ("UPDATE recipients SET locale = 'en'", "UPDATE", "recipients"),
            ("INSERT INTO llm_calls (a) VALUES (1)", "INSERT INTO", "llm_calls"),
            ("EXPLAIN (ANALYZE) SELECT 1", "EXPLAIN", None),
            ("SELECT recipients.id FROM recipients FOR UPDATE", "SELECT",
             "recipients"),
        ],
    )
    def test_the_verb_and_the_table(
        self, statement: str, verb: str, table: str | None,
    ) -> None:
        shape = sql_shape(statement)
        assert (shape.verb, shape.table) == (verb, table)

    def test_a_sqlalchemy_statement(self) -> None:
        """str() of a statement object is read the same way."""
        from sqlalchemy import select

        from app.engine.models import Notification

        shape = sql_shape(
            select(Notification.id).order_by(Notification.created_at).limit(1),
        )
        assert (shape.verb, shape.table, shape.limit) == (
            "SELECT", "notifications", True,
        )
        assert shape.order_by == "notifications.created_at"

