# =============================================================================
# G2 -- hygiene: the reader of a statement's shape
# =============================================================================
#
#   2 (gone in CT-3: the type record is written once, in the profile
#     contract deploy/contract/profile.schema.json, which the loader
#     reads -- its bounds and sets are held by tests/test_profile_bounds.py)
#   3 (gone with the old installer in W1-2: its `test` verb; the suite
#     on the image is CI's job `image` and the deploy machine's `tests`)
#   4 tests/helpers.py sql_shape is the one reader of a statement's
#     shape, with its own twins
#
# (Items 5 and 6 are prose and a premise: tests/helpers.py's header,
# tests/test_h9_release.py _sends_ids and its premise check.)
#
# MUTATIONS (one run, every one red here):
#   M7 sql_shape takes the first FROM at any depth       -> TestSqlShape
#   M8 (tests/test_h9_release.py) the greater id given   -> the premise check
#      to the other send                                    there
# =============================================================================

import pytest

from tests.helpers import sql_shape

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

