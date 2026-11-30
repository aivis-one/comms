"""K: section 16a of deploy/INTEGRATION.md -- the sign-in by a code sent
by e-mail -- held to the code in both directions, as section 16 is
(tests/test_login_contract.py).

THE NUMBERS: each row of "The numbers" names comms' constant
(app/login/codes.py) and its value -- equal, and every constant of the
terms has its row. THE REFUSALS: each class of the table is a class of
the API (ErrorClass) and has the status of its row of section 5; each
has its sample. THE SAMPLES: one per answer and per class, the status
and the class of the label those of section 5, the keys and the kinds of
the values those of a live answer of the routes. THE PRODUCT'S DUTIES
name the attempt, the purpose and client_ip.

Mutations: a number of the text off its constant (M1), a constant moved
in the code (M2), a class out of ErrorClass (M3), a status off section 5
(M4), a sample with a key the answer has not (M5), the duties without
client_ip (M8) -- each red here.
"""

import json
import re
from datetime import timedelta
from pathlib import Path
from typing import Any

from httpx import AsyncClient

from app.api.errors import ErrorClass
from app.login import codes
from app.login.codes import CodeStarted, Purpose, start_code
from tests.test_api_login_email import (  # noqa: F401 -- fixtures
    letter_profile,
    login_email_on,
)

_DOC = (Path(__file__).resolve().parents[1] / "deploy" / "INTEGRATION.md").read_text(
    encoding="utf-8",
)
_S16A = _DOC[
    _DOC.index("\n## 16a. "):_DOC.index("\n## ", _DOC.index("\n## 16a. ") + 1)
]
_LABELED = re.compile(
    r"^\*\*`POST /api/v1/login/email/(start|complete)` -- (\d{3})(?: `([a-z_]+)`)?\*\*"
    r"\n\n```json\n(.*?)\n```",
    re.M | re.S,
)
_CELL = re.compile(r"`([^`]+)`")


def _table(lead: str) -> list[list[str]]:
    """The rows of the first table under `lead` in section 16a, cells
    stripped, the header and its separator left out."""
    rest = _S16A[_S16A.index(lead):]
    lines = [line for line in rest.split("\n\n", 2)[1].splitlines()
             if line.startswith("|")]
    return [
        [cell.strip() for cell in line.strip("|").split("|")]
        for line in lines[2:]
    ]


def _samples() -> list[tuple[str, int, str | None, Any]]:
    return [
        (route, int(status), cls or None, json.loads(block))
        for route, status, cls, block in _LABELED.findall(_S16A)
    ]


def _section_5_rows() -> dict[str, int]:
    table = _DOC.split("| status | class | when |", 1)[1].split("\n\n", 1)[0]
    return {
        cls: int(status)
        for status, cls in re.findall(r"^\| (\d{3}) \| `(\w+)` \|", table, re.M)
    }


def _value(text: str) -> int | timedelta:
    """`6`, `10 minutes`, `1 hour`, `24 hours` as the code holds them."""
    number, _, unit = text.partition(" ")
    if not unit:
        return int(number)
    if unit.startswith("minute"):
        return timedelta(minutes=int(number))
    assert unit.startswith("hour"), text
    return timedelta(hours=int(number))


# The terms of the contract (app/login/codes.py, its header) -- every one
# has its row; the widths and the attempt's size are the routes'.
_TERMS = {
    "CODE_DIGITS", "CODE_LIFETIME", "MAX_WRONG_CODES", "ADDRESS_STARTS",
    "ADDRESS_WINDOW", "IP_STARTS", "IP_WINDOW", "LINK_ADDRESSES",
    "LINK_WINDOW", "LOCK_DEATHS", "LOCK_SPAN", "LOCK_TIME", "CODE_KEEP",
}


class TestTheNumbers:
    def test_each_row_is_its_constant(self) -> None:
        rows = _table("### The numbers")
        assert rows, "the pair: the table is read"
        named = {}
        for _what, value, name in rows:
            (constant,) = _CELL.findall(name)
            named[constant] = value
            assert _value(value) == getattr(codes, constant), constant
        assert set(named) == _TERMS


class TestTheRefusals:
    def test_each_class_is_the_apis_with_its_status(self) -> None:
        rows = _table("### The refusals")
        section_5 = _section_5_rows()
        assert rows and section_5, "the pair: both tables are read"
        classes = {c.value for c in ErrorClass}
        for cell, status, _when in rows:
            (cls,) = _CELL.findall(cell)
            assert cls in classes, cls
            assert int(status) == section_5[cls], cls

    def test_each_class_but_validation_has_its_sample(self) -> None:
        listed = {_CELL.findall(row[0])[0] for row in _table("### The refusals")}
        sampled = {cls for _, _, cls, _ in _samples() if cls is not None}
        assert sampled == listed - {"validation"}


class TestTheSamples:
    def test_every_label_is_section_5s(self) -> None:
        section_5 = _section_5_rows()
        samples = _samples()
        assert len(samples) == 8, "the pair: every sample is read"
        for route, status, cls, body in samples:
            if cls is None:
                assert status == {"start": 202, "complete": 200}[route]
            else:
                assert status == section_5[cls], cls
                assert body["error"]["class"] == cls

    async def test_the_keys_are_the_live_answers(
        self, client: AsyncClient,
    ) -> None:
        """202, 200 (a link), 422 code_wrong, 404 login_unknown, 429
        rate_limited: each sample has the keys and the kinds of a live
        answer; the other refusals share the form of login_unknown."""
        def shape(value: Any) -> Any:
            if isinstance(value, dict):
                return {key: shape(item) for key, item in value.items()}
            return type(value).__name__

        live: dict[tuple[str, str | None], Any] = {}
        started = await client.post("/api/v1/login/email/start", json={
            "purpose": "sign_in", "address": "anna@example.org",
        })
        live["start", None] = started.json()
        linked = await start_code(
            purpose=Purpose.LINK, address="Anna@Example.com",
            link_label="Telegram @anna", link_key="unit-key",
        )
        assert isinstance(linked, CodeStarted)
        wrong = f"{(int(linked.code or '0') + 1) % 10**6:06d}"
        live["complete", "code_wrong"] = (await client.post(
            "/api/v1/login/email/complete",
            json={"attempt": linked.attempt, "code": wrong},
        )).json()
        live["complete", None] = (await client.post(
            "/api/v1/login/email/complete",
            json={"attempt": linked.attempt, "code": linked.code},
        )).json()
        unknown = (await client.post(
            "/api/v1/login/email/complete",
            json={"attempt": "Q" * 43, "code": "123456"},
        )).json()
        for cls in ("login_unknown", "login_expired", "login_replayed",
                    "code_exhausted"):
            live["complete", cls] = unknown
        for _ in range(5):
            await client.post("/api/v1/login/email/start", json={
                "purpose": "sign_in", "address": "many@example.org",
            })
        live["start", "rate_limited"] = (await client.post(
            "/api/v1/login/email/start",
            json={"purpose": "sign_in", "address": "many@example.org"},
        )).json()
        for route, _status, cls, body in _samples():
            assert shape(body) == shape(live[route, cls]), (route, cls)


class TestTheDuties:
    def test_the_product_binds_checks_and_sends(self) -> None:
        duties = _S16A[_S16A.index("### What the product must do"):]
        duties = duties.split("\n### ", 1)[0]
        for word in ("`attempt`", "`purpose`", "`client_ip`"):
            assert word in duties, word

