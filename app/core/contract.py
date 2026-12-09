# =============================================================================
# COMMS Service -- the event contract, read once (CT-1)
# =============================================================================
#
# deploy/contract/events.schema.json is the contract of the stream a
# product writes: the `data` of every event and the body of PUT
# /api/v1/recipients/{id} -- the fields, the closed sets, every bound and
# every form comms checks, and the rules of behaviour in `description`.
# The product reads the same file. It is the ONE place those sets and
# numbers are written: the parse (app/transport/events.py), the PUT body
# (app/api/recipients.py), the snapshot's rules (app/audience/sync.py)
# and every column whose width is a field's bound (app/core/constants.py)
# take them from here.
#
# READ AT IMPORT, ONCE. A file that is missing or is no JSON refuses the
# import -- every process of comms imports this module, so none starts on
# a contract it cannot read. A name the code looks up and the file lacks
# (an event, a field, a bound, a $ref's target) raises KeyError at the
# import of the module that looks it up; a `pattern` Python cannot
# compile raises re.error there. Both are refused starts too, by
# construction: every lookup happens at import.
#
# The file's own keys comms reads beside JSON Schema's (x-...): what the
# schema language cannot say -- a size in bytes, a depth, a count of days.
#
# CHANGING A BOUND THAT IS A COLUMN'S WIDTH (app/core/constants.py):
# change the file AND ship the alembic migration that alters the column
# in the same change; `alembic check` is red otherwise.
# =============================================================================

import json
from pathlib import Path
from typing import Any

CONTRACT_PATH = (
    Path(__file__).resolve().parents[2]
    / "deploy" / "contract" / "events.schema.json"
)

# The item of an array in a path of field names (prop).
ITEMS = "[]"


class ContractError(RuntimeError):
    """The contract file cannot be read: the process does not start."""


def load_contract(path: Path, name: str = "event") -> dict[str, Any]:
    """The contract file as a JSON object, or ContractError naming the
    contract (`name`: the event contract, the profile contract), the file
    and what is wrong with it."""
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ContractError(
            f"the {name} contract {path} cannot be read: "
            f"{type(exc).__name__}"
        ) from None
    try:
        document = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ContractError(
            f"the {name} contract {path} is not JSON: {exc.msg} "
            f"(line {exc.lineno}, column {exc.colno})"
        ) from None
    if not isinstance(document, dict):
        raise ContractError(f"the {name} contract {path} is not a JSON object")
    return document


SCHEMA: dict[str, Any] = load_contract(CONTRACT_PATH)


def _pointer(ref: str) -> dict[str, Any]:
    """The node a local $ref ("#/$defs/...") points at."""
    node: Any = SCHEMA
    for part in ref.removeprefix("#/").split("/"):
        node = node[part.replace("~1", "/").replace("~0", "~")]
    result: dict[str, Any] = node
    return result


def resolved(node: dict[str, Any]) -> dict[str, Any]:
    """A schema node with its $ref followed: the target's keys, then the
    node's own over them (a sibling of $ref narrows what it points at --
    `"type": "string"` beside a nullable field)."""
    ref = node.get("$ref")
    if ref is None:
        return node
    own = {key: value for key, value in node.items() if key != "$ref"}
    return {**resolved(_pointer(ref)), **own}


def the(name: str) -> dict[str, Any]:
    """$defs/<name>, resolved."""
    return resolved(SCHEMA["$defs"][name])


def event(name: str) -> dict[str, Any]:
    """The schema of one event's `data`."""
    return resolved(SCHEMA["$defs"]["events"][name])


def prop(name: str, *path: str) -> dict[str, Any]:
    """The schema of a field of an event's `data` -- or of the PUT body,
    under the name "recipient_put" -- down a path of field names; ITEMS
    steps into the items of an array. Resolved at every step."""
    node = event(name) if name in SCHEMA["$defs"]["events"] else the(name)
    for step in path:
        node = resolved(node["items"] if step == ITEMS else node["properties"][step])
    return node


def fields(name: str) -> frozenset[str]:
    """The closed field set of an event's `data` (or of the PUT body)."""
    return frozenset(prop(name)["properties"])


def number(node: dict[str, Any], keyword: str) -> int:
    """A bound of a node: minLength, maxLength, maxItems, minimum, maximum
    or one of the file's own (x-...)."""
    value: int = node[keyword]
    return value


EVENT_NAMES: frozenset[str] = frozenset(SCHEMA["$defs"]["events"])
