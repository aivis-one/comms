# =============================================================================
# COMMS Service -- the profile contract, read once (CT-3)
# =============================================================================
#
# deploy/contract/profile.schema.json is the contract of the profile a
# product writes: types.yaml (the type record -- its fields, their closed
# sets, bounds and defaults), templates/<language>.yaml, the frame of a
# letter, the section `oauth` and the page of the AI clients -- and the
# rules of behaviour in `description`. The product reads the same file.
# It is the ONE place those sets and numbers are written: the loader
# (app/profile/loader.py), its neighbours in app/profile/, the settings
# whose range a field of the record shares (app/core/bounds.py) and the
# columns whose width is a field's bound (app/core/constants.py) take
# them from here.
#
# THE SCHEMA SAYS WHAT THE LOADER DOES (R-E2): a bound a keyword of JSON
# Schema holds -- `maximum`, `maxLength`, `pattern`, `default` -- is the
# node's own keyword, the one a validator of the product applies, and
# the loader reads that very keyword (bound refuses to look it up
# elsewhere). A length that is the same string's as one of the event
# contract -- a type key is a request's `type` -- is a `$ref` into
# events.schema.json; the ceiling of max_body_chars is written in the
# profile itself, the same number as a request's body length. Only a
# key of comms' own (`x-...`), which no validator applies, may be named
# in another place by `x-boundFrom` {keyword: "<file>#<pointer>"}: the
# ceiling of a duration, the bytes of a letter's HTML.
#
# READ AT IMPORT, ONCE, as the event contract is (app/core/contract.py):
# a file that is missing or no JSON object refuses the import, so no
# process starts on a profile contract it cannot read; a name the code
# looks up and the file lacks raises KeyError at the import of the
# module that looks it up -- a refused start too, by construction.
#
# CHANGING A BOUND THAT IS A COLUMN'S WIDTH (`category`, a name of
# `llm_sets`) or a range the settings share (`retry_max_attempts`,
# `retry_backoff_seconds`, held by the CHECKs of the jobs' columns):
# change the file AND ship the alembic migration in the same change.
# =============================================================================

from pathlib import Path
from typing import Any

from app.core.contract import SCHEMA as EVENT_SCHEMA
from app.core.contract import load_contract

PROFILE_CONTRACT_PATH = (
    Path(__file__).resolve().parents[2]
    / "deploy" / "contract" / "profile.schema.json"
)

PROFILE_SCHEMA: dict[str, Any] = load_contract(PROFILE_CONTRACT_PATH, "profile")

# The files a $ref or an x-boundFrom of the profile contract may name:
# itself (a local "#/..." too) and the event contract beside it.
_DOCUMENTS: dict[str, dict[str, Any]] = {
    "": PROFILE_SCHEMA,
    "profile.schema.json": PROFILE_SCHEMA,
    "events.schema.json": EVENT_SCHEMA,
}


def _target(ref: str) -> Any:
    """What a reference "<file>#/<pointer>" (or "#/<pointer>") names."""
    document, _, pointer = ref.partition("#")
    node: Any = _DOCUMENTS[document]
    for part in pointer.removeprefix("/").split("/"):
        node = node[part.replace("~1", "/").replace("~0", "~")]
    return node


def resolved(node: dict[str, Any]) -> dict[str, Any]:
    """A schema node with its $ref followed -- into the event contract
    too: the target's keys, then the node's own over them."""
    ref = node.get("$ref")
    if ref is None:
        return node
    own = {key: value for key, value in node.items() if key != "$ref"}
    return {**resolved(_target(ref)), **own}


def profile_def(name: str) -> dict[str, Any]:
    """$defs/<name> of the profile contract, resolved."""
    return resolved(PROFILE_SCHEMA["$defs"][name])


def record_field(name: str) -> dict[str, Any]:
    """The schema of one field of the type record, resolved."""
    return resolved(profile_def("typeRecord")["properties"][name])


def bound(node: dict[str, Any], keyword: str) -> Any:
    """A keyword of a node -- `maximum`, `default`, `x-maxDays`, ... --:
    its own value; a key of comms' own (`x-...`) the node does not hold,
    the one its x-boundFrom names in another place. A keyword of JSON
    Schema is the node's own or a KeyError: the loader holds no bound a
    validator of the product would not apply."""
    if keyword in node or not keyword.startswith("x-"):
        return node[keyword]
    return _target(node["x-boundFrom"][keyword])


def number(node: dict[str, Any], keyword: str) -> int:
    """A bound of a node that is a number."""
    value: int = bound(node, keyword)
    return value


def names(node: dict[str, Any], keyword: str) -> tuple[str, ...]:
    """A closed set the node lists under `keyword` (`enum`, x-...), in the
    file's order."""
    value: list[str] = node[keyword]
    return tuple(value)


# The record's fields, in the file's order; and the llm kind's rule --
# the fields refused on it (they concern a person) and those refused off
# it (the llm kind's own), as the file's `allOf` names them by `false`.
RECORD: dict[str, Any] = profile_def("typeRecord")
_KIND = RECORD["allOf"][0]
LLM_ROUTE: tuple[str, ...] = tuple(_KIND["if"]["properties"]["channels"]["const"])
PERSON_FIELDS: tuple[str, ...] = tuple(
    name for name, schema in _KIND["then"]["properties"].items() if schema is False
)
LLM_KIND_FIELDS: tuple[str, ...] = tuple(
    name for name, schema in _KIND["else"]["properties"].items() if schema is False
)
