"""K-1: the form of the mount of a package of texts in the contract
(deploy/INTEGRATION.md) carries the env comms takes the set under --
comms' own `accepts.texts.env` of primer.yaml, read from it, not
written here. The machine refuses a mount of a dependency without env
(R10.mount, its schema) and one whose env is not the variable the
dependency accepts the kind under (its check of the seams).

Mutations: env out of the form of the account (M1) or of section 3
(M2), another variable in one form (M3), another variable in primer.yaml
with the text unchanged (M4) -- each red here.
"""

import re
from pathlib import Path

import yaml

_ROOT = Path(__file__).resolve().parents[1]
_DOC = (_ROOT / "deploy" / "INTEGRATION.md").read_text(encoding="utf-8")
_PRIMER = yaml.safe_load((_ROOT / "primer.yaml").read_text(encoding="utf-8"))
# Every form `{ dependency: comms, from: comms ... }` of the text, across
# its line breaks, with its env or without.
_FORM = re.compile(
    r"\{\s*dependency:\s*comms,\s*from:\s*comms(?P<rest>[^}]*)\}",
)


class TestTheMountOfTheTexts:
    def test_every_form_carries_comms_own_env(self) -> None:
        env = _PRIMER["accepts"]["texts"]["env"]
        forms = list(_FORM.finditer(_DOC))
        assert forms, "the pair: the contract has the form"
        for form in forms:
            rest = " ".join(form.group("rest").split())
            assert rest == f", env: {env}", form.group(0)
