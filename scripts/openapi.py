"""Make deploy/contract/openapi.json, or check that it is made (CT-2).

    python scripts/openapi.py           write the file
    python scripts/openapi.py --check   exit 1 when the file is not what
                                        the code makes (CI, `checks`)

The schema of comms-app with every option on (app/main.py create_app),
for the product: app/api/contract.py openapi_document. Made under
`python -OO` -- the script runs itself again so when it was not -- so no
docstring reaches the schema: the company's certification deletes them,
and the schema must be the same on the tree it leaves. Made without a
database, a redis or a profile: the settings it needs to import the
application are its own, written below over whatever the environment
holds, so the schema never depends on the machine it is made on.

The file: keys sorted, two spaces, UTF-8, one newline at the end.
"""

import json
import os
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
CONTRACT = _REPO / "deploy" / "contract" / "openapi.json"
_COMMAND = "python scripts/openapi.py"


def _settle_environment() -> None:
    """The settings to import the application on: every channel and module
    off and its keys blank, a database never connected to, a token that is
    no real key's."""
    sys.path.insert(0, str(_REPO))
    from app.core.channels import channel_env_keys, channel_flag_keys
    from app.core.modules import module_env_keys, module_flag_keys

    for key in channel_flag_keys() + module_flag_keys():
        os.environ[key] = "false"
    for key in channel_env_keys() + module_env_keys():
        os.environ[key] = ""
    os.environ.pop("COMMS_PROCESS", None)
    os.environ["DATABASE_URL"] = "postgresql+asyncpg://openapi@localhost/openapi"
    os.environ["COMMS_SERVICE_TOKEN"] = "openapi-generator"
    os.environ["COMMS_SERVICE_TOKEN_NEXT"] = ""
    os.environ["LANGUAGES"] = "en"
    os.environ["DEFAULT_LANGUAGE"] = "en"


def render() -> str:
    """The file, as the code makes it."""
    _settle_environment()
    from app.api.contract import openapi_document
    from app.main import OPTION_ROUTERS, create_app

    every_option = frozenset(option for option, _router in OPTION_ROUTERS)
    document = openapi_document(create_app(every_option))
    return json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def main(argv: list[str]) -> int:
    if sys.flags.optimize < 2:
        # Without docstrings, as the certified tree is: again, under -OO.
        os.execv(sys.executable, [sys.executable, "-OO", __file__, *argv])
    text = render()
    if "--check" in argv:
        held = CONTRACT.read_text(encoding="utf-8") if CONTRACT.exists() else ""
        if held != text:
            print(
                f"{CONTRACT.relative_to(_REPO)} is not what the code makes: "
                f"run `{_COMMAND}` and commit the file.",
                file=sys.stderr,
            )
            return 1
        return 0
    CONTRACT.write_text(text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
