"""O-1: comms-auth, the door of the AI clients -- here, and silent but for
its own addresses.

A process of its own (app/auth.py, deploy/docker-compose.yml comms-auth):
the same image, its own command and port, no port published. With the
option `oauth` off it has no route: every path and every method is 404.
With it on (O-4) it has its first address, GET /.well-known/jwks.json --
its signing keys, made at its start in its database -- and 404 elsewhere;
was "404 everywhere, the option on or off" until O-4. No route of the
comms API is in it, and it imports nothing of app/api. Its compose
healthcheck counts the 404 of `/` as alive and anything else -- no answer
among it -- as dead. It is stopped for
a migration (primer.yaml `stop_for_migrate`). Since O-1b it starts on its
own keys alone (app/core/config.py PROCESS_KEYS; the table's own guard is
tests/test_process_keys.py): here it is started on them and on nothing
else, it refuses without its role and in another one.

The process is started here by the command of the compose file, as it is
but its host and port, in a fresh interpreter -- with the option off and
on; the healthcheck is run as compose runs it, against the live process
and against the stopped one.

Mutations (one run, each red here): a router of the API in app/auth.py
(M10), a /health of its own (M11), comms-auth out of `stop_for_migrate`
(M12), a healthcheck that always exits 0 (M13), the storage's seam in its
environment (M14), a port published (M15); O-1b: comms-auth back on the
anchor (Mb1), its role dropped from compose (Mb3), the lifespan's check of
the role removed (Mb3b); O-6: a route of the door with the option off
(Mq8), comms-auth out of `accepts` (Mq15), LANGUAGES out of its keys
(Mq16), the client's address of the proxy's header not taken (Mq21:
--no-proxy-headers -- uvicorn takes the header by default, the flag is
written so that it is said; --forwarded-allow-ips '*' is held by the
command as written, Mq21b: from the suite's loopback uvicorn trusts the
header by default, so the live probe cannot tell '*' from its default).

O-6: with the option on it installs the profile at its start -- its pages
are drawn from its texts -- and answers its metadata and /authorize; the
live run gives it a profile with the door, as the machine gives it the
kind of data (`accepts`), and its languages.
"""

import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import pytest
import yaml
from sqlalchemy import text

from app.core.config import AUTH_PROCESS, PROCESS_KEYS
from app.core.database import get_session_factory
from app.core.logging import LOG_CTX, LOG_FIELDS, RELEASE_VARIABLE
from app.oauth.limits import REQUESTS
from tests.conftest import FIXTURE_PROFILE_DIR, REPO_ROOT
from tests.test_oauth_profile import VELO, make_profile, page_texts

_COMPOSE: dict[str, Any] = yaml.safe_load(
    (REPO_ROOT / "deploy" / "docker-compose.yml").read_text(encoding="utf-8"),
)
_SERVICES: dict[str, Any] = _COMPOSE["services"]
_AUTH: dict[str, Any] = _SERVICES["comms-auth"]
_PRIMER: dict[str, Any] = yaml.safe_load(
    (REPO_ROOT / "primer.yaml").read_text(encoding="utf-8"),
)
_STORAGE = "PRODUCT_STORAGE_ADDRESS"
_PORT = "8001"
_RELEASE = "o-1-probe"

# Its keys as a box gives them (O-1b): the option off -- the machine's
# literal in its keys, no sign-in --; the option on -- the sign-in by a
# code on, the three keys of the door. Nothing else: no key of another
# process.
_LITERAL = "primer-switched-off"
_OPTIONS = {
    "off": {
        "OAUTH_ENABLED": "false",
        "OAUTH_CLIENT_HOSTS": _LITERAL,
        "OAUTH_ISSUER": _LITERAL,
        "OAUTH_RESOURCE_URL": _LITERAL,
        "LOGIN_ENABLED": "false",
        "LOGIN_EMAIL_ENABLED": "false",
    },
    "on": {
        "OAUTH_ENABLED": "true",
        "OAUTH_CLIENT_HOSTS": "claude.ai,chatgpt.com",
        "OAUTH_ISSUER": "https://auth.unit.example/",
        "OAUTH_RESOURCE_URL": "https://api.unit.example/mcp",
        "LOGIN_ENABLED": "false",
        "LOGIN_EMAIL_ENABLED": "true",
    },
}

# The option on in the suite's own, shared environment (TestTheRoutes):
# the sign-in by a code, its channel and the three keys of the door.
_SHARED_ON = {
    **{k: v for k, v in _OPTIONS["on"].items() if k.startswith("OAUTH_")},
    "EMAIL_ENABLED": "true",
    "EMAIL_MAILGUN_API_KEY": "key-unit-comms-auth",
    "EMAIL_MAILGUN_DOMAIN": "mail.example.test",
    "EMAIL_FROM_ADDRESS": "noreply@mail.example.test",
    "LOGIN_CODE_PEPPER": "unit-comms-auth-pepper",
}

# Paths of every kind: the root, the machine's two, the API's, the door's
# own to come (section 2 of the form), one of nothing.
_PATHS = [
    "/", "/health", "/ready", "/api/v1/recipients/r-1/inbox", "/api/v1/threads",
    "/api/v1/login/start",
    "/.well-known/oauth-authorization-server", "/authorize", "/token",
    "/.well-known/jwks.json",
    "/docs", "/openapi.json", "/no/such/thing",
]
_METHODS = ["GET", "POST", "HEAD"]
# Its routes by the option (O-4), and what each method on its keys'
# address answers with the option on; every other answer is 404.
_JWKS = "/.well-known/jwks.json"
_METADATA = "/.well-known/oauth-authorization-server"
_AUTHORIZE = "/authorize"
# Was [["GET", _JWKS]] for "on" until O-6 added its metadata and the start
# of a request.
_AUTH_ROUTES = {
    "off": [],
    "on": [["GET", _JWKS], ["GET", _METADATA], ["GET", _AUTHORIZE]],
}
# /authorize with no query: comms' page, 400 (invalid_request).
_ON_ANSWERS = {
    **{f"{method} {path}": 405 for method in ("POST", "HEAD")
       for path in (_JWKS, _METADATA, _AUTHORIZE)},
    f"GET {_JWKS}": 200, f"GET {_METADATA}": 200, f"GET {_AUTHORIZE}": 400,
}


class TestTheService:
    def test_the_command_is_its_own(self) -> None:
        """The image of the API, built alike; uvicorn on the door's own
        module and port, the client's address from the proxy's header (O-6,
        Mq21), the machine's form of every line."""
        assert _AUTH["build"] == _SERVICES["comms-app"]["build"]
        assert _AUTH["command"] == [
            "uvicorn", "app.auth:app", "--host", "0.0.0.0", "--port", _PORT,
            "--proxy-headers", "--forwarded-allow-ips", "*",
            "--log-config", "app/core/log_config.json",
        ]

    def test_nothing_is_published_and_the_database_awaited(self) -> None:
        """M15. The machine's route leads to it (DM-264); it waits for the
        database its keys live in (O-4), as the shared processes do -- was
        "it waits for no database it does not open" until O-4."""
        assert "ports" not in _AUTH
        assert _AUTH["depends_on"] == {
            "comms-postgres": {"condition": "service_healthy"},
        }
        assert _AUTH["networks"] == ["default", "comms-internal"]
        assert _AUTH["restart"] == "unless-stopped"

    def test_its_environment_is_its_own(self) -> None:
        """M14, Mb1. Its role and the keys of its role, each from the key of
        `env` of its name -- not the anchor (was "the anchor without the
        storage's seam", O-1, until O-1b gave it its own keys) -- but the
        variables of the kinds of data, which the machine gives it itself
        (O-6, `accepts`; set here for no process). The pair: the three
        shared processes name the storage's seam, and the anchor's service
        token, which comms-auth does not."""
        built = _SERVICES["comms-app"]["environment"]["DATABASE_URL"]
        accepted = {kind["env"] for kind in _PRIMER["accepts"].values()}
        assert accepted == {"TEMPLATES_DIR", "TEMPLATES_TEXTS_DIR"}
        assert accepted < set(PROCESS_KEYS[AUTH_PROCESS])
        assert _AUTH["environment"] == {
            "COMMS_PROCESS": AUTH_PROCESS,
            **{
                key: f"${{{key}:?}}" for key in PROCESS_KEYS[AUTH_PROCESS]
                if key not in accepted
            },
            # O-4: the database, built as the anchor builds it.
            "DATABASE_URL": built,
        }
        for name in ("comms-app", "comms-worker", "comms-consumer"):
            environment = _SERVICES[name]["environment"]
            assert environment[_STORAGE] == f"${{{_STORAGE}:?}}"
            assert "COMMS_SERVICE_TOKEN" in environment

    def test_it_is_stopped_for_a_migration(self) -> None:
        """M12. And it reads the profile and its texts (O-6, Mq15): both
        kinds of data go to it -- was "no reader of the profile yet, no
        kind goes to it" until then."""
        stage = _PRIMER["stacks"]["comms"]
        assert "comms-auth" in stage["stop_for_migrate"]
        for kind, accepted in _PRIMER["accepts"].items():
            assert "comms-auth" in accepted["services"], kind

    def test_the_address_is_the_proxys_header(self) -> None:
        """Mq21. The client's address is the one the machine's nginx puts
        in X-Forwarded-For (app/oauth/limits.py): every sender's header
        taken -- nginx's address on the machine's network is not fixed.
        The live probe (TestTheProcess) shows the header taken; this holds
        the flag it cannot tell from uvicorn's default on a loopback."""
        command = _AUTH["command"]
        assert "--proxy-headers" in command
        assert command[command.index("--forwarded-allow-ips") + 1] == "*"

    def test_the_healthcheck_asks_the_port_of_the_command(self) -> None:
        test = _AUTH["healthcheck"]["test"]
        assert test[:3] == ["CMD", "python", "-c"]
        assert f'"http://localhost:{_PORT}/"' in test[3]


# Printed by a fresh process: the routes of comms-auth and of the API,
# and whether app/auth.py brought any module of app/api.
_PROBE = """
import json, sys

import app.auth
api_before = sorted(m for m in sys.modules if m.startswith("app.api"))
import app.main


def flat(routes, prefix=""):
    found = []
    for route in routes:
        router = getattr(route, "original_router", None)
        if router is not None:
            context = getattr(route, "include_context", None)
            inner = prefix + (getattr(context, "prefix", "") or "")
            found += flat(router.routes, inner)
            continue
        methods = sorted(getattr(route, "methods", None) or ["-"])
        found += [[method, prefix + route.path] for method in methods]
    return found


print(json.dumps({
    "auth": flat(app.auth.app.routes),
    "api": sorted(flat(app.main.app.routes)),
    "api_modules": api_before,
}))
"""


def _env(option: str, profile: Path = FIXTURE_PROFILE_DIR) -> dict[str, str]:
    """What compose gives comms-auth (O-1b), and what the image does: its
    role, its keys -- the database the suite's (O-4), the languages (O-6),
    given whatever the option, as compose gives them --, the release, and
    what the machine gives it of the kinds of data (O-6): the profile at
    `profile`, no set of texts; nothing else of the suite's environment.
    With the option on its sign-in is Telegram's: the profile carries no
    letter of a code (app/profile/loader.py login_letter_problems)."""
    sign_in = (
        {"LOGIN_ENABLED": "true", "LOGIN_EMAIL_ENABLED": "false"}
        if option == "on" else {}
    )
    return {
        "PATH": os.environ["PATH"], "PYTHONPATH": str(REPO_ROOT),
        RELEASE_VARIABLE: _RELEASE, "COMMS_PROCESS": AUTH_PROCESS,
        "DATABASE_URL": os.environ["DATABASE_URL"],
        "LANGUAGES": "en,ru", "DEFAULT_LANGUAGE": "en",
        "TEMPLATES_DIR": str(profile), "TEMPLATES_TEXTS_DIR": "",
        **_OPTIONS[option], **sign_in,
    }


class TestTheRoutes:
    @pytest.mark.parametrize("option", sorted(_OPTIONS))
    def test_its_routes_and_nothing_of_the_api(self, option: str) -> None:
        """M10. The door has no route with the option off, and its keys'
        address alone with it on (O-4; was "no route, off and on" until
        then); it imports nothing of app/api. The pair: the walk sees the
        API's routes in the same process -- /health and the inbox among
        them; the process is the suite's, shared, where the API's modules
        import."""
        env = {
            **os.environ, RELEASE_VARIABLE: _RELEASE, "PYTHONPATH": str(REPO_ROOT),
            "OAUTH_ENABLED": _OPTIONS[option]["OAUTH_ENABLED"],
            "LOGIN_EMAIL_ENABLED": _OPTIONS[option]["LOGIN_EMAIL_ENABLED"],
            **(_SHARED_ON if option == "on" else {}),
        }
        done = subprocess.run(
            [sys.executable, "-c", _PROBE], cwd=REPO_ROOT, env=env,
            capture_output=True, text=True, timeout=120, check=False,
        )
        assert done.returncode == 0, done.stderr
        found = json.loads(done.stdout)
        assert ["GET", "/health"] in found["api"]
        assert ["GET", "/api/v1/recipients/{recipient_id}/inbox"] in found["api"]
        assert len(found["api"]) > 30
        assert found["auth"] == _AUTH_ROUTES[option]
        assert found["api_modules"] == []


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
        return port


def _status(
    port: int, method: str, path: str, headers: dict[str, str] | None = None,
) -> int:
    return _answer(port, method, path, headers)[0]


def _answer(
    port: int, method: str, path: str, headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", method=method,
        data=b"{}" if method == "POST" else None, headers=headers or {},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as answer:
            found = answer.status, answer.headers, answer.read()
    except urllib.error.HTTPError as answer:
        found = answer.code, answer.headers, answer.read()
    status, headers, body = found
    return status, {key.lower(): value for key, value in headers.items()}, body


def _probe(port: int) -> dict[str, Any]:
    """With the option on (O-6): its metadata, and the limit of /authorize
    by the address of X-Forwarded-For -- REQUESTS calls from one address,
    one more from it, one from another."""
    status, _, body = _answer(port, "GET", _METADATA)
    one = {"X-Forwarded-For": "198.51.100.9"}
    calls = [_status(port, "GET", _AUTHORIZE, one) for _ in range(REQUESTS)]
    over, headers, _ = _answer(port, "GET", _AUTHORIZE, one)
    other = _status(port, "GET", _AUTHORIZE, {"X-Forwarded-For": "198.51.100.10"})
    return {
        "metadata": (status, json.loads(body)),
        "calls": calls, "over": (over, headers.get("retry-after")), "other": other,
    }


def _healthcheck(port: int) -> int:
    """The compose healthcheck as compose runs it, the port of this run."""
    _, program, flag, code = _AUTH["healthcheck"]["test"]
    code = code.replace(f":{_PORT}/", f":{port}/")
    done = subprocess.run(
        [sys.executable if program == "python" else program, flag, code],
        capture_output=True, text=True, timeout=30, check=False,
    )
    return done.returncode


def _wait_until_it_answers(port: int, process: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        assert process.poll() is None, "comms-auth exited at its start"
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    pytest.fail("comms-auth did not listen in 60 s")


def _keys_of(port: int) -> Any:
    """The body of its keys' address, or None where it answers no 200."""
    try:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{port}{_JWKS}", timeout=10,
        ) as answer:
            return json.loads(answer.read())
    except urllib.error.HTTPError:
        return None


def _run(
    option: str, tmp_path: Path,
) -> tuple[dict[str, int], int, int, str, Any, dict[str, Any] | None]:
    """The compose command as it is but its host and port: what every
    method on every path answers, the healthcheck live and stopped, the
    output, the body of its keys' address, and with the option on its
    probe (O-6) -- on a profile with the door."""
    profile = FIXTURE_PROFILE_DIR
    if option == "on":
        profile = make_profile(
            tmp_path / "profile", VELO,
            {language: page_texts(language) for language in ("en", "ru")},
        )
    command = list(_AUTH["command"])
    port = _free_port()
    command[command.index("--host") + 1] = "127.0.0.1"
    command[command.index("--port") + 1] = str(port)
    out = tmp_path / f"out-{option}"
    with out.open("w") as sink:
        process = subprocess.Popen(
            [sys.executable, "-m", *command], cwd=REPO_ROOT,
            env=_env(option, profile),
            stdout=sink, stderr=subprocess.STDOUT, text=True,
        )
        try:
            _wait_until_it_answers(port, process)
            answers = {
                f"{method} {path}": _status(port, method, path)
                for path in _PATHS for method in _METHODS
            }
            answers["GET / again"] = _status(port, "GET", "/")
            published = _keys_of(port)
            probe = _probe(port) if option == "on" else None
            live = _healthcheck(port)
            process.send_signal(signal.SIGTERM)
            process.wait(timeout=30)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    stopped = _healthcheck(port)
    return answers, live, stopped, out.read_text(), published, probe


class TestTheProcess:
    @pytest.mark.parametrize("option", sorted(_OPTIONS))
    async def test_404_but_its_keys_alive_by_its_404(
        self, option: str, tmp_path: Path,
    ) -> None:
        """M11, M13. It starts with the option off and on; every method on
        every path is 404, a second time too -- but its keys' address with
        the option on (O-4: GET 200, another method 405; was "404 on every
        path, off and on" until O-4). With the option on its start made the
        keys in the suite's database and published the two of them, their
        private part nowhere; off, it made none (K5). The healthcheck is 0
        on the live process and 1 on the stopped one. Every line it writes
        is the machine's, with the release."""
        answers, live, stopped, output, published, probe = _run(option, tmp_path)
        expected = {
            asked: (_ON_ANSWERS.get(asked, 404) if option == "on" else 404)
            for asked in answers
        }
        assert answers == expected
        assert 404 in answers.values()
        async with get_session_factory()() as session:
            kids = set((await session.execute(text(
                "SELECT kid FROM oauth_signing_keys",
            ))).scalars())
        if option == "on":
            assert {key["kid"] for key in published["keys"]} == kids
            assert len(kids) == 2
            assert all("d" not in key for key in published["keys"])
        else:
            assert published is None and kids == set()
        if option == "on":
            # O-6, Mq21: its metadata from the profile it installed; the
            # limit counts the address of X-Forwarded-For, not the proxy's.
            assert probe is not None
            status, metadata = probe["metadata"]
            assert status == 200
            assert metadata["issuer"] == "https://auth.unit.example"
            assert metadata["scopes_supported"] == VELO["scopes"]
            assert probe["calls"] == [400] * REQUESTS
            over, retry_after = probe["over"]
            assert over == 429 and int(retry_after) >= 1
            assert probe["other"] == 400
        else:
            assert probe is None
        assert (live, stopped) == (0, 1)
        lines = [json.loads(line) for line in output.splitlines() if line.strip()]
        assert lines, "the pair: the process wrote lines"
        for line in lines:
            assert set(line) - {LOG_CTX} == set(LOG_FIELDS), line
            assert line["release"] == _RELEASE, line
        messages = [line["msg"] for line in lines]
        assert "comms_auth_stopped" in messages
        (started,) = [line for line in lines if line["msg"] == "comms_auth_started"]
        assert started[LOG_CTX] == {"oauth": _OPTIONS[option]["OAUTH_ENABLED"]}

    def test_without_its_role_it_refuses(self) -> None:
        """Mb3. Its keys without COMMS_PROCESS: the shared rule, which asks
        for what comms-auth is not given -- refused at its start."""
        env = _env("off")
        env.pop("COMMS_PROCESS")
        done = _start(env)
        assert done.returncode != 0
        # The database is among its keys since O-4: was "DATABASE_URL is
        # required." until then.
        assert "TELEGRAM_ENABLED is not set" in done.stdout + done.stderr

    def test_in_the_shared_role_it_refuses(self) -> None:
        """Mb3b. The suite's whole environment -- every key of the shared
        role -- and no COMMS_PROCESS: the settings start, and comms-auth
        refuses to serve on them, naming the role."""
        env = {**os.environ, RELEASE_VARIABLE: _RELEASE, "PYTHONPATH": str(REPO_ROOT)}
        env.pop("COMMS_PROCESS", None)
        done = _start(env)
        assert done.returncode != 0
        assert "this process is 'shared'" in done.stdout + done.stderr

    def test_without_the_release_it_refuses(self) -> None:
        """LACK: as every process of comms -- no release, no start."""
        env = _env("off")
        env.pop(RELEASE_VARIABLE)
        done = _start(env)
        assert done.returncode != 0
        assert f"{RELEASE_VARIABLE} is not set" in done.stdout + done.stderr


def _start(env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    """The compose command, its host and port aside, run to its end: a
    start that is refused ends by itself."""
    command = list(_AUTH["command"])
    command[command.index("--port") + 1] = str(_free_port())
    command[command.index("--host") + 1] = "127.0.0.1"
    return subprocess.run(
        [sys.executable, "-m", *command], cwd=REPO_ROOT, env=env,
        capture_output=True, text=True, timeout=60, check=False,
    )
