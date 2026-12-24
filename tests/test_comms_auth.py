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
(M12), a healthcheck that always exits 0 (M13), a port published (M15);
O-1b: its role dropped from compose (Mb3), the lifespan's check of
the role removed (Mb3b); O-6: a route of the door with the option off
(Mq8), comms-auth out of `accepts` (Mq15), LANGUAGES out of its keys
(Mq16), the client's address of the proxy's header not taken (Mq21:
--no-proxy-headers -- uvicorn takes the header by default, the flag is
written so that it is said; --forwarded-allow-ips '*' is held by the
command as written, Mq21b: from the suite's loopback uvicorn trusts the
header by default, so the live probe cannot tell '*' from its default);
R-C: the query in its access line (Mr1), a body of a POST read before its
limit (Mr2), its Content-Length not looked at (Mr2b); R-I: WebSocket on
(I1, TestTheDoorsLines), the redirect of a path's slash (I2).

O-6: with the option on it installs the profile at its start -- its pages
are drawn from its texts -- and answers its metadata and /authorize; the
live run gives it a profile with the door, as the machine gives it the
kind of data (`accepts`), and its languages.
"""

import asyncio
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import pytest
import yaml
from fastapi import FastAPI
from sqlalchemy import text

import app.auth as auth
from app.core.config import AUTH_PROCESS, settings
from app.core.database import get_session_factory
from app.core.logging import LOG_CTX, LOG_FIELDS, RELEASE_VARIABLE
from app.oauth.limits import REQUESTS
from app.profile.registry import registry
from tests.conftest import FIXTURE_PROFILE_DIR, REPO_ROOT, role_url
from tests.test_oauth_consent import _DOOR
from tests.test_oauth_profile import VELO, make_profile, page_texts

# The live comms-auth logs in as the role (_env): the role in the suite's
# form before each test, whatever ran before (tests/conftest.py).
pytestmark = pytest.mark.usefixtures("the_role_in_its_form")

_COMPOSE: dict[str, Any] = yaml.safe_load(
    (REPO_ROOT / "deploy" / "docker-compose.yml").read_text(encoding="utf-8"),
)
_SERVICES: dict[str, Any] = _COMPOSE["services"]
_AUTH: dict[str, Any] = _SERVICES["comms-auth"]
_PRIMER: dict[str, Any] = yaml.safe_load(
    (REPO_ROOT / "primer.yaml").read_text(encoding="utf-8"),
)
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
    "/.well-known/oauth-authorization-server", "/authorize", "/signin", "/consent",
    "/consent/go", "/token", "/revoke",
    "/.well-known/jwks.json",
    "/docs", "/openapi.json", "/no/such/thing",
]
_METHODS = ["GET", "POST", "HEAD"]
# Its routes by the option (O-4), and what each method on its keys'
# address answers with the option on; every other answer is 404.
_JWKS = "/.well-known/jwks.json"
_METADATA = "/.well-known/oauth-authorization-server"
_AUTHORIZE = "/authorize"
_SIGNIN = "/signin"
_CONSENT = "/consent"
_CONSENT_GO = "/consent/go"
_TOKEN = "/token"
_REVOKE = "/revoke"
# With the option on, the sign-in by a code on (_OPTIONS): its first page
# and its two forms (O-6b), the consent (O-7), the tokens (O-8). Was
# [["GET", _JWKS]] for "on" until O-6 added its metadata and the start of
# a request, then without the sign-in until O-6b, without the consent
# until O-7, without /token and /revoke until O-8, without /consent/go
# until the decision left the form's POST, without /signin/go until the
# letter and the code's check left theirs.
_AUTH_ROUTES = {
    "off": [],
    "on": [
        ["GET", _JWKS], ["GET", _METADATA], ["GET", _AUTHORIZE], ["GET", _SIGNIN],
        ["GET", _CONSENT], ["POST", _CONSENT], ["GET", _CONSENT_GO],
        ["POST", _TOKEN], ["POST", _REVOKE],
        ["POST", "/signin/email"], ["POST", "/signin/email/code"],
        ["GET", "/signin/go"],
    ],
}
# /authorize with no query, a form of /consent and /consent/go with no
# decision: comms' page, 400; /consent with no session, /signin with no
# request: the page to begin again, 410 (was 400, the page of a client not
# recognized); /token and /revoke with a form of no client_id (urllib's
# "{}" urlencoded): invalid_client, 401.
_ON_ANSWERS = {
    **{f"{method} {path}": 405 for method in ("POST", "HEAD")
       for path in (_JWKS, _METADATA, _AUTHORIZE, _SIGNIN, _CONSENT_GO)},
    f"GET {_JWKS}": 200, f"GET {_METADATA}": 200, f"GET {_AUTHORIZE}": 400,
    f"GET {_SIGNIN}": 410, f"GET {_CONSENT}": 410, f"POST {_CONSENT}": 400,
    f"HEAD {_CONSENT}": 405, f"GET {_CONSENT_GO}": 400,
    **{f"{method} {path}": 405 for method in ("GET", "HEAD")
       for path in (_TOKEN, _REVOKE)},
    f"POST {_TOKEN}": 401, f"POST {_REVOKE}": 401,
}


class TestTheService:
    def test_the_command_is_its_own(self) -> None:
        """The image of the API, built alike; uvicorn on the door's own
        module and port, the client's address from the proxy's header (O-6,
        Mq21), no WebSocket (R-I: was without --ws none until N3 of the
        review's second round), the machine's form of every line."""
        assert _AUTH["build"] == _SERVICES["comms-app"]["build"]
        assert _AUTH["command"] == [
            "uvicorn", "app.auth:app", "--host", "0.0.0.0", "--port", _PORT,
            "--proxy-headers", "--forwarded-allow-ips", "*",
            "--ws", "none", "--log-config", "app/core/log_config.json",
        ]

    def test_nothing_is_published_and_the_database_awaited(self) -> None:
        """M15. The machine's route leads to it (DM-264); it waits for the
        database its keys live in (O-4), as the shared processes do -- was
        "it waits for no database it does not open" until O-4. Its
        networks, and its environment, are held once for every process of
        the image: tests/test_deploy_hardening.py TestCompose and
        tests/test_primer_yaml.py TestTheHandOver."""
        assert "ports" not in _AUTH
        assert _AUTH["depends_on"] == {
            "comms-postgres": {"condition": "service_healthy"},
        }
        assert _AUTH["restart"] == "unless-stopped"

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
    role, its keys -- the database the suite's (O-4), logged in to as
    comms_auth's role (R-G), as on a box --, the languages (O-6),
    given whatever the option, as compose gives them --, the release, and
    what the machine gives it of the kinds of data (O-6): the profile at
    `profile`, no set of texts; nothing else of the suite's environment.
    With the option on its sign-in is Telegram's: the profile carries no
    letter of a code (app/profile/loader.py login_letter_problems). The keys
    of the sign-ins (O-6b), given whatever the option as compose gives
    them: the machine's literal for a sign-in off."""
    sign_in = (
        {
            "LOGIN_ENABLED": "true", "LOGIN_EMAIL_ENABLED": "false",
            "TELEGRAM_BOT_ID": "123456789",
            "TELEGRAM_LOGIN_CLIENT_SECRET": "unit" + "-comms-auth-secret",
        }
        if option == "on" else {}
    )
    return {
        "PATH": os.environ["PATH"], "PYTHONPATH": str(REPO_ROOT),
        RELEASE_VARIABLE: _RELEASE, "COMMS_PROCESS": AUTH_PROCESS,
        "DATABASE_URL": role_url(),
        "LANGUAGES": "en,ru", "DEFAULT_LANGUAGE": "en",
        "TEMPLATES_DIR": str(profile), "TEMPLATES_TEXTS_DIR": "",
        "TELEGRAM_BOT_ID": _LITERAL, "TELEGRAM_LOGIN_CLIENT_SECRET": _LITERAL,
        "LOGIN_CODE_PEPPER": _LITERAL,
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

    def test_the_access_line_without_the_query(self, tmp_path: Path) -> None:
        """Mr1. The access line of uvicorn names the method, the path and
        the status -- never the query: the token of a request, a provider's
        code, a state, a verifier ride in it (GET /signin?request=...,
        /signin/telegram/return?code=...&state=...), and the sanitizer
        knows none of these names. The process is the compose command, its
        log config the one of both processes (app/core/log_config.json)."""
        secrets = {
            name: f"{name}-Zq" + "Xw" * 20
            for name in ("request", "code", "state", "code_verifier")
        }
        path = "/signin/telegram/return"
        command = list(_AUTH["command"])
        port = _free_port()
        command[command.index("--host") + 1] = "127.0.0.1"
        command[command.index("--port") + 1] = str(port)
        out = tmp_path / "out"
        with out.open("w") as sink:
            process = subprocess.Popen(
                [sys.executable, "-m", *command], cwd=REPO_ROOT, env=_env("off"),
                stdout=sink, stderr=subprocess.STDOUT, text=True,
            )
            try:
                _wait_until_it_answers(port, process)
                status = _status(port, "GET", f"{path}?{urlencode(secrets)}")
                process.send_signal(signal.SIGTERM)
                process.wait(timeout=30)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
        assert status == 404
        output = out.read_text()
        access = [
            json.loads(line)["msg"] for line in output.splitlines()
            if line.strip() and json.loads(line)["event"] == "uvicorn.access"
        ]
        (line,) = access
        assert re.fullmatch(
            rf'127\.0\.0\.1:[0-9]+ - "GET {path} HTTP/1\.1" 404', line,
        ), line
        assert not [value for value in secrets.values() if value in output]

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


def _raw(port: int, request: bytes) -> bytes:
    """`request` sent as it is; what comes back until the server closes or
    5 s pass."""
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(request)
        received = b""
        try:
            while chunk := sock.recv(65536):
                received += chunk
                if b"\r\n\r\n" in received:
                    break
        except TimeoutError:
            pass
    return received


def _live(
    option: str, tmp_path: Path, ask: Any,
) -> tuple[Any, str]:
    """The compose command as it is but its host and port, `ask(port)` put
    to it while it lives; what it gave and the process's output."""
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
    out = tmp_path / f"live-{option}"
    with out.open("w") as sink:
        process = subprocess.Popen(
            [sys.executable, "-m", *command], cwd=REPO_ROOT,
            env=_env(option, profile),
            stdout=sink, stderr=subprocess.STDOUT, text=True,
        )
        try:
            _wait_until_it_answers(port, process)
            asked = ask(port)
            process.send_signal(signal.SIGTERM)
            process.wait(timeout=30)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    return asked, out.read_text()


_SECRET_QUERY = {
    "code": "code-Zq" + "Xw" * 20, "state": "state-Zq" + "Xw" * 20,
}


class TestTheDoorsLines:
    """R-I (review 4.6, the second round): what the door's process answers
    and writes, as compose starts it."""

    @pytest.mark.parametrize("option", ["off", "on"])
    def test_a_handshake_writes_no_query(self, option: str, tmp_path: Path) -> None:
        """I1 (N3): a request with the headers of a WebSocket handshake on
        /authorize?code=...&state=... -- no line holds the code or the
        state. Without --ws none uvicorn wrote the handshake's path with its
        query to uvicorn.error, past the access line's filter (R-C); with
        it, the request is HTTP, its line the access line, cut."""
        target = f"{_AUTHORIZE.split('?')[0]}?{urlencode(_SECRET_QUERY)}"
        handshake = (
            f"GET {target} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        ).encode()
        answer, output = _live(option, tmp_path, lambda port: _raw(port, handshake))
        assert answer.startswith(b"HTTP/1.1 ")
        assert not [v for v in _SECRET_QUERY.values() if v in output], output
        lines = [
            json.loads(line) for line in output.splitlines() if line.strip()
        ]
        assert any(line["event"] == "uvicorn.access" for line in lines)

    def test_a_slash_is_no_redirect(self, tmp_path: Path) -> None:
        """I2: GET /authorize/ with another's Host -- 404, no Location (was
        307 to that host with the query: Starlette's redirect of a path's
        slash). The pair: /authorize without it is the door's own answer,
        no 404."""
        target = f"/authorize/?{urlencode(_SECRET_QUERY)}"
        asked = (
            f"GET {target} HTTP/1.1\r\nHost: evil.example\r\n"
            "Connection: close\r\n\r\n"
        ).encode()
        plain = asked.replace(b"/authorize/?", b"/authorize?")

        def ask(port: int) -> tuple[bytes, bytes]:
            return _raw(port, asked), _raw(port, plain)
        (slashed, without), _ = _live("on", tmp_path, ask)
        head = slashed.split(b"\r\n\r\n")[0].lower()
        assert head.startswith(b"http/1.1 404"), head
        assert b"\r\nlocation:" not in head
        assert b"evil.example" not in slashed
        assert not without.startswith(b"HTTP/1.1 404")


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


# ---------------------------------------------------------------------------
# the bodies of its POSTs (R-C)
# ---------------------------------------------------------------------------

# Every POST of comms-auth and the most of its body it reads: the forms of
# the sign-in 4096, of the tokens 16384, the consent's from the profile --
# the door of the test has 3 rights: 512 + 3 x 199.
_POSTS = {
    "/consent": 512 + 3 * 199, "/signin/telegram": 4096, "/signin/email": 4096,
    "/signin/email/code": 4096, "/token": 16384, "/revoke": 16384,
}
_CHUNK = 1024
_SENT = 1024 * 1024


@pytest.fixture
def door(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The door of the consent's tests installed, its settings set."""
    for name, value in {
        "oauth_issuer": "https://auth.unit.example/", "languages": "en,ru",
        "default_language": "en",
    }.items():
        monkeypatch.setattr(settings, name, value)
    registry.register_oauth(_DOOR)
    yield
    registry.register_oauth(None)


def _posts() -> FastAPI:
    application = FastAPI()
    application.middleware("http")(auth.one_handler_of_errors)
    for path, route in (
        ("/consent", auth.consent_decided_route),
        ("/signin/telegram", auth.signin_telegram_route),
        ("/signin/email", auth.signin_email_route),
        ("/signin/email/code", auth.signin_code_route),
        ("/token", auth.token_route), ("/revoke", auth.revoke_route),
    ):
        application.add_api_route(path, route, methods=["POST"])
    return application


async def _posted(path: str, *, declared: bool) -> tuple[int, int]:
    """A POST of _SENT bytes in chunks of _CHUNK -- its Content-Length
    declared or not (chunked) -- straight to the application: its status,
    and how many chunks it took."""
    taken = 0
    count = _SENT // _CHUNK

    async def receive() -> dict[str, Any]:
        nonlocal taken
        taken += 1
        if taken > count:
            return {"type": "http.disconnect"}
        return {
            "type": "http.request", "body": b"a" * _CHUNK,
            "more_body": taken < count,
        }

    started: list[int] = []

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.start":
            started.append(message["status"])

    headers = [
        (b"host", b"auth.unit.example"),
        (b"content-type", b"application/x-www-form-urlencoded"),
    ]
    if declared:
        headers.append((b"content-length", str(_SENT).encode()))
    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
        "method": "POST", "scheme": "https", "path": path,
        "raw_path": path.encode(), "query_string": b"", "root_path": "",
        "headers": headers, "client": ("203.0.113.7", 1),
        "server": ("auth.unit.example", 443),
    }
    await asyncio.wait_for(_posts()(scope, receive, send), 20)
    return started[0], min(taken, count)


@pytest.mark.usefixtures("door")
class TestTheBodies:
    @pytest.mark.parametrize("path", sorted(_POSTS))
    async def test_past_the_limit_never_read_whole(self, path: str) -> None:
        """Mr2. A body of a megabyte, chunked: refused as before (400), its
        reading stopped at the first chunk past the route's limit -- a
        body was read whole before its size was looked at (30 MB on
        /consent held in memory)."""
        status, taken = await _posted(path, declared=False)
        assert status == 400
        assert taken == _POSTS[path] // _CHUNK + 1

    @pytest.mark.parametrize("path", sorted(_POSTS))
    async def test_declared_past_the_limit_never_read(self, path: str) -> None:
        """Mr2b. Its Content-Length past the limit: refused, not a byte of
        it read."""
        status, taken = await _posted(path, declared=True)
        assert status == 400
        assert taken == 0
