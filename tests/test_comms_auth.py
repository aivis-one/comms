"""O-1: comms-auth, the door of the AI clients -- here, and silent.

A process of its own (app/auth.py, deploy/docker-compose.yml comms-auth):
the same image, its own command and port, no port published. Until the
first address of the door it has no route: every path and every method is
404, the option `oauth` on or off. No route of the comms API is in it, and
it imports nothing of app/api. Its compose healthcheck counts the 404 as
alive and anything else -- no answer among it -- as dead. It is stopped for
a migration (primer.yaml `stop_for_migrate`), and it does not name the
seam of the product's storage: the machine would put it on that network.

The process is started here by the command of the compose file, as it is
but its host and port, in a fresh interpreter -- with the option off and
on; the healthcheck is run as compose runs it, against the live process
and against the stopped one.

Mutations (one run, each red here): a router of the API in app/auth.py
(M10), a /health of its own (M11), comms-auth out of `stop_for_migrate`
(M12), a healthcheck that always exits 0 (M13), the storage's seam in its
environment (M14), a port published (M15).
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

from app.core.logging import LOG_CTX, LOG_FIELDS, RELEASE_VARIABLE
from tests.conftest import REPO_ROOT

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

# The option on, as a box has it: the sign-in by a code (the channel email
# on, its keys, the pepper) and the three keys of the door.
_OAUTH_ON = {
    "OAUTH_ENABLED": "true",
    "OAUTH_CLIENT_HOSTS": "claude.ai,chatgpt.com",
    "OAUTH_ISSUER": "https://auth.unit.example/",
    "OAUTH_RESOURCE_URL": "https://api.unit.example/mcp",
    "EMAIL_ENABLED": "true",
    "EMAIL_MAILGUN_API_KEY": "key-unit-comms-auth",
    "EMAIL_MAILGUN_DOMAIN": "mail.example.test",
    "EMAIL_FROM_ADDRESS": "noreply@mail.example.test",
    "LOGIN_EMAIL_ENABLED": "true",
    "LOGIN_CODE_PEPPER": "unit-comms-auth-pepper",
}
_OPTIONS = {"off": {"OAUTH_ENABLED": "false"}, "on": _OAUTH_ON}

# Paths of every kind: the root, the machine's two, the API's, the door's
# own to come (section 2 of the form), one of nothing.
_PATHS = [
    "/", "/health", "/ready", "/api/v1/recipients/r-1/inbox", "/api/v1/threads",
    "/api/v1/login/start",
    "/.well-known/oauth-authorization-server", "/authorize", "/token",
    "/docs", "/openapi.json", "/no/such/thing",
]
_METHODS = ["GET", "POST", "HEAD"]


class TestTheService:
    def test_the_command_is_its_own(self) -> None:
        """The image of the API, built alike; uvicorn on the door's own
        module and port, the machine's form of every line."""
        assert _AUTH["build"] == _SERVICES["comms-app"]["build"]
        assert _AUTH["command"] == [
            "uvicorn", "app.auth:app", "--host", "0.0.0.0", "--port", _PORT,
            "--log-config", "app/core/log_config.json",
        ]

    def test_nothing_is_published_and_nothing_awaited(self) -> None:
        """M15. The machine's route leads to it (DM-264); it waits for no
        database it does not open."""
        assert "ports" not in _AUTH
        assert "depends_on" not in _AUTH
        assert _AUTH["networks"] == ["default", "comms-internal"]
        assert _AUTH["restart"] == "unless-stopped"

    def test_its_environment_is_the_anchors_without_the_storage(self) -> None:
        """M14. Every key every process reads, the storage's seam aside --
        named by each of the three that read it (the machine puts a
        service naming it on the product's storage network). The pair: the
        three name it, and the environment is not empty."""
        worker = _SERVICES["comms-worker"]["environment"]
        anchor = {key: value for key, value in worker.items() if key != _STORAGE}
        assert "COMMS_SERVICE_TOKEN" in anchor and "OAUTH_ENABLED" in anchor
        assert _AUTH["environment"] == anchor
        for name in ("comms-app", "comms-worker", "comms-consumer"):
            assert _SERVICES[name]["environment"][_STORAGE] == f"${{{_STORAGE}:?}}"

    def test_it_is_stopped_for_a_migration(self) -> None:
        """M12. And it is no reader of the profile yet: no kind of data
        goes to it."""
        stage = _PRIMER["stacks"]["comms"]
        assert "comms-auth" in stage["stop_for_migrate"]
        for kind, accepted in _PRIMER["accepts"].items():
            assert "comms-auth" not in accepted["services"], kind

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


def _env(option: str) -> dict[str, str]:
    return {
        **os.environ, **_OPTIONS[option], RELEASE_VARIABLE: _RELEASE,
        "PYTHONPATH": str(REPO_ROOT),
    }


class TestTheRoutes:
    @pytest.mark.parametrize("option", sorted(_OPTIONS))
    def test_no_route_and_nothing_of_the_api(self, option: str) -> None:
        """M10. The door has no route, with the option off and on, and
        imports nothing of app/api. The pair: the walk sees the API's
        routes in the same process -- /health and the inbox among them."""
        done = subprocess.run(
            [sys.executable, "-c", _PROBE], cwd=REPO_ROOT, env=_env(option),
            capture_output=True, text=True, timeout=120, check=False,
        )
        assert done.returncode == 0, done.stderr
        found = json.loads(done.stdout)
        assert ["GET", "/health"] in found["api"]
        assert ["GET", "/api/v1/recipients/{recipient_id}/inbox"] in found["api"]
        assert len(found["api"]) > 30
        assert found["auth"] == []
        assert found["api_modules"] == []


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
        return port


def _status(port: int, method: str, path: str) -> int:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", method=method,
        data=b"{}" if method == "POST" else None,
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as answer:
            status: int = answer.status
            return status
    except urllib.error.HTTPError as answer:
        return answer.code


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


def _run(option: str, tmp_path: Path) -> tuple[dict[str, int], int, int, str]:
    """The compose command as it is but its host and port: what every
    method on every path answers, the healthcheck live and stopped, and
    the output."""
    command = list(_AUTH["command"])
    port = _free_port()
    command[command.index("--host") + 1] = "127.0.0.1"
    command[command.index("--port") + 1] = str(port)
    out = tmp_path / f"out-{option}"
    with out.open("w") as sink:
        process = subprocess.Popen(
            [sys.executable, "-m", *command], cwd=REPO_ROOT, env=_env(option),
            stdout=sink, stderr=subprocess.STDOUT, text=True,
        )
        try:
            _wait_until_it_answers(port, process)
            answers = {
                f"{method} {path}": _status(port, method, path)
                for path in _PATHS for method in _METHODS
            }
            answers["GET / again"] = _status(port, "GET", "/")
            live = _healthcheck(port)
            process.send_signal(signal.SIGTERM)
            process.wait(timeout=30)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    stopped = _healthcheck(port)
    return answers, live, stopped, out.read_text()


class TestTheProcess:
    @pytest.mark.parametrize("option", sorted(_OPTIONS))
    def test_404_everywhere_alive_by_its_404(
        self, option: str, tmp_path: Path,
    ) -> None:
        """M11, M13. It starts with the option off and on; every method on
        every path is 404, a second time too; the healthcheck is 0 on the
        live process and 1 on the stopped one. Every line it writes is the
        machine's, with the release."""
        answers, live, stopped, output = _run(option, tmp_path)
        assert answers and set(answers.values()) == {404}, answers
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

    def test_without_the_release_it_refuses(self, tmp_path: Path) -> None:
        """LACK: as every process of comms -- no release, no start."""
        env = {**_env("off")}
        env.pop(RELEASE_VARIABLE)
        command = list(_AUTH["command"])
        command[command.index("--port") + 1] = str(_free_port())
        command[command.index("--host") + 1] = "127.0.0.1"
        done = subprocess.run(
            [sys.executable, "-m", *command], cwd=REPO_ROOT, env=env,
            capture_output=True, text=True, timeout=60, check=False,
        )
        assert done.returncode != 0
        assert f"{RELEASE_VARIABLE} is not set" in done.stdout + done.stderr
