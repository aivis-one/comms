# =============================================================================
# TX-4 -- deploy and CI: Postgres off every network but comms' own, the
# datastores with their own variables only, CI with rights and pins, a
# lean image, a bounded migration lock, the lock file held to pyproject's
# ranges.
# =============================================================================
#
# The dump before a migration, the honest restore and the closed dumps
# were the old installer's and went with it in
# W1-2: the schema is the deploy machine's step `migrate`, and its dumps
# are the machine's (`db_dump`).
#
# MUTATIONS these tests were written against (each turns one red; M1-M4
# and M9 held the old installer and went with it):
#   M5  env_file back on comms-postgres   -> TestCompose
#   M6  comms-postgres back on a network beside comms-internal -> TestCompose
#   M7  a `uses:` by tag                  -> TestCi
#   M8  no lock_timeout in migrations/env.py -> TestMigrationLockTimeout
#   M10 the lock's version out of pyproject's range -> TestTheLockSatisfies
#   M11 a checkout without persist-credentials: false -> TestCi (REV-5)
#   M12 a pip install the lock's hashes do not cover (`-e .`, a bare
#       pin) -> TestCi (REV-5)
#   M14 tests/ back in .dockerignore      -> TestImage (W1-1)
#   M15 .env out of .dockerignore         -> TestImage (W1-1)
#   W1-2: the Redis password from a key that is not the seam's
#         -> TestCompose
#   W6-2b: pg_isready on the socket again (no -h 127.0.0.1)
#         -> TestCompose.test_postgres_is_asked_over_tcp
#   W6-2b: no stop_grace_period on comms-worker, or one under the stop's
#         bound -> TestCompose.test_the_worker_s_stop_outlasts_its_bound
#   W7-1: the machine checked out by a name, not a commit
#         -> TestTheMachinePin
#   REL-1: the reader of installs blind -> TestCi (the pair on ci.yml);
#         a line that says `pip install` and is not read, or one not
#         hash-checked, in a workflow without other installs -> TestCi
# =============================================================================

import asyncio
import re
import shlex
import subprocess
import sys
import time
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml
from packaging.requirements import Requirement
from packaging.version import Version
from sqlalchemy import text

from app.core.database import dispose_engine, get_engine
from app.engine import journal

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / "deploy" / "docker-compose.yml"

# ---------------------------------------------------------------------------
# compose -- secrets and networks
# ---------------------------------------------------------------------------


def _compose() -> dict[str, Any]:
    return yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))


_STOP_ROOM_SECONDS = 5.0
"""Room above the stop's bound for the attempts' rollbacks, the
formatters' close and the engine's dispose (app/worker.py _main)."""

_DURATION = re.compile(r"(\d+(?:\.\d+)?)(h|ms|m|s)")
_UNIT_SECONDS = {"h": 3600.0, "m": 60.0, "s": 1.0, "ms": 0.001}


def _seconds(duration: str) -> float:
    """A compose duration ("15s", "1m30s") in seconds."""
    parts = _DURATION.findall(duration)
    assert parts and "".join(n + u for n, u in parts) == duration, duration
    return sum(float(n) * _UNIT_SECONDS[u] for n, u in parts)


class TestCompose:
    def test_the_datastores_get_their_own_variables_only(self) -> None:
        services = _compose()["services"]
        assert "env_file" not in services["comms-postgres"]
        assert "env_file" not in services["comms-redis"]
        assert set(services["comms-postgres"]["environment"]) == {
            "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"}
        assert set(services["comms-redis"]["environment"]) == {"REDIS_PASSWORD"}

    def test_the_redis_password_is_no_argument_and_redis_is_pid_1(self) -> None:
        command = _compose()["services"]["comms-redis"]["command"]
        assert command[:2] == ["sh", "-c"]
        script = command[2]
        assert "|" not in script  # no pipeline: exec in the shell itself
        last = script.split("&&")[-1].strip()
        assert last.startswith("exec redis-server /tmp/redis.conf")
        assert "--requirepass" not in script
        assert "REDIS_PASSWORD" not in last  # the server's argv: none
        assert "umask 077" in script

    def test_the_datastores_take_the_machines_keys(self) -> None:
        """The password of each datastore is the key of primer.yaml `env`
        comms builds its own URL from (tests/test_primer_yaml.py
        COMPOSED): one value, two places, never two values."""
        services = _compose()["services"]
        assert services["comms-postgres"]["environment"] == {
            "POSTGRES_USER": "comms",
            "POSTGRES_PASSWORD": "${POSTGRES_PASSWORD:?}",
            "POSTGRES_DB": "comms",
        }
        assert services["comms-redis"]["environment"] == {
            "REDIS_PASSWORD": "${COMMS_EVENTS_PASSWORD:?}",
        }

    def test_no_service_reads_an_env_file(self) -> None:
        """The pair is every service by name -- five until O-1 added
        comms-auth."""
        services = _compose()["services"]
        assert sorted(services) == [
            "comms-app", "comms-auth", "comms-consumer", "comms-postgres",
            "comms-redis", "comms-worker",
        ]
        assert [name for name, body in services.items() if "env_file" in body] == []

    def test_postgres_is_asked_over_tcp(self) -> None:
        """W6-2b (B14a): the healthcheck asks the server at 127.0.0.1 over
        TCP -- during initdb the image's temporary server listens on the
        socket only, so a socket answer can be the server that goes."""
        test = _compose()["services"]["comms-postgres"]["healthcheck"]["test"]
        assert test[0] == "CMD-SHELL"
        words = shlex.split(test[1])
        assert words[0] == "pg_isready"
        assert words[words.index("-h") + 1] == "127.0.0.1"

    def test_the_worker_s_stop_outlasts_its_bound(self) -> None:
        """W6-2b (B14b): a stop cancels every attempt and waits only for an
        answer already given to be written -- _RECORD_ON_STOP_SECONDS, then
        _CUT_UNWIND_SECONDS (app/engine/journal.py) -- and for the closes
        after it; comms-worker's grace is that bound with room
        (_STOP_ROOM_SECONDS). The consumer has no grace of its own: an
        entry in flight rolls back unacked and is replayed."""
        services = _compose()["services"]
        grace = _seconds(services["comms-worker"]["stop_grace_period"])
        bound = journal._RECORD_ON_STOP_SECONDS + journal._CUT_UNWIND_SECONDS
        assert bound > 0, "the pair: a bound, not zero any grace is above"
        assert grace >= bound + _STOP_ROOM_SECONDS, (grace, bound)
        assert "stop_grace_period" not in services["comms-consumer"]

    def test_postgres_is_on_comms_network_only(self) -> None:
        """No network towards the product in the file (the machine's
        override adds it to comms-app and comms-redis); the database is
        on comms-internal alone, which has no way out. Every process of the
        image -- comms-auth too since O-1 -- on `default` and comms-internal."""
        data = _compose()
        services = data["services"]
        assert services["comms-postgres"]["networks"] == ["comms-internal"]
        assert services["comms-redis"]["networks"] == ["comms-internal"]
        built = [name for name, body in services.items() if "build" in body]
        assert sorted(built) == [
            "comms-app", "comms-auth", "comms-consumer", "comms-worker",
        ]
        for name in built:
            assert services[name]["networks"] == ["default", "comms-internal"], name
        assert data["networks"] == {"comms-internal": {"internal": True}}


# ---------------------------------------------------------------------------
# CI -- rights and pins
# ---------------------------------------------------------------------------

_WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))


def _uses_lines(text_: str) -> list[str]:
    return [line.strip() for line in text_.splitlines()
            if re.match(r"\s*(-\s+)?uses:", line)]


def _checkouts(data: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        step for job in data["jobs"].values() for step in job["steps"]
        if str(step.get("uses", "")).startswith("actions/checkout@")
    ]


def _pip_installs(data: dict[str, Any]) -> list[str]:
    """Every `pip install` command line of every step's `run`."""
    return [
        line.strip()
        for job in data["jobs"].values() for step in job["steps"]
        for line in str(step.get("run", "")).splitlines()
        if re.match(r"\s*(python3? -m )?pip install\b", line)
    ]


def _pip_lines(data: dict[str, Any]) -> list[str]:
    """Every line of every step's `run` that says `pip install` anywhere
    in it -- what _pip_installs is to have read (REL-1)."""
    return [
        line.strip()
        for job in data["jobs"].values() for step in job["steps"]
        for line in str(step.get("run", "")).splitlines()
        if "pip install" in line
    ]


# What a hash-checked install looks like: a file installed under
# --require-hashes, written out -- a lock, or a stanza of one. Until W1-1
# `pip install -r requirements.lock` passed as well, pip switching into
# hash-checking mode by itself while the file carries hashes; the flag
# is now required, so a lock that lost its hashes fails the install.
_HASHED = re.compile(r"(python3? -m )?pip install --require-hashes -r \S+")


def _unhashed(installs: list[str]) -> list[str]:
    return [line for line in installs if not _HASHED.fullmatch(line)]


def _jobs_without_a_limit(data: dict[str, Any]) -> list[str]:
    return [
        name for name, job in data["jobs"].items()
        if not (isinstance(job.get("timeout-minutes"), int)
                and job["timeout-minutes"] > 0)
    ]


class TestCi:
    @pytest.mark.parametrize("workflow", _WORKFLOWS, ids=lambda p: p.name)
    def test_every_job_has_its_permissions(self, workflow: Path) -> None:
        data = yaml.safe_load(workflow.read_text(encoding="utf-8"))
        assert data.get("permissions") == {}, "the token gets nothing by default"
        for name, job in data["jobs"].items():
            assert "permissions" in job, name

    @pytest.mark.parametrize("workflow", _WORKFLOWS, ids=lambda p: p.name)
    def test_every_action_is_pinned_by_sha(self, workflow: Path) -> None:
        lines = _uses_lines(workflow.read_text(encoding="utf-8"))
        assert lines
        for line in lines:
            assert re.search(r"@[0-9a-f]{40}\s+#\s*v\d", line), line

    @pytest.mark.parametrize("workflow", _WORKFLOWS, ids=lambda p: p.name)
    def test_every_job_has_a_time_limit(self, workflow: Path) -> None:
        """A hang is red (FIX review 3.13.0, the second): without a limit
        a job that hangs waits GitHub's six hours."""
        data = yaml.safe_load(workflow.read_text(encoding="utf-8"))
        assert _jobs_without_a_limit(data) == []

    def test_the_guard_sees_a_job_without_a_limit(self) -> None:
        data = {"jobs": {"a": {"timeout-minutes": 40}, "b": {}, "c": {
            "timeout-minutes": 0}}}
        assert _jobs_without_a_limit(data) == ["b", "c"]

    def test_the_guard_sees_a_tag(self) -> None:
        line = _uses_lines("      - uses: actions/checkout@v7\n")[0]
        assert not re.search(r"@[0-9a-f]{40}\s+#\s*v\d", line)

    @pytest.mark.parametrize("workflow", _WORKFLOWS, ids=lambda p: p.name)
    def test_no_checkout_keeps_the_token(self, workflow: Path) -> None:
        """REV-5: actions/checkout writes the job's token into
        .git/config unless told not to, and the checkout is mounted into
        the containers the suite runs in."""
        data = yaml.safe_load(workflow.read_text(encoding="utf-8"))
        checkouts = _checkouts(data)
        assert checkouts, "the pair: there are checkouts to read"
        for step in checkouts:
            assert (step.get("with") or {}).get("persist-credentials") is False

    @pytest.mark.parametrize("workflow", _WORKFLOWS, ids=lambda p: p.name)
    def test_every_install_is_hash_checked(self, workflow: Path) -> None:
        """REV-5: no package reaches CI that the lock's hashes do not
        name -- not the project built by `pip install -e .` (its
        setuptools came unpinned), not a bare `pyyaml==` pin.

        EVERY LINE THAT SAYS `pip install` IS ONE THE READER READ (REL-1).
        Until REL-1 the pair here was "this workflow's installs are not
        empty": right while every workflow installed something, and it
        held the reader against reading nothing. release.yml installs
        nothing -- gh and the standard library are the runner's -- so the
        pair is test_the_reader_reads_ci_s_installs below, and here the
        reader is held to miss no line: a line it misses (`cd x && pip
        install y`) is an install nobody checks."""
        data = yaml.safe_load(workflow.read_text(encoding="utf-8"))
        installs = _pip_installs(data)
        assert installs == _pip_lines(data)
        assert _unhashed(installs) == []

    def test_the_reader_reads_ci_s_installs(self) -> None:
        """The pair of test_every_install_is_hash_checked (REL-1): ci.yml
        installs, and the reader sees it -- a reader that read nothing
        would leave that test green on every workflow."""
        data = yaml.safe_load(_CI)
        assert _pip_installs(data)

    def test_the_guard_sees_an_unhashed_install(self) -> None:
        installs = [
            "pip install --require-hashes -r requirements-dev.lock",
            'pip install --require-hashes -r "$RUNNER_TEMP/pyyaml.txt"',
            "pip install -r requirements.lock",
            "pip install -e . --no-deps",
            "pip install pyyaml==6.0.3",
            "python -m pip install --require-hashes -r requirements.lock somepackage",
        ]
        assert _unhashed(installs) == installs[2:]


# ---------------------------------------------------------------------------
# the image
# ---------------------------------------------------------------------------


class TestImage:
    def test_no_tests_and_no_unpinned_pip(self) -> None:
        dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
        code = [line for line in dockerfile.splitlines()
                if not line.lstrip().startswith("#")]
        assert not any(re.match(r"\s*COPY\s+tests", line) for line in code)
        assert not any("--upgrade pip" in line for line in code)

    def test_the_context_keeps_what_the_build_copies(self) -> None:
        ignored = _ignored()
        dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
        sources = []
        for line in dockerfile.splitlines():
            match = re.match(r"\s*COPY\s+(?!--from)(.+)\s+\S+$", line)
            if match:
                sources += match.group(1).split()
        assert sources
        for source in sources:
            top = source.rstrip("/").split("/")[0]
            assert not any(pattern.rstrip("/") == top for pattern in ignored), source


    def test_the_context_holds_the_tree_but_secrets_and_history(self) -> None:
        """W1-1: the test stage copies the context entire and the suite
        reads the whole tree, so no file of it is ignored -- M14; and
        what must never reach an image stays out: the history and every
        .env -- M15. TX-4 kept tests/ and the rest out of the context;
        the runtime stage's white list of COPY lines does that now."""
        ignored = _ignored()
        tree = _tree_files(ROOT)
        # The pair: the walk sees what the suite reads.
        assert {"tests/conftest.py", "deploy/contract/events.schema.json",
                ".github/workflows/ci.yml", "scripts/check_domain_literals.py",
                ".gitignore", ".dockerignore", "Dockerfile",
                "requirements-dev.lock"} <= tree
        assert [path for path in sorted(tree) if _in(path, ignored)] == []
        for path in (".git/config", ".env", ".env.local", "deploy/.env",
                     "app/.env"):
            assert _in(path, ignored), path

    def test_the_guard_sees_an_ignored_file(self) -> None:
        assert _in("tests/conftest.py", ["tests/"])
        assert _in("deploy/.env", ["**/.env"])
        assert not _in("deploy/.env.local", ["**/.env", ".env.*"])
        assert _in("deploy/contract/openapi.json", ["*.json"]) is False
        assert _in("openapi.json", ["*.json"])


def _ignored() -> list[str]:
    """.dockerignore's patterns; the file has no negation, and one would
    be refused here rather than misread."""
    patterns = [line.strip() for line in
                (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
                if line.strip() and not line.startswith("#")]
    assert not any(p.startswith("!") for p in patterns), patterns
    return patterns


def _in(path: str, patterns: list[str]) -> bool:
    """Whether .dockerignore's `patterns` keep `path` (relative, posix)
    out of the context: a pattern is anchored at the root, matches the
    path or a directory above it, and `**/` matches at any depth."""
    from fnmatch import fnmatchcase

    parts = path.split("/")
    prefixes = ["/".join(parts[:n]) for n in range(1, len(parts) + 1)]
    for pattern in patterns:
        pattern = pattern.rstrip("/")
        if pattern.startswith("**/"):
            tail = pattern[3:]
            if any(fnmatchcase(part, tail) for part in parts):
                return True
        elif any(
            fnmatchcase(prefix, pattern) and prefix.count("/") == pattern.count("/")
            for prefix in prefixes
        ):
            return True
    return False


def _tree_files(root: Path) -> set[str]:
    """Every file of the tree, relative: not .git, not the caches, not a
    .env (what the context leaves out on purpose -- asserted on its own
    in the test above)."""
    skipped = {".git", "__pycache__", ".pytest_cache", ".mypy_cache",
               ".ruff_cache"}
    found = set()
    for path in root.rglob("*"):
        relative = path.relative_to(root)
        if skipped & set(relative.parts) or not path.is_file():
            continue
        if relative.suffix == ".pyc" or relative.name == ".env" or (
            len(relative.parts) == 1 and relative.name.startswith(".env.")
        ):
            continue
        found.add(relative.as_posix())
    return found


# ---------------------------------------------------------------------------
# the machine's checkout, pinned by its commit (W7-1)
# ---------------------------------------------------------------------------


_CI = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")


class TestTheMachinePin:
    """W7-1: job `machine` checks out Primer's machine by the commit of its
    release (v0.1.0), not by the tag or a branch -- a name can be moved to
    another commit, a commit cannot."""

    def test_the_machine_is_checked_out_by_a_commit(self) -> None:
        step = _CI.split("- name: Check out the machine (pinned)", 1)[1]
        step = step.split("\n      - name:", 1)[0]
        assert "repository: inzoddwetrust/primer" in step
        (ref,) = re.findall(r"^\s*ref:\s*(\S+)", step, re.M)
        assert re.fullmatch(r"[0-9a-f]{40}", ref), ref


# ---------------------------------------------------------------------------
# a migration waits for a lock 10 s at most
# ---------------------------------------------------------------------------

# The base revision: the steps after it add recipient_roles, whose foreign
# key takes a SHARE ROW EXCLUSIVE lock on recipients -- which waits for a
# write left open there (ROW EXCLUSIVE).
_BEFORE = "0049_email_contents"


def _alembic(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=ROOT, capture_output=True, text=True, timeout=120,
    )


class TestMigrationLockTimeout:
    async def test_a_held_table_fails_the_migration_in_bound(self) -> None:
        await dispose_engine()
        assert _alembic("downgrade", _BEFORE).returncode == 0
        try:
            engine = get_engine()
            async with engine.connect() as holder:
                await holder.execute(text(
                    "LOCK TABLE recipients IN ROW EXCLUSIVE MODE"))
                started = time.monotonic()
                done = await asyncio.to_thread(_alembic, "upgrade", "head")
                elapsed = time.monotonic() - started
                await holder.rollback()
            assert done.returncode != 0
            assert "lock timeout" in done.stderr or "LockNotAvailable" in done.stderr
            assert elapsed < 40, elapsed  # bounded: ~10 s, not forever
        finally:
            await dispose_engine()
            again = _alembic("upgrade", "head")
            assert again.returncode == 0, again.stderr
            await dispose_engine()


# ---------------------------------------------------------------------------
# the lock satisfies pyproject's ranges
# ---------------------------------------------------------------------------

_PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
# Both locks (W1-1): the runtime's and the dev one.
_LOCKS = {
    name: (ROOT / name).read_text(encoding="utf-8")
    for name in ("requirements.lock", "requirements-dev.lock")
}


def _locked(lock: str = "requirements-dev.lock") -> dict[str, Version]:
    found = {}
    for line in _LOCKS[lock].splitlines():
        match = re.match(r"^([A-Za-z0-9_.\-]+)==([^\s\\;]+)", line.strip())
        if match:
            found[match.group(1).lower().replace("_", "-")] = Version(match.group(2))
    return found


def _declared() -> list[Requirement]:
    project = _PYPROJECT["project"]
    specs = list(project["dependencies"]) + list(
        project["optional-dependencies"]["dev"])
    return [Requirement(spec) for spec in specs]


def _unsatisfied(declared: list[Requirement], locked: dict[str, Version]) -> list[str]:
    return [
        str(req) for req in declared
        if req.name.lower().replace("_", "-") in locked
        and locked[req.name.lower().replace("_", "-")] not in req.specifier
    ]


class TestTheLockSatisfies:
    """The version each lock pins lies in every range pyproject declares:
    a range changed by hand and the locks not regenerated with it (the
    command of pyproject's THE TWO LOCKS) is red here. Until W7-3 the hand
    was Dependabot's `pip` ecosystem (decision D2: its pull requests raised
    ranges, never the locks, and were closed red); the owner took `pip`
    out of .github/dependabot.yml on 18.11 -- the guard stays for any
    edit of a range."""

    @pytest.mark.parametrize("lock", list(_LOCKS))
    def test_every_locked_version_is_in_its_range(self, lock: str) -> None:
        """Each lock against every range it pins -- the runtime lock
        carries `dependencies` only, so the dev lock is what holds the
        ranges of `dev` (W1-1)."""
        locked = _locked(lock)
        assert locked  # the pair: the file reads as pins
        assert _unsatisfied(_declared(), locked) == []

    def test_the_guard_sees_a_drift(self) -> None:
        drifted = [Requirement("fastapi>=999.0")]
        assert _unsatisfied(drifted, _locked()) == ["fastapi>=999.0"]


# ---------------------------------------------------------------------------
# a hung test is red (FIX review 3.13.0, the second)
# ---------------------------------------------------------------------------


class TestAHangIsRed:
    @pytest.mark.parametrize("body, red", [
        ("import asyncio\n\nasync def test_x():\n    await asyncio.Event().wait()\n",
         True),
        ("async def test_x():\n    pass\n", False),
    ], ids=["hangs", "returns"])
    def test_a_hanging_test_is_red_not_a_hang(
        self, tmp_path: Path, body: str, red: bool,
    ) -> None:
        test = tmp_path / "test_probe.py"
        test.write_text(body)
        started = time.monotonic()
        done = subprocess.run(
            # No flag on the cache plugin (G3 forbids switching it off,
            # FIX review 3.13.0, the third): the subprocess's rootdir is
            # tmp_path -- the checkout's pyproject.toml is no ancestor of
            # it -- so its cache lands in tmp_path/.pytest_cache, asserted
            # below, and nothing is written into the checkout.
            [sys.executable, "-m", "pytest", "-q",
             "-o", "asyncio_mode=auto", "--timeout=2",
             "-o", "timeout_method=signal", str(test)],
            cwd=tmp_path, capture_output=True, text=True, timeout=120,
        )
        assert time.monotonic() - started < 60
        if red:
            assert done.returncode != 0
            assert "Timeout" in done.stdout
            # the subprocess's cache: in the test's own temporary directory
            assert (tmp_path / ".pytest_cache" / "v" / "cache" / "lastfailed").is_file()
        else:
            assert done.returncode == 0, done.stdout
