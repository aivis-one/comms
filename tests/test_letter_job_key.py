# =============================================================================
# R-8 -- section 16a says what the code does: the key of the letter's job
# =============================================================================
#
# What of section 16a is held to the code -- a formula, never a
# wording (as the guard of section 3b, M-5): the key of the job of a
# sign-in's letter is `login.email_code:` and the SHA-256 of the attempt
# in hex, computed by the contract's formula and found in the jobs
# (app/engine/login_letter.py enqueue_login_letter); an attempt of a
# locked address has none.
#
# MUTATIONS these tests were written against (each turns one red):
#   R8-5 the key computed otherwise by the code (address_key) -> TestTheKey
# R8-1..R8-4 (the wordings of section 3b and of the lock) were dropped at
# the gate: a guard holds names and numbers, not phrasings.
# =============================================================================

import hashlib
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select

from app.core.config import settings
from app.core.constants import LOGIN_LETTER_TYPE
from app.core.database import get_session_factory
from app.engine.login_letter import start_code_with_letter
from app.engine.models import Notification
from app.login import codes
from app.login.codes import CodeStarted, Purpose, Surface, check_code
from app.profile.loader import FileProfileSource, install_profile, load_profile
from app.profile.registry import registry
from tests.test_login_letter import _ADDRESS, _PEPPER, _profile_dir


@pytest.fixture
def letter_deploy(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    monkeypatch.setattr(settings, "login_code_pepper", _PEPPER)
    monkeypatch.setattr(settings, "default_language", "en")
    monkeypatch.setattr(settings, "languages", "en,ru")
    registry.reset()
    install_profile(load_profile(FileProfileSource(_profile_dir(tmp_path))))
    yield
    registry.reset()


def _key_by_the_contract(attempt: str) -> str:
    """The key section 16a gives: the type, a colon, the SHA-256 of the
    attempt in lower-case hex."""
    return f"{LOGIN_LETTER_TYPE}:{hashlib.sha256(attempt.encode()).hexdigest()}"


async def _jobs_keyed(key: str) -> list[Notification]:
    async with get_session_factory()() as session:
        return list((await session.execute(
            select(Notification).where(Notification.idempotency_key == key)
        )).scalars().all())


async def _start() -> CodeStarted:
    started = await start_code_with_letter(
        surface=Surface.PRODUCT, purpose=Purpose.SIGN_IN, address=_ADDRESS,
    )
    assert isinstance(started, CodeStarted), started
    return started


@pytest.mark.usefixtures("letter_deploy")
class TestTheKey:
    async def test_the_key_by_the_formula_is_the_job_s(self) -> None:
        started = await _start()
        (job,) = await _jobs_keyed(_key_by_the_contract(started.attempt))
        assert job.type == LOGIN_LETTER_TYPE

    async def test_a_locked_address_has_no_job(self) -> None:
        """The consequence section 16a names: the attempt of a locked
        address has no job by its key. The pair: before the lock, it has."""
        for _ in range(codes.LOCK_DEATHS):
            dead = await _start()
            assert len(await _jobs_keyed(_key_by_the_contract(dead.attempt))) == 1
            wrong = "000001" if dead.code == "000000" else "000000"
            for _ in range(codes.MAX_WRONG_CODES):
                await check_code(dead.attempt, wrong, surface=Surface.PRODUCT)
        locked = await _start()
        assert locked.code is None
        assert await _jobs_keyed(_key_by_the_contract(locked.attempt)) == []
