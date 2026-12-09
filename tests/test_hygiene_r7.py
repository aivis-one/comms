# =============================================================================
# D1 / R7 -- lifespan is held by a test.
# =============================================================================
#
# MUTATIONS:
#   M20 install_profile_from_settings() removed from lifespan
#       -> test_startup_installs_the_profile
#   LEG-1 a version or the mode back on comms_started
#       -> test_the_start_line_names_the_channels_not_a_version
# =============================================================================

import pytest

from app import main
from app.core.config import settings
from app.core.exceptions import ProfileError
from app.profile.registry import registry
from tests.conftest import FIXTURE_PROFILE_DIR
from tests.helpers import configure_every_channel


@pytest.fixture
def spies(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record setup_logging and the shutdown calls instead of running
    them: reconfiguring structlog would outlive the test (and blind
    capture_logs), and the engine is the suite's."""
    called: list[str] = []

    def setup_logging() -> None:
        called.append("setup_logging")

    async def close_formatters() -> None:
        called.append("close_formatters")

    async def dispose_engine() -> None:
        called.append("dispose_engine")

    monkeypatch.setattr(main, "setup_logging", setup_logging)
    monkeypatch.setattr(main, "close_formatters", close_formatters)
    monkeypatch.setattr(main, "dispose_engine", dispose_engine)
    return called


class TestLifespan:
    async def test_startup_installs_the_profile(
        self, monkeypatch: pytest.MonkeyPatch, spies: list[str],
    ) -> None:
        """done-when (1). M20. The pair: the registry was EMPTY before
        startup, so what is there afterwards is startup's work."""
        registry.reset()
        assert registry.registered_types() == frozenset()
        configure_every_channel(monkeypatch)
        monkeypatch.setattr(settings, "templates_dir", str(FIXTURE_PROFILE_DIR))
        async with main.lifespan(main.app):
            assert "unit_event_in_app" in registry.registered_types()
            assert spies == ["setup_logging"]
        assert spies == ["setup_logging", "close_formatters", "dispose_engine"]

    async def test_a_missing_profile_refuses_to_start(
        self, monkeypatch: pytest.MonkeyPatch, spies: list[str],
    ) -> None:
        """The state the grid names: no profile on a deploy is a red
        start, before any traffic -- and nothing is shut down that was
        never started."""
        monkeypatch.setattr(settings, "templates_dir", "")
        with pytest.raises(ProfileError, match="TEMPLATES_DIR"):
            async with main.lifespan(main.app):
                pass  # pragma: no cover -- startup must not get here
        assert spies == ["setup_logging"]

    async def test_the_start_line_names_the_channels_not_a_version(
        self, monkeypatch: pytest.MonkeyPatch, spies: list[str],
    ) -> None:
        """LEG-1: comms_started carried the code's version number and the
        mode; both are gone -- every line names the release
        (PRIMER_RELEASE, app/core/logging.py), and there is one mode.
        The pair: the line is there, with the channel map it is for."""
        from structlog.testing import capture_logs

        configure_every_channel(monkeypatch)
        monkeypatch.setattr(settings, "templates_dir", str(FIXTURE_PROFILE_DIR))
        with capture_logs() as logs:
            async with main.lifespan(main.app):
                pass
        (started,) = [log for log in logs if log["event"] == "comms_started"]
        assert started["channels"]
        assert "version" not in started and "env" not in started

