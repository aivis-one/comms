"""An option switched off adds nothing to the API: none of its routes.

The suite's application is built with every option off
(tests/conftest.py) -- the application of a box whose passport switches
them off. An option's routes are the routes of its own router, the
module of app/api named as the option (app/core/modules.py MODULE_SPECS):
read off the router, not written here. Each of them is absent from the
application's routes, and a request to it is the 404 of a path comms
does not have.

The pair: the same walk, with the option's router included in the
application (as app/main.py includes it when the flag is true), sees
every one of its routes -- so the absence above is the flag's work, not
a walk that sees nothing.

An option without a router of its own (`email_open`) has no route to
miss; that its keys are not read while it is off is held by its own
tests (tests/test_email_open_link.py), as for every option
(tests/test_login_option.py, tests/test_login_email_option.py,
tests/test_oauth_option.py). comms-auth with the option `oauth` off has
no route: tests/test_comms_auth.py TestTheRoutes.

THE APPLICATION THE IMAGE RUNS (FIX-B) is the module's own `app`, not one
a test puts together: app/main.py is run once more with an option's flag
`true`, and the `app` it builds has that option's routes and no other's.

Mutations: the router of `login`, `login_email` or `oauth` included
whatever its flag (app/main.py) -- each red here (M1-M3); the application
built without `telegram_inbound` (M4), or with it while the channel
telegram is off (M5). Not killed: a
route of an option added to the application outside its router -- the
option's routes are its router's.
"""

import importlib
import importlib.util
import re
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi import APIRouter, FastAPI
from httpx import ASGITransport, AsyncClient

import app.main as main_module
from app.core.config import settings
from app.core.modules import MODULE_SPECS, ModuleSpec
from app.main import app
from tests.conftest import _SUITE_AUTHORIZATION


def _routers() -> dict[str, APIRouter]:
    """The options that have a router of their own, by name."""
    found = {}
    for spec in MODULE_SPECS:
        name = f"app.api.{spec.name}"
        if importlib.util.find_spec(name) is not None:
            found[spec.name] = importlib.import_module(name).router
    return found


_ROUTERS = _routers()


def _pairs(routes: Any) -> set[tuple[str, str]]:
    """(method, path) of every route, through the routers an application
    includes (FastAPI keeps them wrapped, `original_router`)."""
    found: set[tuple[str, str]] = set()
    for route in routes:
        router = getattr(route, "original_router", None)
        if router is not None:
            context = getattr(route, "include_context", None)
            prefix = getattr(context, "prefix", "") or ""
            found |= {(m, prefix + p) for m, p in _pairs(router.routes)}
            continue
        for method in getattr(route, "methods", None) or ():
            found.add((method, route.path))
    return found


def _own(option: str) -> set[tuple[str, str]]:
    return _pairs(_ROUTERS[option].routes)


def _spec(option: str) -> ModuleSpec:
    (spec,) = [spec for spec in MODULE_SPECS if spec.name == option]
    return spec


@pytest.fixture
def included(request: pytest.FixtureRequest) -> Iterator[None]:
    """The option's router in the suite's application for one test, as
    app/main.py includes it when the flag is true; taken back after."""
    routes = app.router.routes
    before = list(routes)
    app.include_router(_ROUTERS[request.param])
    yield
    routes[:] = before


def test_the_options_with_routes_are_options() -> None:
    """The pair of the parametrization: some option has a router, and
    the walk sees the application's own routes."""
    assert _ROUTERS
    assert set(_ROUTERS) < {spec.name for spec in MODULE_SPECS}
    assert ("GET", "/health") in _pairs(app.routes)


@pytest.mark.parametrize("option", sorted(_ROUTERS))
async def test_off_the_api_has_none_of_its_routes(
    option: str, client: AsyncClient,
) -> None:
    flag = _spec(option).flag
    assert getattr(settings, flag.lower()) == "false", "the pair: it is off"
    own = _own(option)
    assert own, "the pair: the option's router has routes"
    assert own.isdisjoint(_pairs(app.routes))
    for method, path in sorted(own):
        answer = await client.request(
            method, re.sub(r"\{[^}]+\}", "x", path),
            json={} if method in ("POST", "PUT", "PATCH") else None,
        )
        assert answer.status_code == 404, (method, path)
        assert answer.json()["error"]["class"] == "not_found", (method, path)


@pytest.mark.parametrize(
    ("option", "included"), [(o, o) for o in sorted(_ROUTERS)],
    indirect=["included"],
)
def test_included_the_walk_sees_every_route(option: str, included: None) -> None:
    assert _own(option) <= _pairs(app.routes)


def _the_images_app() -> FastAPI:
    """The `app` of app/main.py as the process of the image builds it under
    the settings of now: the module's code run again, under another name."""
    spec = importlib.util.spec_from_file_location("main_again", main_module.__file__)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    built: FastAPI = module.app
    return built


@pytest.mark.parametrize("option", [None, *sorted(_ROUTERS)])
def test_the_images_app_has_the_routes_of_the_option_that_is_on(
    option: str | None, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "telegram_enabled", "true")
    if option is not None:
        monkeypatch.setattr(settings, _spec(option).flag.lower(), "true")
    routes = _pairs(_the_images_app().routes)
    assert ("GET", "/health") in routes
    assert [o for o in sorted(_ROUTERS) if _own(o) <= routes] == (
        [] if option is None else [option]
    )
    assert all(
        _own(o).isdisjoint(routes) for o in _ROUTERS if o != option
    )


async def test_the_inbound_without_telegram_is_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The worker takes nothing then: a file asked for would stay pending
    for ever. The pair is above, with the channel on."""
    monkeypatch.setattr(settings, "telegram_inbound_enabled", "true")
    assert settings.telegram_enabled == "false"
    async with AsyncClient(
        transport=ASGITransport(app=_the_images_app()), base_url="http://test",
        headers=_SUITE_AUTHORIZATION,
    ) as api:
        for method, path in sorted(_own("telegram_inbound")):
            answer = await api.request(
                method, path, json={} if method == "POST" else None,
            )
            assert answer.status_code == 404, (method, path)
            assert answer.json()["error"]["class"] == "not_found"
