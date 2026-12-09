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

Mutations: the router of `login`, `login_email` or `oauth` included
whatever its flag (app/main.py) -- each red here (M1-M3). Not killed: a
route of an option added to the application outside its router -- the
option's routes are its router's.
"""

import importlib
import importlib.util
import re
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi import APIRouter
from httpx import AsyncClient

from app.core.config import settings
from app.core.modules import MODULE_SPECS, ModuleSpec
from app.main import app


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
