"""Unmatched /api paths answer 404 JSON, never the page (the human's decision 4,
).

The app under test is every route ``backend.main`` includes, then ``mount_frontend``
over a built ``dist`` in a temporary folder: the real routers in their real order,
with the catch-all last, as in the deployed app.
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.routing import Mount

from backend.tests._g1e_fakes import ADMIN, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture

INDEX = "<!doctype html><title>Genie Workbench</title>"
FAVICON = "<svg>favicon</svg>"
ASSET = "console.log('app')"
NOT_FOUND = {"detail": "Not Found"}
METHODS = ("GET", "POST", "PUT", "DELETE", "PATCH")

# Under each mounted prefix: a misspelled route, an unknown router, the bare prefix.
UNKNOWN_API_PATHS = (
    "/api/genie-one-eval/health",
    "/api/genie-one-eval/runz",
    "/api/genie-one-eval/",
    "/api/spaces-typo",
    "/api/watch/nope",
    "/api/nope",
    "/api/nope/deeper/path",
    "/api",
    "/api/",
)
# Not under /api/: the first segment isn't exactly "api".
PAGE_PATHS = ("/apix", "/api-docs", "/apifoo/bar", "/genie-one-eval/runs/abc", "/spaces")


def _app(dist):
    from backend.main import PageRoute, app as main_app, mount_frontend

    app = FastAPI()
    for route in main_app.router.routes:
        # A local frontend build would have mounted the page already: take only routers.
        if isinstance(route, PageRoute) or isinstance(route, Mount) or getattr(route, "path", None) == "/":
            continue
        app.router.routes.append(route)
    mount_frontend(app, dist)
    return TestClient(app)


@pytest.fixture
def dist(tmp_path):
    root = tmp_path / "dist"
    (root / "assets").mkdir(parents=True)
    (root / "index.html").write_text(INDEX)
    (root / "favicon.svg").write_text(FAVICON)
    (root / "assets" / "app.js").write_text(ASSET)
    (tmp_path / "secret.txt").write_text("outside dist")
    return root


@pytest.fixture
def client(g1e, dist):
    return _app(dist)


def _is_404_json(response) -> bool:
    return (response.status_code == 404
            and response.headers["content-type"] == "application/json"
            and response.json() == NOT_FOUND)


@pytest.mark.parametrize("path", UNKNOWN_API_PATHS)
def test_api_404_unknown_api_path_get_is_404_json(client, path):
    response = client.get(path, headers=ADMIN)
    assert _is_404_json(response), (response.status_code, response.text[:80])
    assert INDEX not in response.text


@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("path", ("/api/nope", "/api/genie-one-eval/health", "/api"))
def test_api_404_unknown_api_path_every_method_is_404_json(client, method, path):
    response = client.request(method, path, headers=ADMIN)
    assert _is_404_json(response), (method, response.status_code, response.text[:80])


@pytest.mark.parametrize("path", PAGE_PATHS)
def test_api_404_page_paths_and_near_misses_get_the_page(client, path):
    response = client.get(path)
    assert (response.status_code, response.text) == (200, INDEX)
    assert response.headers["content-type"].startswith("text/html")


def test_api_404_root_static_file_and_asset_still_served(client):
    assert (client.get("/").status_code, client.get("/").text) == (200, INDEX)
    assert (client.get("/favicon.svg").status_code, client.get("/favicon.svg").text) == (200, FAVICON)
    assert (client.get("/assets/app.js").status_code, client.get("/assets/app.js").text) == (200, ASSET)


def test_api_404_path_traversal_guard_unchanged(client):
    response = client.get("/%2E%2E/secret.txt")
    assert response.status_code == 200
    assert response.text == INDEX


def test_api_404_real_route_still_returns_contract_json(client):
    response = client.get("/api/genie-one-eval/config", headers=ADMIN)
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    validate_against(contract("api/openapi.yaml"), "GenieOneEvalConfig", response.json())
    assert response.json()["enabled"] is True


def test_api_404_wrong_method_on_real_route_still_405(client):
    response = client.put("/api/genie-one-eval/config", headers=ADMIN)
    assert response.status_code == 405
    assert response.json() == {"detail": "Method Not Allowed"}


def test_api_404_flag_off_route_gives_its_own_404_json(g1e, dist):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", "false")
    response = _app(dist).get("/api/genie-one-eval/runs", headers=ADMIN)
    assert _is_404_json(response), (response.status_code, response.text[:80])


def test_api_404_without_a_build_keeps_the_debug_root(g1e, tmp_path):
    client = _app(tmp_path / "missing-dist")
    root = client.get("/")
    assert root.status_code == 200
    assert root.json()["error"] == "Frontend not built or not deployed"
    assert _is_404_json(client.get("/api/nope"))
    assert _is_404_json(client.get("/spaces"))
    assert client.get("/api/genie-one-eval/config", headers=ADMIN).status_code == 200
