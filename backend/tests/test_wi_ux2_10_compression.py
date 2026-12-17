"""The built assets and Genie One Eval's API answer gzipped when asked.

The page's main script is 1.5 MB; uncompressed it held each screen's skeleton past
's 1 second on dev. Only those paths are compressed, and never an event stream.
"""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.responses import PlainTextResponse, StreamingResponse
from fastapi.testclient import TestClient

BODY = "x" * 5000


def _client() -> TestClient:
    from backend.main import GzipAssetsAndEval

    app = FastAPI()

    @app.get("/assets/index.js")
    def script():
        return PlainTextResponse(BODY, media_type="text/javascript")

    @app.get("/api/genie-one-eval/runs")
    def runs():
        return PlainTextResponse(BODY, media_type="application/json")

    @app.get("/api/genie-one-eval/stream")
    def stream():
        return StreamingResponse(iter([BODY]), media_type="text/event-stream")

    @app.get("/api/spaces")
    def spaces():
        return PlainTextResponse(BODY, media_type="application/json")

    app.add_middleware(GzipAssetsAndEval)
    return TestClient(app)


def _raw(client: TestClient, path: str, encoding: str = "gzip"):
    response = client.get(path, headers={"Accept-Encoding": encoding})
    assert response.status_code == 200
    return response


def test_wi_ux2_10_assets_and_eval_api_are_gzipped_when_asked():
    client = _client()
    for path in ("/assets/index.js", "/api/genie-one-eval/runs"):
        response = _raw(client, path)
        assert response.headers.get("content-encoding") == "gzip", path
        assert response.text == BODY  # the client decodes it
        assert int(response.headers["content-length"]) < len(BODY) // 10


def test_wi_ux2_10_nothing_else_is_compressed():
    client = _client()
    assert "content-encoding" not in _raw(client, "/api/spaces").headers
    assert "content-encoding" not in _raw(client, "/api/genie-one-eval/stream").headers
    assert "content-encoding" not in _raw(client, "/assets/index.js", encoding="identity").headers


def test_wi_ux2_10_the_app_compresses_with_it():
    from backend.main import GzipAssetsAndEval, app

    assert any(m.cls is GzipAssetsAndEval for m in app.user_middleware)
