"""Index.html is served no-store, so the one reload
after a deploy gets the new build's chunk names. This confirms backend/main.py's mount_frontend keeps that for the root
and for the SPA fallback. A guard test: the rule already holds, nothing in main.py changes.

Synthetic data only: a temporary dist folder with a made-up index.html and chunk."""

from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.main import mount_frontend

NO_STORE = "no-store, must-revalidate"


def _dist(tmp_path):
    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text("<html>synthetic shell</html>")
    (dist / "assets" / "RunSummary-abc123.js").write_text("export {};")
    return dist


def test_wi_r1_index_html_is_no_store_at_the_root_and_on_the_spa_fallback(tmp_path):
    app = FastAPI()
    mount_frontend(app, _dist(tmp_path))
    client = TestClient(app)
    for path in ("/", "/some/deep/link"):
        response = client.get(path)
        assert response.status_code == 200, path
        assert response.headers["cache-control"] == NO_STORE, path
        assert "synthetic shell" in response.text, path
