"""Genie One Eval's API says where a response's time went, in a Server-Timing header.

's content bar depends on how long each read's warehouse statements take on dev, which the
browser can't see. The header carries the response's time, its statement count, the span from the first
statement's start to the last one's end, and the statements' summed time. Times and a count only.
"""

from __future__ import annotations

import re
import time

from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import ADMIN, RUN_A, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_m2_fixtures import seed_run_a

_HEADER = re.compile(r'app;dur=[\d.]+, sql;desc="(\d+) statements";dur=([\d.]+), sqlsum;dur=([\d.]+)'
                     r'(, stmt;desc="\w+";dur=[\d.]+){0,3}')


def _client(rig) -> TestClient:
    from backend.main import EvalServerTiming
    from backend.routers.genie_one_eval import router

    inner = rig.warehouse

    def timed(settings, sql, params=None):
        with store.timed(sql):
            time.sleep(0.01)
            return inner(settings, sql, params)

    rig.monkeypatch.setattr(store, "execute", timed)
    app = FastAPI()
    app.include_router(router)
    app.add_middleware(EvalServerTiming)
    return TestClient(app)


def test_wi_ux2_10_an_eval_read_says_how_many_statements_and_how_long(g1e):
    g1e.warehouse.create_contract_tables()
    seed_run_a(g1e.warehouse)
    client = _client(g1e)
    before = len(g1e.warehouse.statements)

    response = client.get(f"/api/genie-one-eval/runs/{RUN_A}", headers=ADMIN)

    assert response.status_code == 200
    match = _HEADER.fullmatch(response.headers["server-timing"])
    assert match, response.headers["server-timing"]
    count, span, total = int(match[1]), float(match[2]), float(match[3])
    assert count == len(g1e.warehouse.statements) - before > 1
    assert total >= count * 10 * 0.9
    assert span <= total + 1  # statements at once span less than their sum


def test_wi_ux2_10_it_names_the_three_slowest_statements_by_table_only(g1e):
    g1e.warehouse.create_contract_tables()
    seed_run_a(g1e.warehouse)
    client = _client(g1e)

    header = client.get(f"/api/genie-one-eval/runs/{RUN_A}", headers=ADMIN).headers["server-timing"]

    slowest = re.findall(r'stmt;desc="(\w+)";dur=([\d.]+)', header)
    assert len(slowest) == 3
    assert [float(d) for _, d in slowest] == sorted((float(d) for _, d in slowest), reverse=True)
    assert {t for t, _ in slowest} <= {"runs", "questions", "scores", "observations", "baselines",
                                       "recommendations", "fix_applications"}
    assert "main" not in header and "genie_one_eval" not in header


def test_wi_ux2_10_a_read_with_no_statement_says_zero(g1e):
    client = _client(g1e)
    client.get("/api/genie-one-eval/config", headers=ADMIN)  # probes; the next one reads the cache

    response = client.get("/api/genie-one-eval/config", headers=ADMIN)

    assert response.status_code == 200
    assert _HEADER.fullmatch(response.headers["server-timing"])[1] == "0"


def test_wi_ux2_10_only_the_eval_api_carries_it():
    from backend.main import EvalServerTiming

    app = FastAPI()

    @app.get("/api/spaces")
    def spaces():
        return {}

    app.add_middleware(EvalServerTiming)
    assert "server-timing" not in TestClient(app).get("/api/spaces").headers


def test_wi_ux2_10_statements_outside_a_request_are_not_recorded():
    with store.timed("SELECT 1"):
        pass  # no recording set: nothing to append to, nothing raised


def test_wi_ux2_10_the_app_times_eval_reads():
    from backend.main import EvalServerTiming, app

    assert any(m.cls is EvalServerTiming for m in app.user_middleware)
