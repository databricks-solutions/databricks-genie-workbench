""", app-backend's part: GET /runs?scope_id (api 1.73).

Given GET /runs?scope_id=<id>, then it lists only that scope's runs, over every
benchmark version, newest first; with question_set_ref both must match; an unknown or run-less
scope answers an empty list.

Built on the fake warehouse; the scope, refs and run IDs are synthetic.
"""

from __future__ import annotations

from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    RUN_A,
    RUN_B,
    RUN_C,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_m2_fixtures import insert_run
from backend.tests.test_wi_m3g_01_route_stubs import PREFIX, parameters

SCOPE = "synthetic-scope"
OTHER_SCOPE = "synthetic-other"
RUN_D = "44444444-4444-4444-8444-444444444444"
REF_V1 = "main.genie_one_eval.benchmark_synthetic_scope_v1"
REF_V2 = "main.genie_one_eval.benchmark_synthetic_scope_v2"


def _benchmark_run(wh, run_id: str, *, scope_id: str | None, version: int | None,
                   ref: str, started_at: str) -> None:
    insert_run(wh, run_id, ref=ref, started_at=started_at)
    with wh.lock:
        wh.db.execute("UPDATE runs SET scope_id = ?, scope_version = ?, benchmark_version = ? "
                      "WHERE run_id = ?", (scope_id, 1 if scope_id else None, version, run_id))
        wh.db.commit()


def _seed(g1e, *, create: bool = True) -> None:
    wh = g1e.warehouse
    if create:
        wh.create_contract_tables()
    _benchmark_run(wh, RUN_A, scope_id=SCOPE, version=1, ref=REF_V1,
                   started_at="2026-11-20T10:00:00+00:00")
    _benchmark_run(wh, RUN_B, scope_id=SCOPE, version=2, ref=REF_V2,
                   started_at="2026-11-21T10:00:00+00:00")
    _benchmark_run(wh, RUN_C, scope_id=OTHER_SCOPE, version=1, ref=REF_V1,
                   started_at="2026-11-22T10:00:00+00:00")
    _benchmark_run(wh, RUN_D, scope_id=None, version=None, ref=REF_V1,
                   started_at="2026-11-23T10:00:00+00:00")


def test_wi_ux2_27_runs_by_scope_lists_only_that_scope_newest_first(g1e):
    _seed(g1e)

    body = g1e.get("/runs", params={"scope_id": SCOPE}).json()

    assert [r["run_id"] for r in body] == [RUN_B, RUN_A]  # every benchmark version, newest first
    assert [(r["scope_id"], r["benchmark_version"]) for r in body] == [(SCOPE, 2), (SCOPE, 1)]
    assert len(g1e.get("/runs").json()) == 4  # without the filter, every run as before


def test_wi_ux2_27_runs_by_scope_and_question_set_must_both_match(g1e):
    _seed(g1e)

    both = g1e.get("/runs", params={"scope_id": SCOPE, "question_set_ref": REF_V1}).json()
    neither = g1e.get("/runs", params={"scope_id": OTHER_SCOPE, "question_set_ref": REF_V2}).json()

    assert [r["run_id"] for r in both] == [RUN_A]
    assert neither == []


def test_wi_ux2_27_runs_by_scope_match_exactly(g1e):
    _seed(g1e)

    assert g1e.get("/runs", params={"scope_id": SCOPE.upper()}).json() == []
    assert g1e.get("/runs", params={"scope_id": "synthetic"}).json() == []


def test_wi_ux2_27_unknown_or_runless_scope_answers_an_empty_list(g1e):
    g1e.warehouse.create_contract_tables()
    assert g1e.get("/runs", params={"scope_id": SCOPE}).json() == []  # no run at all
    _seed(g1e, create=False)
    response = g1e.get("/runs", params={"scope_id": "synthetic-unknown"})
    assert (response.status_code, response.json()) == (200, [])


def test_wi_ux2_27_runs_by_scope_before_any_table_is_empty(g1e):
    assert g1e.get("/runs", params={"scope_id": SCOPE}).json() == []


def test_wi_ux2_27_runs_by_scope_on_a_runs_table_without_scope_columns_is_empty(g1e):
    # The app's own runs table (shape) before prepare first adds uc 1.16's columns: no run
    # in it can be a scope's, so the scope has none. Unfiltered reads still list it.
    g1e.warehouse.create_runs_table()
    insert_run(g1e.warehouse, RUN_A, ref=REF_V1)

    response = g1e.get("/runs", params={"scope_id": SCOPE})

    assert (response.status_code, response.json()) == (200, [])
    assert [r["run_id"] for r in g1e.get("/runs").json()] == [RUN_A]


def test_wi_ux2_27_runs_by_scope_rejects_a_scope_id_over_128(g1e):
    assert g1e.get("/runs", params={"scope_id": "s" * 129}).status_code == 422


def test_wi_ux2_27_runs_by_scope_body_matches_the_contract(g1e):
    _seed(g1e)
    openapi = contract("api/openapi.yaml")
    for summary in g1e.get("/runs", params={"scope_id": SCOPE}).json():
        validate_against(openapi, "RunSummary", summary)


def test_wi_ux2_27_list_runs_declares_the_contract_parameters():
    # Name, place, required, type, pattern, bounds, maxLength and default of each query
    # parameter, as served and as the contract declares them. (The served responses differ
    # from the contract's, 422 for 502, so only the parameters are compared here.)
    from backend.main import app

    document, served = contract("api/openapi.yaml"), app.openapi()
    path = f"{PREFIX}/runs"
    assert parameters(served, served["paths"][path]["get"]) == parameters(
        document, document["paths"][path]["get"])
