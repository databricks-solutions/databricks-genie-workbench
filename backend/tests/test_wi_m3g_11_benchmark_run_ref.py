"""POST /runs takes a generated benchmark version's dataset ref.

StartRunRequest.question_set_ref may be a benchmark version's dataset ref (api 1.15). The router accepts exactly the
names the package's one parse reads (genie_one_eval.contracts.run), starts the job with that ref, and writes the
runs row with it; a malformed or foreign benchmark name is a 422 and starts nothing. Fakes only (_g1e_fakes)."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_question_sets as question_sets
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    CATALOG,
    SCHEMA,
    g1e,
)

BENCH = f"{CATALOG}.{SCHEMA}.benchmark_finance_revenue__b2"


def test_wi_m3g_11_start_run_accepts_a_benchmark_version_dataset_ref(g1e):
    response = g1e.post("/runs", json={"question_set_ref": BENCH, "repeats": 2})
    assert response.status_code == 200, response.text
    [call] = g1e.ws.run_now_calls
    assert call["job_parameters"]["question_set_ref"] == BENCH
    [row] = g1e.warehouse.rows("runs")
    assert row["question_set_ref"] == BENCH
    assert row["status"] == "queued"
    assert json.loads(row["config_json"])["question_set_ref"] == BENCH


@pytest.mark.parametrize("ref", [
    f"{CATALOG}.{SCHEMA}.benchmark_finance_revenue__b0",  # the version starts at 1
    f"{CATALOG}.{SCHEMA}.benchmark_finance_revenue__b02",  # no leading zero
    f"{CATALOG}.{SCHEMA}.benchmark_Finance__b2",  # uppercase scope key
    f"{CATALOG}.{SCHEMA}.benchmark_finance_revenue__b2__must_never_break",  # no such suffix on a benchmark
    f"other.{SCHEMA}.benchmark_finance_revenue__b2",  # another catalog
    f"{CATALOG}.other.benchmark_finance_revenue__b2",  # another schema
])
def test_wi_m3g_11_start_run_refuses_a_malformed_benchmark_ref_and_starts_nothing(g1e, ref):
    response = g1e.post("/runs", json={"question_set_ref": ref})
    assert response.status_code == 422, ref
    assert response.json()["detail"][0]["loc"] == ["body", "question_set_ref"]
    assert g1e.ws.run_now_calls == []
    assert not any(s.startswith("INSERT") for s in g1e.warehouse.statements)


def test_wi_m3g_11_is_benchmark_ref_is_the_package_parse_in_this_catalog_and_schema():
    settings = EvalSettings(enabled=True, group="", catalog=CATALOG, schema=SCHEMA, job_id=None, warehouse_id=None)
    assert question_sets.is_benchmark_ref(settings, BENCH) is True
    assert question_sets.is_benchmark_ref(settings, f"{CATALOG}.{SCHEMA}.dataset_finance_revenue") is False
    assert question_sets.is_benchmark_ref(settings, f"{CATALOG}.{SCHEMA}.benchmark_finance_revenue") is False
    assert question_sets.is_benchmark_ref(settings, None) is False
