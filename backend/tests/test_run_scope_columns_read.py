"""A generated benchmark's run carries its scope (scope_id, scope_version, benchmark_version) that prepare wrote on the
runs row. Every reader of a run must return them from that row: the run detail's top-level fields were never set (null
on dev), and the baseline and compare reads selected the bare summary columns. Synthetic row shaped like the dev run's."""

from __future__ import annotations

import json

from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 (the fixture)
from backend.tests._g1e_m2_fixtures import CATALOG, SCHEMA, VERSION

NAME = f"{CATALOG}.{SCHEMA}.benchmark_synthetic_scope__b3"


def _insert_dev_like(wh) -> None:
    """The runs row prepare leaves for a generated benchmark's dataset: scope columns set, a benchmark name, no scope key
    other than the summary's."""
    wh.create_contract_tables()
    wh.insert(
        "runs", run_id=RUN_A, scope="synthetic-scope", question_set_ref=NAME, question_set_version=VERSION,
        status="succeeded", phase="publish", triggered_by="owner@example.com", eval_identity="app", repeats=2,
        config_json=json.dumps({"schema_version": 1, "question_set_ref": NAME}), job_run_id=None,
        started_at="2026-12-07T10:00:00+00:00", finished_at="2026-12-07T10:30:00+00:00", cost_json=None, error=None,
        scope_id="synthetic_scope", scope_version=2, benchmark_version=3,
    )


def test_the_run_detail_returns_the_rows_scope_at_its_top_level_and_on_the_run(g1e):  # noqa: F811
    _insert_dev_like(g1e.warehouse)
    detail = results.run_detail(load_settings(), RUN_A)
    assert detail is not None
    assert (detail.scope_id, detail.scope_version, detail.benchmark_version) == ("synthetic_scope", 2, 3)
    assert (detail.run.scope_id, detail.run.scope_version, detail.run.benchmark_version) == ("synthetic_scope", 2, 3)


def test_the_run_row_read_returns_the_scope_columns_in_its_one_select(g1e):  # noqa: F811
    _insert_dev_like(g1e.warehouse)
    row = store.get_run(load_settings(), RUN_A)
    assert row is not None
    assert (row["scope_id"], row["scope_version"], row["benchmark_version"]) == ("synthetic_scope", 2, 3)


def test_the_baseline_and_compare_row_read_carries_the_scope_too(g1e):  # noqa: F811
    _insert_dev_like(g1e.warehouse)
    settings = load_settings()
    (by_id,) = store.runs_by_id(settings, [RUN_A])
    assert (by_id["scope_id"], by_id["scope_version"], by_id["benchmark_version"]) == ("synthetic_scope", 2, 3)


def test_the_runs_list_carries_the_scope(g1e):  # noqa: F811
    _insert_dev_like(g1e.warehouse)
    (listed,) = results.list_runs(load_settings(), 10)
    assert (listed.scope_id, listed.scope_version, listed.benchmark_version) == ("synthetic_scope", 2, 3)


def test_a_curated_run_has_no_scope_and_says_so(g1e):  # noqa: F811
    g1e.warehouse.create_contract_tables()
    g1e.warehouse.insert(
        "runs", run_id=RUN_A, scope="finance-revenue", question_set_ref=f"{CATALOG}.{SCHEMA}.dataset_finance_revenue",
        question_set_version=None, status="succeeded", phase="publish", triggered_by="owner@example.com",
        eval_identity="app", repeats=2, config_json=json.dumps({"schema_version": 1}), job_run_id=None,
        started_at="2026-12-07T10:00:00+00:00", finished_at=None, cost_json=None, error=None,
        scope_id=None, scope_version=None, benchmark_version=None,
    )
    detail = results.run_detail(load_settings(), RUN_A)
    assert detail is not None
    assert (detail.scope_id, detail.scope_version, detail.benchmark_version) == (None, None, None)
