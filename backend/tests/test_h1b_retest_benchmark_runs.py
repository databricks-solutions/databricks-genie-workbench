""": a run started from a scope's page pins its benchmark version's
dataset (``<catalog>.<schema>.benchmark_<s>__b<N>``), and Retest refused every one: plan_retest read only a dataset_<s>
name as pinned, and folded four conditions into one "pinned no evaluation dataset" refusal. And the run's own reads
(GET /runs/{id}, GET /runs without scope_id) never read runs.scope_id, scope_version or benchmark_version, so the run
looked scope-less (and its version a hash) though prepare had recorded them.

api 1.145: a benchmark version's dataset is a target set's pinned dataset; each refusal names its own condition; and
every read of a run reads its scope columns.
"""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import contract, validate_against
from backend.tests.test_wi_ux2_19_api import (  # noqa: F401 - fx, ux and g1e are fixtures
    GROUP_CONFIG,
    GUARD_REF,
    R1,
    R2,
    V1,
    _applied,
    _refused,
    day,
    fix,
    fx,
    g1e,
    retest_rows,
    target_run,
    ux,
)
from backend.tests.test_wi_ux2_18_api import CATALOG, SCHEMA

BENCHMARK_REF = f"{CATALOG}.{SCHEMA}.benchmark_finance_revenue__b1"  # what a scope's Run benchmark pins
SCOPE_ID = "finance-revenue"


def _benchmark_run(wh, run_id: str = R1) -> None:
    target_run(wh, run_id, finished=day(1), ref=BENCHMARK_REF,
               config={**GROUP_CONFIG, "dataset_ref": BENCHMARK_REF})
    with wh.lock:  # what prepare records for a benchmark run (uc 1.16)
        wh.db.execute("UPDATE runs SET scope_id = ?, scope_version = ?, benchmark_version = ? WHERE run_id = ?",
                      (SCOPE_ID, 3, 1, run_id))
        wh.db.commit()


def _set(wh, run_id: str, **columns) -> None:
    with wh.lock:
        for name, value in columns.items():
            wh.db.execute(f"UPDATE runs SET {name} = ? WHERE run_id = ?", (value, run_id))
        wh.db.commit()


# ── L3-42: a benchmark run's fix can be retested ─────────────────────────────────────────────────────────────────


def test_h1b_a_fix_from_a_benchmark_run_plans_and_starts_its_retest_on_the_pinned_benchmark_version(fx):
    _benchmark_run(fx.warehouse)
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)

    plan = fx.post("/recommendations/retest/plan", json={"recommendation_ids": [rec]})
    assert plan.status_code == 200, plan.text
    assert plan.json()["before_run_id"] == R1

    started = fx.post(f"/recommendations/{rec}/retest")
    assert started.status_code == 200, started.text
    (row,) = retest_rows(fx)
    assert row["question_set_ref"] == BENCHMARK_REF
    assert json.loads(row["config_json"])["retest"]["target_version"] == V1


# ── each refusal names its own condition ─────────────────────────────────────────────────────────────────────────


def test_h1b_a_before_run_with_no_pinned_dataset_says_so(fx):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1), ref="/Volumes/main/genie_one_eval/question_sets/f.yaml")
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NOT_PINNED


def test_h1b_a_before_run_whose_pinned_dataset_is_no_target_set_says_so(fx):
    from backend.services import genie_one_eval_fixes as fixes

    target_run(fx.warehouse, R1, finished=day(1))
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    _set(fx.warehouse, R1, config_json=json.dumps({"schema_version": 1, "dataset_ref": GUARD_REF}))
    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NOT_TARGET_DATASET


def test_h1b_a_before_run_with_no_pinned_version_says_so(fx):
    from backend.services import genie_one_eval_fixes as fixes

    _benchmark_run(fx.warehouse)
    rec = fix(fx.warehouse, R1)
    _applied(fx, rec)
    _set(fx.warehouse, R1, question_set_version=None)
    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NO_PINNED_VERSION


def test_h1b_a_before_run_with_no_scope_says_so(fx):
    from backend.services import genie_one_eval_fixes as fixes

    _benchmark_run(fx.warehouse)  # the run before the fix
    _benchmark_run(fx.warehouse, R2)
    _set(fx.warehouse, R2, status="running", finished_at=None)  # the fix's own run, not finished when it's applied
    rec = fix(fx.warehouse, R2)
    assert _applied(fx, rec)["before_run_id"] == R1
    _set(fx.warehouse, R1, scope=None)
    assert _refused(fx, f"/recommendations/{rec}/retest", 409)["detail"] == fixes.NO_SCOPE


def test_h1b_the_four_refusals_are_four_texts():
    from backend.services import genie_one_eval_fixes as fixes

    texts = {fixes.NOT_PINNED, fixes.NOT_TARGET_DATASET, fixes.NO_PINNED_VERSION, fixes.NO_SCOPE}
    assert len(texts) == 4


# ── L3-42, L3-29: a run's reads carry the scope prepare recorded ─────────────────────────────────────────────────


def test_h1b_a_runs_detail_and_the_runs_list_read_its_scope_and_benchmark_version(ux):
    _benchmark_run(ux.warehouse)
    run = ux.get(f"/runs/{R1}").json()["run"]
    assert (run["scope_id"], run["scope_version"], run["benchmark_version"]) == (SCOPE_ID, 3, 1)
    (listed,) = [r for r in ux.get("/runs").json() if r["run_id"] == R1]
    assert (listed["scope_id"], listed["scope_version"], listed["benchmark_version"]) == (SCOPE_ID, 3, 1)
    validate_against(contract("api/openapi.yaml"), "RunSummary", listed)


def test_h1b_a_runs_table_without_the_scope_columns_still_reads(g1e):
    """The router's bootstrap table holds exactly the v1 columns until a prepare adds uc 1.16's: reads go on, null."""
    from backend.tests._g1e_m2_fixtures import insert_run

    g1e.warehouse.create_runs_table()
    insert_run(g1e.warehouse, R1, ref=BENCHMARK_REF)
    run = g1e.get(f"/runs/{R1}").json()["run"]
    assert (run["scope_id"], run["benchmark_version"]) == (None, None)
    assert [r["run_id"] for r in g1e.get("/runs").json()] == [R1]
