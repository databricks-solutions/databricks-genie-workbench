"""(the pre-walk review, section 3; api 1.138): one accuracy figure per run.

A benchmark run's headline on every screen (GET /runs, GET /runs/{run_id}) is the by-level headline: Certified and
Defined, outside the held-out slice, contaminated questions left out. Contaminated questions are in no figure:
not the scorecard's measures nor the changes. Two runs of one benchmark version compare like for
like whatever their question_set_version (the live item). Synthetic data only, in the SQLite fake."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_scorecard as scorecard
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scorecard_rig import TABLES, iid, item_row, seed_run

ITEMS = [item_row("c-0", "certified"), item_row("c-1", "certified"), item_row("c-2", "certified"),
         item_row("d-0", "defined"), item_row("i-0", "corroborated"), item_row("h-0", "certified", holdout=True),
         item_row("x-0", "certified")]
ANSWERS = {"c-0": "pass", "c-1": "pass", "c-2": "fail", "d-0": "fail", "i-0": "pass", "h-0": "fail", "x-0": "fail"}
CONTAMINATED = {"contaminated": [{"question_id": iid("x-0"), "asset_ref": "main.sales.orders"}]}


@pytest.fixture
def bench(g1e):  # noqa: F811
    g1e.warehouse.create_contract_tables(*TABLES, "diagnoses", "recommendations")
    seed_run(g1e.warehouse, ITEMS, ANSWERS, config={"schema_version": 1, **CONTAMINATED})
    return g1e


def _detail(rig) -> dict:
    response = rig.get(f"/runs/{RUN_A}")
    assert response.status_code == 200, response.text
    return response.json()


def _listed(rig) -> dict:
    response = rig.get("/runs")
    assert response.status_code == 200, response.text
    return next(r for r in response.json() if r["run_id"] == RUN_A)


def test_b28d_a_benchmark_runs_headline_is_its_by_level_headline_everywhere(bench):
    from backend.services.genie_one_eval_settings import load_settings

    card = scorecard.level_scorecard(load_settings(), RUN_A).headline
    for run in (_detail(bench)["run"], _listed(bench)):
        h = run["headline"]
        # c-0, c-1 right of c-0..c-2 and d-0: inferred, held out and contaminated are in no count
        assert (h["right"], h["evaluable"], h["total"], h["levels"]) == (2, 4, 4, ["certified", "defined"])
        assert (h["evaluable"], h["total"]) == (card.evaluable, card.total)
        assert h["value"] == card.value == 0.5


def test_b28d_a_curated_runs_headline_has_no_levels(g1e):  # noqa: F811
    from backend.tests._g1e_fakes import seed_completed_run

    seed_completed_run(g1e.warehouse)
    run = _detail(g1e)["run"]
    assert run["headline"] is not None and "levels" not in run["headline"]


def test_b28d_a_benchmark_headline_that_cant_be_read_is_null_never_the_blend(bench, monkeypatch):
    def broken(settings, run_ids):
        raise RuntimeError("by-level read failed")

    monkeypatch.setattr(scorecard, "level_strengths", broken)
    assert _listed(bench)["headline"] is None


def test_b28d_a_contaminated_question_is_in_no_scorecard_measure(bench):
    response = bench.get(f"/runs/{RUN_A}/scorecard")
    assert response.status_code == 200, response.text
    accuracy = next(m for m in response.json()["measures"] if m["id"] == "answer_accuracy")
    assert iid("x-0") not in accuracy["failed_question_ids"]
    assert accuracy["total"] == len(ITEMS) - 1


def _facts(question_ids, verdicts, row) -> results._Facts:
    return results._Facts(row, ("finance_revenue", "target"), set(question_ids), verdicts)


def _row(run_id, *, ref="main.genie_one_eval.benchmark_finance_revenue__b1", version="a" * 64, contaminated=None):
    return {"run_id": run_id, "status": "succeeded", "eval_identity": "app", "question_set_ref": ref,
            "question_set_version": version, "dataset_ref": ref, "scope": "finance-revenue",
            "config_is_object": 1, "contaminated": contaminated}


def test_b28d_two_runs_of_one_benchmark_version_compare_like_for_like(g1e):  # noqa: F811
    from backend.services.genie_one_eval_settings import load_settings

    settings = load_settings()
    mine = _facts({"q1"}, {"q1": "pass"}, _row("r2", version="b" * 64))
    theirs = _facts({"q1"}, {"q1": "fail"}, _row("r1", version="c" * 64))
    summary, _ = results.changes_between(settings, mine, theirs)
    assert summary.comparable and summary.versions_differ is False and summary.improved == 1
    other = _facts({"q1"}, {"q1": "fail"}, _row("r1", ref="main.genie_one_eval.benchmark_finance_revenue__b2"))
    assert results.changes_between(settings, mine, other)[0].versions_differ is True


def test_b28d_a_contaminated_question_is_in_no_change_count(g1e):  # noqa: F811
    from backend.services.genie_one_eval_settings import load_settings

    mine = _facts({"q1", "q2"}, {"q1": "pass", "q2": "pass"},
                  _row("r2", contaminated=json.dumps([{"question_id": "q2", "asset_ref": "main.s.t"}])))
    theirs = _facts({"q1", "q2"}, {"q1": "fail", "q2": "fail"}, _row("r1"))
    summary, ids = results.changes_between(load_settings(), mine, theirs)
    assert (summary.shared_questions, summary.improved) == (1, 1)
    assert "q2" not in ids["improved_ids"] and "q2" not in (ids["new_ids"] + ids["retired_ids"])
