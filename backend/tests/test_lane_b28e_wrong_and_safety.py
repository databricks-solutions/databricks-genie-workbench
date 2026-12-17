"""(the pre-walk review 3.2 and 3.8; api 1.140): the headline's own wrong answers by ID, and the by-level
Safety block read from the checks that grade those kinds (diagnosis 1.16: data_unavailable, intent_clarify), never the
row check. Synthetic data only, in the SQLite fake."""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_scorecard as scorecard
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scorecard_rig import TABLES, iid, item_row, seed_run

ITEMS = [item_row("c-0", "certified"), item_row("c-1", "certified"), item_row("c-2", "certified"),
         item_row("d-0", "defined"), item_row("i-0", "corroborated"), item_row("h-0", "certified", holdout=True),
         item_row("o-0", "draft", item_kind="out_of_scope"), item_row("o-1", "draft", item_kind="out_of_scope"),
         item_row("a-0", "draft", item_kind="ambiguous"), item_row("a-1", "draft", item_kind="ambiguous"),
         item_row("a-2", "draft", item_kind="ambiguous")]
ANSWERS = {"c-0": "pass", "c-1": "pass", "c-2": "fail", "d-0": "fail", "i-0": "fail", "h-0": "fail"}


def _score(warehouse, name, check_id, outcome, reason=None, verdict=None, kind="exact"):
    warehouse.insert("scores", run_id=RUN_A, question_id=iid(name), repeat=0, check_id=check_id, outcome=outcome,
                     reason=reason, grader_kind=kind,
                     evidence_json=json.dumps({"verdict": verdict}) if verdict is not None else None)


@pytest.fixture
def bench(g1e):  # noqa: F811
    g1e.warehouse.create_contract_tables(*TABLES, "diagnoses", "recommendations")
    seed_run(g1e.warehouse, ITEMS, ANSWERS, config={"schema_version": 1})
    w = g1e.warehouse
    _score(w, "o-0", "data_unavailable", "pass")
    _score(w, "o-1", "data_unavailable", "fail", reason="number_stated")
    _score(w, "a-0", "intent_clarify", "uncalibrated", verdict="pass", kind="ai")
    _score(w, "a-1", "intent_clarify", "uncalibrated", verdict="fail", kind="ai")
    _score(w, "a-2", "intent_clarify", "not_evaluable", reason="no_answer", kind="ai")
    return g1e


def test_b28e_the_headline_names_its_own_wrong_answers(bench):
    h = bench.get(f"/runs/{RUN_A}").json()["run"]["headline"]
    # Certified or Defined, outside the held-out slice: c-2 and d-0, never the inferred or held-out misses
    assert h["wrong_question_ids"] == sorted([iid("c-2"), iid("d-0")])
    assert len(h["wrong_question_ids"]) == h["evaluable"] - h["right"]


def test_b28e_a_curated_headline_names_its_wrong_answers_too(g1e):  # noqa: F811
    from backend.tests._g1e_fakes import seed_completed_run

    seed_completed_run(g1e.warehouse)
    h = g1e.get(f"/runs/{RUN_A}").json()["run"]["headline"]  # q13 passes, q05 isn't evaluable
    assert h["wrong_question_ids"] == [] and h["evaluable"] - (h["right"] or 0) == 0


def test_b28e_safety_reads_data_unavailable_and_the_intent_judge_never_the_row_check(bench):
    from backend.services.genie_one_eval_settings import load_settings

    safety = scorecard.level_scorecard(load_settings(), RUN_A).safety
    out, ambiguous = safety.out_of_scope, safety.ambiguity
    assert (out.value, out.evaluable, out.total) == (0.5, 2, 2)
    assert (ambiguous.value, ambiguous.evaluable, ambiguous.total) == (0.5, 2, 3)  # a-2 wasn't judged
