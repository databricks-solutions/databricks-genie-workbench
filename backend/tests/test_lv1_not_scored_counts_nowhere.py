""" : a generated benchmark from a tables-only scope read three ways.

Its items' keys are corroborated_sql routes. Where the two models' SQL agreed the item is Inferred; where they didn't it
is draft (benchmark.yaml §1: "no key: the models' SQL didn't agree... Counts in no Answer accuracy figure"), yet it is
qualified (its key checks are not_run no_key), its dataset record still carries models[0]'s SQL as reference_sql, and
grade's rows_match decides it against that SQL. The by-level read leaves a draft question out (level not_scored), so
the headline (Certified and Defined) and the Inferred line read none, while RunSummary.answer_accuracy counted every
draft question as checked: "No question could be checked" beside 16 of 18 checked.

The one answer rule (rules/answer.py answer_check) now reads the key level prepare writes on each benchmark question
(questions.expectations_json.key_strength, uc 1.64): a draft question is not checked, so every figure reads the same
questions. Synthetic data only, in the SQLite fake; base asks and two personas' asks of each question, as L5 asks them.
"""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_scorecard as scorecard
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scorecard_rig import TABLES, iid, item_row

TABLE = "main.sales.orders"
SQL = f"SELECT region, SUM(amount) AS amount FROM {TABLE} GROUP BY region"
PERSONAS = ("finance_analyst", "regional_manager")


def _route(agreed: bool) -> str:
    """A corroborated_sql route over one table (benchmark.yaml GoldenRoute): models[0]'s SQL, agreed or not."""
    return json.dumps({
        "schema_version": 1, "kind": "corroborated_sql", "asset_refs": [{"kind": "table", "ref": TABLE}], "sql": SQL,
        "measure": "amount", "group_by": ["region"], "filters": [], "time_grain": None, "as_of": "2026-12-10",
        "timezone": "UTC", "run_as": "app_sp", "curated": None,
        "corroboration": {"models": ["databricks-claude-sonnet-4-6", "databricks-gpt-oss-120b"], "agreed": agreed},
        "agent": None, "accepted_sources": [{"kind": "table", "ref": TABLE}]})


def _seed(warehouse, levels: dict[str, str], answers: dict[str, str]) -> None:
    """A run over a generated version whose questions are ``levels`` (name -> key_strength), each answered on
    rows_match as ``answers`` says (its combined verdict), by base and by each persona."""
    warehouse.insert(
        "runs", run_id=RUN_A, question_set_ref="main.genie_one_eval.benchmark_finance_revenue__b1",
        status="succeeded", phase="publish", triggered_by="admin@example.com", eval_identity="app",
        repeats=2, started_at="2026-12-11T10:00:00+00:00",
        finished_at="2026-12-11T10:09:00+00:00", scope_id="finance-revenue", scope_version=3, benchmark_version=1,
        config_json=json.dumps({"schema_version": 1, "contaminated": []}))
    for name, strength in levels.items():
        row = {**item_row(name, strength), "golden_route_json": _route(agreed=strength != "draft")}
        warehouse.insert("benchmark_items", **row)
        qid = row["item_id"]
        # prepare writes each benchmark question with its stored item's level (uc 1.64: key_strength, holdout)
        warehouse.insert("questions", run_id=RUN_A, question_id=qid, kind="target", question=row["question"],
                         persona="default", expectations_json=json.dumps(
                             {"schema_version": 1, "reference_sql": SQL, "key_strength": strength, "holdout": False}))
        outcome = answers.get(name, "not_evaluable")
        for persona in ("base", *PERSONAS):
            warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=0, check_id="rows_match",
                             outcome=outcome if persona == "base" else "pass", persona=persona,
                             reason=None if outcome in ("pass", "fail") else "reference_failed", grader_kind="exact")


@pytest.fixture
def run(g1e):  # noqa: F811
    g1e.warehouse.create_contract_tables(*TABLES, "diagnoses", "recommendations", "calibrations")
    levels = {f"draft-{n}": "draft" for n in range(6)} | {"inferred-0": "inferred", "inferred-1": "inferred"}
    answers = {f"draft-{n}": ("pass" if n % 2 else "fail") for n in range(6)} | {"inferred-0": "pass",
                                                                                 "inferred-1": "fail"}
    _seed(g1e.warehouse, levels, answers)
    return g1e


def _summary(rig) -> dict:
    response = rig.get(f"/runs/{RUN_A}")
    assert response.status_code == 200, response.text
    return response.json()["run"]


def test_lv1_a_draft_question_counts_in_no_answer_accuracy(run):
    from backend.services.genie_one_eval_settings import load_settings

    card = scorecard.level_scorecard(load_settings(), RUN_A)
    by_level = {row.level: row for row in card.by_level}
    # the by-level read: the two Inferred questions are checked, the six drafts are Not scored
    assert (by_level["inferred"].evaluable, by_level["inferred"].total) == (2, 2)
    assert (by_level["not_scored"].evaluable, by_level["not_scored"].total) == (0, 6)
    summary = _summary(run)
    # RunSummary's answer accuracy reads the same questions: the drafts were never checked against a key
    accuracy = summary["answer_accuracy"]
    assert (accuracy["evaluable"], accuracy["value"]) == (2, 0.5), accuracy
    assert accuracy["total"] == 8
    for listed in run.get("/runs").json():
        if listed["run_id"] == RUN_A:
            assert listed["answer_accuracy"] == accuracy


def test_lv1_the_headline_and_the_levels_read_one_population(run):
    from backend.services.genie_one_eval_settings import load_settings

    card = scorecard.level_scorecard(load_settings(), RUN_A)
    by_level = {row.level: row for row in card.by_level}
    headline = _summary(run)["headline"]
    # No Certified or Defined item: the headline is honestly empty, and says so with its levels
    assert (headline["total"], headline["evaluable"], headline["reason"]) == (0, 0, "nothing_evaluable")
    assert headline["levels"] == ["certified", "defined"]
    # Every question answer accuracy counts is a question some keyed level counts, and none more
    keyed = sum(by_level[level].evaluable for level in ("certified", "defined", "inferred", "handoff_check"))
    assert _summary(run)["answer_accuracy"]["evaluable"] == keyed


def test_lv1_the_scorecards_answer_accuracy_leaves_the_drafts_out(run):
    response = run.get(f"/runs/{RUN_A}/scorecard")
    assert response.status_code == 200, response.text
    accuracy = next(m for m in response.json()["measures"] if m["id"] == "answer_accuracy")
    assert accuracy["evaluable"] == 2
    assert set(accuracy["failed_question_ids"]) == {iid("inferred-1")}


def test_lv1_a_draft_questions_own_answer_is_no_verdict(run):
    # api 1.144: the question's one answer verdict, as every figure counts it: none for a draft, its own for an Inferred
    for name, verdict in (("draft-0", None), ("draft-1", None), ("inferred-0", "pass"), ("inferred-1", "fail")):
        response = run.get(f"/runs/{RUN_A}/questions/{iid(name)}")
        assert response.status_code == 200, response.text
        assert response.json()["answer_outcome"] == verdict, name
    listed = {q["question_id"]: q for q in run.get(f"/runs/{RUN_A}").json()["questions"]}
    assert listed[iid("draft-1")]["answer_outcome"] is None
    assert listed[iid("inferred-0")]["answer_outcome"] == "pass"
