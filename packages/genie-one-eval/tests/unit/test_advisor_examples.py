"""Run the portable Advisor's example SQL over the generated UC 1.87 serving views."""

from datetime import timedelta

import pytest
from genie_one_eval.advisor.definition import build_advisor_definition
from genie_one_eval.rules.proposal import proposal_hash

from ._advisor_sql import insert, sqlite_select
from .test_advisor_views import _allow, _db, _retest, _seed
from .test_publication_v2 import _inputs
from .test_published_results import T0, T1, _obs, _q
from .test_wi_m2_12_report import RUN, score


def _example(name):
    definition = build_advisor_definition(serving_catalog="main")
    sql, = (s["sql"] for s in definition["sql_snippets"] if s["id"] == name)
    return sqlite_select(sql)


def _assert_pinned(db, sql, params):
    for key in params:
        assert not db.execute(sql, params | {key: "unrelated"}).fetchall(), key


def _selection(pub):
    return {"run_ref": pub.run_id, "publication_ref": pub.publication_id, "asker_ref": "base", "cohort": "overall"}


@pytest.mark.parametrize("name", [
    "run_headline_measures", "question_review_reasons",
    "missing_ground_truth_questions", "number_passed_source_failed",
])
def test_examples_isolate_exact_publication_asker_and_cohort(name):
    db, _, _ = _db(governed=True)
    expected = {"reference_sql": "SELECT 1", "expected_sources": ["table:main.synthetic.orders"]}
    args = _inputs()
    args.update(
        questions=[_q(RUN, "a", {}), _q(RUN, "b", expected),
                   _q(RUN, "c", {}, kind="must_never_break"), _q(RUN, "d", expected, kind="must_never_break")],
        scores=[s for q in ("b", "d") for s in (
            score(q, "rows_match", "pass"), score(q, "citation_match", "fail", reason="missing_expected_source"),
        )],
        diagnoses=[], recommendations=[],
    )
    args["observations"].append(_obs(RUN, "a", persona="viewer"))
    params = _selection(_seed(db, args))
    if name == "question_review_reasons":
        params["question_ref"] = "a"

    sql = _example(name)
    rows = db.execute(sql, params).fetchall()
    if name == "run_headline_measures":
        assert {(r["asker_ref"], r["cohort"]) for r in rows} == {("base", "overall")}
        answer, = (r for r in rows if r["measure_id"] == "answer_accuracy")
        assert (answer["numerator"], answer["denominator"], answer["total_questions"]) == (1, 1, 2)
    elif name == "number_passed_source_failed":
        assert [(r["question_ref"], r["check_id"], r["answer_passed"]) for r in rows] == [("b", "citation_match", 1)]
    else:
        assert [(r["question_ref"], r["code"]) for r in rows] == [("a", "add_expectation")]
    _assert_pinned(db, sql, params)


def test_retest_example_requires_one_proposal_and_both_exact_revisions():
    db, _, _ = _db(governed=True)
    args = _inputs()
    args["run"]["eval_identity"] = "app"
    before = _seed(db, args)
    rec = args["recommendations"][0].to_row()
    app = {
        "recommendation_id": rec["recommendation_id"], "before_run_id": before.run_id,
        "applied_at": T0 + timedelta(minutes=2), "proposal_hash": proposal_hash(rec),
    }
    insert(db, "fix_applications", app)
    first = _retest(db, before, app, "first", T1)
    second = _retest(db, before, app, "second", T1 + timedelta(minutes=30))
    _allow(db)

    sql = _example("fix_outcome_retest_pair")
    params = _selection(before) | {
        "proposal_ref": rec["recommendation_id"], "retest_run_ref": first.run_id,
        "retest_publication_ref": first.publication_id,
    }
    row, = db.execute(sql, params)
    assert (row["retest_run_ref"], row["retest_publication_ref"]) == (first.run_id, first.publication_id)
    assert row["outcome_status"] == "not_enough_evidence"
    assert not db.execute(sql, params | {"retest_publication_ref": second.publication_id}).fetchall()
    _assert_pinned(db, sql, params)
