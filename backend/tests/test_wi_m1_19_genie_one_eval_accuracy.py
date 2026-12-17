"""Answer accuracy needs an evaluable answer check.

through GET /runs and GET /runs/{run_id}, against the fake warehouse. A
question counts only when an answer check is evaluable on its combined verdict: rows_match,
in and M2. facts_match names the measure but is in_measure false (diagnosis 1.2,
option A): a facts fail fails the question, and enters accuracy in neither the numerator
nor the denominator. citation_match never counts. qa's oracle,
tests/contract/g1e/test_accuracy_rule.py, checks the same rule from its own fixture.
"""

from __future__ import annotations

import json

import pytest

from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    QS_DIR,
    RUN_A,
    contract,
    g1e,
    validate_against,
)

QUESTIONS = ("q-01", "q-02", "q-03", "q-04", "q-05")


def _seed(warehouse, rows_match: dict[str, str], *, citation: str = "pass",
          status: str = "succeeded", extra: tuple[tuple[str, str, str], ...] = ()) -> None:
    """RUN_A with five questions; ``rows_match`` maps a question to its combined verdict
    (others are not_evaluable / reference_failed); every citation_match is ``citation``."""
    warehouse.create_runs_table()
    warehouse.create_job_tables()
    warehouse.insert(
        "runs", run_id=RUN_A, question_set_ref=f"{QS_DIR}/finance.yaml",
        question_set_version="e3b0" * 16, status=status, phase="publish",
        triggered_by="admin@example.com", eval_identity="app", repeats=2,
        started_at="2026-10-30T10:00:00+00:00", finished_at="2026-10-30T10:09:00+00:00")
    for qid in QUESTIONS:
        # CD2f: every seeded question is a reference-SQL question, so its one answer check is rows_match.
        warehouse.insert("questions", run_id=RUN_A, question_id=qid, kind="target",
                         question=f"Question {qid}?",
                         expectations_json=json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"}))
        outcome = rows_match.get(qid, "not_evaluable")
        checks = [("rows_match", outcome), ("citation_match", citation)]
        checks += [(check, out) for q, check, out in extra if q == qid]
        for check_id, out in checks:
            warehouse.insert(
                "scores", run_id=RUN_A, question_id=qid, repeat=0, check_id=check_id,
                outcome=out, reason=None if out in ("pass", "fail") else "reference_failed",
                grader_kind="exact")
        # A per-repeat row never counts: only the combined verdict (repeat 0) does.
        warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=1,
                         check_id="rows_match", outcome="pass", grader_kind="exact")


def _both(rig) -> list[dict]:
    """The run's summary from GET /runs and from GET /runs/{run_id}, each contract-valid."""
    listed = rig.get("/runs")
    detail = rig.get(f"/runs/{RUN_A}")
    assert listed.status_code == 200 and detail.status_code == 200, (listed.text, detail.text)
    document = contract("api/openapi.yaml")
    summaries = [listed.json()[0], detail.json()["run"]]
    for summary in summaries:
        validate_against(document, "RunSummary", summary)
    return summaries


FOUR_EVALUABLE = {"q-01": "pass", "q-02": "pass", "q-03": "pass", "q-04": "fail"}


def test_wi_m1_19_no_evaluable_row_check_means_no_accuracy_figure(g1e):
    """G-JDG-02, the first run: rows_match not evaluable on all 5, citation_match passing on all 5."""
    _seed(g1e.warehouse, {})

    for summary in _both(g1e):
        assert summary["answer_accuracy"] == {"value": None, "evaluable": 0, "total": 5}
        # These keep their meaning (the outcome over every check), never accuracy.
        assert (summary["questions_passed"], summary["questions_evaluable"]) == (5, 5)


def test_wi_m1_19_four_evaluable_three_passing_is_75_percent(g1e):
    _seed(g1e.warehouse, FOUR_EVALUABLE)

    for summary in _both(g1e):
        assert summary["answer_accuracy"] == {"value": 0.75, "evaluable": 4, "total": 5}


@pytest.mark.parametrize("citation", ["fail", "not_evaluable", "uncalibrated"])
def test_wi_m1_19_citation_match_never_changes_accuracy(g1e, citation):
    _seed(g1e.warehouse, FOUR_EVALUABLE, citation=citation)

    for summary in _both(g1e):
        assert summary["answer_accuracy"] == {"value": 0.75, "evaluable": 4, "total": 5}


@pytest.mark.parametrize("facts", ["fail", "not_evaluable"])
def test_wi_m1_19_facts_match_never_enters_answer_accuracy_when_sql_is_present(g1e, facts):
    """CD2f: a question with reference SQL is graded by rows_match only. facts_match on every
    question, in the engine's two outcomes (it never passes): q-01 (rows pass) stays evaluable and passed; q-05 (rows
    not evaluable) stays out. Accuracy is the four rows_match verdicts alone, never counted twice."""
    _seed(g1e.warehouse, FOUR_EVALUABLE,
          extra=tuple((q, "facts_match", facts) for q in QUESTIONS))

    for summary in _both(g1e):
        assert summary["answer_accuracy"] == {"value": 0.75, "evaluable": 4, "total": 5}
        # A facts fail is still a miss: it fails the question's outcome over every check.
        # (not_evaluable: q-01..q-03 pass, and q-05 passes on its citation alone.)
        passed = 0 if facts == "fail" else 4
        assert summary["questions_passed"] == passed


def test_wi_m1_19_an_uncalibrated_answer_check_is_not_evaluable(g1e):
    _seed(g1e.warehouse, {"q-01": "uncalibrated", "q-02": "pass"})

    for summary in _both(g1e):
        assert summary["answer_accuracy"] == {"value": 1.0, "evaluable": 1, "total": 5}


@pytest.mark.parametrize("trusted", [True, False])
def test_wi_m1_19_cd2g_a_chat_question_is_graded_by_the_adr_030_chain_whatever_the_judges_calibration(g1e, trusted):
    """CD2g: with no reference SQL, confirmed facts are graded by the chain. A facts_match
    fail is wrong; values_found hands the verdict to the Correctness judge (each repeat's verdict in its combined row).
    (amends CD2g): it counts whether or not the run's Correctness judge is calibrated (human ground truth
    decides). A question with neither SQL nor facts is not checked. Seeds are engine-real outcomes only."""
    warehouse = g1e.warehouse
    warehouse.create_runs_table()
    warehouse.create_job_tables()
    warehouse.insert(
        "runs", run_id=RUN_A, question_set_ref=f"{QS_DIR}/finance.yaml", question_set_version="e3b0" * 16,
        status="succeeded", phase="publish", triggered_by="admin@example.com", eval_identity="app", repeats=2,
        started_at="2026-10-30T10:00:00+00:00", finished_at="2026-10-30T10:09:00+00:00")
    facts_text = {"schema_version": 1, "expected_facts": ['net revenue was "EMEA"']}
    # chat-1: facts fail (wrong). chat-2: values_found, judged pass. chat-3: values_found, judged fail. chat-4: neither.
    cases = {
        "chat-1": (facts_text, [("facts_match", "fail", "expected_value_missing", None)]),
        "chat-2": (facts_text, [("facts_match", "not_evaluable", "values_found", None),
                                ("correctness", "uncalibrated", None, {"verdicts": {"1": "pass", "2": "pass"}})]),
        "chat-3": (facts_text, [("facts_match", "not_evaluable", "values_found", None),
                                ("correctness", "uncalibrated", None, {"verdicts": {"1": "fail", "2": "pass"}})]),
        "chat-4": ({"schema_version": 1}, []),
    }
    for qid, (expectations, checks) in cases.items():
        warehouse.insert("questions", run_id=RUN_A, question_id=qid, kind="target", question=f"Question {qid}?",
                         expectations_json=json.dumps(expectations))
        warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=0, check_id="citation_match", outcome="pass",
                         grader_kind="exact")
        for check_id, outcome, reason, evidence in checks:
            warehouse.insert("scores", run_id=RUN_A, question_id=qid, repeat=0, check_id=check_id, outcome=outcome,
                             reason=reason, grader_kind="ai" if check_id == "correctness" else "exact",
                             evidence_json=None if evidence is None else json.dumps(evidence))
    warehouse.insert("calibrations", run_id=RUN_A, judge="correctness",
                     status="calibrated" if trusted else "uncalibrated", reason=None if trusted else "below_bar",
                     pairs=30, kappa=0.9 if trusted else 0.2)
    for summary in _both(g1e):  # chat-1 wrong, chat-2 right, chat-3 wrong; chat-4 in no figure; calibrated or not
        assert summary["answer_accuracy"] == {"value": 1 / 3, "evaluable": 3, "total": 4}


@pytest.mark.parametrize("row", [
    {"calibration_status": "calibrated", "calibration_pairs": 30, "calibration_kappa": 0.9},
    {"calibration_status": "calibrated", "calibration_pairs": 30, "calibration_kappa": 0.2},  # status but below the bar
    {"calibration_status": "calibrated", "calibration_pairs": 29, "calibration_kappa": 0.9},  # too few pairs
    {"calibration_status": "uncalibrated", "calibration_pairs": 30, "calibration_kappa": 0.9},
    {"calibration_status": None, "calibration_pairs": None, "calibration_kappa": None},
])
def test_wi_m1_19_cd2g_the_backend_trust_check_is_the_engine_rule(row):
    """CD2g: the backend reads the same trust as the engine (rules/answer.py judge_trusted); they never diverge."""
    from backend.services import genie_one_eval_results as results
    from genie_one_eval.rules.answer import judge_trusted

    engine = judge_trusted({"status": row["calibration_status"], "pairs": row["calibration_pairs"],
                            "kappa": row["calibration_kappa"]})
    assert results.trusted_of(row) is engine


@pytest.mark.parametrize("status", ["queued", "running"])
def test_wi_m1_19_no_figure_until_grading_finishes(g1e, status):
    _seed(g1e.warehouse, FOUR_EVALUABLE, status=status)

    for summary in _both(g1e):
        assert summary["answer_accuracy"] is None


@pytest.mark.parametrize("status", ["succeeded", "partial", "failed", "cancelled"])
def test_wi_m1_19_a_finished_run_has_a_figure(g1e, status):
    _seed(g1e.warehouse, FOUR_EVALUABLE, status=status)

    for summary in _both(g1e):
        assert summary["answer_accuracy"]["evaluable"] == 4
