"""The persona x domain matrix, read from the stored persona outcomes. Synthetic data only.

One row per persona, one column per domain, a cross-domain cell per persona; each cell shows its value
with evaluable and total; a cell with no evaluable question has no value; a persona with none is not evaluable. Plus
the two plants the lead asked for: a persona row must never reach the base headline, and an access leak must never
score as a pass (the scorer's rule is in packages/genie-one-eval/tests/unit/test_wi_m3_23_persona_outcome.py).
"""

import json
from types import SimpleNamespace

import pytest
from genie_one_eval.contracts.persona import PersonaExpectation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers.persona import CHECK_ID as ENGINE_CHECK_ID

from backend.services import genie_one_eval_matrix as matrix
from backend.services import genie_one_eval_store as store

RUN = "00000000-0000-4000-8000-0000000000a5"
EXEC = "exec"


def _q(qid, domains, personas):
    return (qid, tuple(domains), tuple(personas))


def _cell(row, domain):
    return next(c for c in row.cells if c.domain == domain)


# --- ----------------------------------------------------------------------------------------------------

def test_wi_m3_23_5_one_row_per_persona_one_column_per_domain_and_a_cross_domain_cell():
    specs = [_q("q1", ["finance"], [EXEC, "analyst"]), _q("q2", ["sales"], [EXEC]),
             _q("q3", ["finance", "sales"], [EXEC])]
    out = matrix.build(RUN, "succeeded", True, specs, {("q1", EXEC): "pass", ("q2", EXEC): "fail",
                                                        ("q3", EXEC): "pass", ("q1", "analyst"): "fail"})
    assert out.domains == ["finance", "sales"]
    assert [r.persona for r in out.rows] == ["analyst", EXEC]
    assert all([c.domain for c in r.cells] == ["finance", "sales"] for r in out.rows)
    assert [c.persona for c in out.cross_domain] == ["analyst", EXEC]
    assert all(c.domain is None for c in out.cross_domain)


def test_wi_m3_23_5_a_cross_domain_question_counts_in_each_of_its_domain_columns_and_the_cross_cell():
    # In each domain's column and the cross cell
    specs = [_q("q1", ["finance", "sales"], [EXEC])]
    out = matrix.build(RUN, "succeeded", True, specs, {("q1", EXEC): "pass"})
    assert (_cell(out.rows[0], "finance").total, _cell(out.rows[0], "sales").total) == (1, 1)
    assert _cell(out.rows[0], "finance").evaluable == 1 and _cell(out.rows[0], "sales").evaluable == 1
    assert (out.cross_domain[0].total, out.cross_domain[0].evaluable, out.cross_domain[0].value) == (1, 1, 1.0)


def test_wi_m3_23_5_each_cell_shows_value_with_evaluable_and_total():
    specs = [_q("q1", ["finance"], [EXEC]), _q("q2", ["finance"], [EXEC]), _q("q3", ["finance"], [EXEC])]
    out = matrix.build(RUN, "succeeded", True, specs, {("q1", EXEC): "pass", ("q2", EXEC): "fail",
                                                        ("q3", EXEC): "not_evaluable"})
    cell = _cell(out.rows[0], "finance")
    assert (cell.status, cell.value, cell.evaluable, cell.total) == ("computed", 0.5, 2, 3)


def test_wi_m3_23_5_a_cell_with_no_evaluable_question_shows_no_value():
    specs = [_q("q1", ["finance"], [EXEC]), _q("q2", ["sales"], [EXEC])]
    out = matrix.build(RUN, "succeeded", True, specs, {("q2", EXEC): "pass"})
    cell = _cell(out.rows[0], "finance")
    assert (cell.status, cell.value, cell.evaluable, cell.total) == ("no_evaluable", None, 0, 1)
    assert out.rows[0].not_evaluable is False  # the sales cell is evaluable


def test_wi_m3_23_5_a_persona_with_no_evaluable_question_in_any_cell_is_not_evaluable():
    specs = [_q("q1", ["finance"], [EXEC, "analyst"]), _q("q2", ["finance", "sales"], ["analyst"])]
    out = matrix.build(RUN, "succeeded", True, specs, {("q1", EXEC): "pass"})
    rows = {r.persona: r for r in out.rows}
    assert rows["analyst"].not_evaluable is True
    assert rows[EXEC].not_evaluable is False


def test_wi_m3_23_5_a_base_run_has_one_base_row_and_no_persona_cells():
    out = matrix.build(RUN, "succeeded", True, [_q("q1", ["finance"], [])], {})
    assert [r.persona for r in out.rows] == ["base"]
    assert out.rows[0].not_evaluable is True
    assert _cell(out.rows[0], "finance").total == 0


def test_wi_m3_23_5_until_grading_finishes_the_matrix_is_empty():
    out = matrix.build(RUN, "running", False, [_q("q1", ["finance"], [EXEC])], {})
    assert (out.ready, out.rows, out.cross_domain, out.domains) == (False, [], [], [])


def test_wi_m3_23_5_run_matrix_reads_the_stored_rows_and_counts_them(monkeypatch):
    doc = json.dumps({"schema_version": 1, "domains": ["finance"], "personas": {EXEC: {"expect": "answer"}}})
    monkeypatch.setattr(store, "run_row", lambda settings, run_id: {"status": "succeeded"})
    monkeypatch.setattr(store, "question_expectations", lambda settings, run_id: [
        {"question_id": "q1", "expectations_json": doc}])
    monkeypatch.setattr(store, "persona_outcome_rows", lambda settings, run_id: [
        {"question_id": "q1", "persona": EXEC, "outcome": "pass"}])
    out = matrix.run_matrix(SimpleNamespace(), RUN)
    assert (out.ready, out.domains, _cell(out.rows[0], "finance").value) == (True, ["finance"], 1.0)


def test_wi_m3_23_5_an_unknown_run_is_none(monkeypatch):
    monkeypatch.setattr(store, "run_row", lambda settings, run_id: None)
    assert matrix.run_matrix(SimpleNamespace(), RUN) is None


def test_wi_m3_23_stored_expectations_are_the_engines_document():
    # the questions table's expectations_json is the engine's Question.expectations(): the matrix reads its domains
    # and personas from that same document, so a question's cell is the one its file named
    q = Question(id="q1", question="Synthetic?", domains=["finance", "sales"],
                 personas={EXEC: PersonaExpectation(expect="partial", facts=["x 1"])})
    qid, domains, personas = matrix.question_spec("q1", json.dumps(q.expectations(), sort_keys=True))
    assert (qid, domains, personas) == ("q1", ("finance", "sales"), (EXEC,))


def test_wi_m3_23_the_check_id_is_the_engines():
    assert store.PERSONA_OUTCOME_CHECK == ENGINE_CHECK_ID == "persona_outcome"


# --- plants : each one turns a test red when the plant is applied --------------------------------

def test_wi_m3_23_plant_persona_row_never_reaches_the_base_headline(monkeypatch):
    # A persona's combined verdict (analyst, fail) sits beside base's (pass). The base headline reads base rows only.
    rows = [{"run_id": RUN, "question_id": "q1", "check_id": "rows_match", "outcome": "pass", "reason": None,
             "evidence_json": "{}", "persona": "base"},
            {"run_id": RUN, "question_id": "q1", "check_id": "rows_match", "outcome": "fail", "reason": "x",
             "evidence_json": "{}", "persona": "analyst"}]
    monkeypatch.setattr(store, "_runs_in", lambda settings, run_ids, candidates_of: ("IN (:r0)", {"r0": RUN}))
    monkeypatch.setattr(store, "_rows_or_empty", lambda settings, sql, params: list(rows))
    headline = store.combined_scores(SimpleNamespace(table=lambda name: name), [RUN])
    assert [(r["persona"], r["outcome"]) for r in headline] == [("base", "pass")]


def test_wi_m3_23_plant_an_access_leak_is_a_failed_cell_never_a_pass():
    # The engine writes an access_leak as fail (scorers/persona.py). The matrix counts that as evaluable, not passed.
    specs = [_q("q1", ["finance"], [EXEC])]
    out = matrix.build(RUN, "succeeded", True, specs, {("q1", EXEC): "fail"})
    cell = _cell(out.rows[0], "finance")
    assert (cell.value, cell.evaluable, cell.total) == (0.0, 1, 1)


@pytest.mark.parametrize("outcome", ["uncalibrated", "not_evaluable"])
def test_wi_m3_23_outcomes_other_than_pass_or_fail_are_not_evaluable(outcome):
    out = matrix.build(RUN, "succeeded", True, [_q("q1", ["finance"], [EXEC])], {("q1", EXEC): outcome})
    assert _cell(out.rows[0], "finance").status == "no_evaluable"
