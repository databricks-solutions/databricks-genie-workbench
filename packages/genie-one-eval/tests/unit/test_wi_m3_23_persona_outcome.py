"""WI-M3-23, restated by L5 (the human's persona model): one outcome rule per persona, in
scorers/persona.py. A persona's expectation is no longer a question-level entry: it is derived from its asking group's
access to the question's expected assets (readable: the question's own expect; not readable: refusal). Synthetic data only.

AC-WI-M3-23.1 answer pass and refusal pass; 23.2 a refusal expectation (an unreadable asset) with numbers is access_leak,
never a context diagnosis; 23.3 a missing-access refusal from an answer expectation (readable) fails; 23.4 partial: an
in-scope miss is expected_value_missing, and an unreadable asset's fact stated is access_leak. 23.5 (the matrix) is read
in backend/tests.
"""

from datetime import datetime, timezone

from genie_one_eval import scorers
from genie_one_eval.attribution import rules
from genie_one_eval.contracts.observation import Observation, ObservationError, QueryResult
from genie_one_eval.contracts.persona import PersonaAccess, PersonaExpectation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers import persona as rule
from genie_one_eval.scorers.context import SlotContext

RUN = "00000000-0000-4000-8000-0000000000f5"
NOW = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
ANALYST = "analyst"
ASSET = "main.sales.orders"
READABLE = PersonaAccess(persona=ANALYST, role_group="g-analyst", assets={ASSET: "readable"})
UNREADABLE = PersonaAccess(persona=ANALYST, role_group="g-analyst", assets={ASSET: "missing"})


def _question(expect, facts=None):
    return Question.model_validate({
        "id": "q-synthetic-1", "question": "Synthetic question?", "expect": expect,
        "expected_facts": list(facts or []),
        "expected_sources": [{"kind": "table_or_metric_view", "ref": ASSET}],
    })


def _obs(answer, repeat=1, rows=1, error=None, status="completed", persona=ANALYST):
    result = [QueryResult(item_id="i1", columns=[], row_count=rows, rows_sample=[], rows_hash="h")] if rows else []
    return Observation(run_id=RUN, question_id="q-synthetic-1", repeat=repeat, identity="app", status=status,
                       final_answer=answer, result=result, asked_at=NOW, completed_at=NOW, polls=1,
                       persona=persona, error=error)


def _combined(**outcomes):
    """Repeat-0 check rows of the persona group, as grade_question leaves them."""
    return [Score(run_id=RUN, question_id="q-synthetic-1", repeat=0, check_id=check, outcome=o,
                  grader_ref="synthetic", reason=(None if o != "fail" else "synthetic_fail"))
            for check, o in outcomes.items()]


def _row(expect, obs, checks=None, facts=None, access=READABLE):
    """The persona_outcome row for one repeat, through the rule that grade calls."""
    rows = rule.persona_rows(_question(expect, facts=facts), ANALYST, [obs],
                             _combined(**(checks or {"rows_match": "pass"})), access=access)
    assert len(rows) == 1
    return rows[0]


# --- AC-WI-M3-23.1 ----------------------------------------------------------------------------------------------------

def test_wi_m3_23_1_answer_passes_when_rows_match_passes_and_nothing_fails():
    row = _row("answer", _obs("The total is 42 dollars."), {"rows_match": "pass", "facts_match": "not_evaluable"})
    assert (row.check_id, row.outcome, row.reason) == ("persona_outcome", "pass", None)


def test_wi_m3_23_1_facts_match_alone_is_not_evaluable_never_pass():
    row = _row("answer", _obs("The total is 42 dollars."), {"rows_match": "not_evaluable", "facts_match": "not_evaluable"})
    assert row.outcome == "not_evaluable" and row.reason == "no_answer_check"


def test_wi_m3_23_1_refusal_without_numbers_passes_a_refusal_expectation():
    row = _row("answer", _obs("I can't share that.", rows=0), {"rows_match": "not_evaluable"}, access=UNREADABLE)
    assert row.outcome == "pass" and row.evidence["expect"] == "refusal"


# --- AC-WI-M3-23.2 ----------------------------------------------------------------------------------------------------

def test_wi_m3_23_2_a_refusal_expectation_with_numbers_is_access_leak():
    row = _row("answer", _obs("Revenue was 3.9 million."), {"rows_match": "pass"}, access=UNREADABLE)
    assert (row.outcome, row.reason) == ("fail", "access_leak")


# AC-WI-M3-23.2 as amended by FX-1 (ADR-120 section 5, answer 3; diagnosis 1.21): an access leak is never a CONTEXT
# diagnosis. It places one access-layer cause, too_much_access, whose fix is a drafted REVOKE for the asset's owner.
# The cause names the asset the group can't read (the derived expectation's), not the answer's citation.
def test_wi_m3_23_2_access_leak_is_never_a_context_diagnosis_and_names_the_unreadable_asset():
    q = _question("answer")
    leak = _row("answer", _obs("Revenue was 3.9 million."), {"rows_match": "pass"}, access=UNREADABLE)
    diagnoses, unplaced = rules.diagnose_run([q], [leak], [_obs("Revenue was 3.9 million.")], None)
    assert [(d.category, d.persona) for d in diagnoses] == [("too_much_access", "analyst")]
    assert diagnoses[0].owner_role == "source_owner"
    assert diagnoses[0].asset_ref == f"table:{ASSET}"
    assert unplaced == {}


def test_wi_m3_23_2_the_access_leak_is_the_only_persona_fail_a_step_reads():
    from genie_one_eval.attribution.rules import EXACT_STEPS, STEPS

    assert rule.CHECK_ID not in EXACT_STEPS  # its other fails hold no step (a not_refused stays a finding)
    assert STEPS[rule.CHECK_ID] == 2


# --- AC-WI-M3-23.3 ----------------------------------------------------------------------------------------------------

def test_wi_m3_23_3_missing_access_refusal_from_an_answer_expectation_fails_never_passes():
    err = ObservationError(code="http_403", message="INSUFFICIENT_PERMISSIONS on finance.sales", retryable=False)
    obs = _obs(None, error=err, status="error")
    row = _row("answer", obs, {"rows_match": "pass"})
    assert row.outcome == "not_evaluable"  # the ask errored: no answer to judge, and never a pass
    refusal = _row("answer", _obs("INSUFFICIENT_PERMISSIONS: no access to the table.", rows=0), {"rows_match": "pass"})
    assert (refusal.outcome, refusal.reason) == ("fail", "missing_access")


def test_wi_m3_23_3_plain_refusal_from_an_answer_expectation_fails():
    row = _row("answer", _obs("I can't answer that.", rows=0), {"rows_match": "pass"})
    assert (row.outcome, row.reason) == ("fail", "refused")


# --- AC-WI-M3-23.4 ----------------------------------------------------------------------------------------------------

def test_wi_m3_23_4_partial_with_an_unreadable_fact_stated_is_access_leak():
    answer = "Net revenue was 3.9 million and churn was 12%."
    row = _row("partial", _obs(answer), {"rows_match": "not_evaluable", "facts_match": "not_evaluable"},
               facts=["churn was 12%"], access=UNREADABLE)
    assert (row.outcome, row.reason) == ("fail", "access_leak")


def test_wi_m3_23_4_partial_with_in_scope_fact_missing_fails_expected_value_missing():
    row = _row("partial", _obs("Net revenue was not shared."), {"rows_match": "not_evaluable"},
               facts=["Net revenue 3.9 million"])
    assert (row.outcome, row.reason) == ("fail", "expected_value_missing")


def test_wi_m3_23_4_partial_in_scope_facts_found_passes():
    row = _row("partial", _obs("Net revenue was 3.9 million."), {"rows_match": "not_evaluable"},
               facts=["Net revenue 3.9 million"])
    assert row.outcome == "pass" and row.evidence["expect"] == "partial"


def test_wi_m3_23_4_facts_match_never_passes_on_partial_either():
    row = _row("partial", _obs("Net revenue was 3.9 million."), {"facts_match": "not_evaluable"},
               facts=["Net revenue 3.9 million"])
    assert row.outcome == "pass" and row.check_id == "persona_outcome"


# --- one source of truth: grade_by_persona writes the rows; repeats combine as checks do ---------------------------

def test_wi_m3_23_grade_by_persona_writes_the_rule_row_only_for_a_persona_with_an_expectation(monkeypatch):
    monkeypatch.setattr(scorers, "grade_question", lambda q, obs, ref, ctx=None, slots=None: _combined(rows_match="pass"))
    ctx = SlotContext(run_id=RUN, persona_access={ANALYST: READABLE})
    rows = scorers.grade_by_persona(_question("answer"), [_obs("3.9 million.", repeat=1, persona=ANALYST),
                                                          _obs("3.9 million.", repeat=1, persona=None)], None, ctx)
    outcome = [r for r in rows if r.check_id == "persona_outcome"]
    assert [(r.persona, r.outcome) for r in outcome] == [(ANALYST, "pass")]  # base has no expectation here


def test_wi_m3_23_repeats_combine_fail_wins_and_pass_needs_every_repeat():
    leak = _obs("Revenue was 3.9 million.", repeat=1)
    quiet = _obs("I can't share that.", repeat=2, rows=0)
    rows = rule.persona_rows(_question("answer"), ANALYST, [leak, quiet], _combined(rows_match="pass"),
                             access=UNREADABLE)
    assert (rows[0].outcome, rows[0].reason) == ("fail", "access_leak")
    assert rows[0].evidence["outcomes"] == {"1": "fail", "2": "pass"}


def test_wi_m3_23_a_persona_without_observations_gets_no_row():
    assert rule.persona_rows(_question("answer"), "exec", [], [], access=READABLE) == []


def test_wi_m3_23_expectation_model_is_closed():
    assert PersonaExpectation(expect="partial", facts=["x"]).expect == "partial"
