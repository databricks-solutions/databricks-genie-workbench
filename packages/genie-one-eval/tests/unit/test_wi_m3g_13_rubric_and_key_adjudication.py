"""Rubric judges and key adjudication on generated items (package/diagnosis.yaml 1.7,
package/benchmark.yaml 1.24, package/scope.yaml rubric_items).

Synthetic data only. No test calls a model: every judge is a FakeGrader."""

from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Citation, Column, Observation, QueryItem, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.ai import FakeGrader, GraderError, Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.scorers.reference_wrong import key_adjudication, reference_wrong, relay_match
from genie_one_eval.scorers.rubric import (
    RUBRIC_JUDGE, rubric_check_id, rubric_id, rubric_items_of, rubric_scores,
)

RUN = "77777777-3333-4444-8555-666666666666"
AT = datetime(2026, 11, 21, 9, 0, tzinfo=timezone.utc)
COLUMNS = [{"name": "net", "type_text": "DECIMAL(12,2)"}]
ITEM_A = "must state the fiscal period"
ITEM_B = "must cite the metric view"


def _obs(value="3900000.00", repeat=1, status="completed", answer=None):
    return Observation(
        run_id=RUN, question_id="g-0001", repeat=repeat, identity="app", status=status, asked_at=AT, polls=2,
        final_answer=answer if answer is not None else f"Net revenue was **${value}** for FY26 Q3.",
        query_items=[QueryItem(item_id="i1", sql="SELECT sum(net) FROM main.finance.mv_revenue")],
        result=[QueryResult(item_id="i1", columns=[Column(name="net", type_text="DECIMAL(12,2)")], row_count=1,
                            rows_sample=[[value]], rows_hash="h")],
        citations=[Citation(kind="table_or_metric_view", ref="main.finance.mv_revenue", label="mv",
                            url="https://workspace.example.com/x/mv")],
    )


def _q(key_strength="governed", **kw):
    kw.setdefault("reference_sql", "SELECT sum(net) FROM main.finance.mv_revenue")
    return Question(id="g-0001", question="What was net revenue last quarter?", key_strength=key_strength,
                    pattern_id="net_revenue:aggregation", **kw)


def _ctx(grader=None, reference=ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]]), endpoint="databricks-x"):
    return SlotContext(run_id=RUN, llm_endpoint=endpoint, grader=grader, references={"g-0001": reference})


def _pick(choice, rationale="the reference sums gross sales"):
    return FakeGrader(answer=lambda prompt, fields: Verdict(False, rationale, pick=choice))


def _yes_no(passed):
    return FakeGrader(answer=lambda prompt, fields: Verdict(passed, "one sentence"))


# --- AC-WI-M3G-13.1: each rubric item is one judge, its verdict the outcome (JUDGE-1) ----------------


def test_wi_m3g_13_each_rubric_item_becomes_one_judge_with_its_verdict():
    grader = _yes_no(True)
    rows = rubric_scores(_q(), [_obs()], [ITEM_A, ITEM_B], _ctx(grader))
    assert [r.check_id for r in rows] == [rubric_check_id(ITEM_A), rubric_check_id(ITEM_B)]
    assert all(r.outcome == "pass" and r.grader_kind == "ai" for r in rows)
    assert all(r.evidence["verdict"] == "pass" for r in rows)
    assert {r.grader_ref for r in rows} == {RUBRIC_JUDGE.ref}
    # diagnosis 1.10: the rule's own text is in the evidence, so a reader shows it in words, never its id.
    assert [(r.evidence["rubric_id"], r.evidence["rubric_item"]) for r in rows] == [
        (rubric_check_id(ITEM_A).removeprefix("rubric:"), ITEM_A), (rubric_check_id(ITEM_B).removeprefix("rubric:"), ITEM_B)]


def test_wi_m3g_13_each_judge_is_asked_about_its_own_item_only():
    grader = _yes_no(False)
    rows = rubric_scores(_q(), [_obs()], [ITEM_A, ITEM_B], _ctx(grader))
    assert [fields["rubric_item"] for _, fields, _ in grader.calls] == [ITEM_A, ITEM_B]
    assert set(grader.calls[0][1]) == {"rubric_item", "question", "answer"}
    assert [r.evidence["verdict"] for r in rows] == ["fail", "fail"]  # a no is a fail, a yes a pass
    assert [r.outcome for r in rows] == ["fail", "fail"]  # JUDGE-1: and the verdict is the outcome


def test_wi_m3g_13_rubric_id_is_r_plus_the_first_12_hex_of_the_sha256_of_the_item_text():
    assert rubric_id(ITEM_A) == "r-bc07cfc5f7a1"
    assert rubric_id(ITEM_B) == "r-47bb99122835"
    assert rubric_check_id(ITEM_A) == "rubric:r-bc07cfc5f7a1"
    assert rubric_id(ITEM_A + " ") != rubric_id(ITEM_A)  # the item's text, as written


def test_wi_m3g_13_a_repeated_item_is_one_judge():
    assert rubric_items_of([ITEM_A, ITEM_B, ITEM_A]) == [ITEM_A, ITEM_B]
    grader = _yes_no(True)
    rows = rubric_scores(_q(), [_obs()], [ITEM_A, ITEM_A], _ctx(grader))
    assert len(rows) == 1 and len(grader.calls) == 1


def test_wi_m3g_13_a_judge_error_or_no_endpoint_is_not_evaluable_with_the_reason():
    def fails(prompt, fields):
        raise GraderError("TimeoutError: no verdict after 2 attempts")

    (s,) = rubric_scores(_q(), [_obs()], [ITEM_A], _ctx(FakeGrader(answer=fails)))
    assert (s.outcome, s.reason) == ("not_evaluable", "grader_error")
    (s,) = rubric_scores(_q(), [_obs()], [ITEM_A], _ctx(_yes_no(True), endpoint=None))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_llm_endpoint")
    (s,) = rubric_scores(_q(), [_obs(status="error")], [ITEM_A], _ctx(_yes_no(True)))
    assert (s.outcome, s.reason) == ("not_evaluable", "repeat_error")


def test_wi_m3g_13_the_same_judge_gives_the_same_rows_on_a_rerun():
    first = rubric_scores(_q(), [_obs(), _obs(repeat=2)], [ITEM_A, ITEM_B], _ctx(_yes_no(True)))
    again = rubric_scores(_q(), [_obs(), _obs(repeat=2)], [ITEM_A, ITEM_B], _ctx(_yes_no(True)))
    assert [r.model_dump() for r in first] == [r.model_dump() for r in again]


# --- AC-WI-M3G-13.2: "is the reference wrong?" on a generated item; key wrong retires it ----------


def test_wi_m3g_13_a_failed_row_check_on_a_generated_item_runs_the_adjudication():
    grader = _pick("reference_wrong")
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(grader))
    assert len(grader.calls) == 1 and s.outcome == "fail"  # JUDGE-1: a reference_wrong pick fails


def test_wi_m3g_13_a_reference_wrong_pick_on_a_generated_item_is_key_wrong_for_the_scope_owners():
    grader = _pick("reference_wrong")
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(grader))
    decision = key_adjudication(s, _q())
    assert decision is not None
    assert (decision.item_id, decision.pattern_id, decision.retired_as) == ("g-0001", "net_revenue:aggregation", "key_wrong")


@pytest.mark.parametrize("choice", ["genie_one_correct", "reference_right", "both_right", "neither", "none_of_these"])
def test_wi_m3g_13_any_other_pick_on_a_generated_item_is_not_key_wrong(choice):
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(_pick(choice)))
    assert key_adjudication(s, _q()) is None


@pytest.mark.parametrize("key", ["governed", "corroborated", "defined", "certified"])
def test_wi_m3g_13_a_key_adjudication_needs_a_generated_item_and_a_judged_pick(key):
    (s,) = reference_wrong(_q(key), [_obs("4100000.00")], _ctx(_pick("reference_wrong")))
    assert key_adjudication(s, _q(key)) is not None
    hand_written = _q(key_strength=None)
    assert key_adjudication(s, hand_written) is None
    failed = _ctx(_pick("reference_wrong"), endpoint=None)
    (no_grade,) = reference_wrong(_q(key), [_obs("4100000.00")], failed)
    assert key_adjudication(no_grade, _q(key)) is None


# --- AC-WI-M3G-13.3: a routing key is never adjudicated; a mismatch is a relay finding ----------


def test_wi_m3g_13_a_routing_key_never_runs_the_adjudication():
    grader = _pick("reference_wrong")
    (s,) = reference_wrong(_q("routing"), [_obs("4100000.00")], _ctx(grader))
    assert grader.calls == []
    assert (s.outcome, s.reason) == ("not_evaluable", "routing_key")


def test_wi_m3g_13_a_routing_key_is_never_keyed_key_wrong_even_if_a_pick_says_so():
    # A judged reference_wrong score on a routing item (one that the check itself never produces): the
    # decision still refuses it.
    s = Score(run_id=RUN, question_id="g-0001", repeat=1, check_id="reference_wrong", outcome="fail",
              grader_kind="ai", evidence={"pick": "reference_wrong"})
    assert key_adjudication(s, _q("routing")) is None


def test_wi_m3g_13_a_routing_key_whose_rows_mismatch_is_a_relay_finding():
    s = relay_match(_q("routing"), _obs("4100000.00"), _ctx(_pick("neither")))
    assert (s.check_id, s.outcome, s.reason, s.grader_kind) == ("relay_match", "fail", "relay_mismatch", "exact")


def test_wi_m3g_13_a_routing_key_whose_rows_match_passes_relay_and_makes_no_grader_call():
    grader = _pick("neither")
    s = relay_match(_q("routing"), _obs("3900000.00"), _ctx(grader))
    assert (s.outcome, s.reason) == ("pass", None)
    assert grader.calls == []


def test_wi_m3g_13_relay_match_is_for_routing_keys_only():
    assert relay_match(_q("governed"), _obs(), _ctx()) is None
