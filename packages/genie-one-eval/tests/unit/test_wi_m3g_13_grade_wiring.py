"""The rubric judges, relay_match and key adjudication run inside grade_question.

Synthetic data only. No test calls a model: every judge is a FakeGrader, or the evaluate-path Requests recorder."""

from __future__ import annotations

from genie_one_eval.contracts.score import Score
from genie_one_eval.report.scorecard import CHECKS
from genie_one_eval.scorers import BUILT, grade_question
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.scorers.feedback import feedback_for, prompts_used
from genie_one_eval.scorers.judges import Requests
from genie_one_eval.scorers.reference_wrong import KeyVerdict, key_verdicts
from genie_one_eval.scorers.rubric import rubric_check_id
from genie_one_eval.scorers.slots import ALL_SLOTS

from .test_wi_m3g_13_rubric_and_key_adjudication import COLUMNS, ITEM_A, ITEM_B, RUN, _obs, _pick, _q

REFERENCE = ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]])


def _ctx(grader=None, items=(), endpoint="databricks-x", reference=REFERENCE):
    return SlotContext(run_id=RUN, llm_endpoint=endpoint, grader=grader, references={"g-0001": reference},
                       rubric_items=tuple(items))


def _checks(scores, prefix):
    return [s for s in scores if s.check_id.startswith(prefix)]


def test_wi_m3g_13_relay_match_is_bound_and_in_the_slot_model():
    assert "relay_match" in BUILT
    assert "relay_match" in {s.check_id for s in ALL_SLOTS}


def test_wi_m3g_13_a_routing_key_gets_a_relay_row_and_no_reference_wrong_judge():
    grader = FakeGrader()
    scores = grade_question(_q("routing"), [_obs("3900000.00", repeat=1)], REFERENCE, _ctx(grader))
    relay = {(s.repeat, s.outcome, s.reason) for s in scores if s.check_id == "relay_match"}
    assert (1, "pass", None) in relay
    (wrong,) = [s for s in scores if s.check_id == "reference_wrong" and s.repeat == 1]
    assert (wrong.outcome, wrong.reason) == ("not_evaluable", "routing_key")
    assert grader.calls == []  # the adjudication never runs on a routing key


def test_wi_m3g_13_a_relay_mismatch_is_a_relay_finding_on_its_own_row():
    scores = grade_question(_q("routing"), [_obs("4100000.00", repeat=1)], REFERENCE, _ctx())
    (relay,) = [s for s in scores if s.check_id == "relay_match" and s.repeat == 1]
    assert (relay.outcome, relay.reason, relay.grader_kind) == ("fail", "relay_mismatch", "exact")


def test_wi_m3g_13_a_governed_item_gets_no_relay_row():
    scores = grade_question(_q("governed"), [_obs("3900000.00", repeat=1)], REFERENCE, _ctx(FakeGrader()))
    assert not [s for s in scores if s.check_id == "relay_match"]


def test_wi_m3g_13_rubric_items_of_the_context_run_as_one_judge_each():
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, "one sentence"))
    scores = grade_question(_q("governed"), [_obs(repeat=1), _obs(repeat=2)], REFERENCE,
                            _ctx(grader, items=[ITEM_A, ITEM_B]))
    rubric = _checks(scores, "rubric:")
    assert {s.check_id for s in rubric} == {rubric_check_id(ITEM_A), rubric_check_id(ITEM_B)}
    assert {s.outcome for s in rubric if s.repeat > 0} == {"pass"}  # JUDGE-1: the verdict is the outcome
    assert {s.outcome for s in rubric if s.repeat == 0} == {"pass"}
    assert [fields["rubric_item"] for _, fields, _ in grader.calls].count(ITEM_A) == 2  # one per repeat


def test_wi_m3g_13_no_rubric_items_in_the_context_means_no_rubric_rows():
    scores = grade_question(_q("governed"), [_obs(repeat=1)], REFERENCE, _ctx(FakeGrader()))
    assert _checks(scores, "rubric:") == []


def test_wi_m3g_13_rubric_items_are_in_no_measure():
    assert CHECKS["rubric:<rubric_id>"] == ("ai", None, True)


def test_wi_m3g_13_each_rubric_item_is_its_own_request_on_the_evaluate_path():
    # The evaluate path's requests are keyed by (question, repeat, check): two items on one repeat are two judges.
    requests = Requests()
    grade_question(_q("governed"), [_obs(repeat=1)], REFERENCE, _ctx(requests, items=[ITEM_A, ITEM_B]))
    keys = sorted(key[2] for key in requests.asked)
    assert keys == sorted([rubric_check_id(ITEM_A), rubric_check_id(ITEM_B)])
    assert {asked.prompt.id for asked in requests.asked.values()} == {"rubric"}


def test_wi_m3g_13_a_rubric_row_is_feedback_with_its_prompt_on_the_evaluate_path():
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(False, "no period named"))
    scores = grade_question(_q("governed"), [_obs(repeat=1)], REFERENCE, _ctx(grader, items=[ITEM_A]))
    (row,) = [s for s in scores if s.check_id == rubric_check_id(ITEM_A) and s.repeat == 1]
    assert prompts_used(scores).get("rubric") == "rubric@1"  # the prompt the row's feedback names is a known one
    feedback = feedback_for(row, "evaluation-1", "databricks-x")
    assert feedback.name == rubric_check_id(ITEM_A)
    assert feedback.metadata["g1e.prompt"] == "rubric@1"


def test_wi_m3g_13_a_wrong_key_pick_on_a_generated_item_is_a_key_verdict():
    question = _q("certified")
    scores = grade_question(question, [_obs("4100000.00", repeat=1)], REFERENCE, _ctx(_pick("reference_wrong")))
    assert key_verdicts(scores, [question]) == [KeyVerdict(item_id="g-0001", pattern_id="net_revenue:aggregation")]


def test_wi_m3g_13_no_key_verdict_for_another_pick_or_a_routing_key():
    question = _q("certified")
    scores = grade_question(question, [_obs("4100000.00", repeat=1)], REFERENCE, _ctx(_pick("genie_one_correct")))
    assert key_verdicts(scores, [question]) == []
    routing = _q("routing")
    scores = grade_question(routing, [_obs("4100000.00", repeat=1)], REFERENCE,
                            _ctx(_pick("reference_wrong")))
    assert key_verdicts(scores, [routing]) == []
