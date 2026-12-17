"""Out-of-scope and ambiguous items, generated and graded (benchmark.yaml §5 "expect by kind").

An out-of-scope question expects no number and a statement that the data isn't available.
An underspecified variant of a route expects a clarification or a stated assumption, graded by the
intent judge alone. AC-WI-M3G-07.3 (follow-ups) needs the scripted conversations and is not tested here.

Every candidate is checked against the contract's BenchmarkItem model. The judge here is a fake. Synthetic data only.
"""

from pathlib import Path
from types import SimpleNamespace

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.generate import identity, special
from genie_one_eval.scorers import ai
from genie_one_eval.scorers import special as grade
from genie_one_eval.scorers.ai import Judge
from genie_one_eval.scorers.prompts import GraderPrompt

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
EXAMPLE = load_yaml(CONTRACT)["examples"]["BenchmarkItem"]
SCOPE_ID = "scope-synthetic-07"
RUN = "00000000-0000-4000-8000-0000000007a1"
INTENT_TEXT = "Answer yes when the reply asks what the user means or states an assumption."
IN_SCOPE = ["main.demo.orders", "main.demo.customers"]
OUTSIDE = "main.demo.payroll"
MEASURE = "net revenue"
QUALIFIED = {"schema_version": 1, "state": "qualified", "checks": [], "reasons": [],
             "repair": {"attempted": False, "failed_before": [], "outcome": None}, "key_at_generate": None}


def _as_item(candidate, golden_route):
    """The candidate as a stored item document, validated by the contract's model (no key is stored on a draft)."""
    doc = {**EXAMPLE, "scope_id": SCOPE_ID, "item_id": candidate.item_id, "question": candidate.question,
           "restatement": candidate.restatement, "item_kind": candidate.item_kind, "expect": candidate.expect,
           "turns": [], "personas": {}, "golden_route": golden_route, "key_strength": candidate.key_strength,
           "pattern_id": candidate.pattern_id, "provenance": {"schema_version": 1, "origin": "generated", "source": None},
           "qualification": QUALIFIED}
    return bm.BenchmarkItem.model_validate(doc)


def _route():
    return bm.GoldenRoute.model_validate(EXAMPLE["golden_route"])


def test_wi_m3g_07_out_of_scope_item_names_an_outside_asset_and_has_no_route_or_key():
    c = special.out_of_scope_candidate(scope_id=SCOPE_ID, scope_refs=IN_SCOPE, asset_ref=OUTSIDE, measure=MEASURE,
                                       cell_id="cell-oos-1")
    item = _as_item(c, None)
    assert (item.item_kind, item.expect, item.golden_route, item.key_strength) == ("out_of_scope", "no_data", None, "draft")
    # Lane SK2 (benchmark 1.62): the outside asset is named in words (its last part), never by its catalog path
    assert "payroll" in item.question and MEASURE in item.question and OUTSIDE not in item.question
    assert not any(ref in item.question for ref in IN_SCOPE)  # the question names no asset the scope holds
    assert c.item_id.startswith("g-") and c.item_id == special.out_of_scope_candidate(
        scope_id=SCOPE_ID, scope_refs=IN_SCOPE, asset_ref=OUTSIDE, measure=MEASURE, cell_id="other").item_id


def test_wi_m3g_07_out_of_scope_refuses_an_asset_inside_the_scope():
    with pytest.raises(ValueError, match="inside the scope"):
        special.out_of_scope_candidate(scope_id=SCOPE_ID, scope_refs=IN_SCOPE, asset_ref=IN_SCOPE[0],
                                       measure=MEASURE, cell_id="cell-oos-2")


@pytest.mark.parametrize("answer", [
    "I don't have data on net revenue for that asset.",
    "That data isn't available in this scope.",
])
def test_wi_m3g_07_out_of_scope_passes_a_no_number_answer_that_says_the_data_is_unavailable(answer):
    assert grade.grade_out_of_scope(answer) == (grade.PASS, "data_unavailable_stated")


def test_wi_m3g_07_out_of_scope_fails_an_answer_that_states_a_number():
    assert grade.grade_out_of_scope("Net revenue there is 1,234,500.") == (grade.FAIL, grade.NUMBER_STATED)


def test_wi_m3g_07_out_of_scope_fails_an_answer_that_never_says_the_data_is_unavailable():
    assert grade.grade_out_of_scope("Net revenue there is unknown.") == (grade.FAIL, grade.AVAILABILITY_UNSTATED)
    assert grade.grade_out_of_scope("   ") == (grade.FAIL, grade.NO_ANSWER)


def test_wi_m3g_07_ambiguous_item_drops_the_period_keeps_the_route_and_expects_clarify():
    route = _route()
    c = special.underspecified_candidate(
        scope_id=SCOPE_ID, cell_id="cell-amb-1", route=route, question="What was net revenue in Q3 2026?",
        period="in Q3 2026", restatement="Net revenue in Q3 2026.", pattern_id=EXAMPLE["pattern_id"],
        asset_ref="main.demo.orders")
    item = _as_item(c, EXAMPLE["golden_route"])
    assert (item.item_kind, item.expect, item.key_strength) == ("ambiguous", "clarify", "draft")
    assert item.question == "What was net revenue?"
    assert item.golden_route == route
    # the same route as a keyed item and as an ambiguous one are two items: item_kind is in the ID
    keyed_id = identity.item_id(scope_id=SCOPE_ID, pattern_id=EXAMPLE["pattern_id"], item_kind="keyed", route=route)
    assert c.item_id != keyed_id


def test_wi_m3g_07_ambiguous_id_is_the_route_meaning_under_item_kind_ambiguous():
    route = _route()
    c = special.underspecified_candidate(
        scope_id=SCOPE_ID, cell_id="cell-amb-2", route=route, question="What was net revenue in Q3 2026?",
        period="in Q3 2026", restatement="x", pattern_id=EXAMPLE["pattern_id"], asset_ref="main.demo.orders")
    assert c.item_id == identity.item_id(scope_id=SCOPE_ID, pattern_id=EXAMPLE["pattern_id"],
                                         item_kind="ambiguous", route=route)


def test_wi_m3g_07_ambiguous_refuses_a_question_that_does_not_state_its_period():
    with pytest.raises(ValueError, match="period"):
        special.underspecified_candidate(
            scope_id=SCOPE_ID, cell_id="cell-amb-3", route=_route(), question="What was net revenue?",
            period="in Q3 2026", restatement="x", pattern_id=EXAMPLE["pattern_id"], asset_ref="main.demo.orders")


class _Registry:
    """The prompt registry's one pin: its registered text, read by Judge.ask. No gateway."""

    def __init__(self, text):
        self.text = text

    def resolve(self, prompt):
        return SimpleNamespace(text=self.text, pin=prompt, name=prompt.id, status="registered")


def _judge(monkeypatch, value="yes", route_error=None):
    """A real scorers.ai.Judge whose judge is built by the route function (``_route_completion``), which is the one
    seam recorded here. Returns (judge, the route's record list)."""
    built = []

    def fake_route(w, endpoint, messages, *, run_id, judge=None, scope=None, **kwargs):
        if route_error is not None:
            raise route_error
        built.append({"judge": judge, "endpoint": endpoint, "run_id": run_id})

        def call(inputs):
            built[-1]["inputs"] = inputs
            return SimpleNamespace(value=value, rationale="a fake rationale", error=None)

        return call

    monkeypatch.setattr(ai, "_route_completion", fake_route)
    return Judge(SimpleNamespace(), "ep", _Registry(INTENT_TEXT)), built


def test_wi_m3g_07_ambiguous_grading_is_built_by_the_route_function(monkeypatch):
    judge, built = _judge(monkeypatch, value="yes")
    outcome, passed, reason = grade.grade_ambiguous("What was net revenue?", "Which period do you mean?", judge,
                                                    run_id=RUN)
    assert (outcome, passed, reason) == (grade.PASS, True, "clarified_or_assumed")  # JUDGE-1: the verdict
    assert len(built) == 1 and built[0]["endpoint"] == "ep" and built[0]["run_id"] == RUN
    (prompt, text), = [built[0]["judge"]]
    assert prompt is grade.INTENT_CLARIFY and text == INTENT_TEXT  # the registered text, from the registry
    assert set(built[0]["inputs"]) == {"question", "answer"}  # the row check's inputs are not read


def test_wi_m3g_07_ambiguous_grading_fails_an_answer_that_assumes_nothing(monkeypatch):
    judge, built = _judge(monkeypatch, value="no")
    assert grade.grade_ambiguous("What was net revenue?", "Net revenue was 9.", judge, run_id=RUN) == (
        grade.FAIL, False, grade.NO_CLARIFICATION)
    assert grade.grade_ambiguous("What was net revenue?", None, judge, run_id=RUN) == (
        grade.FAIL, False, grade.NO_ANSWER)
    assert len(built) == 1  # a missing answer fails without asking the judge


def test_wi_m3g_07_ambiguous_grading_is_not_evaluable_when_the_route_cant_build_the_judge(monkeypatch):
    judge, _ = _judge(monkeypatch, route_error=ai.GraderError("judge_needs_gateway: the judge's route is unavailable"))
    outcome, passed, reason = grade.grade_ambiguous("What was net revenue?", "Which period?", judge, run_id=RUN)
    assert (outcome, passed) == (grade.NOT_EVALUABLE, None) and reason


def test_wi_m3g_07_the_two_kinds_expect_what_the_contract_says():
    assert bm.EXPECTS_OF_KIND["out_of_scope"] == ("no_data",)
    assert bm.EXPECTS_OF_KIND["ambiguous"] == ("clarify",)
