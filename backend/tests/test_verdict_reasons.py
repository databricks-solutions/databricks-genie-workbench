"""api 1.232: why a run's Wrong answer is wrong, one line per missed requirement (services/genie_one_eval_verdict_reasons).
Synthetic data only."""

from types import SimpleNamespace

from backend.services.genie_one_eval_verdict_reasons import verdict_reasons

AGENT = "0123456789abcdef0123456789abcdef"
MV = "main.flights.flight_operations"
EXPECT = {"expected_sources": [{"kind": "agent", "ref": AGENT, "name": "Flight Operations"}]}


def _score(check_id, outcome, reason=None, repeat=1, **evidence):
    return SimpleNamespace(check_id=check_id, outcome=outcome, reason=reason, repeat=repeat, evidence=evidence)


def test_a_missed_route_names_what_the_answer_reached_and_the_agent_by_its_kept_name():
    route = _score("route_match", "fail", "route_differs", route_differs={
        "handed_to": [], "expected": [f"genie_agent:{AGENT}"],
        "reached": ["query_result:2ffc12", f"table_or_metric_view:{MV}"]})
    reasons = verdict_reasons("fail", [route], EXPECT)
    assert [(r.check_id, r.reason) for r in reasons] == [("route_match", "route_differs")]
    assert reasons[0].text == f"The route differs: the answer came from {MV}, not through Flight Operations."


def test_a_hand_off_to_another_agent_and_an_off_route_answer_say_so():
    other = _score("route_match", "fail", "route_differs", route_differs={
        "handed_to": ["genie_agent:fedcba"], "expected": [f"genie_agent:{AGENT}"]})
    off = _score("route_match", "fail", "off_route", off_route={"cited": ["table:main.raw.legs"],
                                                                 "accepted": [f"metric_view:{MV}"]})
    assert verdict_reasons("fail", [other], EXPECT)[0].text == (
        "The route differs: the answer went through fedcba, not through Flight Operations.")
    assert verdict_reasons("fail", [off], {})[0].text == (
        f"The route differs: the answer came from main.raw.legs, not from {MV}.")


def test_missing_values_and_the_judge_in_our_own_words_never_its_prose():
    facts = _score("facts_match", "fail", "expected_value_missing", missing_values=["1,407,647"])
    assert verdict_reasons("fail", [facts], {})[0].text == "The answer doesn't state 1,407,647."
    judge = _score("correctness", "fail", None, verdict="fail", rationale="It mentions an unpublished total.")
    (reason,) = verdict_reasons("fail", [judge], {})
    assert reason.check_id == "correctness" and "unpublished" not in reason.text


def test_no_reasons_for_a_right_answer_or_from_the_combined_rows():
    route = _score("route_match", "fail", "route_differs", route_differs={"handed_to": [], "expected": []})
    assert verdict_reasons("pass", [route], EXPECT) is None
    assert verdict_reasons("fail", [_score("route_match", "fail", "route_differs", repeat=0)], EXPECT) == []
