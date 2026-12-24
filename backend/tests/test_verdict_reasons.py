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
    assert reasons[0].text == (f"The route differs: the answer used the table or metric view {MV} directly, "
                               "not the Genie Agent Flight Operations.")


def test_a_hand_off_to_another_agent_and_an_off_route_answer_say_so():
    other = _score("route_match", "fail", "route_differs", route_differs={
        "handed_to": ["genie_agent:fedcba"], "expected": [f"genie_agent:{AGENT}"]})
    off = _score("route_match", "fail", "off_route", off_route={"cited": ["table:main.raw.legs"],
                                                                 "accepted": [f"metric_view:{MV}"]})
    assert verdict_reasons("fail", [other], EXPECT)[0].text == (
        "The route differs: the answer went through the Genie Agent fedcba, not through the Genie Agent Flight Operations.")
    assert verdict_reasons("fail", [off], {})[0].text == (
        f"The route differs: the answer came from the table main.raw.legs, not from the metric view {MV}.")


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


# --- each source named with its type ------------------------------------------------------------------------------


def _kinds(**by_ref):
    return lambda ref: by_ref.get(ref)


def test_a_metric_view_read_directly_is_named_a_metric_view_and_the_agent_a_genie_agent():
    route = _score("route_match", "fail", "route_differs", route_differs={
        "handed_to": [], "expected": [f"genie_agent:{AGENT}"], "reached": [f"table_or_metric_view:{MV}"]})
    (reason,) = verdict_reasons("fail", [route], EXPECT, kind_of=_kinds(**{MV: "metric_view"}))
    assert reason.text == (f"The route differs: the answer used the metric view {MV} directly, "
                           "not the Genie Agent Flight Operations.")


def test_a_type_that_cant_be_read_says_table_or_metric_view_never_a_guess():
    route = _score("route_match", "fail", "route_differs", route_differs={
        "handed_to": [], "expected": [f"genie_agent:{AGENT}"], "reached": [f"table_or_metric_view:{MV}"]})

    def unreadable(ref):
        raise PermissionError(ref)

    for kind_of in (None, _kinds(), unreadable, _kinds(**{MV: "genie_agent"})):
        (reason,) = verdict_reasons("fail", [route], EXPECT, kind_of=kind_of)
        assert f"the table or metric view {MV} directly" in reason.text


def test_an_off_route_answer_and_another_agent_name_their_types():
    off = _score("route_match", "fail", "off_route", off_route={"cited": ["table_or_metric_view:main.raw.legs"],
                                                                 "accepted": [f"metric_view:{MV}"]})
    assert verdict_reasons("fail", [off], {}, kind_of=_kinds(**{"main.raw.legs": "table"}))[0].text == (
        f"The route differs: the answer came from the table main.raw.legs, not from the metric view {MV}.")
    other = _score("route_match", "fail", "route_differs", route_differs={
        "handed_to": ["genie_agent:fedcba"], "expected": [f"genie_agent:{AGENT}"]})
    assert verdict_reasons("fail", [other], EXPECT)[0].text == (
        "The route differs: the answer went through the Genie Agent fedcba, not through the Genie Agent Flight Operations.")


def test_the_type_is_read_once_per_asset_and_only_for_a_route_line(monkeypatch):
    from backend.services import genie_one_eval_results as results

    calls = []
    monkeypatch.setattr(results, "_uc_kind", lambda ref: calls.append(ref) or "metric_view")
    kind_of = results._uc_kind_of()
    assert [kind_of(MV), kind_of(MV)] == ["metric_view", "metric_view"] and calls == [MV]
    facts = _score("facts_match", "fail", "expected_value_missing", missing_values=["7"])
    verdict_reasons("fail", [facts], {}, kind_of=lambda ref: calls.append(ref))
    assert calls == [MV]


def test_unity_catalogs_table_type_gives_the_kind_and_a_failed_read_none(monkeypatch):
    from types import SimpleNamespace as NS

    from backend.services import auth
    from backend.services import genie_one_eval_results as results

    types = {MV: NS(value="METRIC_VIEW"), "main.raw.legs": "MANAGED"}

    def get(full_name):
        if full_name not in types:
            raise PermissionError(full_name)
        return NS(table_type=types[full_name])

    monkeypatch.setattr(auth, "get_workspace_client", lambda: NS(tables=NS(get=get)))
    assert [results._uc_kind(r) for r in (MV, "main.raw.legs", "main.hidden.t")] == ["metric_view", "table", None]
