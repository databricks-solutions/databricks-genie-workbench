"""(the question workspace): the run question's ground truth as the run asked it, and each completed
repeat's own sources by the one sources rule, on the server. Behaviour only. Synthetic data only."""

from backend.services import genie_one_eval_results as results
from backend.tests.test_wi_m2_13_genie_one_eval_m2_routes import RUN_A, _ok, g1e, m2  # noqa: F401 - fixtures
from backend.tests.test_wi_n_sources import AGENT, DASH, PAGE, _expect, _view

_sources = results.question_sources


def _rows(items):
    return [(s.kind, s.ref) for s in items]


def test_each_completed_repeat_has_its_own_missing_and_extra_sources():
    sources = _sources(_expect([("page", PAGE), ("dashboard", DASH)]), [
        _view(1, [("page", PAGE), ("dashboard", DASH)]),
        _view(2, [("page", PAGE), ("agent", AGENT)]),
    ], trusted=True)
    by = {r.repeat: r for r in sources.per_repeat}
    assert sorted(by) == [1, 2]
    assert (by[1].outcome, by[1].missing, by[1].extra) == ("pass", [], [])
    assert by[2].outcome == "fail"
    assert _rows(by[2].missing) == [("dashboard", DASH)]
    assert _rows(by[2].extra) == [("agent", AGENT)]
    # The question's own lists are unchanged: they still show the first failing repeat.
    assert sources.repeat == 2


def test_a_repeat_that_did_not_complete_has_no_sources_of_its_own():
    sources = _sources(_expect([("page", PAGE)]), [
        _view(1, [("page", PAGE)]), _view(2, [], status="incomplete"),
    ], trusted=True)
    assert [r.repeat for r in sources.per_repeat] == [1]


def test_with_no_countable_expected_source_each_repeat_is_not_evaluable_and_keeps_what_it_cited():
    sources = _sources(_expect([]), [_view(1, [("page", PAGE)])], trusted=True)
    assert sources.outcome == "not_evaluable"
    [only] = sources.per_repeat
    assert only.outcome == "not_evaluable"
    assert _rows(only.cited) == [("page", PAGE)]


def test_no_completed_repeat_has_no_per_repeat_sources():
    sources = _sources(_expect([("page", PAGE)]), [_view(1, [], status="error")], trusted=True)
    assert sources.per_repeat == []


def test_the_ground_truth_is_the_expected_answer_and_facts_the_run_recorded():
    truth = results.question_ground_truth(_expect([("page", PAGE)], expected_answer="About 3.9 million.",
                                                  expected_facts=["Net revenue is 3.9 million", "Refunds are out"]))
    assert truth.expected_answer == "About 3.9 million."
    assert truth.expected_facts == ["Net revenue is 3.9 million", "Refunds are out"]


def test_a_question_with_no_expected_answer_has_none_and_no_facts():
    truth = results.question_ground_truth(_expect([("page", PAGE)]))
    assert truth.expected_answer is None
    assert truth.expected_facts == []


def test_a_row_with_no_expectations_has_no_ground_truth():
    assert results.question_ground_truth({}) is None


def test_the_question_route_carries_the_ground_truth_and_per_repeat_sources(m2):  # noqa: F811
    body = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")
    assert "ground_truth" in body
    assert isinstance(body["sources"]["per_repeat"], list)
