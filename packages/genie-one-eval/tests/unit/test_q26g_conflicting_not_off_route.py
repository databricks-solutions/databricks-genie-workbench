"""An answer that went off its route, or never reached its expected source (from package/diagnosis.yaml 1.17): an
expected source, is never diagnosed as conflicting definitions. The walk's question was handed to an out-of-scope
Genie Agent, cited no expected source, and its repeats differed; it read "Conflicting definitions · Found the right
sources". Synthetic names only."""

from __future__ import annotations

from genie_one_eval.attribution.rules import NO_RULE, NotPlaced

from .test_wi_m2_09_rules import AGENT, MV, TBL, cite, obs, passing, row, run, with_rows

CONFLICTING = row("consistency", "fail", "answer_and_citations_differ", repeat=0, conflicting=True)
NOT_CITED = row("citation_match", "fail", "expected_source_not_cited")
OFF_ROUTE = row("route_match", "fail", "off_route", cited=[f"agent:{AGENT}"], accepted=[f"metric_view:{MV}"])


def _category(result):
    return result.category if not isinstance(result, NotPlaced) else result


def test_q26g_repeats_that_differ_but_never_cited_the_expected_source_are_not_conflicting_definitions():
    rows = with_rows(passing(1) + passing(2), NOT_CITED, NOT_CITED.model_copy(update={"repeat": 2}), CONFLICTING)
    result = run(rows, [obs(1, [cite("agent", AGENT)]), obs(2, [cite("agent", AGENT)])])
    assert _category(result) != "conflicting_definitions"
    assert result == NotPlaced(NO_RULE)  # the expected source missed: step 2 is held, no category claimed


def test_q26g_an_off_route_answer_never_reads_as_conflicting_definitions():
    rows = with_rows(passing(1) + passing(2), OFF_ROUTE, CONFLICTING)
    assert _category(run(rows, [obs(1, [cite("table_or_metric_view", MV)]), obs(2, [cite("agent", AGENT)])])) != "conflicting_definitions"


def test_q26g_a_cited_source_that_differs_is_not_conflicting_when_the_route_went_off():
    rows = with_rows(passing(1), NOT_CITED, OFF_ROUTE)
    assert _category(run(rows, [obs(1, [cite("table_or_metric_view", TBL)])])) != "conflicting_definitions"


def test_q26g_repeats_that_cited_the_expected_source_and_still_differ_stay_conflicting_definitions():
    rows = with_rows(passing(1) + passing(2), CONFLICTING)
    result = run(rows, [obs(1, [cite("table_or_metric_view", MV)]), obs(2, [cite("table_or_metric_view", TBL)])])
    assert _category(result) == "conflicting_definitions"
