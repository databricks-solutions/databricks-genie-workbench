"""Lane N (Chat MVP): the sources check, one rule for every reader.

- a citation matches an expected source when its kind names a source (rules/citations.py) and equals the expected
  kind, and its ref is equal (case and backticks ignored);
- the sources check passes only when every expected source is cited, and its missing and extra lists come from
  the same rule (rules/sources.py ``source_diff``), never a second formula;
- a question with no expected answer and no facts has no answer check: it is graded on its sources only, and its
  answer reads not checked (rules/sources.py ``answer_status``);
- a Lakeview dashboard link is cited as ``dashboard`` (observation 1.19), so a dashboard expected source can match.

Synthetic data only. No test calls a model.
"""

from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Citation, Observation, classify_url
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.rules.citations import names_a_source
from genie_one_eval.rules.answer import answer_status
from genie_one_eval.rules.sources import Source, matches_source, ref_key, source_diff
from genie_one_eval.scorers.facts import correctness, facts_match
from genie_one_eval.scorers.ai import FakeGrader
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.sources import citation_match

RUN = "11111111-2222-4333-8444-555555555555"
AT = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
HOST = "workspace.example.com"
DASH = "01ef0000000000000000000000000000"
PAGE = "00000000-0000-4000-8000-000000000101"
MV = "main.finance.mv_revenue"
AGENT = "0123456789abcdef0123456789abcdef"


def _cite(kind, ref, label=None):
    return Citation(kind=kind, ref=ref, label=label or ref, url=f"https://{HOST}/x")


def _obs(citations=(), repeat=1, status="completed"):
    return Observation(run_id=RUN, question_id="q1", repeat=repeat, identity="app", status=status, asked_at=AT,
                       polls=1, final_answer="Net revenue was $3.9M.", citations=list(citations), result=[])


def _q(sources, **kw):
    return Question(id="q1", question="What was net revenue last quarter?",
                    expected_sources=[ExpectedSource(kind=k, ref=r) for k, r in sources], **kw)


def _ctx():
    return SlotContext(run_id=RUN, llm_endpoint=None, grader=FakeGrader(), metadata=None)


# --- the one rule: which kinds name a source, and when a citation matches an expected source ----------------------


def test_only_the_source_kinds_name_a_source_and_a_dashboard_is_one():
    assert [names_a_source(k) for k in ("agent", "table_or_metric_view", "page", "web", "dashboard")] == [True] * 5
    assert [names_a_source(k) for k in ("query_result", "conversation", "unknown")] == [False] * 3


def test_a_dashboard_citation_matches_a_dashboard_expected_source_by_one_key():
    assert matches_source("dashboard", DASH.upper(), "dashboard", DASH)
    assert not matches_source("page", DASH, "dashboard", DASH)  # the kind is part of the key


@pytest.mark.parametrize("kind", ["query_result", "conversation", "unknown"])  # A snippet is a source
def test_a_non_source_citation_never_matches_even_with_the_same_ref(kind):
    assert not matches_source(kind, "918374", kind, "918374")
    assert not matches_source(kind, "918374", "page", "918374")


def test_refs_compare_without_case_or_backticks():
    assert ref_key("`MAIN.Finance.MV_revenue`") == ref_key(MV)


# --- the one diff: cited, expected, missing and extra come from the same rule ------------------------------------


def test_the_diff_lists_missing_and_extra_by_the_rule():
    expected = [Source("page", PAGE), Source("dashboard", DASH)]
    cited = [_cite("page", PAGE, "Revenue"), _cite("agent", AGENT, "Sales agent"), _cite("query_result", "918374")]
    diff = source_diff(expected, cited)
    assert [(s.kind, s.ref) for s in diff.cited] == [("page", PAGE), ("agent", AGENT)]
    assert [(s.kind, s.ref) for s in diff.missing] == [("dashboard", DASH)]
    assert [(s.kind, s.ref) for s in diff.extra] == [("agent", AGENT)]
    assert [(s.kind, s.ref, s.label) for s in diff.expected] == [("page", PAGE, "Revenue"), ("dashboard", DASH, None)]


def test_the_diff_of_a_complete_match_has_nothing_missing_or_extra():
    diff = source_diff([Source("table_or_metric_view", MV)], [_cite("table_or_metric_view", MV.upper())])
    assert diff.missing == [] and diff.extra == []


def test_one_required_source_missing_is_not_a_substitution():
    diff = source_diff([Source("page", PAGE), Source("dashboard", DASH)], [Source("page", PAGE)])
    assert [(s.kind, s.ref) for s in diff.missing] == [("dashboard", DASH)]
    assert not diff.extra


# --- the sources check: every expected source must be cited -----------------------------------------------------


def test_a_missing_source_is_never_a_pass():
    q = _q([("page", PAGE), ("table_or_metric_view", MV)])
    s = citation_match(_obs([_cite("page", PAGE)]), q)
    assert (s.outcome, s.reason) == ("fail", "expected_source_not_cited")
    assert s.evidence["missing"] == [["table_or_metric_view", MV]]
    assert s.evidence["extra"] == []


def test_every_expected_source_cited_passes():
    q = _q([("page", PAGE), ("table_or_metric_view", MV)])
    s = citation_match(_obs([_cite("page", PAGE), _cite("table_or_metric_view", MV)]), q)
    assert (s.outcome, s.reason) == ("pass", None)
    assert s.evidence["missing"] == []


def test_a_list_of_alternatives_fails_unless_each_is_cited():
    q = _q([("agent", AGENT), ("page", PAGE)])
    assert citation_match(_obs([_cite("agent", AGENT)]), q).outcome == "fail"


def test_a_query_result_citation_is_not_a_source_even_when_the_ids_match():
    q = _q([("page", "918374")])
    s = citation_match(_obs([_cite("query_result", "918374")]), q)
    assert (s.outcome, s.reason) == ("fail", "expected_source_not_cited")
    assert s.evidence["extra"] == []  # a query result is not a cited source, so not an extra either


def test_a_snippet_expectation_of_an_earlier_file_is_shown_but_never_missing():
    # The lead's CD2a, as amends it: a snippet names a source, but its match isn't ruled, so it is shown in
    # expected and never counts as missing.
    q = _q([("snippet", "00000000-0000-4000-8000-000000000003"), ("page", PAGE)])
    s = citation_match(_obs([_cite("page", PAGE)]), q)
    assert s.outcome == "pass"
    assert s.evidence["missing"] == []
    assert s.evidence["expected"] == [["snippet", "00000000-0000-4000-8000-000000000003"], ["page", PAGE]]


def test_a_question_whose_only_expectation_is_a_snippet_is_not_evaluable():
    q = _q([("snippet", "00000000-0000-4000-8000-000000000003")])
    s = citation_match(_obs([_cite("snippet", "00000000-0000-4000-8000-000000000003")]), q)
    assert s.outcome == "not_evaluable"


def test_an_earlier_file_with_a_snippet_expected_source_still_loads():
    from genie_one_eval.contracts.question_set import parse_question_set

    doc = {"schema_version": 1, "scope": "finance-revenue", "kind": "target", "contract_version": "1.11",
           "questions": [{"id": "q1", "question": "Q?", "expected_sources": [
               {"kind": "snippet", "ref": "00000000-0000-4000-8000-000000000003"}]}]}
    assert parse_question_set(doc).questions[0].expected_sources[0].kind == "snippet"


def test_a_dashboard_expected_source_is_matched_by_a_dashboard_citation():
    q = _q([("dashboard", DASH)])
    s = citation_match(_obs([_cite("dashboard", DASH.upper())]), q)
    assert (s.outcome, s.reason) == ("pass", None)
    assert s.evidence["matched"] == {"kind": "dashboard", "ref": DASH}


def test_an_extra_source_is_reported_but_does_not_fail_a_complete_match():
    q = _q([("page", PAGE)])
    s = citation_match(_obs([_cite("page", PAGE), _cite("agent", AGENT)]), q)
    assert s.outcome == "pass"
    assert s.evidence["extra"] == [["agent", AGENT]]


def test_no_expected_sources_is_not_evaluable():
    assert citation_match(_obs([_cite("page", PAGE)]), _q([])).outcome == "not_evaluable"


# --- observation 1.19: a Lakeview dashboard link is a dashboard citation ----------------------------------------


def test_a_lakeview_dashboard_link_is_cited_as_a_dashboard_by_its_id():
    assert classify_url(f"https://{HOST}/sql/dashboardsv3/{DASH.upper()}/published", HOST) == ("dashboard", DASH)
    assert classify_url(f"https://{HOST}/sql/dashboardsv3/{DASH}?o=1", HOST) == ("dashboard", DASH)


def test_a_dashboard_path_without_a_32_hex_id_stays_unknown():
    assert classify_url(f"https://{HOST}/sql/dashboardsv3/not-an-id", HOST)[0] == "unknown"


# --- an answerless question: no expected answer and no facts ---------------------------------------------------


def test_a_question_with_neither_answer_nor_facts_has_no_answer_check_and_is_not_checked():
    q = _q([("page", PAGE)])
    assert answer_status({"expected_facts": q.expected_facts}, trusted=True) == "not_checked"
    obs = _obs([_cite("page", PAGE)])
    grader = FakeGrader()
    ctx = SlotContext(run_id=RUN, llm_endpoint=None, grader=grader, metadata=None)
    (facts,) = facts_match(q, [obs], ctx)
    assert facts.outcome == "not_evaluable"
    (score,) = correctness(q, [obs], ctx)
    assert score.outcome == "not_evaluable" and grader.calls == []


def test_confirmed_facts_or_an_expected_answer_make_the_answer_checked_by_the_trusted_judge():
    # CD2d (and CD2g): the answer is graded through its confirmed facts, by the one rule. ADR-112 phase 2a: a text answer
    # alone (MLflow's expected_response) is graded by the Correctness judge. Lane B8: either reads checked,
    # calibrated or not (human ground truth decides).
    for trusted in (True, False):
        assert answer_status({"expected_facts": ["net revenue was about 3.9 million"]}, trusted=trusted) == "checked"
        assert answer_status({"expected_answer": "About 3.9 million."}, trusted=trusted) == "checked"
    assert answer_status({"expected_facts": ["  "]}, trusted=True) == "not_checked"
