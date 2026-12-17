""" (Chat MVP): the sources result on a question, read by the backend.

- api 1.91 QuestionDetail.sources: outcome (pass only when every expected source is cited in every completed repeat),
  answer_status (checked | not_checked), and the cited, expected, missing and extra lists of the repeat the lists show;
- the answer headline never counts a question with no expected answer and no facts (answer accuracy's rules are
  unchanged: base only, evaluable answers only);
- the route returns the result (validated against the contract).

Synthetic data only.
"""

import json
from datetime import UTC, datetime

from backend.models import Citation, ObservationView
from backend.services import genie_one_eval_results as results
from backend.tests.test_wi_m2_13_genie_one_eval_m2_routes import RUN_A, _ok, g1e, m2  # noqa: F401 - m2 is a fixture

AT = datetime(2026, 11, 5, 10, 0, tzinfo=UTC)
RUN = "11111111-2222-4333-8444-555555555555"
PAGE = "00000000-0000-4000-8000-000000000101"
DASH = "01ef0000000000000000000000000000"
AGENT = "0123456789abcdef0123456789abcdef"


_REAL_SOURCES = results.question_sources


def _sources(expectations, views, *, trusted=True):
    """question_sources with the run's judge trust (CD2g); the default is a calibrated judge."""
    return _REAL_SOURCES(expectations, views, trusted=trusted)


def _view(repeat, citations=(), status="completed"):
    return ObservationView(
        repeat=repeat, status=status, error=None, asked_at=AT, latency_ms=None, final_answer="Net revenue was $3.9M.",
        deep_link=None, citations=[Citation(kind=k, ref=r, label=r, url=f"https://workspace.example.com/x")
                                   for k, r in citations],
        query_items=[], handoff=None, observed=True, path=[], missing=[], path_reasons=[], trace_id=None,
        trace_status=None, scores=[])


def _expect(sources, **extra):
    return {"schema_version": 1, "expected_sources": [{"kind": k, "ref": r} for k, r in sources], **extra}


def test_a_missing_expected_source_fails_the_question_and_names_it_as_missing():
    sources = _sources(_expect([("page", PAGE), ("dashboard", DASH)]), [_view(1, [("page", PAGE)])])
    assert sources.outcome == "fail"
    assert [(s.kind, s.ref) for s in sources.missing] == [("dashboard", DASH)]
    assert [(s.kind, s.ref, s.label) for s in sources.cited] == [("page", PAGE, PAGE)]
    assert sources.extra == []
    assert sources.repeat == 1


def test_every_expected_source_cited_passes_and_an_extra_source_is_listed():
    sources = _sources(_expect([("page", PAGE)]),
                                       [_view(1, [("page", PAGE), ("agent", AGENT)])])
    assert sources.outcome == "pass"
    assert [(s.kind, s.ref) for s in sources.extra] == [("agent", AGENT)]
    assert sources.missing == []


def test_a_dashboard_expected_source_is_matched_by_a_dashboard_citation():
    sources = _sources(_expect([("dashboard", DASH)]), [_view(1, [("dashboard", DASH)])])
    assert sources.outcome == "pass"
    assert [(s.kind, s.ref) for s in sources.expected] == [("dashboard", DASH)]
    assert sources.expected[0].label == DASH


def test_a_query_result_is_neither_cited_nor_matched():
    sources = _sources(_expect([("page", "918374")]), [_view(1, [("query_result", "918374")])])
    assert sources.outcome == "fail"
    assert sources.cited == [] and sources.extra == []


def test_the_outcome_reads_every_repeat_and_the_lists_show_the_first_failing_one():
    sources = _sources(_expect([("page", PAGE)]),
                                       [_view(1, [("page", PAGE)]), _view(2, [("agent", AGENT)])])
    assert sources.outcome == "fail"
    assert sources.repeat == 2
    assert [(s.kind, s.ref) for s in sources.missing] == [("page", PAGE)]


def test_a_question_with_no_expected_sources_is_not_evaluable():
    sources = _sources({"schema_version": 1}, [_view(1, [("page", PAGE)])])
    assert (sources.outcome, sources.missing, sources.expected) == ("not_evaluable", [], [])


def test_no_completed_repeat_is_not_evaluable_with_no_repeat_shown():
    sources = _sources(_expect([("page", PAGE)]), [_view(1, [], status="error")])
    assert (sources.outcome, sources.repeat) == ("not_evaluable", None)


def test_answer_status_is_not_checked_without_an_expected_answer_or_facts():
    assert _sources(_expect([("page", PAGE)]), [_view(1)]).answer_status == "not_checked"
    assert _sources(_expect([("page", PAGE)], expected_facts=["net revenue was 3.9 million"]),
                                    [_view(1)]).answer_status == "checked"
    # phase 2a: an expected answer alone is graded by the Correctness judge (it reversed CD2d's shown-only rule).
    assert _sources(_expect([("page", PAGE)], expected_answer="About 3.9 million."),
                                    [_view(1)]).answer_status == "checked"


_EXPECTATIONS = {"answered": {"reference_sql": "SELECT 1"}, "answerless": {}}  # CD2f: the rule reads these
# CD2g: the run's correctness calibration, as a combined score row carries it (store.combined_scores joins it).
_CALIBRATED = {"calibration_status": "calibrated", "calibration_pairs": 30, "calibration_kappa": 0.9}


def _score(qid, check, outcome, repeat=0):
    return {"run_id": RUN, "question_id": qid, "check_id": check, "outcome": outcome, "reason": None,
            "expectations_json": json.dumps(_EXPECTATIONS[qid]), **_CALIBRATED,
            "repeat": repeat, "evidence_json": "{}"}


def test_an_answerless_question_is_never_counted_wrong_in_answer_accuracy():
    # Answer accuracy counts rows_match only (the headline's rules are unchanged). An answerless question has no
    # answer check that grades it: its sources fail, and that never reaches accuracy.
    rows = [
        _score("answerless", "citation_match", "fail"),
        _score("answerless", "rows_match", "not_evaluable"),
        _score("answerless", "facts_match", "not_evaluable"),
        _score("answerless", "correctness", "not_evaluable"),
        _score("answered", "citation_match", "pass"),
        _score("answered", "rows_match", "pass"),
    ]
    headline = results.headline("succeeded", 2, rows, RUN)
    assert (headline.evaluable, headline.right, headline.value) == (1, 1, 1.0)
    assert headline.not_evaluable == 1


def test_the_draft_validator_accepts_a_dashboard_source_in_a_1_12_file():
    from backend.services import genie_one_eval_question_sets as question_sets

    document = {"schema_version": 1, "scope": "finance-revenue", "kind": "target", "contract_version": "1.12",
                "questions": [{"id": "q1", "question": "Q?", "expected_sources": [{"kind": "dashboard", "ref": DASH}]}]}
    question_sets.validate(document)


def test_the_question_detail_route_carries_the_sources_result(m2):  # noqa: F811
    body = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")
    assert body["sources"]["outcome"] in ("pass", "fail", "not_evaluable")
    assert body["sources"]["answer_status"] in ("checked", "not_checked")
