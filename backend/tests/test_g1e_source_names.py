"""(the MVP walk's source names; question_set and api 1.17): an expected source's optional name.

- A benchmark record keeps a source's name and reads it back; a source with none is stored as before.
- (A CSV cell's bare three-part name is its own name: test_g1e_benchmark_csv. accept_answer's name, the citation's label,
  and a draft's name through its saved version: test_g1e_benchmarks.)
- The sources check shows each expected source's name in its lists, joined by kind and ref, and never matches on it.

Synthetic data only."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.scorers.sources import citation_match

from backend.models import Citation, ObservationView
from backend.services import genie_one_eval_results as results
from backend.tests._g1e_fakes import RUN_A
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.datasets import mlflow_uc

AT = datetime(2026, 12, 4, 10, tzinfo=UTC)
AGENT = "01f1eecd315e18bca33a4cfa22b29593"
TABLE = "main.finance.revenue"


def test_a_benchmark_record_keeps_a_sources_name_and_reads_it_back():
    question = Question(id="q-1", question="What was net revenue?", expected_sources=[
        ExpectedSource(kind="agent", ref=AGENT, name="Finance agent"), ExpectedSource(kind="table_or_metric_view", ref=TABLE)])
    record = mlflow_uc.authored_record(question, origin="chat")
    assert record["expectations"]["expected_sources"] == [
        {"kind": "agent", "ref": AGENT, "name": "Finance agent"}, {"kind": "table_or_metric_view", "ref": TABLE}]
    back, _ = mlflow_uc.question_from_record(record, "target")
    assert [(s.ref, s.name) for s in back.expected_sources] == [(AGENT, "Finance agent"), (TABLE, None)]
    assert mlflow_uc.record_fields(record)["expected_sources"] == record["expectations"]["expected_sources"]


def _view(citations):
    return ObservationView(
        repeat=1, status="completed", error=None, asked_at=AT, latency_ms=None, final_answer="3.9 million.",
        deep_link=None, citations=[Citation(kind=k, ref=r, label=label, url="https://workspace.example.com/x")
                                   for k, r, label in citations],
        query_items=[], handoff=None, observed=True, path=[], missing=[], path_reasons=[], trace_id=None,
        trace_status=None, scores=[])


def test_the_sources_check_shows_each_expected_sources_name_and_never_matches_on_it():
    expectations = {"schema_version": 1, "expected_sources": [
        {"kind": "agent", "ref": AGENT, "name": "Finance agent"},
        {"kind": "table_or_metric_view", "ref": TABLE, "name": "Revenue"}]}
    sources = results.question_sources(expectations, [_view([("agent", AGENT, "Finance"), ("page", "918374", "Notes")])],
                                       trusted=True)
    assert sources.outcome == "fail"  # the table isn't cited; the agent is, whatever its citation's label
    assert [(s.ref, s.name) for s in sources.expected] == [(AGENT, "Finance agent"), (TABLE, "Revenue")]
    assert [(s.ref, s.name, s.label) for s in sources.cited] == [(AGENT, "Finance agent", "Finance"), ("918374", None, "Notes")]
    assert [(s.ref, s.name) for s in sources.missing] == [(TABLE, "Revenue")]
    assert [(s.ref, s.name) for s in sources.per_repeat[0].missing] == [(TABLE, "Revenue")]


def _graded(*, extra_expected=(), tables=(TABLE,), repeat=1, refs=(TABLE,)):
    """Use the real CS-1 grader. The results page only has the stored repeat, never the agent's current tables."""
    expected = [{"kind": "agent", "ref": AGENT, "name": "Finance"}, *extra_expected]
    q = Question(id="q-1", question="What were net sales?", expected_sources=expected)
    view = _view([("table_or_metric_view", ref, "Sales") for ref in refs])
    view.repeat = repeat
    observation = Observation(
        run_id=RUN_A, question_id=q.id, repeat=repeat, identity="app",
        status="completed", asked_at=AT, polls=1, final_answer=view.final_answer,
        citations=[c.model_dump() for c in view.citations], result=[],
    )
    score = citation_match(observation, q, agent_tables={AGENT: frozenset(tables)} if tables else {})
    view.scores = [results._check_score({
        **score.model_dump(), "evidence_json": json.dumps(score.evidence),
    })]
    return {"expected_sources": expected}, view


def test_results_show_an_accepted_table_without_saying_the_agent_is_missing_or_was_used_directly():
    other = "main.finance.costs"
    expected, view = _graded(refs=(TABLE, other))
    assert view.scores[0].outcome == "pass"
    shown = results.question_sources(expected, [view], trusted=True)
    assert shown.outcome == shown.per_repeat[0].outcome == "pass"
    assert shown.missing == [] and [s.ref for s in shown.extra] == [other]
    assert [s.ref for s in shown.cited] == [TABLE, other]
    assert [(s.ref, s.label, s.name) for s in shown.expected] == [(AGENT, None, "Finance")]
    assert view.scores[0].evidence["matched"] == {"kind": "agent", "ref": AGENT}


def test_a_source_match_on_one_attempt_never_clears_another_attempt_or_another_required_source():
    expected, accepted = _graded()
    _, missed = _graded(repeat=2, tables=())
    shown = results.question_sources(expected, [accepted, missed], trusted=True)
    assert (shown.outcome, shown.repeat) == ("fail", 2)
    assert [s.ref for s in shown.missing] == [AGENT]
    assert [(r.outcome, len(r.extra)) for r in shown.per_repeat] == [("pass", 0), ("fail", 1)]
    expected, both = _graded(extra_expected=[{"kind": "table_or_metric_view", "ref": "main.finance.net"}])
    shown = results.question_sources(expected, [both], trusted=True)
    assert shown.outcome == "fail"
    assert [s.ref for s in shown.missing] == ["main.finance.net"]
    assert shown.extra == []


def test_a_turn_projects_only_its_sessions_recorded_match():
    expected, view = _graded()
    score = view.scores[0]
    turn = results._turn_answer({"repeat": 1, "status": "completed", "observation": json.dumps({
        "citations": [c.model_dump() for c in view.citations],
    })}, [{"repeat": 1, "check_id": score.check_id, "outcome": score.outcome, "evidence_json": json.dumps(score.evidence)}])
    assert results.question_sources(expected, [turn], trusted=True).outcome == "pass"


def test_unambiguous_direct_citations_need_no_table_substitution_or_record_of_an_agent():
    expected, _ = _graded(extra_expected=[{"kind": "table_or_metric_view", "ref": TABLE}])
    view = _view([("agent", AGENT, "Finance"), ("table_or_metric_view", TABLE, "Sales")])
    shown = results.question_sources(expected, [view], trusted=True)
    assert shown.outcome == shown.per_repeat[0].outcome == "pass"
    assert shown.missing == shown.extra == []
    assert [row.label for row in shown.expected] == ["Finance", "Sales"]


@pytest.mark.parametrize("bad", [
    {"expected": [["agent", "not_this_agent"]]}, {"extra": [["table_or_metric_view", "another.table"]]},
    {"extra": [["table_or_metric_view", TABLE]]}, {"unobserved": [None]}, {"missing": [["agent", AGENT]]},
    {"missing": None}, {"unobserved": [["skill", "other", "skill_unobserved"]]},
    {"matched": {"kind": "agent", "ref": "unrelated"}}, {"matched": None},
    {"agent_tables_unknown": [AGENT]}, {"agent_tables_unknown": [None]},
    {"cited": [["table_or_metric_view", "another.table"]]},
])
def test_an_inconsistent_source_receipt_never_invents_a_match_or_blames_the_expected_agent(bad):
    expected, view = _graded()
    view.scores[0].evidence.update(bad)
    shown = results.question_sources(expected, [view], trusted=True)
    assert shown.outcome == shown.per_repeat[0].outcome == "not_evaluable"
    assert shown.missing == shown.extra == []
    assert [s.ref for s in shown.cited] == [TABLE]


def test_an_unknown_mapping_cannot_clear_an_agent_on_a_different_source_failure():
    expected, view = _graded(extra_expected=[{"kind": "table_or_metric_view", "ref": "main.finance.net"}])
    view.scores[0].evidence["agent_tables_unknown"] = [AGENT]
    shown = results.question_sources(expected, [view], trusted=True)
    assert shown.outcome == "fail"
    assert [s.ref for s in shown.missing] == ["main.finance.net"]
    assert results._repeat_sources([results.Source(s["kind"], s["ref"]) for s in expected["expected_sources"]], view).unobserved


@pytest.mark.parametrize("case", ["duplicate", "missing", "wrong_repeat", "combined", "inconsistent", "legacy"])
def test_no_substitution_from_another_attempt_or_an_ambiguous_grade(case):
    expected, view = _graded()
    if case == "duplicate":
        view.scores *= 2
    elif case == "missing":
        view.scores = []
    elif case in ("wrong_repeat", "combined"):
        view.scores[0].repeat = 2 if case == "wrong_repeat" else 0
    elif case == "legacy":
        view.scores[0].evidence = None
    else:
        view.scores[0].outcome = "fail"
    shown = results.question_sources(expected, [view], trusted=True)
    assert shown.outcome == "not_evaluable" and not shown.missing and not shown.extra
