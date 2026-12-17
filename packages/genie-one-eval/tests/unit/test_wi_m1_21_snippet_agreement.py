"""Snippet citations don't count for repeat agreement."""

from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Citation, Observation, parse_citations
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.scorers import grade_exact
from genie_one_eval.scorers.sources import citation_match

HOST = "ws.example.com"
STABLE = Citation(kind="table_or_metric_view", ref="main.fin.revenue", label="revenue",
                  url=f"https://{HOST}/explore/data/main/fin/revenue")


def _cite(kind, ref):
    return Citation(kind=kind, ref=ref, label=ref, url=f"#{kind}-{ref}")


def _obs(repeat, citations):
    return Observation(run_id="r", question_id="q1", repeat=repeat, identity="app", status="completed", polls=2,
                       asked_at=datetime(2026, 10, 30, tzinfo=timezone.utc), citations=citations)


def _verdict(question, observations):
    scores = grade_exact(question, observations, None)
    (combined,) = [s for s in scores if s.repeat == 0 and s.check_id == "citation_match"]
    return combined


# --- AC-WI-M1-21.1 -------------------------------------------------------------------------------


def test_wi_m1_21_repeats_differing_only_in_snippets_and_query_results_are_consistent():
    one = _obs(1, [STABLE, _cite("snippet", "s-111"), _cite("query_result", "918374")])
    two = _obs(2, [STABLE, _cite("snippet", "s-222"), _cite("snippet", "s-333"), _cite("query_result", "555")])
    v = _verdict(Question(id="q1", question="Revenue?"), [one, two])
    assert v.evidence["inconsistent"] is False and v.evidence["citations_differ"] is False


@pytest.mark.parametrize("kind, a, b", [
    ("table_or_metric_view", "main.fin.revenue_v1", "main.fin.revenue_v2"),
    ("page", "00000000-0000-4000-8000-000000000101", "00000000-0000-4000-8000-000000000102"),
    ("agent", "0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210"),
    ("web", "https://a.example.org/x", "https://b.example.org/y"),
    ("unknown", "/relative/a", "/relative/b"),
])
def test_wi_m1_21_repeats_differing_in_a_stable_citation_are_inconsistent(kind, a, b):
    one = _obs(1, [STABLE, _cite(kind, a), _cite("snippet", "s-1")])
    two = _obs(2, [STABLE, _cite(kind, b), _cite("snippet", "s-1")])
    v = _verdict(Question(id="q1", question="Revenue?"), [one, two])
    assert v.evidence["inconsistent"] is True and v.evidence["citations_differ"] is True


# --- AC-WI-M1-21.2 -------------------------------------------------------------------------------


def test_wi_m1_21_an_expected_snippet_names_no_source_so_it_is_never_missing():
    # Lane N (CD2a): a snippet names no source. An earlier file's snippet expectation is shown, never counted: with no
    # countable expected source the check is not evaluable, whichever snippet was cited. A 1.12 file refuses it on load.
    q = Question(id="q1", question="Revenue?", expected_sources=[ExpectedSource(kind="snippet", ref="s-111")])
    assert citation_match(_obs(1, [_cite("snippet", "s-111")]), q).outcome == "not_evaluable"
    s = citation_match(_obs(2, [_cite("snippet", "s-222")]), q)
    assert (s.outcome, s.reason) == ("not_evaluable", "no_expected_sources")


def test_wi_m1_21_the_observation_keeps_every_snippet_citation():
    answer = "Revenue was $3.9M [a](#snippet-s-111) [b](#snippet-s-222) [a again](#snippet-s-111)"
    cited = parse_citations(answer, HOST)
    assert [(c.kind, c.ref) for c in cited] == [("snippet", "s-111"), ("snippet", "s-222")]
