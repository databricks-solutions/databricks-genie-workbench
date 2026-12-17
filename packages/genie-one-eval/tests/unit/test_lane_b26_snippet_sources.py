"""Lane B26 (snippets in "Sources:"): a knowledge snippet Genie One cited names a
source. It is listed with the answer's sources, it can be kept as an expected source, and a file declaring
question_set 1.12 no longer refuses one (amends the lead's CD2a).

How a snippet is matched is not settled: ADR-031 holds a snippet's ID unstable across asks, so an expected snippet
is matched by its ID when the same ID is cited, and is never counted as missing until the human rules on what
identifies a snippet. Its consistency rule (unstable) is unchanged.

Synthetic data only.
"""

from datetime import datetime, timezone

from genie_one_eval.contracts.observation import Citation, Observation
from genie_one_eval.contracts.question_set import ExpectedSource, Question, parse_question_set
from genie_one_eval.rules.citations import UNSTABLE_CITATION_KINDS, names_a_source
from genie_one_eval.rules.sources import Source, countable, matches_source, source_diff
from genie_one_eval.scorers.sources import citation_match

RUN = "11111111-2222-4333-8444-555555555555"
AT = datetime(2026, 12, 5, 10, 0, tzinfo=timezone.utc)
SNIPPET = "00000000-0000-4000-8000-000000000003"
PAGE = "00000000-0000-4000-8000-000000000101"


def _cite(kind, ref, label=None):
    return Citation(kind=kind, ref=ref, label=label or ref, url=f"#{kind}-{ref}")


def _obs(citations):
    return Observation(run_id=RUN, question_id="q1", repeat=1, identity="app", status="completed", asked_at=AT,
                       polls=1, final_answer="SNA to SFO had the highest load factor.", citations=list(citations))


def _q(sources):
    return Question(id="q1", question="Which route had the highest load factor?",
                    expected_sources=[ExpectedSource(kind=k, ref=r) for k, r in sources])


def test_lane_b26_a_cited_snippet_names_a_source():
    assert names_a_source("snippet")
    diff = source_diff([], [_cite("snippet", SNIPPET, "Load factor definition"), _cite("query_result", "918374")])
    assert [(c.kind, c.ref, c.label) for c in diff.cited] == [("snippet", SNIPPET, "Load factor definition")]


def test_lane_b26_an_expected_snippet_is_matched_by_the_same_id_and_shows_the_citations_label():
    assert matches_source("snippet", SNIPPET.upper(), "snippet", SNIPPET)
    assert not matches_source("snippet", SNIPPET, "page", SNIPPET)  # the kind is part of the key
    diff = source_diff([Source("snippet", SNIPPET)], [_cite("snippet", SNIPPET, "Load factor definition")])
    assert [e.label for e in diff.expected] == ["Load factor definition"]
    assert diff.extra == []


def test_lane_b26_an_uncited_expected_snippet_is_never_missing_until_its_match_is_ruled():
    diff = source_diff([Source("snippet", SNIPPET)], [_cite("snippet", "00000000-0000-4000-8000-000000000999")])
    assert diff.missing == []
    assert countable([Source("snippet", SNIPPET)]) == []
    s = citation_match(_obs([_cite("page", PAGE)]), _q([("snippet", SNIPPET), ("page", PAGE)]))
    assert (s.outcome, s.evidence["missing"]) == ("pass", [])
    alone = citation_match(_obs([]), _q([("snippet", SNIPPET)]))
    assert (alone.outcome, alone.reason) == ("not_evaluable", "no_expected_sources")


def test_lane_b26_a_1_12_file_with_a_snippet_expected_source_loads():
    doc = {"schema_version": 1, "scope": "finance-revenue", "kind": "target", "contract_version": "1.12",
           "questions": [{"id": "q1", "question": "Q?", "expected_sources": [{"kind": "snippet", "ref": SNIPPET}]}]}
    assert parse_question_set(doc).questions[0].expected_sources[0].ref == SNIPPET


def test_lane_b26_a_snippet_stays_unstable_for_consistency():
    assert "snippet" in UNSTABLE_CITATION_KINDS
