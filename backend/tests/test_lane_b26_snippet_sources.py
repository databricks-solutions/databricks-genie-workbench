""": the backend's faces of the rule. A question set
file (contract_version 1.12) keeps a snippet expected source. (question_set 1.31): a draft no longer
keeps one, so accept_answer names a cited snippet as dropped (test_lane_b28m_snippet_not_kept.py has the rest). How a
snippet is matched is the package's (test_lane_b26_snippet_sources.py)."""

from __future__ import annotations

from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_question_sets as question_sets

SNIPPET = "00000000-0000-4000-8000-000000000003"


def test_lane_b26_the_draft_validator_keeps_a_snippet_source_in_a_1_12_file():
    document = {"schema_version": 1, "scope": "finance-revenue", "kind": "target", "contract_version": "1.12",
                "questions": [{"id": "q1", "question": "Q?", "expected_sources": [{"kind": "snippet", "ref": SNIPPET}]}]}
    assert question_sets.validate(document)["questions"][0]["expected_sources"] == [{"kind": "snippet", "ref": SNIPPET}]


def test_lane_b26_accept_answer_drops_a_cited_snippet_and_names_it():
    """Reversed for drafts by question_set 1.31: a snippet has no lasting ID a later run can
    match, so accept_answer names it in dropped_citations instead of keeping it."""
    question = {"id": "q1", "question": "Which route had the highest load factor?"}
    answer = {"final_answer": "SNA to SFO, at 90.6%.", "graded_by": "a@example.com", "trace_id": "tr-1",
              "citations": [("snippet", SNIPPET, "Load factor definition"), ("query_result", "918374", "Query Result")]}
    dropped = drafts._accepted(question, answer)
    assert question["expected_sources"] == []
    assert [(d.kind, d.ref) for d in dropped] == [("snippet", SNIPPET), ("query_result", "918374")]
