"""JR-2 item 2 (taken by the lead): a Page's synonyms may carry a benchmark's key terms (business
vocabulary, not answers). The numbers and values in them stay gated as before. Today's code already allows it; this
file pins it, and adds no behaviour.

Synthetic questions, references and corpus only.
"""

from __future__ import annotations

from datetime import datetime, timezone

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.recommend import firewall, levers
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.recommend.corpus import build_corpus
from genie_one_eval.scorers.exact import ReferenceResult

RUN = "00000000-0000-4000-8000-0000000000a1"
T0 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
QTEXT = "What was the net revenue last quarter?"
VALUE = 3912345  # the reference's value: a corpus number, and its rounded forms


def _diag(qid: str) -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id=qid, step=2, category="missing_context", owner_role="curator",
                     asset_ref=None, reason="A synthetic reason.", confidence="exact", provisional=True,
                     inconsistent=False, secondary=[])


def _corpus_for(question: Question):
    result = QueryResult(item_id="i1", columns=[Column(name="net")], row_count=1, rows_sample=[[VALUE]], rows_hash="h")
    o = Observation(run_id=RUN, question_id=question.id, repeat=1, identity="app", status="completed", asked_at=T0,
                    polls=1, final_answer="Net revenue was 3.9 million.", result=[result])
    reference = ReferenceResult(columns=[{"name": "net", "type_text": "BIGINT"}], rows=[[VALUE]])
    return build_corpus([question], [o], {question.id: reference})


def _page(key_terms: list[str]):
    q = Question(id="q-page-1", question=QTEXT, key_terms=key_terms)
    a = levers.build([_diag(q.id)], None, LeverContext(questions={q.id: q}))
    return q, a


def _gate(question: Question, artifact) -> str | None:
    return firewall.gate(artifact.content, _corpus_for(question), lever=artifact.lever, owner_role="curator",
                         identifiers=artifact.identifiers)


def test_j2_2_a_page_with_business_key_terms_as_synonyms_passes_the_gate():
    """The lever writes the key terms into the Page's synonyms, and the gate passes them: no number or value is in them."""
    q, a = _page(["net revenue", "refunds"])
    assert (a.lever, a.action) == ("page", "create_page")
    assert "**Synonyms:** net revenue, refunds" in a.content
    assert _gate(q, a) is None


def test_j2_2_a_key_term_holding_a_corpus_value_is_still_refused():
    """A key term that writes a reference value (the digits as written) is a value, so the gate refuses it."""
    q, a = _page(["net revenue 3912345"])
    assert "3912345" in a.content
    assert _gate(q, a) == firewall.CORPUS_NUMBER


def test_j2_2_a_key_term_with_a_rounded_corpus_value_is_still_refused():
    """A magnitude-word form of a corpus value (3.9 million for 3912345's rounding) is gated as before."""
    q, a = _page(["net revenue 3.9 million"])
    assert _gate(q, a) == firewall.CORPUS_NUMBER


def test_j2_2_a_key_term_equal_to_a_whole_corpus_text_is_still_refused():
    """A key term that is the question's whole text is a corpus text, refused as whole tokens (the gate, unchanged)."""
    q, a = _page([QTEXT])
    assert _gate(q, a) == firewall.CORPUS_TEXT
