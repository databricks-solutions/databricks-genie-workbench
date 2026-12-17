"""api 1.228: an accept_answer edit's reply proposes checkable facts from the kept answer.

The reply carries them; the draft holds none of them until the author confirms each with an edit. Facts the question
already holds aren't proposed again. Synthetic data only.
"""

from __future__ import annotations

from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import MEMBER, contract, validate_against
from backend.tests.test_genie_one_eval_drafts import (  # noqa: F401 - the rig and helpers are the draft tests'
    _create,
    _edit,
    _question,
    evaluators,
    g1e,
    store,
)

ANSWER = ("## Q3 2026 net sales: $12,651,988, up 7.8% on last year\n\nNet sales for last quarter (calendar Q3 2026) "
          "were **$12,651,988**. Over the same dates last year they were $11,736,571, so this is **+7.8%**.\n\n"
          "**Things to check:** If you meant another definition, tell me which and I'll pull it.")
REF = "00000000-0000-4000-8000-000000000001:q1:1"


def _right(monkeypatch):
    def accepted(settings, token, ref, **kw):
        return {"final_answer": ANSWER, "citations": [], "graded_by": "member@example.com", "trace_id": "tr-1",
                "assessment_id": "as-1"}

    monkeypatch.setattr(live, "accepted_answer_for_caller", accepted)


def test_a_kept_right_answer_proposes_its_headline_and_comparison_and_saves_none(evaluators, store, monkeypatch):  # noqa: F811
    _right(monkeypatch)
    key = _create(evaluators)["draft_id"]
    assert _edit(evaluators, key, 1, [_question("q1", question="What were net sales last quarter?")]).status_code == 200
    reply = _edit(evaluators, key, 2, [{"op": "accept_answer", "question_id": "q1", "observation_ref": REF}],
                  headers={**MEMBER, "X-Forwarded-Access-Token": "token"})
    assert reply.status_code == 200, reply.text
    body = reply.json()
    validate_against(contract("api/openapi.yaml"), "DraftEditResult", body)
    proposed = body["proposed_facts"]["q1"]
    assert proposed[0].startswith("Q3 2026 net sales: $12,651,988")
    assert any("$11,736,571" in f for f in proposed) and not any("tell me" in f for f in proposed)
    [question] = body["questions"]
    assert question["expected_facts"] == [] and question["expected_answer"]


def test_a_plain_edit_proposes_nothing_and_held_facts_are_not_proposed_again(evaluators, store, monkeypatch):  # noqa: F811
    _right(monkeypatch)
    key = _create(evaluators)["draft_id"]
    held = "Q3 2026 net sales: $12,651,988, up 7.8% on last year"
    first = _edit(evaluators, key, 1, [_question("q1", question="Net sales?", expected_facts=[held])])
    assert first.status_code == 200 and first.json()["proposed_facts"] == {}
    reply = _edit(evaluators, key, 2, [{"op": "accept_answer", "question_id": "q1", "observation_ref": REF}],
                  headers={**MEMBER, "X-Forwarded-Access-Token": "token"})
    assert reply.status_code == 200, reply.text
    assert held not in reply.json()["proposed_facts"].get("q1", [])
