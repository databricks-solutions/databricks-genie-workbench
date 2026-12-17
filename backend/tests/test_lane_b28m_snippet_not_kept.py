"""(request ad's walk note W4-3): a draft keeps an expected source only when it has a lasting
identity a later run can match (question_set and api 1.157).

- accept_answer leaves a cited knowledge snippet out, and any citation with no stable ref, and names each in
  dropped_citations ({question_id, kind, ref}), so Chat's card words it (chat-3ap).
- An add or edit naming a snippet is refused, naming the field; a CSV row naming one is refused alone.
- A draft that already holds a snippet (kept before 1.157, or opened from a version that has one): its read leaves
  it out and names it; the next edit drops it from the stored draft and names it; a save writes the version without
  it and names it. Never silently.
Synthetic data only."""

from __future__ import annotations

from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import REF, _add, _draft, _edit, _save, rig  # noqa: F401 - rig is a fixture

QID = "q-net-revenue"
ANCHOR = "6f1c2d3e-0000-4000-8000-00000000a001-0-4"  # the answer's own source anchor, as W4-3 saw it
TABLE = {"kind": "table_or_metric_view", "ref": "main.finance.revenue", "name": "Revenue"}
SNIPPET = {"kind": "snippet", "ref": ANCHOR, "name": "Knowledge snippet"}


def _answer():
    return {"final_answer": "Net revenue was 3.9 million dollars.", "graded_by": "42", "trace_id": "tr-1",
            "assessment_id": "a-1",
            "citations": [("table_or_metric_view", "main.finance.revenue", "Revenue"),
                          ("snippet", ANCHOR, "Knowledge snippet"), ("page", "", "Flight-Count Disambiguation"),
                          ("query_result", "918374", "Query Result")]}


def _dropped(body) -> set[tuple[str, str, str]]:
    return {(d["question_id"], d["kind"], d["ref"]) for d in body["dropped_citations"]}


def test_accept_answer_keeps_no_snippet_and_no_source_without_a_ref():
    question = {"id": QID, "question": "What was net revenue last quarter?"}
    dropped = drafts._accepted(question, _answer())
    assert question["expected_sources"] == [TABLE]
    assert {(d.kind, d.ref) for d in dropped} == {("snippet", ANCHOR), ("page", ""), ("query_result", "918374")}


def test_accept_answer_through_the_route_names_the_snippet_in_dropped_citations(rig, monkeypatch):
    monkeypatch.setattr(live, "accepted_answer_for_caller", lambda settings, token, ref, **kw: _answer())
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(needs_facts=True))
    body = _edit(rig, draft, 2, {"op": "accept_answer", "question_id": QID, "observation_ref": REF}).json()
    assert body["questions"][0]["expected_sources"] == [TABLE]
    assert (QID, "snippet", ANCHOR) in _dropped(body)


def test_a_turn_kept_from_a_conversation_keeps_no_snippet():
    questions: list[dict] = []
    edit = drafts.DraftEdit(op="add_conversation", question_id="conv-1", turns=["t1", "t2"])
    dropped = drafts._add_conversation(questions, edit, [{"question": "Q1?", "verdict": "right", "answer": _answer()},
                                                         {"question": "Q2?"}])
    assert questions[0]["turns"][0]["expected_sources"] == [TABLE]
    assert ("snippet", ANCHOR) in {(d.kind, d.ref) for d in dropped}


def test_an_add_or_edit_naming_a_snippet_is_refused_naming_the_field(rig):
    draft = _draft(rig)
    added = _edit(rig, draft, 1, _add(expected_sources=[TABLE, {"kind": "snippet", "ref": "s-1"}]))
    assert added.status_code == 422 and "edits[0].expected_sources[1].kind" in added.text
    assert "snippet" in added.text
    _edit(rig, draft, 1, _add())
    edited = _edit(rig, draft, 2, {"op": "edit", "question_id": QID, "expected_sources": [{"kind": "snippet", "ref": "s-1"}]})
    assert edited.status_code == 422 and "edits[0].expected_sources[0].kind" in edited.text
    persona = _edit(rig, draft, 2, {"op": "edit", "question_id": QID, "personas": {
        "emea": {"expect": "answer", "expected_sources": [{"kind": "snippet", "ref": "s-1"}]}}})
    assert persona.status_code == 422 and "edits[0].personas.emea.expected_sources[0].kind" in persona.text
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 2


def _holding_a_snippet(rig) -> dict:
    """A draft whose stored question holds a snippet kept before 1.157, beside a table, and a persona's snippet."""
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(expected_answer="3.9 million dollars."))
    row = rig.drafts.rows[draft["draft_id"]]
    row["questions"][0]["expected_sources"] = [TABLE, SNIPPET]
    row["questions"][0]["personas"] = {"emea": {"expect": "answer", "expected_sources": [{"kind": "snippet", "ref": "s-9"}]}}
    return draft


def test_reading_a_draft_that_holds_a_snippet_leaves_it_out_and_names_it(rig):
    draft = _holding_a_snippet(rig)
    body = rig.get(f"/question-sets/drafts/{draft['draft_id']}", headers=MEMBER).json()
    assert body["questions"][0]["expected_sources"] == [TABLE]
    assert body["questions"][0]["personas"]["emea"]["expected_sources"] == []
    assert _dropped(body) == {(QID, "snippet", ANCHOR), (QID, "snippet", "s-9")}


def test_the_next_edit_drops_the_held_snippet_from_the_stored_draft_and_names_it(rig):
    draft = _holding_a_snippet(rig)
    body = _edit(rig, draft, 2, {"op": "edit", "question_id": QID, "needs_facts": False}).json()
    assert _dropped(body) == {(QID, "snippet", ANCHOR), (QID, "snippet", "s-9")}
    stored = rig.drafts.rows[draft["draft_id"]]["questions"][0]
    assert stored["expected_sources"] == [TABLE]
    assert rig.get(f"/question-sets/drafts/{draft['draft_id']}", headers=MEMBER).json()["dropped_citations"] == []


def test_a_save_writes_the_version_without_the_held_snippet_and_names_it(rig):
    draft = _holding_a_snippet(rig)
    saved = _save(rig, draft, 2)
    assert saved.status_code == 200, saved.text
    assert _dropped(saved.json()) == {(QID, "snippet", ANCHOR), (QID, "snippet", "s-9")}
    (record,) = rig.datasets.by_name[saved.json()["question_set_ref"]]
    assert [s["kind"] for s in record["expectations"]["expected_sources"]] == ["table_or_metric_view"]
