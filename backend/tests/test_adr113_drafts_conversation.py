"""increment 3: a held live conversation into a draft, and its save.

- add_conversation {question_id, turns, goal?} reads each turn under accept_answer's access rule (the asker only), and
  refuses turns that aren't one live conversation of one role.
- Each turn's own ground truth is set as accept_answer sets a question's: a Right verdict keeps the answer, sources and
  tools; a Wrong one marks the turn needs_facts, and the conversation then waits in skipped until it has facts.
- The save writes one record, mlflow_conventions authored_record.conversation.
The rig is test_g1e_benchmarks' (fake draft store and datasets); the turn read is the live module's, stood in by turn."""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import NOW, RUN, _draft, _edit, _save, rig  # noqa: F401 - rig is a fixture
from genie_one_eval.contracts.observation import Citation, Observation

TURNS = ["What was net revenue last quarter?", "And the quarter before?", "Which region grew most?"]
REFS = [f"{RUN}:ask-{k}:1" for k in range(1, 4)]


def _turn(k: int, *, verdict: str | None = "right", conversation: str = "cv-1", run_as: str = "user",
          persona: str = "base", run_id: str = RUN, tools=None) -> dict:
    answer = None
    if verdict == "right":
        answer = {"final_answer": f"Answer {k}: 3.9 million dollars.",
                  "citations": [("table_or_metric_view", "main.finance.revenue", "Revenue"), ("web", "https://x.example", "x")],
                  "tool_calls": tools, "trace_id": f"tr-{k}", "assessment_id": f"a-{k}", "graded_by": "42"}
    return {"ref": REFS[k - 1], "run_id": run_id, "question": TURNS[k - 1], "conversation_id": conversation,
            "run_as": run_as, "persona": persona, "verdict": verdict, "answer": answer}


def _held(monkeypatch, turns: dict[str, dict]):
    seen = []

    def read(settings, token, ref, **kw):
        seen.append(ref)
        return turns[ref]

    monkeypatch.setattr(live, "conversation_turn_for_caller", read)
    return seen


def _add_conversation(rig, draft, revision, refs=REFS, **extra):  # noqa: F811
    return _edit(rig, draft, revision, {"op": "add_conversation", "question_id": "conv-revenue", "turns": refs, **extra})


def test_adr113_add_conversation_applies_accept_answer_per_turn_for_the_asker_only(rig, monkeypatch):  # noqa: F811
    seen = _held(monkeypatch, {r: _turn(k, tools=[{"service": "jira", "tool": "search_issues"}] if k == 2 else None)
                               for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)
    response = _add_conversation(rig, draft, 1, goal="Find which region drove the quarter's revenue")
    assert response.status_code == 200, response.text
    assert seen == REFS  # every turn read under accept_answer's rule, in the order asked
    (question,) = response.json()["questions"]
    assert question["question"] == TURNS[0] and question["goal"] == "Find which region drove the quarter's revenue"
    assert (question["expected_answer"], question["expected_facts"], question["expected_sources"]) == (None, [], [])
    assert [t["turn"] for t in question["turns"]] == [1, 2, 3]
    assert [t["question"] for t in question["turns"]] == TURNS
    second = question["turns"][1]
    assert second["expected_answer"] == "Answer 2: 3.9 million dollars."
    assert second["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.finance.revenue", "name": "Revenue"}]
    assert second["expected_tools"] == [{"name": "search_issues", "kind": "tool"}]
    assert (second["graded_by"], second["verdict_trace_id"], second["verdict_assessment_id"]) == ("42", "tr-2", "a-2")
    assert {(d["kind"], d["ref"]) for d in response.json()["dropped_citations"]} == {("web", "https://x.example")}


def test_adr113_add_conversation_refuses_another_persons_turn_before_anything_is_written(rig, monkeypatch):  # noqa: F811
    def refuse(settings, token, ref, **kw):
        raise live.LiveAskNotFound()

    monkeypatch.setattr(live, "conversation_turn_for_caller", refuse)
    draft = _draft(rig)
    assert _add_conversation(rig, draft, 1).status_code == 404
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1


@pytest.mark.parametrize("odd", [{"conversation": "cv-2"}, {"run_as": "persona"}, {"persona": "cfo"},
                                 {"run_id": "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d"}])
def test_adr113_add_conversation_refuses_a_session_that_is_not_one_conversation_or_switched_role(rig, monkeypatch, odd):  # noqa: F811
    _held(monkeypatch, {r: _turn(k, **(odd if k == 3 else {})) for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)
    response = _add_conversation(rig, draft, 1)
    assert response.status_code == 422
    assert response.json()["detail"].startswith("edits[0].turns: ")
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_adr113_a_run_answer_is_not_a_held_conversations_turn():
    obs = Observation(run_id=RUN, question_id="ask-1", repeat=1, identity="eval", status="completed", error=None,
                      asked_at=NOW, completed_at=NOW, error_at=None, polls=1, final_answer="3.9 million.",
                      run_as="user", persona="base", conversation_id="cv-1", trace_id="tr-1",
                      citations=[Citation(kind="table_or_metric_view", ref="main.finance.revenue", label="r", url="https://w/x")])
    state = type("S", (), {"verdict": "right", "assessment_id": "a-1"})()
    kwargs = dict(principal="42", observation_of=lambda *a: obs, question_of=lambda *a: "What was net revenue?",
                  current=lambda **kw: state, can_view=lambda *a: True)
    turn = live.conversation_turn(REFS[0], run_config_of=lambda r: {"mode": "interactive", "asked_by": "42"}, **kwargs)
    assert (turn["question"], turn["verdict"], turn["conversation_id"]) == ("What was net revenue?", "right", "cv-1")
    assert turn["answer"]["final_answer"] == "3.9 million."
    with pytest.raises(live.LiveAskNotFound):  # another person's live ask
        live.conversation_turn(REFS[0], run_config_of=lambda r: {"mode": "interactive", "asked_by": "43"}, **kwargs)
    with pytest.raises(live.LiveAskNotConversation):  # a run's answer, which the caller may view, wasn't held live
        live.conversation_turn(REFS[0], run_config_of=lambda r: {"mode": "run"}, **kwargs)


def test_adr113_the_save_writes_one_conversation_record(rig, monkeypatch):  # noqa: F811
    _held(monkeypatch, {r: _turn(k) for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)
    _add_conversation(rig, draft, 1, goal="Find the growth region")
    saved = _save(rig, draft, 2)
    assert saved.status_code == 200, saved.text
    (record,) = rig.datasets.by_name[saved.json()["question_set_ref"]]
    assert record["inputs"]["question"] == TURNS[0] and record["inputs"]["question_id"] == "conv-revenue"
    assert record["inputs"]["turns"] == [{"turn": k, "question": q} for k, q in enumerate(TURNS, 1)]
    turns = record["expectations"]["turns"]
    assert [t["turn"] for t in turns] == [1, 2, 3]
    assert turns[0]["expected_response"] == "Answer 1: 3.9 million dollars."
    assert turns[0]["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.finance.revenue", "name": "Revenue"}]
    assert record["expectations"]["goal"] == "Find the growth region"
    assert "expected_response" not in record["expectations"]  # the question-level ground truth is left out
    assert record["tags"]["item_kind"] == "conversation" and record["tags"]["graded_by"] == "42"


def test_adr113_a_wrong_turn_saves_needs_facts_and_waits_in_skipped(rig, monkeypatch):  # noqa: F811
    _held(monkeypatch, {r: _turn(k, verdict="wrong" if k == 2 else ("right" if k == 1 else None))
                        for k, r in enumerate(REFS, 1)})
    draft = _draft(rig)
    body = _add_conversation(rig, draft, 1).json()
    turns = body["questions"][0]["turns"]
    assert [t["needs_facts"] for t in turns] == [False, True, False]
    assert turns[2]["expected_answer"] is None and turns[2]["graded_by"] is None  # no verdict: ungraded
    _edit(rig, draft, 2, {"op": "add", "question_id": "q-other", "question": "How many orders shipped?"})
    saved = _save(rig, draft, 3).json()
    assert saved["skipped"] == 1  # the conversation waits for its wrong turn's facts
    assert [r["inputs"]["question_id"] for r in rig.datasets.by_name[saved["question_set_ref"]]] == ["q-other"]


def test_adr113_each_turn_holds_the_drafts_bounds(rig, monkeypatch):  # noqa: F811
    long = {**_turn(2), "question": "Q" * 2001}
    _held(monkeypatch, {REFS[0]: _turn(1), REFS[1]: long, REFS[2]: _turn(3)})
    draft = _draft(rig)
    response = _add_conversation(rig, draft, 1)
    assert response.status_code == 422
    assert response.json()["detail"].startswith("edits[0].turns[1].question: at most 2,000 characters")


# --- Chat's request y: retarget ---------------------------------------------------------------------------------------


def _target(rig, draft, revision, benchmark_id):  # noqa: F811
    return rig.post(f"/question-sets/drafts/{draft['draft_id']}/target",
                    json={"revision": revision, "benchmark_id": benchmark_id}, headers=MEMBER)


def _add(qid, question):
    return {"op": "add", "question_id": qid, "question": question}


def test_retarget_moves_a_draft_with_questions_onto_a_benchmarks_next_version(rig):  # noqa: F811
    first = _draft(rig, name="finance checks")
    _edit(rig, first, 1, _add("q-net-revenue", "What was net revenue last quarter?"))
    _save(rig, first, 2)
    draft = _draft(rig, name="more checks")
    _edit(rig, draft, 1, _add("q-orders", "How many orders shipped?"))
    moved = _target(rig, draft, 2, "finance_checks")
    assert moved.status_code == 200, moved.text
    body = moved.json()
    assert (body["benchmark_id"], body["base_version"], body["revision"]) == ("finance_checks", 1, 3)
    assert [q["id"] for q in body["questions"]] == ["q-net-revenue", "q-orders"]  # the version's, then the draft's own
    assert _save(rig, draft, 3).json()["version"] == 2

    back = _target(rig, draft, 3, None)  # to a new benchmark: what the draft was opened with is dropped
    assert back.status_code == 409  # it has saved once: its target stays


def test_retarget_to_a_new_benchmark_keeps_the_drafts_own_questions(rig):  # noqa: F811
    first = _draft(rig, name="finance checks")
    _edit(rig, first, 1, _add("q-net-revenue", "What was net revenue last quarter?"))
    _save(rig, first, 2)
    opened = _draft(rig, name="more checks", benchmark_id="finance_checks")
    _edit(rig, opened, 1, _add("q-orders", "How many orders shipped?"))
    body = _target(rig, opened, 2, None).json()
    assert (body["benchmark_id"], body["base_version"]) == (None, None)
    assert [q["id"] for q in body["questions"]] == ["q-orders"]


def test_retarget_refuses_an_id_in_both_an_unknown_benchmark_and_a_stale_revision(rig):  # noqa: F811
    first = _draft(rig, name="finance checks")
    _edit(rig, first, 1, _add("q-net-revenue", "What was net revenue last quarter?"))
    _save(rig, first, 2)
    draft = _draft(rig, name="more checks")
    _edit(rig, draft, 1, _add("q-net-revenue", "What was net revenue, again?"))
    clash = _target(rig, draft, 2, "finance_checks")
    assert clash.status_code == 422 and "q-net-revenue" in clash.json()["detail"]
    assert _target(rig, draft, 2, "nothing_here").status_code == 404
    assert _target(rig, draft, 1, "finance_checks").status_code == 409
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 2


# --- Chat's request z: the draft_edited note -------------------------------------------------------------------------


def test_a_draft_edited_note_names_its_draft_and_revision():
    from pydantic import ValidationError

    from backend.models import ChatNote

    note = ChatNote(kind="draft_edited", draft_id="d" * 32, revision=3)
    assert (note.draft_id, note.revision) == ("d" * 32, 3)
    with pytest.raises(ValidationError):
        ChatNote(kind="draft_edited", draft_id="d" * 32)
