"""Every check of a conversation turn reads that turn's own expected
sources, answer and facts, never the conversation item's (empty by design, drafts._add_conversation). The one accessor
is QuestionTurn.as_question: the run's grade passes it to every check (pipeline grade_turn). By design, and pinned
here: source_exists checks only Unity Catalog kinds (an agent source is no_expected_sources), scope_match reads the
run's scope (no_scope without one), route_match reads a golden or expected route (not_built without one). Synthetic
run; recorded answers from conversation tests."""

from __future__ import annotations

import json

from genie_one_eval.contracts.question_set import Question

from .test_adr113_conversation_run import CONV, Q13, _run, _scores
from .test_wi_m1_08_job_phases import Q13_SQL

TABLE = {"kind": "table_or_metric_view", "ref": "main.syn.cv2_table"}
AGENT = {"kind": "agent", "ref": "00000000000040008000000000000c02"}


def _turns(source):
    return [{"turn": 1, "question": Q13, "reference_sql": Q13_SQL, "expected_answer": "SYN-ANSWER-1",
             "expected_sources": [source]},
            {"turn": 2, "question": Q13, "reference_sql": Q13_SQL, "expected_sources": [source]}]


def test_cv2_the_turn_accessor_carries_the_turns_own_expectations_and_never_the_items():
    q = Question(id=CONV, question=Q13, turns=_turns(TABLE))
    assert q.expected_sources == [] and q.expected_answer is None  # the item holds none of its own
    one = q.turns[0].as_question(q.id, q.persona)
    assert [(s.kind, s.ref) for s in one.expected_sources] == [(TABLE["kind"], TABLE["ref"])]
    assert one.expected_answer == "SYN-ANSWER-1"


def test_cv2_every_sources_check_of_a_turn_reads_the_turns_expected_sources():
    w, _ = _run(_turns(TABLE), repeats=2)
    for turn in (1, 2):
        cited = _scores(w, question_id=CONV, check_id="citation_match", turn=turn)
        assert cited and all(r["reason"] != "no_expected_sources" for r in cited)
        per_repeat = [r for r in cited if int(r["repeat"]) >= 1 and r["outcome"] != "not_evaluable"]
        assert all(json.loads(r["evidence_json"])["expected"] == [[TABLE["kind"], TABLE["ref"]]] for r in per_repeat)
        exists = _scores(w, question_id=CONV, check_id="source_exists", turn=turn)
        # the rig has no metadata reader: the turn's UC source is read, so the check names the reader, not "no sources"
        assert exists and all(r["reason"] != "no_expected_sources" for r in exists)


def test_cv2_by_design_an_agent_source_has_no_uc_source_to_check_and_no_scope_is_read_but_it_is_the_route():
    w, _ = _run(_turns(AGENT), repeats=1)
    exists = _scores(w, question_id=CONV, check_id="source_exists", turn=1, repeat=1)
    assert [r["reason"] for r in exists] == ["no_expected_sources"]  # scorers/exists.py UC_KINDS: no agent
    cited = _scores(w, question_id=CONV, check_id="citation_match", turn=1, repeat=1)
    assert cited and cited[0]["reason"] != "no_expected_sources"  # the turn's agent is expected
    assert [r["reason"] for r in _scores(w, question_id=CONV, check_id="scope_match", turn=1, repeat=1)] == ["no_scope"]
    # diagnosis 1.32: the turn's one expected agent is its route, and this turn's answer didn't reach it.
    assert [r["reason"] for r in _scores(w, question_id=CONV, check_id="route_match", turn=1, repeat=1)] == ["route_differs"]
