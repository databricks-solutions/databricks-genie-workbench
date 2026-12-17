"""tests/e2e/g1e/pilot/replay_one_at_a_time.py (the human's item (b)): the offline replay behind
"87 of 87" counts what the engine's claim code does with a run's shapes asked one at a time. Synthetic asks with a
known answer; the IDs are fictional."""

import importlib.util
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from genie_one_eval.contracts.observation import Citation, Observation, QueryItem

_PATH = Path(__file__).resolve().parents[2] / "e2e" / "g1e" / "pilot" / "replay_one_at_a_time.py"
_spec = importlib.util.spec_from_file_location("replay_one_at_a_time", _PATH)
r = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(r)

A, B = "0" * 31 + "a", "0" * 31 + "b"
T0 = datetime(2026, 10, 1, 9, 0, tzinfo=timezone.utc)
RUN = "11111111-1111-4111-8111-111111111111"
EARLIER = "22222222-2222-4222-8222-222222222222"


def _obs(q, repeat, at, agent=None, *, seconds=40, statement=None, stopped=False):
    citations = [Citation(kind="page", ref="p1", label="Revenue", url="https://workspace.example.com/p1")]
    if agent:
        citations.append(Citation(kind="agent", ref=agent, label="Agent",
                                  url=f"https://workspace.example.com/genie/rooms/{agent}"))
    asked = T0 + timedelta(seconds=at)
    end = asked + timedelta(seconds=seconds)
    doc = {"run_id": RUN, "question_id": q, "repeat": repeat, "identity": "app", "conversation_id": f"c-{q}-{repeat}",
           "status": "error" if stopped else "completed", "asked_at": asked,
           "completed_at": None if stopped else end, "error_at": end if stopped else None,
           "polls": 3, "final_answer": None if stopped else "An answer", "citations": citations}
    if statement:
        doc["handoff"] = {"status": "matched", "agent_id": agent, "agent_conversation_id": "x", "message_id": "m",
                          "question_as_handed_off": "q", "sql": "SELECT 1", "statement_id": statement}
        doc["query_items"] = [QueryItem(item_id="handoff", sql="SELECT 1", source="handoff", statement_id=statement)]
    return Observation(**doc)


# Two repeats asked together in the run; three of the four questions cited an agent.
STORED = [
    _obs("q1", 1, 0, A, statement="s1"), _obs("q2", 1, 5), _obs("q3", 1, 10, A), _obs("q4", 1, 15, B),
    _obs("q1", 2, 2, A, statement="s2"), _obs("q2", 2, 7), _obs("q3", 2, 12, A), _obs("q4", 2, 17, B),
]
TIMES = {"s1": [str(T0 + timedelta(seconds=9)), str(T0 + timedelta(seconds=10))],
         "s2": [str(T0 + timedelta(days=1)), None]}  # outside its ask: placed mid-window
RUNS = [[RUN, str(T0), str(T0 + timedelta(minutes=5)), None],
        [EARLIER, str(T0 - timedelta(days=1)), str(T0 - timedelta(days=1, minutes=-30)), None]]


def test_replay_one_at_a_time_claims_every_hand_off_by_time_and_right():
    out = r.replay(STORED, TIMES, RUNS, RUN)

    assert out["asks"] == 8 and out["citing_an_agent"] == 6
    assert out["placed_by_query_history"] == 1  # s2's start is outside its ask
    assert out["other_runs"] == 1  # the replayed run is left out
    assert out["stopped_before_an_answer"] == 0
    assert out["one_at_a_time"] == {"claimed by time, right": 6}


def test_replay_hazard_1_a_stopped_ask_never_lets_a_wrong_claim_through():
    out = r.replay(STORED, TIMES, RUNS, RUN)["hazard_1"]

    assert not any("wrong" in k for k in out)
    assert out.get("ambiguous", 0) >= 1


def test_replay_hazard_2_a_hand_off_after_its_answer_is_the_assumption_it_names():
    out = r.replay(STORED, TIMES, RUNS, RUN)["hazard_2"]

    assert out.get("claimed by time, wrong") == 1


def test_replay_an_identity_run_with_no_start_leaves_every_claim_ambiguous():
    runs = RUNS + [["33333333-3333-4333-8333-333333333333", None, None, None]]

    assert r.replay(STORED, TIMES, runs, RUN)["one_at_a_time"] == {"ambiguous": 6}


def test_replay_counts_a_stopped_ask_and_an_ask_with_no_end_stops_it():
    stopped = STORED[:-1] + [_obs("q4", 2, 17, B, stopped=True)]
    assert r.replay(stopped, TIMES, RUNS, RUN)["stopped_before_an_answer"] == 1

    no_end = STORED[:-1] + [STORED[-1].model_copy(update={"completed_at": None, "error_at": None})]
    with pytest.raises(r.Unreadable):
        r.replay(no_end, TIMES, RUNS, RUN)


def test_replay_main_refuses_a_run_id_not_among_the_reads(tmp_path, capsys):
    obs = tmp_path / "observations.json"
    obs.write_text(json.dumps([{"observation": o.to_json()} for o in STORED]))
    reads = tmp_path / "reads.json"
    reads.write_text(json.dumps({"times": TIMES, "runs": RUNS}))

    assert r.main(["--observations", str(obs), "--reads", str(reads), "--run-id", EARLIER[:-1] + "3"]) == 2
    assert r.main(["--observations", str(obs), "--reads", str(reads), "--run-id", RUN]) == 0
    assert json.loads(capsys.readouterr().out)["one_at_a_time"] == {"claimed by time, right": 6}
