"""CV1 item C (the question view's "This question's path" for a conversation item read "Nothing observable"):
the run map's question entry for a conversation holds each turn's observed path (turns: [{turn, path_ids}]), in turn
order, and its path_ids are every turn's path. A single question's entry is unchanged (no turns key). Synthetic data."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from genie_one_eval.contracts.observation import Observation, PathEvent
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map.graph import DomainView, build_run_map, node_of

RUN = "00000000-0000-4000-8000-0000000cc001"
T0 = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
NOW = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)
ORDERS = "cat_syn.sch_sales.tbl_orders"
REFUNDS = "cat_syn.sch_sales.tbl_refunds"
LEDGER = "cat_syn.sch_fin.mv_ledger"
VIEW = DomainView(domains=(), members={}, kinds={})


def _turn(n: int, text: str, source: str) -> dict:
    return {"turn": n, "question": text, "reference_sql": "SELECT 1",
            "expected_sources": [{"kind": "table_or_metric_view", "ref": source}]}


def conversation() -> Question:
    return Question(id="c1", question="How many flights in 2024?",
                    turns=[_turn(1, "How many flights in 2024?", ORDERS), _turn(2, "And in 2025?", LEDGER)])


def turn_obs(turn: int, repeat: int, path: list[PathEvent]) -> Observation:
    return Observation(run_id=RUN, question_id="c1", repeat=repeat, identity="app", status="completed", asked_at=T0,
                       completed_at=T0 + timedelta(seconds=30), polls=2, final_answer="Synthetic.", turn=turn,
                       path=path)


def ev(seq: int, ref: str) -> PathEvent:
    return PathEvent(seq=seq, kind="sql_table", ref=f"table:{ref}", label=ref, at=T0)


def test_cv1_a_conversation_entry_holds_each_turns_own_path_in_turn_order():
    observations = [turn_obs(2, 1, [ev(1, REFUNDS)]), turn_obs(1, 1, [ev(1, ORDERS)])]
    built = build_run_map(RUN, [conversation()], observations, VIEW, now=NOW)
    (entry,) = built["questions"]
    orders, refunds = node_of(f"table:{ORDERS}")[0], node_of(f"table:{REFUNDS}")[0]
    ledger = node_of(f"table:{LEDGER}")[0]
    # lane MX1 (api 1.next): each turn also names its own expected sources, reached or not
    assert entry["turns"] == [{"turn": 1, "path_ids": [orders], "expected_ids": [orders]},
                              {"turn": 2, "path_ids": [refunds], "expected_ids": [ledger]}]
    assert entry["path_ids"] == [orders, refunds]


def test_cv1_a_conversation_turns_are_each_turns_first_reach_over_its_repeats():
    observations = [turn_obs(1, 1, [ev(1, ORDERS)]), turn_obs(1, 2, [ev(1, ORDERS), ev(2, REFUNDS)])]
    built = build_run_map(RUN, [conversation()], observations, VIEW, now=NOW)
    (entry,) = built["questions"]
    orders, refunds = node_of(f"table:{ORDERS}")[0], node_of(f"table:{REFUNDS}")[0]
    assert entry["turns"][0] == {"turn": 1, "path_ids": [orders, refunds], "expected_ids": [orders]}


def test_cv1_a_single_question_entry_has_no_turns_key():
    single = Question(id="q-1", question="How many flights in 2024?")
    observation = Observation(run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=T0,
                              completed_at=T0 + timedelta(seconds=30), polls=2, final_answer="Synthetic.",
                              path=[ev(1, ORDERS)])
    built = build_run_map(RUN, [single], [observation], VIEW, now=NOW)
    assert "turns" not in built["questions"][0]


def test_cv1_a_conversation_run_writes_each_turns_path_into_its_map():
    # The run's map as grade stores it: the conversation's entry carries a path per turn, in turn order (the turns are
    # observations of the run, each built with its path by _map_the_run).
    import json

    from .test_adr113_conversation_run import CONV as CONV_ID, RIGHT_THEN_WRONG, _run
    from .test_wi_m1_08_job_phases import RUN_1

    w, _ = _run(RIGHT_THEN_WRONG)
    snapshots = [r for r in w.engine.table("map_snapshots").rows if r["run_id"] == RUN_1]
    assert len(snapshots) == 1, [r for r in w.engine.table("runs").rows][0].get("config_json")
    (row,) = snapshots
    (entry,) = [q for q in json.loads(row["graph_json"])["questions"] if q["question_id"] == CONV_ID]
    assert [t["turn"] for t in entry["turns"]] == [1, 2]
    assert all(isinstance(t["path_ids"], list) for t in entry["turns"])
