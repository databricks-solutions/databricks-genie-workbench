"""WI-M3G-07, benchmark 1.45 and uc 1.56: a run over a
generated benchmark version asks a follow_up item as a conversation: prepare writes its questions row with kind
conversation and its turns (turn 1 the item's own route, turns 2 to n its stored Turns, each turn's key its route's
SQL), and records no follow_ups_held. Synthetic rows; the fakes are lane K's and test_wi_m3g_11's."""

import json

from genie_one_eval.pipeline import run_phase

from .test_lane_k_approval_prepare import ORDERS, REVENUE, Q01, Q02, Q13, _asked, _config, _row, _start
from .test_wi_m1_08_job_phases import RUN_1
from .test_wi_m2_03_datasets_and_experiment import fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m3g_11_benchmark_prepare import _run_row


def _follow_up(row):
    """A runnable item's row as a follow_up: its route is turn 1, one later turn on the same route (synthetic)."""
    route = json.loads(row["golden_route_json"])
    turn = {"turn": 2, "question": "And by region?", "restatement": "the same, by region", "golden_route": route}
    return {**row, "item_kind": "follow_up", "turns_json": json.dumps([turn], sort_keys=True)}


def _questions(w):
    return {r["question_id"]: r for r in w.engine.table("questions").rows}


def test_wi_m3g_07_3_a_follow_up_is_asked_as_a_conversation_with_its_turns_and_nothing_is_held(fake_mlflow):  # noqa: F811
    rows = [_row(Q13, REVENUE), _follow_up(_row(Q01, ORDERS)), _row(Q02, "orders.total:aggregation")]
    w, s, config = _start(fake_mlflow(), rows)
    run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    assert _asked(w) == sorted([Q01, Q02, Q13])
    follow_up = _questions(w)[Q01]
    assert follow_up["kind"] == "conversation" and _questions(w)[Q13]["kind"] == "target"
    turns = json.loads(follow_up["expectations_json"])["turns"]
    route_sql = json.loads(rows[1]["golden_route_json"])["sql"]
    assert [(t["turn"], t["question"] == follow_up["question"] if t["turn"] == 1 else t["question"]) for t in turns] == [
        (1, True), (2, "And by region?")]
    assert {t["reference_sql"] for t in turns} == {route_sql}  # each turn keyed by its own route's SQL
    assert "follow_ups_held" not in _config(w)


def test_wi_m3g_07_3_a_version_with_no_follow_up_has_no_conversation(fake_mlflow):  # noqa: F811
    rows = [_row(Q13, REVENUE), _row(Q01, ORDERS), _row(Q02, "orders.total:aggregation")]
    w, s, config = _start(fake_mlflow(), rows)
    run_phase("prepare", RUN_1, config, s)
    assert {r["kind"] for r in _questions(w).values()} == {"target"}
    assert "follow_ups_held" not in _config(w)


def test_wi_m3g_07_3_a_version_of_only_follow_ups_is_asked_not_refused(fake_mlflow):  # noqa: F811
    rows = [_follow_up(_row(Q13, REVENUE)), _follow_up(_row(Q01, ORDERS)),
            _follow_up(_row(Q02, "orders.total:aggregation"))]
    w, s, config = _start(fake_mlflow(), rows)
    run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    assert {r["kind"] for r in _questions(w).values()} == {"conversation"}
