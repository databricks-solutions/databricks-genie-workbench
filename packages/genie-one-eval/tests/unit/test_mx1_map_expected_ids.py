"""Lane MX1 (the lead's walk): a question whose sources all matched drew every table it read as "Extra,
scope not known" on its Path map, because the run map's question entry named only the expected sources it missed
(missing_ids), so the map had no expected set for a question that missed nothing. The entry now carries expected_ids:
each expected source's node ID, reached or not, first each, from the same reach as the run-wide expected set (api
1.next). A missing definition stays in missing_ids only. A conversation's turns carry their own. Synthetic data only."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from genie_one_eval.contracts.observation import MissingSource, Observation, PathEvent
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map.graph import DomainView, build_run_map, node_of

RUN = "00000000-0000-4000-8000-00000000ab01"
T0 = datetime(2026, 12, 11, 9, 0, tzinfo=timezone.utc)
NOW = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)
ORDERS = "cat_syn.sch_sales.tbl_orders"
REFUNDS = "cat_syn.sch_sales.tbl_refunds"
LEDGER = "cat_syn.sch_fin.mv_ledger"
VIEW = DomainView(domains=(), members={}, kinds={})


def nid(ref: str) -> str:
    return node_of(f"table:{ref}")[0]


def question(qid: str, *refs: str) -> Question:
    return Question(id=qid, question=f"Synthetic question {qid}?",
                    expected_sources=[{"kind": "table_or_metric_view", "ref": r} for r in refs])


def ev(seq: int, ref: str) -> PathEvent:
    return PathEvent(seq=seq, kind="sql_table", ref=f"table:{ref}", label=ref, at=T0)


def obs(qid: str, path: list[PathEvent], missing: list[MissingSource] | None = None, turn: int | None = None,
        repeat: int = 1) -> Observation:
    return Observation(run_id=RUN, question_id=qid, repeat=repeat, identity="app", status="completed", asked_at=T0,
                       completed_at=T0 + timedelta(seconds=30), polls=2, final_answer="Synthetic.", path=path,
                       missing=missing, turn=turn)


def test_mx1_a_question_that_reached_every_expected_source_names_them_in_expected_ids_and_misses_none():
    built = build_run_map(RUN, [question("q-1", ORDERS, REFUNDS)], [obs("q-1", [ev(1, REFUNDS), ev(2, ORDERS)])],
                          VIEW, now=NOW)
    (entry,) = built["questions"]
    assert entry["missing_ids"] == []
    # In the order the question lists them, not the path's.
    assert entry["expected_ids"] == [nid(ORDERS), nid(REFUNDS)]
    assert entry["path_ids"] == [nid(REFUNDS), nid(ORDERS)]


def test_mx1_expected_ids_holds_a_missed_source_too_and_never_a_missing_definition():
    missing = [MissingSource(ref=f"table:{REFUNDS}", label="tbl_refunds", reason="uncited"),
               MissingSource(ref=f"table:{ORDERS}", label="net revenue", reason="missing_definition")]
    built = build_run_map(RUN, [question("q-1", ORDERS, REFUNDS)], [obs("q-1", [ev(1, ORDERS)], missing)], VIEW,
                          now=NOW)
    (entry,) = built["questions"]
    assert entry["expected_ids"] == [nid(ORDERS), nid(REFUNDS)]
    assert f"missing_definition:{nid(ORDERS)}" in entry["missing_ids"]
    assert not any(i.startswith("missing_definition:") for i in entry["expected_ids"])


def test_mx1_a_question_with_no_expected_sources_has_an_empty_expected_list():
    built = build_run_map(RUN, [question("q-1")], [obs("q-1", [ev(1, ORDERS)])], VIEW, now=NOW)
    assert built["questions"][0]["expected_ids"] == []


def test_mx1_each_question_has_its_own_expected_ids_never_the_runs():
    built = build_run_map(RUN, [question("q-1", ORDERS), question("q-2", LEDGER)],
                          [obs("q-1", [ev(1, ORDERS)]), obs("q-2", [ev(1, LEDGER)])], VIEW, now=NOW)
    by_id = {e["question_id"]: e for e in built["questions"]}
    assert by_id["q-1"]["expected_ids"] == [nid(ORDERS)]
    assert by_id["q-2"]["expected_ids"] == [nid(LEDGER)]


def test_mx1_a_conversations_entry_and_each_turn_carry_the_turns_expected_sources():
    def turn(n: int, ref: str) -> dict:
        return {"turn": n, "question": f"Synthetic turn {n}?", "reference_sql": "SELECT 1",
                "expected_sources": [{"kind": "table_or_metric_view", "ref": ref}]}

    conv = Question(id="c1", question="Synthetic turn 1?", turns=[turn(1, ORDERS), turn(2, LEDGER)])
    built = build_run_map(RUN, [conv], [obs("c1", [ev(1, ORDERS)], turn=1), obs("c1", [ev(1, LEDGER)], turn=2)],
                          VIEW, now=NOW)
    (entry,) = built["questions"]
    assert entry["expected_ids"] == [nid(ORDERS), nid(LEDGER)]
    assert [(t["turn"], t["expected_ids"]) for t in entry["turns"]] == [(1, [nid(ORDERS)]), (2, [nid(LEDGER)])]


def test_mx1_expected_ids_names_only_nodes_the_graph_kept():
    # The one cap rule keeps every expected node first, so an expected node is always kept; the filter is the
    # same one path_ids and missing_ids pass through (a question names only nodes the graph carries).
    built = build_run_map(RUN, [question("q-1", ORDERS, REFUNDS)], [obs("q-1", [ev(1, ORDERS)])], VIEW, now=NOW)
    kept = {n["id"] for n in built["graph"]["assets"]["nodes"]}
    assert set(built["questions"][0]["expected_ids"]) <= kept
