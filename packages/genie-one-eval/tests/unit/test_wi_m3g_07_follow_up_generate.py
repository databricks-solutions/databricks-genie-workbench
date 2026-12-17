"""WI-M3G-07, wired into generate (benchmark 1.44 §4 and §5): the plan's follow_up cell is
routed (no longer KindNotBuilt), phrased turn by turn, gated per turn (the round trip reads the conversation so far,
nothing is repaired), and stored with its turns, each with its own qualification. The fake workspace, warehouse and
completers of test_wi_m3g_10_phases. Synthetic data only."""

from __future__ import annotations

import re

import pytest

from genie_one_eval.store.sql import SqlResult

from genie_one_eval.generate import follow_up as fu
from genie_one_eval.generate import store as generate_store
from genie_one_eval.jobs import generate_entry as rg

from .test_wi_m3g_08_gate_qualify import Model, answer, helper
from .test_wi_m3g_10_phases import (
    ASSET_VALUES_READ, OTHER, PHRASER, RT_SQL, Warehouse, _run, _store, by_cell, phases, plan_doc, questions, through,
)

FOLLOW_UP = next(c["cell_id"] for c in plan_doc()["cells"] if c["route_type"] == "follow_up")
FOLLOW_UPS = [answer(question="And by region?"), answer(question="Split that by product line too.")]


def completers(follow_ups=None, round_trip=None, repair=None):
    repairer = repair or helper()
    return rg.Completers(
        phrase=Model(PHRASER, phrase_question=questions(), phrase_follow_up=follow_ups or FOLLOW_UPS), writers=None,
        round_trip=round_trip or _Reader(faithful_reader), repair=repairer, quality=repairer)


class DrillWarehouse(Warehouse):
    """The phases' warehouse, with each MEASURE() read answering the columns it groups by (one row per value), so a
    drill-down's key holds its own dimensions, as a real warehouse's does."""

    def execute(self, sql, params=()):
        if "MEASURE(" in sql and not ASSET_VALUES_READ.match(sql):
            self.reads.append(sql)
            dims = re.findall(r"`(\w+)`, ", sql.split("MEASURE(")[0])
            columns = [{"name": d, "type_text": "STRING"} for d in dims] + [{"name": "net_revenue",
                                                                              "type_text": "DECIMAL(18,2)"}]
            rows = [[f"{d}-{i}" for d in dims] + [f"{10 + i}.5"] for i in range(2)]
            return SqlResult(columns, rows)
        return super().execute(sql, params)


DIMS = ("region", "product_line")


def _sql(dims) -> str:
    picked = "".join(f"`{d}`, " for d in dims)
    group = f" GROUP BY {', '.join(f'`{d}`' for d in dims)}" if dims else ""
    return f"SELECT {picked}MEASURE(`net_revenue`) AS `net_revenue` FROM `main`.`demo`.`mv_revenue`{group}"


def faithful_reader(prompt, payload):
    """A round-trip reader that reads the conversation so far back into its cumulative plan: k questions, k - 1 dims;
    one question reads as the keyed items' usual plan."""
    lines = payload["question"].split("\n")
    return answer(sql=_sql(DIMS[:len(lines) - 1])) if len(lines) > 1 else answer(sql=RT_SQL)


def _through(last, c=None):
    _, store = _store(warehouse=DrillWarehouse())
    run = through(phases(), _run(store, c or completers()), last)
    return run, store


def _follow_up(run):
    (found,) = [q for q in run.qualified if q.candidate.cell_id == FOLLOW_UP]
    return found


def test_wi_m3g_07_3_the_follow_up_cell_is_routed_turn_by_turn_and_never_kind_not_built():
    run, _ = _through("route")
    outcome = by_cell(run.routes)[FOLLOW_UP]
    assert outcome.excluded is None
    routed = run.follow_ups[FOLLOW_UP]
    assert [len(t.route.group_by) for t in routed.turns] == [0, 1, 2]
    assert outcome.route == routed.turns[0].route  # turn 1 is the cell's outcome


def test_wi_m3g_07_3_the_candidate_is_a_follow_up_with_its_later_turns_phrased_as_follow_ups():
    c = completers()
    run, _ = _through("phrase", c)
    (cand,) = [x for x in run.candidates if x.cell_id == FOLLOW_UP]
    assert (cand.item_kind, cand.expect) == ("follow_up", "answer")
    assert [t.question for t in cand.turns] == ["And by region?", "Split that by product line too."]
    assert cand.item_id == fu.item_id_of(run.follow_ups[FOLLOW_UP], scope_id="finance-revenue",
                                         pattern_id=cand.pattern_id)
    assert len(c.phrase.asked("phrase_follow_up")) == 2


def test_wi_m3g_07_3_every_turn_is_gated_and_the_round_trip_reads_the_conversation_so_far():
    rt = _Reader(faithful_reader)
    run, _ = _through("qualify", completers(round_trip=rt))
    q = _follow_up(run)
    assert q.qualification.state == "qualified", q.qualification.reasons
    assert [t.qualification.state for t in q.candidate.turns] == ["qualified", "qualified"]
    texts = [p["question"] for _, p in rt.calls]
    first = q.candidate.question
    assert f"{first}\nAnd by region?" in texts  # turn 2 reads turns 1 and 2, in order
    assert f"{first}\nAnd by region?\nSplit that by product line too." in texts
    later = q.candidate.turns[0].qualification.checks
    assert {(c.check, c.outcome) for c in later if c.check in ("duplicate", "leaks_context")} == {
        ("duplicate", "not_run"), ("leaks_context", "not_run")}  # the item's checks, run once on turn 1


def test_wi_m3g_07_3_a_turn_that_fails_excludes_the_follow_up_and_names_the_turn():
    def reader(prompt, payload):  # the last turn's read-back is undecidable; every other turn reproduces
        return "not json" if payload["question"].endswith("product line too.") else faithful_reader(prompt, payload)

    run, _ = _through("qualify", completers(round_trip=_Reader(reader)))
    q = _follow_up(run)
    assert q.qualification.state == "excluded"
    assert any(r.startswith("turn3:round_trip") for r in q.qualification.reasons), q.qualification.reasons


class _Reader:
    model = OTHER

    def __init__(self, fn):
        self.fn, self.calls = fn, []

    def __call__(self, prompt, payload):
        self.calls.append((prompt, payload))
        return self.fn(prompt, payload)


def test_wi_m3g_07_3_a_follow_up_is_never_repaired_even_where_a_keyed_item_would_be():
    repair = helper(quality="judged_ambiguous")  # a question-level fail: a keyed item is repaired on it
    run, _ = _through("qualify", completers(repair=repair))
    q = _follow_up(run)
    assert q.qualification.state == "excluded"
    assert q.qualification.repair.attempted is False
    assert all(t.qualification.repair.attempted is False for t in q.candidate.turns)
    keyed = [x for x in run.qualified if x.candidate.item_kind == "keyed"]
    assert any(x.qualification.repair.attempted for x in keyed)  # the control: the same fail repairs a keyed item
    follow_up_texts = {q.candidate.question, *(t.question for t in q.candidate.turns)}
    assert not [p for p in repair.asked("repair_question") if p.get("question") in follow_up_texts]


def test_wi_m3g_07_3_the_stored_item_carries_its_turns_each_with_its_qualification():
    run, _ = _through("qualify")
    item = generate_store.item_from_qualified(_follow_up(run), scope_id="finance-revenue", scope_version=3, version=1)
    assert item.item_kind == "follow_up" and [t.turn for t in item.turns] == [2, 3]
    assert all(t.qualification is not None for t in item.turns)
    row = generate_store.item_row(item, version=1, holdout=False)
    back = generate_store.item_from_row(row)
    assert back.turns == item.turns  # round-trips through benchmark_items.turns_json


def test_wi_m3g_07_3_a_follow_up_never_collides_with_the_keyed_item_of_its_turn_ones_pattern():
    run, _ = _through("qualify")
    q = _follow_up(run)
    keyed = [x for x in run.qualified if x.candidate.item_kind == "keyed" and x.candidate.pattern_id == q.candidate.pattern_id]
    assert keyed and all(x.qualification.state != "excluded" or "duplicate:duplicate_of" not in x.qualification.reasons
                         for x in keyed)
    assert "duplicate:duplicate_of" not in q.qualification.reasons


def test_wi_m3g_07_3_a_follow_up_the_version_carries_is_its_own_duplicate():
    _, store = _store()
    run = through(phases(), _run(store, completers()), "phrase")
    (cand,) = [x for x in run.candidates if x.cell_id == FOLLOW_UP]
    run.carried = frozenset({cand.item_id})
    run.qualified = phases().qualify(run)
    q = _follow_up(run)
    assert q.qualification.state == "excluded" and "duplicate:duplicate_of" in q.qualification.reasons


def test_wi_m3g_07_3_the_follow_up_prompt_is_one_the_job_syncs():
    assert fu.PHRASE_FOLLOW_UP_V1 in rg.GENERATE_PROMPTS


@pytest.mark.parametrize("unused", [None])
def test_wi_m3g_07_3_follow_up_is_a_built_kind(unused):
    assert "follow_up" in rg.BUILT_KINDS
