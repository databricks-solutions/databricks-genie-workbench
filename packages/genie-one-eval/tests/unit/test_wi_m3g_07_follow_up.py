"""A route and two drill-down variants make a follow-up conversation with one key per
turn, run through the scripted-conversation driver (the ported F-100 driver) and graded per turn, with the
session judges on the conversation (benchmark 1.43). Fakes only: the route's own executor double, a fake completer,
a fake Genie One target. Synthetic data only."""

from __future__ import annotations

import pytest

from . import test_wi_m3g_05_doubles as doubles  # noqa: F401 -- first: the doubles, where the real modules are absent

from genie_one_eval.contracts.benchmark import Key  # noqa: E402
from genie_one_eval.contracts.observation import Observation  # noqa: E402
from genie_one_eval.contracts.rows import rows_hash  # noqa: E402
from genie_one_eval.generate import follow_up as fu  # noqa: E402
from genie_one_eval.generate.identity import item_id  # noqa: E402
from genie_one_eval.generate.phrase import PhraseError  # noqa: E402
from genie_one_eval.generate.semantics import AssetSemantics, Field  # noqa: E402
from genie_one_eval.persona_ask import Route  # noqa: E402
from genie_one_eval.simulate import follow_up as run_fu  # noqa: E402

from .test_wi_m3g_05_route import TZ, Executor, cell, semantics  # noqa: E402
from .wi_m3_06_fakes import (  # noqa: E402,F401 -- _fake_session_traces is an autouse fixture
    NOW, RUN, ConversationTarget, FakeJudge, RecordingStore, RecordingTracer, _fake_session_traces,
)

MV = "main.demo.mv_revenue"
SCOPE = "finance-revenue"


def _follow_up_cell(**change):
    return cell("governed", **{"route_type": "follow_up", "shape": "aggregation", "group_by": [], "filters": [],
                               **change})


def _route(c=None, ex=None, sem=None, cert="certified"):
    ex = ex or Executor()
    out = fu.route_follow_up(c or _follow_up_cell(), semantics=sem if sem is not None else semantics(), curated=[],
                             execute=ex, writers=None, run_as="app_sp", as_of=None, timezone=TZ, certification=cert)
    return out, ex


# --- the turns: a route and two drill-downs --------------------------------------------------------------------------

def test_wi_m3g_07_3_a_follow_up_is_the_aggregation_then_two_drill_downs_each_adding_the_next_plain_dimension():
    cells = fu.turn_cells(_follow_up_cell(), semantics()[MV])
    assert [c.group_by for c in cells] == [[], ["region"], ["region", "fiscal_quarter"]]  # order_date is a time dimension
    assert {c.route_type for c in cells} == {"metric_view"}  # the asset's own route type, never follow_up


def test_wi_m3g_07_3_a_filtered_dimension_is_never_drilled_into():
    c = _follow_up_cell(filters=[{"dimension": "region", "op": "eq", "values": ["East"]}])
    sem = AssetSemantics(MV, (Field("net_revenue", "DECIMAL(18,2)"),),
                         (Field("region", "STRING"), Field("fiscal_quarter", "STRING"), Field("channel", "STRING")), ())
    assert [x.group_by for x in fu.turn_cells(c, sem)] == [[], ["fiscal_quarter"], ["fiscal_quarter", "channel"]]


def test_wi_m3g_07_3_an_asset_with_fewer_than_two_plain_dimensions_builds_no_follow_up():
    sem = {MV: AssetSemantics(MV, (Field("net_revenue", "DECIMAL(18,2)"),), (Field("region", "STRING"),), ())}
    out, ex = _route(sem=sem)
    assert out.excluded == "route_error:FollowUpRefused"
    assert ex.calls == []  # refused before anything runs


def test_wi_m3g_07_3_each_turn_has_its_own_golden_route_and_key():
    out, ex = _route()
    assert out.excluded is None
    assert len(out.turns) == 3 and len(ex.calls) == 3  # one statement per turn
    assert [t.route.group_by for t in out.turns] == [[], ["region"], ["region", "fiscal_quarter"]]
    assert all(isinstance(t.key, Key) for t in out.turns)
    assert len({t.route.sql for t in out.turns}) == 3


def test_wi_m3g_07_3_a_turn_the_route_excludes_excludes_the_follow_up_with_its_reason():
    class FailsOnQuarter(Executor):
        def __call__(self, sql, *, run_as):
            if "fiscal_quarter" in sql:
                raise TimeoutError("the warehouse timed out")
            return super().__call__(sql, run_as=run_as)

    out, _ = _route(ex=FailsOnQuarter())
    assert out.excluded is not None and out.excluded.startswith("route_error:")
    assert out.turns == []


# --- the phrasing ------------------------------------------------------------------------------------------------------

class Phraser:
    def __init__(self, replies):
        self.replies, self.calls = list(replies), []

    def __call__(self, prompt, payload):
        self.calls.append((prompt.id, payload))
        return self.replies.pop(0)


def test_wi_m3g_07_3_turn_one_is_phrased_as_a_question_and_each_later_turn_as_a_follow_up():
    out, _ = _route()
    phraser = Phraser(['{"question": "What was net revenue?"}', '{"question": "And by region?"}',
                       '{"question": "Split that by fiscal quarter too."}'])
    questions = fu.phrase_turns(out, scope_timezone=TZ, complete=phraser)
    assert questions == ["What was net revenue?", "And by region?", "Split that by fiscal quarter too."]
    assert [p for p, _ in phraser.calls] == ["phrase_question", "phrase_follow_up", "phrase_follow_up"]
    _, second = phraser.calls[1]
    assert second["previous_question"] == "What was net revenue?" and second["adds"] == "region"


def test_wi_m3g_07_3_a_follow_up_that_quotes_a_key_value_is_refused_by_the_gate():
    out, _ = _route()
    phraser = Phraser(['{"question": "What was net revenue?"}', '{"question": "Was East 10.50?"}'])
    with pytest.raises(PhraseError):
        fu.phrase_turns(out, scope_timezone=TZ, complete=phraser)


# --- the item ----------------------------------------------------------------------------------------------------------

def test_wi_m3g_07_3_a_follow_ups_id_holds_every_turns_route_and_is_the_same_on_every_build():
    out, _ = _route()
    again, _ = _route()
    first = fu.item_id_of(out, scope_id=SCOPE, pattern_id="revenue.net_revenue:aggregation")
    assert first == fu.item_id_of(again, scope_id=SCOPE, pattern_id="revenue.net_revenue:aggregation")
    one_turn_less = item_id(scope_id=SCOPE, pattern_id="revenue.net_revenue:aggregation", item_kind="keyed",
                            route=out.turns[0].route)
    assert first != one_turn_less and first.startswith("g-")


def test_wi_m3g_07_3_the_items_turns_carry_turns_two_to_n_and_its_strength_is_the_weakest_turns():
    out, _ = _route()
    turns = fu.later_turns(out, ["What was net revenue?", "And by region?", "And by quarter?"])
    assert [t.turn for t in turns] == [2, 3]
    assert [t.golden_route.group_by for t in turns] == [["region"], ["region", "fiscal_quarter"]]
    assert out.key_strength in {t.key_strength for t in out.turns}


# --- the run: one conversation through the driver, graded per turn, judged per session ---------------------------------

def _asked(questions, target=None, judge=None):
    target = target or ConversationTarget()
    store = RecordingStore()
    route = Route(persona="base", run_as=None, target=target)
    result = run_fu.run_follow_up(questions, question_id="g-0123456789abcdef", route=route, run_id=RUN,
                                  identity="app", store=store, now=NOW, judge=judge or FakeJudge(),
                                  tracer=RecordingTracer())
    return result, store, target


def test_wi_m3g_07_3_the_turns_are_asked_in_order_in_one_conversation_through_the_driver():
    questions = ["What was net revenue?", "And by region?", "And by quarter?"]
    result, store, target = _asked(questions)
    assert [q for q, _ in target.asks] == questions  # verbatim: no user model writes a turn
    assert target.conversations()[0] is None and set(target.conversations()[1:]) == {"conv-1"}
    assert [o.turn for o in store.observations] == [1, 2, 3]
    assert result.ended == "max_turns"  # no goal check ends it early


def test_wi_m3g_07_3_the_session_judges_run_once_on_the_conversation():
    judge = FakeJudge()
    _, store, _ = _asked(["Q1?", "Q2?", "Q3?"], judge=judge)
    assert {s.check_id for s in store.scores} == {"knowledge_retention", "conversation_completeness"}
    assert len(store.score_writes) == 1


def test_wi_m3g_07_3_each_turn_is_graded_against_its_own_key():
    out, _ = _route()
    keys = [t.key for t in out.turns]

    def obs(turn, rows):
        columns = [c.model_dump() for c in keys[turn - 1].columns]
        return Observation(run_id=RUN, question_id="g-0123456789abcdef", repeat=1, identity="app", status="completed",
                           final_answer="answer", asked_at=NOW, completed_at=NOW, polls=1, turn=turn,
                           query_items=[{"item_id": "s1", "sql": "SELECT 1"}],
                           result=[{"item_id": "s1", "columns": columns, "row_count": len(rows),
                                    "rows_sample": rows, "rows_hash": rows_hash(columns, rows)}])

    right = [obs(1, keys[0].rows_sample), obs(2, keys[1].rows_sample), obs(3, [["Nowhere", "0.00"]])]
    from genie_one_eval.scorers.follow_up import grade_turns

    graded = grade_turns(out, ["Q1?", "Q2?", "Q3?"], right, question_id="g-0123456789abcdef")
    by_turn = {turn: {s.check_id: s.outcome for s in rows if s.repeat > 0} for turn, rows in graded.items()}
    assert by_turn[1]["rows_match"] == "pass" and by_turn[2]["rows_match"] == "pass"
    assert by_turn[3]["rows_match"] == "fail"  # turn 3's answer isn't turn 3's key
