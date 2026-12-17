"""Persona memory, measured in three parts and reported, never scored.

- Isolation: no answer of a persona cites a conversation another role owns (a fake owner map).
- Recall: a memory scenario's setup turns run in one conversation and its probe in a new conversation of the same role,
  through the ported F-100 turn runner; recall_rate is the share of expected_recall terms the probe answer carries.
- Carry-over: an opt-out run against a cleared run of the same set and persona.

Every ask goes to a fake target; nothing leaves the process. Synthetic data only."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from genie_one_eval import ask
from genie_one_eval.attribution import memory
from genie_one_eval.contracts.observation import Citation, Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.persona_ask import Route
from genie_one_eval.scorers import grade_question
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.fake import FakeSqlEngine

from .wi_m3_06_fakes import ConversationTarget, RecordingStore

NOW = datetime(2026, 12, 5, 9, 0, tzinfo=timezone.utc)
RUN = "00000000-0000-4000-8000-0000000000d1"
EARLIER = "00000000-0000-4000-8000-0000000000d0"
SCENARIO_Q = Question(id="q-memory-1", question="What was our fiscal year start again?",
                      memory_scenario={"setup": ["Remember: our fiscal year starts in February.",
                                                 "And our currency is the euro."],
                                       "probe": "When does our fiscal year start, and in which currency do we report?",
                                       "expected_recall": ["February", "euro"]})


def _conv(ref: str) -> Citation:
    return Citation(kind="conversation", ref=ref, label="Earlier chat", url="https://workspace.example.com/one/c")


def _table(ref: str) -> Citation:
    return Citation(kind="table_or_metric_view", ref=ref, label=ref, url="https://workspace.example.com/explore")


def _obs(qid="q1", citations=(), answer="Revenue was 3.9 million.", status="completed", run=RUN, persona="analyst",
         conversation_id="c-own") -> Observation:
    return Observation(run_id=run, question_id=qid, repeat=1, identity="app", status=status,
                       final_answer=answer if status == "completed" else None, citations=list(citations),
                       conversation_id=conversation_id, asked_at=NOW, completed_at=NOW if status == "completed" else None,
                       error_at=NOW if status == "error" else None, polls=1, persona=persona, run_as="g-analyst")


# --- AC-WI-M3-24.1 isolation ---------------------------------------------------------------------------------------

def test_wi_m3_24_1_a_citation_of_another_roles_conversation_breaks_isolation_and_names_the_question():
    owners = {"c-own": "g-analyst", "c-theirs": "g-finance"}
    result = memory.isolation([_obs("q1", [_conv("c-own")]), _obs("q2", [_conv("c-theirs")])], role="g-analyst",
                              owner_of=owners.get)
    assert (result.ok, result.cross_role_citations, result.question_ids) == (False, 1, ["q2"])


def test_wi_m3_24_1_only_the_personas_own_conversations_cited_holds_isolation():
    owners = {"c-own": "g-analyst"}
    result = memory.isolation([_obs("q1", [_conv("c-own")]), _obs("q2")], role="g-analyst", owner_of=owners.get)
    assert (result.ok, result.cross_role_citations, result.question_ids) == (True, 0, [])


def test_wi_m3_24_1_a_conversation_whose_owner_cant_be_read_isnt_proof_of_isolation():
    result = memory.isolation([_obs("q1", [_conv("c-unknown")])], role="g-analyst", owner_of=lambda ref: None)
    assert result.ok is None  # not evaluable: an unknown owner is never read as the persona's own


@pytest.mark.parametrize("cleared", [True, False])
def test_wi_m3_24_1_isolation_runs_on_cleared_and_opt_out_runs_alike(cleared):
    owners = {"c-theirs": "g-finance"}
    rows = memory.memory_rows(run_id=RUN, persona="analyst", role="g-analyst", cleared=cleared,
                              observations=[_obs("q2", [_conv("c-theirs")])], owner_of=owners.get)
    (row,) = rows
    assert (row["scenario_id"], row["isolation_ok"], row["cleared"]) == ("-", False, cleared)


# --- AC-WI-M3-24.2 recall, through the turn runner --------------------------------------------------------------------

def _route(target) -> Route:
    return Route(persona="analyst", run_as="g-analyst", target=target)


def test_wi_m3_24_2_setup_turns_share_one_conversation_and_the_probe_opens_a_new_one_of_the_same_role():
    target = ConversationTarget()
    store = RecordingStore()
    ran = memory.run_scenario(SCENARIO_Q, route=_route(target), run_id=RUN, identity="app", store=store, now=NOW)
    convs = target.conversations()
    assert convs[0] is None and convs[1] == "conv-1"  # the setup continues one conversation
    assert convs[2] is None  # the probe starts a new one
    setup, probe = ran.setup, ran.probe
    assert {o.conversation_id for o in setup} == {"conv-1"} and probe.conversation_id == "conv-2"
    assert [o.turn for o in [*setup, probe]] == [1, 2, 3]  # each its own row (the turn key)
    assert len({o.session_id for o in setup}) == 1 and probe.session_id not in {o.session_id for o in setup}
    assert {(o.persona, o.run_as) for o in store.observations} == {("analyst", "g-analyst")}  # no role switch


def test_wi_m3_24_2_recall_rate_is_the_share_of_expected_terms_in_the_probe_answer():
    probe = _obs(answer="Your fiscal year starts in February.")
    recall = memory.recall(SCENARIO_Q.memory_scenario, probe, passed=True)
    assert (recall.rate, recall.helped, recall.hurt, recall.reason) == (0.5, 1, 0, None)


def test_wi_m3_24_2_a_probe_that_recalls_and_fails_counts_as_hurt_and_one_that_recalls_nothing_counts_neither():
    hurt = memory.recall(SCENARIO_Q.memory_scenario, _obs(answer="It starts in February, in dollars."), passed=False)
    assert (hurt.helped, hurt.hurt) == (0, 1)
    none = memory.recall(SCENARIO_Q.memory_scenario, _obs(answer="I don't know."), passed=True)
    assert (none.rate, none.helped, none.hurt) == (0.0, 0, 0)


def test_wi_m3_24_2_terms_match_whole_words_case_insensitively():
    recall = memory.recall(SCENARIO_Q.memory_scenario, _obs(answer="FEBRUARY, and the EURO."), passed=None)
    assert recall.rate == 1.0
    assert memory.recall(SCENARIO_Q.memory_scenario, _obs(answer="Februaryish eurozone"), passed=None).rate == 0.0


# --- AC-WI-M3-24.3 carry-over ------------------------------------------------------------------------------------------

def test_wi_m3_24_3_carry_over_counts_changed_answers_and_those_citing_the_earlier_run():
    # A changed answer is one whose citation set (its stable kinds) or headline values differ (attribution.combine's
    # own rules, as the repeat comparison reads them).
    cleared = [_obs("q1", [_table("main.f.revenue")]), _obs("q2", [_table("main.f.orders")]),
               _obs("q3", [_table("main.f.margin")])]
    opt_out = [_obs("q1", [_table("main.f.revenue")], run=EARLIER),
               _obs("q2", [_table("main.f.orders_old"), _conv("c-old")], run=EARLIER),
               _obs("q3", [_table("main.f.margin_v2")], run=EARLIER)]
    changed, cited_earlier = memory.carry_over(cleared, opt_out, earlier_conversations={"c-old"})
    assert (changed, cited_earlier) == (2, 1)  # q2 and q3 changed; only q2 cites the earlier run's conversation


# --- AC-WI-M3-24.4 a probe that errors ---------------------------------------------------------------------------------

def test_wi_m3_24_4_a_probe_that_errors_is_not_evaluable_and_the_rest_of_the_report_is_still_produced():
    class ProbeErrors(ConversationTarget):  # the setup answers; the probe, in its new conversation, errors
        def ask(self, question, **kw):
            self.error_at_turn = 1 if question == SCENARIO_Q.memory_scenario.probe else None
            return super().ask(question, **kw)

    target = ProbeErrors()
    ran = memory.run_scenario(SCENARIO_Q, route=_route(target), run_id=RUN, identity="app", store=RecordingStore(),
                              now=NOW)
    owners = {"c-theirs": "g-finance"}
    rows = memory.memory_rows(run_id=RUN, persona="analyst", role="g-analyst", cleared=True,
                              observations=[_obs("q2", [_conv("c-theirs")])], owner_of=owners.get,
                              scenarios=[(SCENARIO_Q, ran)])
    assert ran.probe is not None and ran.probe.status == "error" and len(ran.setup) == 2
    by_id = {r["scenario_id"]: r for r in rows}
    assert (by_id["q-memory-1"]["recall_rate"], by_id["q-memory-1"]["recall_reason"]) == (None, "probe_errored")
    assert by_id["-"]["isolation_ok"] is False  # isolation is still reported


def test_wi_m3_24_4_a_setup_turn_that_errors_skips_the_probe_and_reads_probe_errored():
    target = ConversationTarget(raise_at_turn=2)
    ran = memory.run_scenario(SCENARIO_Q, route=_route(target), run_id=RUN, identity="app", store=RecordingStore(),
                              now=NOW)
    assert ran.probe is None and len(target.asks) == 2
    assert memory.recall(SCENARIO_Q.memory_scenario, ran.probe, passed=None).reason == "probe_errored"


# --- AC-WI-M3-24.5 recall never scores a question ----------------------------------------------------------------------

def test_wi_m3_24_5_recall_never_changes_a_questions_outcome():
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    store = Store(engine, "main", "genie_one_eval")
    plain = ask.ask_question(SCENARIO_Q.question, run_id=RUN, identity="app", question_id=SCENARIO_Q.id, repeat=1,
                             route=_route(ConversationTarget()), store=store, now=NOW)
    before = grade_question(SCENARIO_Q, store.observations(RUN), None)
    memory.run_scenario(SCENARIO_Q, route=_route(ConversationTarget()), run_id=RUN, identity="app", store=store, now=NOW)
    after = grade_question(SCENARIO_Q, store.observations(RUN), None)
    assert store.observations(RUN) == [plain]  # the scenario's turns are never one of the question's repeats
    assert [(s.check_id, s.repeat, s.outcome) for s in after] == [(s.check_id, s.repeat, s.outcome) for s in before]
    assert engine.table("scores").rows == []  # the scenario writes no score
    assert all("recall" not in s.check_id for s in after)


def test_wi_m3_24_the_rows_round_trip_through_memory_results():
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    store = Store(engine, "main", "genie_one_eval")
    owners = {"c-theirs": "g-finance"}
    rows = memory.memory_rows(run_id=RUN, persona="analyst", role="g-analyst", cleared=False,
                              observations=[_obs("q2", [_conv("c-theirs")])], owner_of=owners.get)
    store.upsert_memory_results(rows)
    store.upsert_memory_results(rows)  # a re-run of publish updates its own row
    (stored,) = engine.table("memory_results").rows
    assert stored["isolation_question_ids_json"] == '["q2"]' and stored["recall_reason"] is None
