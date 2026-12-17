"""Answer-rule controls for the sales journey: rows, human text, behavior, relay and a region switch."""

import pytest
from genie_one_eval import pipeline
from genie_one_eval.attribution.rules import diagnose_run
from genie_one_eval.contracts.observation import (
    Citation,
    Observation,
    QueryItem,
    QueryResult,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.datasets.mlflow_uc import authored_record, question_from_record
from genie_one_eval.generate import follow_up, special
from genie_one_eval.generate.route import (
    AgentReply,
    IncompleteResult,
    key_from_result,
    route_agent,
)
from genie_one_eval.generate.store import dataset_record
from genie_one_eval.map.path import with_events
from genie_one_eval.report.scorecard import compute_measures
from genie_one_eval.rules.answer import answer_check
from genie_one_eval.run_keys import recompute, routes_of, with_stored_item
from genie_one_eval.scorers import ReferenceResult, grade_question
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.conversation import grade_conversation
from genie_one_eval.scorers.facts import with_key_facts
from genie_one_eval.scorers.prompts import CORRECTNESS
from genie_one_eval.scorers.reference_wrong import reference_wrong, relay_match

from . import test_wi_m3g_08_gate_qualify as gate
from ._generation_sales import (
    FILTERS,
    GROSS,
    NET,
    NOW,
    ORDERS,
    QUESTION,
    RAW,
    TZ,
    WHERE,
    Ledger,
    candidate,
    qualify,
    route,
    sales_cell,
)
from .fake_workspace import FakeWorkspaceClient
from .test_wi_m1_08_job_phases import RUN_1, _start
from .test_wi_m3g_05_agent_route import Ask, handoff_cell
from .test_wi_m3g_05_route import writers
from .test_wi_m3g_09_store import SCOPE


def _answer(q, text, *, sql=None, value=None, turn=None):
    obs = Observation(run_id=RUN_1, question_id=q.id, turn=turn, repeat=1, identity="synthetic-group",
                      status="completed", final_answer=text, asked_at=NOW, polls=1)
    if sql:
        columns = [{"name": "total", "type_text": "BIGINT"}]
        obs.query_items = [QueryItem(item_id="i", sql=sql)]
        obs.result = [QueryResult(item_id="i", columns=columns, row_count=1, rows_sample=[[value]],
                                  rows_hash=rows_hash(columns, [[value]]))]
    return obs


def _question(qualified):
    item = gate.item(qualified)
    pinned, _ = question_from_record(dataset_record(item), untagged="target")
    return with_stored_item(pinned, item)


def _accuracy(q, scores, diagnoses=()):
    measures = compute_measures(scores, diagnoses=diagnoses, answer_checks={q.id: answer_check(q.expectations())},
                                judge_trusted=False)
    return next(m for m in measures if m["id"] == "answer_accuracy")


@pytest.mark.parametrize("fact,text,judgment,check,score", [
    (None, "$4.2 million", True, "correctness", 1),
    (None, "$4.5 million", False, "correctness", 0),
    ("$4,200,000", "$4.2M", True, "facts_match", 1),
    ("$4.2M", "$4,240,000", True, "facts_match", 1),  # rounds to the stated precision
    ("$4.2M", "Forecast: $4.2M", False, "facts_match", 0),  # a matching value is not sufficient
    ("$4.2M", "$4,260,000", None, "facts_match", 0),
    ("$4.2M", "€4.2M", None, "facts_match", 0),
    ("$4.2M", "$4,200", None, "facts_match", 0),
])
def test_no_sql_human_controls_keep_their_facts_and_only_ask_the_judge_when_needed(fact, text, judgment, check, score):
    authored = Question(id="sales", question=QUESTION, expected_answer="Net sales were $4.2M.",
                        expected_facts=[fact] if fact else [])
    q, _ = question_from_record(authored_record(authored, origin="chat"), untagged="target")
    assert q.provenance.origin == "chat" and answer_check(q.expectations()) == check
    assert with_key_facts(q, None).expectations() == authored.expectations()
    grader = FakeGrader(answer=lambda *_: Verdict(bool(judgment), "Synthetic reading."))
    ctx = SlotContext(run_id=RUN_1, grader=grader, llm_endpoint="synthetic-judge")
    scores = grade_question(q, [_answer(q, text)], None, ctx)
    calls = [fields for ref, fields, _ in grader.calls if ref == CORRECTNESS.ref]
    if judgment is None:
        assert not calls
        assert next(s for s in scores if s.check_id == "facts_match" and s.repeat == 1).reason == "expected_value_missing"
    else:
        fields, = calls
        assert fields["expected_response"] == authored.expected_answer and fields["answer"] == text
        assert fields.get("expected_facts", []) == authored.expected_facts
    assert _accuracy(q, scores)["value"] == score


@pytest.mark.parametrize("reported,facts,issues", [
    ("$4.2M", "values_found", []),
    ("$4.5M", "expected_value_missing", [(5, "unsupported_claim")]),
])
def test_net_rows_but_gross_in_the_answer_is_a_reporting_issue_not_a_query_error(reported, facts, issues):
    ledger = Ledger()
    checked, = qualify(ledger, candidate(route(ledger)))
    q = _question(checked)
    ref = pipeline._reference(q.reference_sql, _start(FakeWorkspaceClient(ledger)))
    graded = with_key_facts(q, ref)
    assert q.key_strength == "defined" and graded.expected_facts == ["4200000"]
    obs = _answer(q, f"Net sales were {reported}.", sql=NET, value="4200000")
    obs.citations = [Citation(kind="table_or_metric_view", ref=ORDERS, label="Orders", url="")]
    answers = [with_events(obs)]
    ctx = SlotContext(run_id=RUN_1, references={q.id: ref})
    scores = grade_question(graded, answers, ref, ctx)
    per_ask = {s.check_id: s for s in scores if s.repeat == 1}
    assert per_ask["rows_match"].outcome == "pass" and per_ask["facts_match"].reason == facts
    diagnoses, _ = diagnose_run([graded], scores, answers, ctx)
    assert [(d.step, d.category) for d in diagnoses] == issues
    assert _accuracy(q, scores, diagnoses)["value"] == 1  # the row check still owns this figure


def test_group_denial_with_a_readable_reference_is_not_a_numeric_miss():
    ledger = Ledger()
    checked, = qualify(ledger, candidate(route(ledger)))
    q = _question(checked)
    ref = pipeline._reference(q.reference_sql, _start(FakeWorkspaceClient(ledger)))
    assert ref.rows == [["4200000"]]
    obs = _answer(q, "I don't have permission to read that table.")
    scores = grade_question(with_key_facts(q, ref), [obs], ref)
    row, = [s for s in scores if s.check_id == "rows_match" and s.repeat == 1]
    assert (row.outcome, row.reason) == ("not_evaluable", "access_blocked")
    figure = _accuracy(q, scores)
    assert (figure["evaluable"], figure["value"], figure["failed_question_ids"]) == (0, None, [])


def test_the_losing_writers_sql_is_kept_but_a_disagreed_draft_does_not_count():
    ledger = Ledger()
    draft = candidate(route(ledger, record=RAW, writers=writers(GROSS, NET)))
    checked, = qualify(ledger, draft)
    q = _question(checked)
    assert q.key_strength == "draft" and q.reference_sql == GROSS
    reference = pipeline._reference(q.reference_sql, _start(FakeWorkspaceClient(ledger)))
    scores = grade_question(q, [_answer(q, "$4.5M", sql=GROSS, value="4500000")], reference)
    assert next(s for s in scores if s.check_id == "rows_match" and s.repeat == 0).outcome == "pass"
    assert answer_check(q.expectations()) is None
    figure = _accuracy(q, scores)
    assert (figure["evaluable"], figure["value"]) == (0, None)


@pytest.mark.parametrize("expect,text,verdict", [
    ("clarify", "Which quarter do you mean?", "pass"), ("clarify", "Sales were $4.2M.", "fail"),
    ("no_data", "That data isn't available here.", "pass"), ("no_data", "Sales were $4,200,000.", "fail"),
])
def test_a_behavior_item_has_only_its_behavior_verdict_not_a_numeric_answer_grade(expect, text, verdict):
    ledger = Ledger()
    if expect == "clarify":
        source = candidate(route(ledger), question="What were Northeast net sales in Q1 2026?")
        c = special.underspecified_candidate(scope_id=SCOPE, cell_id=source.cell_id, route=source.route,
                                            question=source.question, period=special.period_of(source.question, source.route),
                                            restatement=source.restatement, pattern_id=source.pattern_id, asset_ref=ORDERS)
        assert c.question == "What were Northeast net sales?"
        checked, = qualify(ledger, c, quality=gate.helper(quality="judged_ambiguous"))
    else:
        outside = "main.demo.returns"
        c = special.out_of_scope_candidate(scope_id=SCOPE, scope_refs=[ORDERS], asset_ref=outside,
                                          measure="return_amount", cell_id=sales_cell().cell_id)
        checked, = gate.run([c], contexts={outside: "Returns."}, repair=None, quality=gate.helper(), rt=None,
                            metadata={outside: {"name": outside, "columns": [{"name": "return_amount",
                                                                              "type_text": "BIGINT"}]}})
    assert checked.qualification.state == "qualified" and checked.candidate.key is None
    q = _question(checked)
    assert (q.expect, q.key_strength, answer_check(q.expectations())) == (expect, "draft", None)
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(fields["answer"] == "Which quarter do you mean?",
                                                             "Synthetic intent."))
    scores = grade_question(q, [_answer(q, text)], None,
                            SlotContext(run_id=RUN_1, grader=grader, llm_endpoint="synthetic-judge"))
    repeat = {s.check_id: s for s in scores if s.repeat == 1}
    assert repeat["rows_match"].reason == f"expect_{expect}"
    assert repeat["intent_clarify" if expect == "clarify" else "data_unavailable"].outcome == verdict
    assert _accuracy(q, scores)["value"] is None


@pytest.mark.parametrize("value,result", [("4500000", "pass"), ("4200000", "fail")])
def test_agent_relay_checks_fidelity_to_the_handoff_not_whether_it_subtracted_refunds(value, result):
    ledger = Ledger()
    key = ledger.key(GROSS, run_as="app_sp")
    ask = Ask(AgentReply("conversation", "message", GROSS, key))
    cell = handoff_cell()
    routed = route_agent(cell, question=QUESTION, ask=ask, timezone=TZ, as_of=None, source="agent_sample", fallback=None)
    assert ask.calls == [(cell.asset_ref, QUESTION)] and routed.key_strength == "routing"
    q = Question(id="relay", question=QUESTION, reference_sql=routed.route.sql, key_strength=routed.key_strength,
                 golden_route=routed.route)
    obs = _answer(q, f"${value}", sql=NET if value == "4200000" else GROSS, value=value)
    ref = ReferenceResult(columns=[c.model_dump() for c in key.columns], rows=key.rows_sample)
    grader = FakeGrader()
    ctx = SlotContext(run_id=RUN_1, references={q.id: ref}, grader=grader, llm_endpoint="synthetic-judge")
    assert relay_match(q, obs, ctx).outcome == result
    assert reference_wrong(q, [obs], ctx)[0].reason == "routing_key" and not grader.calls


WEST = NET.replace("Northeast", "West")
FOLLOW_UP = "And in the West?"


def _switch_region(ledger, reader):
    # A controlled pair of independently routed turns, not a claim that the default drill-down planner emits it.
    east = route(ledger)
    west = route(ledger, plan=sales_cell(filters=[{**FILTERS[0], "values": ["West"]}, *FILTERS[1:]]))
    assert (east.key.rows_sample, west.key.rows_sample) == ([["4200000"]], [["350000"]])
    assert east.route.filters[1:] == west.route.filters[1:]
    first = candidate(east)
    turns = [follow_up.FollowUpTurn(n, out.route, out.key, out.key_strength, None)
             for n, out in enumerate((east, west), 1)]
    routed = follow_up.FollowUpRoute(first.cell_id, turns, key_strength="defined")
    c = follow_up.candidate_of(routed, [QUESTION, FOLLOW_UP], cell=sales_cell(), scope_id=SCOPE,
                               pattern_id=first.pattern_id, provenance=first.provenance)
    model = gate.round_tripper(gate.answer(sql=NET), gate.answer(sql=reader))
    checked = follow_up.qualify_follow_up(c, gate=lambda cs: qualify(ledger, *cs, rt=model))
    assert [p["question"] for p in model.asked("round_trip_sql")] == [QUESTION, f"{QUESTION}\n{FOLLOW_UP}"]
    assert not checked.candidate.turns[0].qualification.repair.attempted
    return checked


def test_follow_up_gate_retains_the_failing_turn_when_the_reader_repeats_the_old_region():
    checked = _switch_region(Ledger(), NET)
    assert checked.qualification.state == "excluded"
    assert checked.qualification.reasons == ["turn2:round_trip:key_not_reproduced"]


def test_follow_up_preflight_covers_the_first_route_not_the_later_reference():
    """Characterization: a retained conversation isn't proof that all its references still execute."""
    ledger = Ledger()
    item = gate.item(_switch_region(ledger, WEST))
    pinned, _ = question_from_record(dataset_record(item), untagged="target")
    first, second = item.golden_route.sql, item.turns[0].golden_route.sql
    attempts = []

    def execute(sql):
        attempts.append(sql)
        if sql == second:
            raise RuntimeError("West reference no longer available")
        return ledger.execute(sql)

    checked = recompute([pinned], execute, routes=routes_of({pinned.id: item}))
    assert not checked.retired and attempts == [first] and first != second
    question = with_stored_item(checked.kept[0], item)
    with pytest.raises(RuntimeError, match="West reference"):
        execute(question.turns[1].as_question(question.id, question.persona).reference_sql)
    assert attempts == [first, second]


@pytest.mark.parametrize("second,wrong", [("350000", []), ("4200000", [2])])
def test_the_region_switch_keeps_the_period_and_counts_as_one_conversation(second, wrong):
    ledger = Ledger()
    checked = _switch_region(ledger, WEST)
    assert checked.qualification.state == "qualified"
    q = _question(checked)
    assert answer_check(q.expectations()) == "conversation"
    assert [t.question for t in q.turns] == [QUESTION, FOLLOW_UP]
    s = _start(FakeWorkspaceClient(ledger))
    observations = [_answer(q, "$4.2M", value="4200000", sql=NET, turn=1),
                    _answer(q, f"${second}", value=second, sql=NET if wrong else WEST, turn=2)]

    def grade(turn_question, asks, turn):
        return grade_question(turn_question, asks, pipeline._reference(turn_question.reference_sql, s))

    scores = grade_conversation(q, {1: observations}, grade, run_id=RUN_1)
    combined = [r for r in scores if r.check_id == "rows_match" and r.repeat == 0]
    assert [(r.turn, r.evidence["reference"]["rows"]) for r in combined] == [(1, [["4200000"]]), (2, [["350000"]])]
    verdict, = [r for r in scores if r.check_id == "conversation"]
    assert verdict.evidence["graded_turns"] == [1, 2] and verdict.evidence["wrong_turns"] == wrong
    figure = _accuracy(q, scores)
    assert (figure["total"], figure["evaluable"], figure["value"]) == (1, 1, 0 if wrong else 1)


@pytest.mark.parametrize("truncated", [True, False], ids=["truncated", "declared-two-received-one"])
def test_losing_a_reference_row_in_transit_must_not_turn_a_partial_answer_into_a_pass(monkeypatch, truncated):
    ledger = Ledger()
    plan = sales_cell(group_by=["channel"])
    grouped = candidate(route(ledger, plan=plan), plan=plan,
                        question="How did paid Northeast Q1 2026 net sales split by channel?")
    sql = f"SELECT channel, SUM(amount - refund) AS net_sales FROM {ORDERS} {WHERE} GROUP BY channel"
    checked, = qualify(ledger, grouped, reader=sql)
    assert checked.qualification.state == "qualified"
    q = _question(checked)
    w = FakeWorkspaceClient(ledger)
    services = _start(w)
    full = pipeline._reference(q.reference_sql, services)
    assert sorted(full.rows) == [["store", "1000000"], ["web", "3200000"]]

    # The answer omitted the store channel. No missing rows in the answer's own result transport.
    obs = _answer(q, "Web: $3.2M")
    obs.query_items = [QueryItem(item_id="i", sql=sql.replace(" GROUP BY", " AND channel = 'web' GROUP BY"))]
    cols = [{"name": "channel", "type_text": "STRING"}, {"name": "net_sales", "type_text": "BIGINT"}]
    web = [["web", "3200000"]]
    obs.result = [QueryResult(item_id="i", columns=cols, row_count=1, rows_sample=web, rows_hash=rows_hash(cols, web))]
    assert _accuracy(q, grade_question(with_key_facts(q, full), [obs], full))["value"] == 0

    send = w.statement_execution.execute_statement

    def lose_store_row(**kw):
        response = send(**kw)
        if kw["statement"] == q.reference_sql:
            response.result.data_array = [r for r in response.result.data_array if r[0] == "web"]
            if truncated:
                response.manifest.truncated = True
                response.manifest.total_row_count = 1
        return response

    monkeypatch.setattr(w.statement_execution, "execute_statement", lose_store_row)
    execute = services.store.executor.execute
    partial = execute(q.reference_sql)
    assert partial.incomplete and partial.rows == web
    with pytest.raises(IncompleteResult):
        key_from_result(partial, executed_at=NOW)
    # Prepare tests that the route runs; it never supplies the rows used to grade.
    assert recompute([q], execute, routes={q.id: q.golden_route.sql}).kept == [q]
    ref = pipeline._reference(q.reference_sql, services)
    scores = grade_question(with_key_facts(q, ref), [obs], ref)
    verdict, = [r for r in scores if r.check_id == "rows_match" and r.repeat == 0]
    figure = _accuracy(q, scores)
    assert verdict.reason == "reference_failed"
    assert "reference" not in verdict.evidence
    assert (verdict.outcome, figure["evaluable"], figure["value"]) == ("not_evaluable", 0, None)


@pytest.mark.parametrize("damage", ["no-schema", "extra-cell", "short-row", "missing-type", "missing-name"])
def test_a_reference_with_no_reliable_columns_cannot_decide_a_score(monkeypatch, damage):
    # The row count is right. Dropping the schema must not turn $4.2M vs $4.5M into a match on zero columns.
    w = FakeWorkspaceClient(Ledger())
    services = _start(w)
    q = Question(id="sales", question=QUESTION, reference_sql=GROSS)
    obs = _answer(q, "$4.2M", sql=NET, value="4200000")
    send = w.statement_execution.execute_statement

    def damaged(**kw):
        reply = send(**kw)
        assert reply.result.data_array == [["4500000"]] and reply.manifest.total_row_count == 1
        if damage == "no-schema":
            reply.manifest.schema = None
        elif damage == "extra-cell":
            reply.result.data_array[0].append("extra")
        elif damage == "short-row":
            reply.result.data_array = [[]]
        elif damage == "missing-type":
            reply.manifest.schema.columns[0].type_text = None
        else:
            reply.manifest.schema.columns[0].name = None
        return reply

    monkeypatch.setattr(w.statement_execution, "execute_statement", damaged)
    ref = pipeline._reference(GROSS, services)
    scores = grade_question(with_key_facts(q, ref), [obs], ref)
    verdict, = [s for s in scores if s.repeat == 0 and s.check_id == "rows_match"]
    assert (verdict.outcome, verdict.reason) == ("not_evaluable", "reference_failed")
    assert "reference" not in verdict.evidence and _accuracy(q, scores)["value"] is None


def test_a_complete_zero_row_reference_with_a_schema_is_still_a_valid_read():
    services = _start(FakeWorkspaceClient(Ledger()))
    result = pipeline._reference(f"SELECT amount FROM {ORDERS} WHERE 1 = 0", services)
    assert not result.error and result.rows == [] and [c["name"] for c in result.columns] == ["amount"]
