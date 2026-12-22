"""Offline dispatch and release-input baseline, not live judge or diagnosis accuracy."""

import json
from collections import Counter
from dataclasses import replace
from hashlib import sha256

import mlflow
import pytest
from genie_one_eval import __version__, pipeline, scorers
from genie_one_eval.attribution.combine import FLAG_CHECKS
from genie_one_eval.attribution.rules import STEPS
from genie_one_eval.contracts import benchmark
from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.persona import PersonaAccess
from genie_one_eval.generate import cross_asset, plan
from genie_one_eval.jobs.generate_entry import GENERATE_PROMPTS
from genie_one_eval.report.markdown import REPORT_FILE
from genie_one_eval.report.scorecard import CHECKS, compute_measures
from genie_one_eval.rules.answer import answer_check, checks_of
from genie_one_eval.scorers import feedback, prompts
from genie_one_eval.scorers.ai import judge_inference
from genie_one_eval.scorers.context import FakeMetadataReader, TableMeta
from genie_one_eval.scorers.judges import Requests
from genie_one_eval.scorers.prompts.registry import fake_registry, pins_record
from genie_one_eval.simulate import session

from . import seeded_defects as seeds
from . import test_adr113_turn_judges as turns
from . import test_judge1_release as release
from . import test_lane_b8_judge_calibration as correctness
from . import test_wi_cross_05_phrase_qualify as cross
from . import test_wi_m2_10_recommend as fixes
from . import test_wi_m3_06_sessions as sessions
from . import test_wi_m3g_08_gate_qualify as generation
from . import test_wi_m3g_13_grade_wiring as grade
from .contract_yaml import load_yaml
from .wi_m3_06_fakes import RecordingTracer

INITIAL = ("rows_match", "citation_match")
PER_ATTEMPT = {
    "facts_match", "correctness", "defined_term_cited", "context_sufficiency", "groundedness",
    "reference_wrong", "freshness", "definition_agreement", "source_exists", "route_match",
    "earlier_conversation", "scope_match", "source_certified", "deprecated_cited",
}
CONDITIONAL = {"relay_match", "right_tool", "data_unavailable", "intent_clarify"}
ORDINARY = set(INITIAL) | PER_ATTEMPT
SLOTS = PER_ATTEMPT | CONDITIONAL | {"consistency"}
SESSION = {"knowledge_retention", "conversation_completeness"}
RUBRIC = "rubric:<rubric_id>"
INVENTORY = set(INITIAL) | SLOTS | SESSION | {RUBRIC, "persona_outcome", "conversation", "recommendation"}
RUNNER = {p.id: p for p in pipeline.RUNNER_PROMPTS}
GENERATE = {p.id: p for p in GENERATE_PROMPTS}
ROUND_TRIPS = {"round_trip_sql", "round_trip_cross_asset"}


def _reconcile(actual, listed):
    actual, listed = Counter(actual), Counter(listed)
    assert actual == listed, f"unlisted: {actual - listed}; dead: {listed - actual}"


def test_registered_active_and_initial_checks_reconcile_with_the_contract():
    checks = seeds.contract()["check_ids"]
    _reconcile((c["id"] for c in checks), INVENTORY)
    assert [c["id"] for c in checks if c["since"] == "M1"] == list(INITIAL)
    assert [c["id"] for c in checks if c.get("template")] == [RUBRIC]
    assert CHECKS == {c["id"]: (c["tier"], c["measure"], c.get("in_measure", True)) for c in checks}
    assert STEPS == {c["id"]: c["step"] for c in checks if c["step"] is not None}
    assert FLAG_CHECKS == {"earlier_conversation", "right_tool"}
    slots = scorers.active_slots()
    _reconcile(scorers.BUILT.keys(), SLOTS)
    _reconcile((s.check_id for s in slots), SLOTS)
    assert tuple(replace(s, run=None) for s in slots) == scorers.slots.ALL_SLOTS  # declarations, not dispatch
    assert all(callable(s.run) and s.run is scorers.BUILT[s.check_id] for s in slots)
    assert {s.check_id: (s.tier, s.repeat_0) for s in slots} == {
        c["id"]: (c["tier"], c.get("repeat_0", False)) for c in checks if c["id"] in SLOTS}
    initial = scorers.m1_scores(grade._q(), [grade._obs()], grade.REFERENCE)
    assert tuple(s.check_id for s in initial) == INITIAL
    assert feedback.CHECK_ORDER == (*INITIAL, *(s.check_id for s in slots))


def test_inventory_names_omitted_and_dead_checks():
    actual = [c["id"] for c in seeds.contract()["check_ids"]]
    with pytest.raises(AssertionError, match="unlisted: .*citation_match"):
        _reconcile(actual, INVENTORY - {"citation_match"})
    with pytest.raises(AssertionError, match="dead: .*obsolete_check"):
        _reconcile(actual, INVENTORY | {"obsolete_check"})


def test_per_persona_cascade_pending_judges_dynamic_rubrics_and_stub():
    obs = grade._obs("4100000.00")  # disagrees with the SQL reference, agrees with the stated fact
    name = obs.citations[0].ref
    q = grade._q("certified", expected_facts=["Net revenue was 4100000.00"],
                 expected_sources=[{"kind": "table_or_metric_view", "ref": name}])
    requests = Requests()
    metadata = FakeMetadataReader(tables={name: TableMeta(name, "metric_view", "Revenue after refunds")})
    access = PersonaAccess("limited", "synthetic", {name: "missing"})
    ctx = replace(grade._ctx(requests, [grade.ITEM_A, grade.ITEM_B]), metadata=metadata, persona_access={"limited": access})
    personas = ("base", "analyst", "limited")
    observations = [obs.model_copy(update={"persona": p}) for p in personas]
    rows = scorers.grade_by_persona(q, observations, grade.REFERENCE, ctx)
    items = {f"rubric:r-{sha256(item.encode()).hexdigest()[:12]}": item for item in ctx.rubric_items}
    checks = ORDINARY | items.keys()
    pending = {"correctness", "context_sufficiency", "groundedness", "reference_wrong"} | items.keys()
    expected = [(p, r, c) for p in personas for r in (1, 0) for c in checks]
    expected += [(p, 0, "consistency") for p in personas] + [(p, 0, "persona_outcome") for p in personas if p != "base"]
    _reconcile(((s.persona, s.repeat, s.check_id) for s in rows), expected)
    assert set(requests.asked) == {(q.id, 1, c, p) for c in pending for p in personas}
    for (_, _, check, _), asked in requests.asked.items():
        assert asked.prompt == RUNNER["rubric" if check in items else check]
        if check in items:
            assert asked.fields["rubric_item"] == items[check]
    trace_scorers = feedback.cascade_scorers(rows, run_id=obs.run_id, evaluation_id="offline")
    _reconcile((s.name for s in trace_scorers), checks)  # neither combined-only row becomes trace feedback
    for row in rows:
        check = row.check_id
        assert row.grader_kind == CHECKS[RUBRIC if check in items else check][0]
        if check in pending:
            assert (row.outcome, row.reason) == ("not_evaluable", "no_trace")
            assert row.grader_ref == RUNNER["rubric" if check in items else check].ref
        elif check == "definition_agreement":
            assert (row.outcome, row.reason, row.grader_ref) == (
                "not_evaluable", "quick_verdict_m3", "decision.definition_agreement@1")
        elif check == "persona_outcome":
            assert row.grader_ref == "persona.outcome@1"
            assert (row.outcome, row.reason) == {
                "analyst": ("not_evaluable", "access_unknown"), "limited": ("fail", "access_leak")}[row.persona]
        else:
            assert row.grader_ref == f"exact.{check}@1"
    base = [s for s in rows if s.persona == "base"]
    assert {(s.outcome, s.reason) for s in base if s.check_id == "route_match"} == {("not_evaluable", "not_built")}
    deciding = answer_check(q.expectations())
    assert deciding == "rows_match"
    figures = compute_measures(base, diagnoses=[], answer_checks={q.id: deciding}, judge_trusted=False)
    assert {m["id"]: (m["evaluable"], m["value"]) for m in figures if m["evaluable"]} == {
        "answer_accuracy": (1, 0), "source_quality": (1, 1)}


@pytest.mark.parametrize("question,check,outcome,reason", [
    (grade._q("routing"), "relay_match", "pass", None),
    (grade._q(expected_tools=[{"name": "lookup", "kind": "tool"}]), "right_tool", "not_evaluable", "tool_calls_unobserved"),
    (grade._q("draft", expect="no_data", reference_sql=None), "data_unavailable", "fail", "number_stated"),
    (grade._q("draft", expect="clarify", reference_sql=None), "intent_clarify", "not_evaluable", "no_trace"),
])
def test_conditional_slots_only_emit_for_their_trigger(question, check, outcome, reason):
    requests = Requests()
    rows = scorers.grade_question(question, [grade._obs()], grade.REFERENCE, grade._ctx(requests))
    _reconcile((s.check_id for s in rows if s.repeat), ORDINARY | {check})
    _reconcile((s.check_id for s in rows if not s.repeat), ORDINARY | {check, "consistency"})
    judge = check == "intent_clarify"
    ref = RUNNER[check].ref if judge else f"exact.{check}@1"
    assert {(s.outcome, s.reason, s.grader_ref) for s in rows if s.check_id == check} == {(outcome, reason, ref)}
    assert [a.prompt for a in requests.asked.values()] == ([RUNNER[check]] if judge else [])
    if check == "relay_match":
        assert {s.reason for s in rows if s.check_id == "reference_wrong"} == {"routing_key"}


def test_pipeline_writes_item_turn_session_and_one_conversation_verdict():
    w = turns._workspace()  # fake target, query results and in-memory store; no endpoint or tracing
    w.fake_files.files[turns.QS_PATH] = turns._set()
    config = turns._config(repeats=1)
    services = turns._start(w, config=config)
    for phase in ("prepare", "ask", "grade", "publish"):
        pipeline.run_phase(phase, turns.RUN_1, config, services)
    rows = turns._rows(w)
    keys = [(r["question_id"], r["turn"], r["repeat"], r["check_id"]) for r in rows]
    expected = []
    for qid, turn in (("q13", None), (turns.CONV, "1"), (turns.CONV, "2")):
        expected += [(qid, turn, r, c) for r in ("1", "0") for c in ORDINARY]
        expected.append((qid, turn, "0", "consistency"))
    expected += [(turns.CONV, None, "1", c) for c in SESSION] + [(turns.CONV, None, "0", "conversation")]
    _reconcile(keys, expected)
    for row in rows:
        if row["check_id"] in SESSION:
            assert (row["outcome"], row["reason"]) == ("not_evaluable", "no_trace")
        if row["turn"] == "1" and row["check_id"] == "correctness":
            assert (row["outcome"], row["reason"]) == ("not_evaluable", "no_llm_endpoint")
    verdict, = turns._rows(w, check_id="conversation")
    assert (verdict["grader_ref"], verdict["outcome"]) == ("exact.conversation@1", "pass")
    assert json.loads(verdict["evidence_json"])["graded_turns"] == [2]  # unanswered judge on turn one
    store = services.store
    assert checks_of(store.questions(turns.RUN_1)) == {"q13": "rows_match", turns.CONV: "conversation"}
    assert not store.diagnoses(turns.RUN_1) and not store.recommendations(turns.RUN_1)
    report = w.fake_files.files[store.volume_path("raw", turns.RUN_1, REPORT_FILE)].decode()
    assert "| Answer accuracy | 100% | 2 of 2 evaluable |" in report  # one ordinary question and one conversation


def test_session_judges_read_prefixes_and_whole_session_but_emit_once_each(monkeypatch):
    monkeypatch.setattr(session, "load_session", list)  # opaque synthetic trace IDs only
    judge = sessions.FakeJudge(passed=False)
    _, store = sessions._run(sessions.ConversationTarget(), judge=judge, tracer=RecordingTracer())
    assert list(zip(judge.asked, judge.sizes, strict=True)) == [
        ("knowledge_retention", 1), ("knowledge_retention", 2), ("knowledge_retention", 3),
        ("conversation_completeness", 3)]
    _reconcile(((s.check_id, s.grader_ref, s.repeat, s.outcome) for s in store.scores),
               ((check, f"{check}@1", 1, "fail") for check in SESSION))


def test_recommendation_is_a_refusal_only_not_an_answer_check():
    proposals, refused = fixes.build([fixes.d()], observations=[fixes.obs(rows=((fixes.TBL, 3),))])
    assert not proposals
    assert [(s.check_id, s.repeat, s.outcome, s.reason, s.grader_ref) for s in refused] == [
        ("recommendation", 0, "not_evaluable", "leakage", "exact.leakage_firewall@1")]


def test_seeded_check_ids_include_the_persona_outcome_on_its_combined_row():
    catalog = seeds.seeded_contract()["seeds"]
    assert len(catalog) == 14
    _reconcile(((s["id"], s["check_id"], s["tier"]) for s in catalog),
               ((c.id, c.check_id, c.tier) for c in seeds.CASES))
    for case in seeds.CASES:
        assert case.check_id in INVENTORY and case.tier == CHECKS[case.check_id][0]
        replay = seeds.run_case(case, faulted=True, answer="wrong")
        hits = [s for s in replay.scores if s.check_id == case.check_id]
        expected = [(0, "fail")] if case.check_id == "persona_outcome" else [(0, "fail"), (1, "fail")]
        assert sorted((s.repeat, s.outcome) for s in hits) == expected, case.id


def test_generation_gate_is_not_a_grade_and_needs_separate_quality_and_round_trip_calls():
    spec = load_yaml(seeds.CONTRACT.with_name("benchmark.yaml"))
    rt, quality = generation.round_tripper(), generation.helper()
    item, = generation.run(rt=rt, quality=quality)
    checks = item.qualification.checks
    assert tuple(c["id"] for c in spec["qualification_checks"]) == benchmark.QUALIFICATION_CHECKS
    assert INVENTORY.isdisjoint(benchmark.QUALIFICATION_CHECKS)
    _reconcile((c.check for c in checks), benchmark.QUALIFICATION_CHECKS)
    assert all(c.outcome == "pass" for c in checks)
    assert [p for p, _ in rt.calls + quality.calls] == [GENERATE["round_trip_sql"], GENERATE["question_quality"]]
    reader = generation.Model(generation.OTHER, round_trip_cross_asset=cross.fx.round_trip_plan())
    assert cross_asset.round_trip_cross("question", cross.SPEC, cross.fx.semantics(), reader) == cross.SPEC
    assert [p for p, _ in reader.calls] == [GENERATE["round_trip_cross_asset"]]
    blocked, = generation.run(rt=None, repair=None)
    assert blocked.qualification.state == "excluded"
    assert {c.check: c.detail["undecidable"] for c in blocked.qualification.checks if c.outcome == "fail"} == {
        "round_trip": "round_trip_model_missing", "quality": "quality_model_missing"}


def test_local_prompt_pins_and_gateway_contract_with_registry_off():
    spec = load_yaml(seeds.CONTRACT.with_name("mlflow_conventions.yaml"))
    assert __version__ == "0.1.0" and mlflow.__version__ == spec["mlflow_version"] == "3.17.2"
    assert conventions.JUDGE_ROUTE == spec["judges"]["route"] == "gateway"
    assert not spec["judges"]["sampling"]["accepted"] and judge_inference("unknown") == {}
    # Known stale structured pin: the running check and its release set both use @2.
    assert (spec["judges"]["intent_clarify"]["prompt"], RUNNER["intent_clarify"].ref) == (
        "intent_clarify@1", "intent_clarify@2")
    assert spec["judges"]["correctness"]["prompt"] == RUNNER["correctness"].ref
    pins = (*pipeline.RUNNER_PROMPTS, *session.SESSION_JUDGE_PROMPTS, *GENERATE_PROMPTS,
            plan.PLAN_BRIEF, *prompts.SIMULATE_PROMPTS)
    _reconcile((p.id for p in pins), conventions.PROMPT_IDS)
    _reconcile(conventions.PROMPT_IDS, spec["prompts"]["ids"])
    records = pins_record(fake_registry(fail=True).sync(pins).values())
    assert {p["registry"] for p in records.values()} == {"off"}
    hashes = {p["ref"]: p["sha256"] for p in records.values()}
    assert set(hashes) == {
        "context_sufficiency@4", "groundedness@3", "correctness@6", "reference_wrong@5", "rubric@1",
        "intent_clarify@2", "knowledge_retention@1", "conversation_completeness@1", "question_quality@5",
        "round_trip_sql@3", "round_trip_cross_asset@2",
        # Supporting calls, not answer judges.
        "draft_text@2", "phrase_question@2", "route_sql@5", "repair_question@1", "handoff_question@1",
        "phrase_cross_asset@2", "phrase_follow_up@1", "plan_brief@2", "simulated_user@1", "goal_check@1",
    }
    assert hashes == {p.ref: p.sha256 for p in pins}
    assert sha256(json.dumps(hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest() == (
        "99901db4b3f90307d1c0b22e7a4b2c864d5ca533851f89967e1d57301102c3bf")  # 2026-12-22: correctness@6


def test_open_release_inputs_and_split_are_regression_cases_not_blind_labels():
    assert sha256(correctness.LABELLED.read_bytes()).hexdigest() == (
        "e49211e61a486c434408cb3f6dd9665d99dd30c47e0578db7d06fafdffdc38ef")  # 2026-12-22: 14 holistic pairs
    assert sha256(release.LABELLED.read_bytes()).hexdigest() == (
        "c7f803cfab76bc98f6673019fa2eee37db181cb4344fa9d32da06f047d72f4e5")
    cases = {"correctness": correctness._pairs(), **release._sets()}
    assert {j: len(rows) for j, rows in cases.items()} == {
        "correctness": 46, "question_quality": 33, "groundedness": 6, "intent_clarify": 6, "reference_wrong": 6}
    membership = sorted((j, row["id"]) for j, rows in cases.items() for row in rows)
    assert len(set(membership)) == len(membership)
    assert sha256(json.dumps(membership).encode()).hexdigest() == (
        "dc92e6f56fb5ae66cd7642a89da0139fab80cf463239c9741d9f25a034e497e5")
    pins = RUNNER | GENERATE
    assert {"correctness": prompts.CORRECTNESS, **release.PROMPTS} == {j: pins[j] for j in cases}
    assert {j for j, rows in cases.items() if len(rows) >= benchmark.CALIBRATION_MIN_PAIRS} == {
        "correctness", "question_quality"}
    judges = {"rubric" if c == RUBRIC else c for c, (tier, _, _) in CHECKS.items() if tier == "ai"}
    assert judges == (RUNNER.keys() - {"draft_text"}) | SESSION
    assert (judges | {"question_quality"} | ROUND_TRIPS) - cases.keys() == {
        "context_sufficiency", "rubric", "knowledge_retention", "conversation_completeness",
        "round_trip_sql", "round_trip_cross_asset"}
    assert all("expected" in c and "expected_facts" not in c for c in cases["correctness"])
    assert all("note" in c["fields"]["row_match"] for c in cases["reference_wrong"])
    assert set(prompts.REFERENCE_WRONG.choices) - {c["pick"] for c in cases["reference_wrong"]} == {
        "both_right", "none_of_these"}
