"""E4 development comparisons. The current Correction cannot replace SQL or pin a data snapshot."""

import json
from importlib import import_module

import pytest
from genie_one_eval import pipeline, review_rule
from genie_one_eval.datasets.mlflow_uc import benchmark_ref
from genie_one_eval.generate import store as gs
from genie_one_eval.jobs import generate_entry as job
from genie_one_eval.report.markdown import BENCHMARK_ACCURACY_LABEL, REPORT_FILE
from genie_one_eval.rules.answer import answer_verdict, checks_of, expectations_of
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.ai import FakeGrader, GraderError, Verdict
from genie_one_eval.scorers.facts import with_key_facts
from genie_one_eval.scorers.reference_wrong import generated_fix_evidence
from genie_one_eval.scorers.scope_match import ScopeRefs
from genie_one_eval.store.ddl import BENCHMARK_DECISIONS, GENERATE_RUNS
from genie_one_eval.targets.fake import FakeGenieOneTarget

from . import seeded_defects as sd
from . import test_generated_ground_truth_journey as journey
from ._generation_sales import (
    FILTERS,
    GROSS,
    NET,
    ORDERS,
    OTHER,
    PAID,
    QUESTION,
    RAW,
    Ledger,
    candidate,
    qualify,
    route,
    sales_cell,
)
from .test_eval_to_fix import CASES, playback
from .test_generated_ground_truth_journey import fake_mlflow, generated  # noqa: F401
from .test_wi_m1_08_job_phases import RUN_1, RUN_2
from .test_wi_m3g_05_route import writers
from .test_wi_m3g_09_store import CAT, SCH, SCOPE
from .test_wi_m3g_10_phases import RUN_ID


def _rebuild(ledger, sql, *, plan=None, question=QUESTION):
    routed = route(ledger, record=RAW, plan=plan, writers=writers(sql, sql.replace("AS net_sales", "AS total")))
    checked, = qualify(ledger, candidate(routed, plan=plan, question=question), reader=sql)
    assert checked.qualification.state == "qualified"
    return gs.item_from_qualified(checked, scope_id=SCOPE, scope_version=3, version=2)


def _candidate_version(rig, sql=NET, *, plan=None):
    """Test-only replacement, not an edit API: requalify the key and use the store's shared insert-only writer."""
    workspace, store, ml, original = rig
    item = _rebuild(workspace.engine, sql, plan=plan)
    assert (item.item_id, item.pattern_id, item.holdout) == (original.item_id, original.pattern_id, original.holdout)
    name, wrote, merged = gs._write(store, catalog=CAT, schema=SCH, experiment_id="100", scope_id=SCOPE,
                                   version=2, items=[item], stored=gs._read_scope(store, SCOPE))
    assert wrote and merged and name == benchmark_ref(CAT, SCH, SCOPE, 2)
    record, = ml.datasets[name].rows
    assert record["expectations"]["reference_sql"] == record["expectations"]["golden_route"]["sql"] == sql
    assert "expected_response" not in record["expectations"] and "expected_facts" not in record["expectations"]
    row, = store.benchmark_items_at(2)
    assert gs.item_from_row(row) == item
    return item


def _simulate_dispute(monkeypatch, pick):
    def decide(prompt, fields):
        if prompt.id == "reference_wrong":
            return Verdict(False, "Synthetic dispute.", pick=pick)
        return Verdict(True, "Synthetic agreement.")

    grader = FakeGrader(answer=decide)
    context = pipeline.SlotContext
    monkeypatch.setattr(pipeline, "SlotContext", lambda **kw: context(**{**kw, "grader": grader}))


def _run(workspace, version, run_id, reply):
    config, services = journey._prepare(workspace, version, run_id, reply, judge=True)
    for phase in ("ask", "grade", "publish"):
        pipeline.run_phase(phase, run_id, config, services)
    store = services.store
    report = workspace.fake_files.files[store.volume_path("raw", run_id, REPORT_FILE)].decode()
    accuracy = journey._accuracy(store, run_id)
    assert f"| {BENCHMARK_ACCURACY_LABEL} | {accuracy['value']:.0%} | 1 of 1 evaluable |" in report
    assert NET not in report and GROSS not in report
    assert not any(row["check_id"] == "recommendation" for row in store.scores(run_id))
    assert all(d.reason in report for d in store.diagnoses(run_id))


def _check_result(store, run_id, item, reference, outcome):
    assert store.get_run(run_id)["benchmark_version"] == item.benchmark_version
    row, = store.questions(run_id)
    assert expectations_of(row)["reference_sql"] == NET
    assert checks_of([row]) == {item.item_id: "rows_match"}
    scores = journey._scores(store, run_id)
    assert json.loads(scores["rows_match"]["evidence_json"])["reference"]["rows"] == [[reference]]
    assert answer_verdict("rows_match", scores.values(), trusted=False) == outcome
    figure = journey._accuracy(store, run_id)
    assert (figure["evaluable"], figure["total"], figure["value"]) == (1, 1, 1 if outcome == "pass" else 0)
    dispute = journey._scores(store, run_id, 1)["reference_wrong"]
    if outcome == "fail":
        # Even this simulated choice cannot identify a responsible agent in a table-only answer.
        assert json.loads(dispute["evidence_json"])["pick"] == "reference_right"
    else:
        assert dispute["reason"] == "rows_matched"
    assert store.diagnoses(run_id) == []
    assert store.recommendations(run_id) == []


@pytest.mark.parametrize("refund,net,gross_outcome", [
    (300_000, "4200000", "fail"), (0, "4500000", "pass"), (450_000, "4050000", "fail"),
])
def test_recurring_candidate_grades_net_and_gross(generated, monkeypatch, refund, net, gross_outcome):  # noqa: F811
    workspace, store, _, _ = generated
    _simulate_dispute(monkeypatch, "reference_right")
    item = _candidate_version(generated)
    journey._approve(store, 2)
    assert item.qualification.key_at_generate.rows_sample == [["4200000"]]
    ledger = workspace.engine
    ledger.orders = tuple(o._replace(refund=refund) if o == PAID[2] else o for o in ledger.orders)
    for run_id, reply, sql, outcome in [(RUN_1, net, NET, "pass"), (RUN_2, "4500000", GROSS, gross_outcome)]:
        ledger.reads.clear()
        _run(workspace, 2, run_id, journey._reply(reply, sql))
        _check_result(store, run_id, item, net, outcome)
        # Even when the two answers coincide, both prepare and grade must execute the corrected route.
        assert ledger.reads.count(NET) == 2 and GROSS not in ledger.reads
        observed, = store.observations(run_id)
        assert observed.query_items[0].sql == sql and observed.result[0].rows_sample == [[reply]]


@pytest.mark.parametrize("case", ["refunds_omitted_in_agent", "answer_right_reference_gross"])
def test_a_linked_query_cannot_overrule_a_saved_fact_that_was_never_checked(generated, monkeypatch, case):  # noqa: F811
    """The same simulated adjudication and in-scope hand-off, but opposite faulty calculations."""
    workspace, store, _, item = generated
    edited = case == "answer_right_reference_gross"
    if edited:
        journey._save(store, item, journey.FIX.model_copy(update={"expected_answer": None}))
    else:
        _candidate_version(generated)
        journey._approve(store, 2)
    trial = playback({**CASES[case]["given"], "cited": ["orders"]}, None)
    _simulate_dispute(monkeypatch, "reference_right")
    scope = ScopeRefs(3, frozenset({f"uc:{ORDERS}", f"agent:{sd.AGENT}"}))
    monkeypatch.setattr(pipeline, "_run_scope", lambda *_: scope)
    config, services = journey._prepare(workspace, 2, judge=True)
    pinned, = pipeline._graded_questions(RUN_1, services)
    assert pinned.reference_sql == trial.question.reference_sql
    assert pinned.expected_facts == (journey.FIX.expected_facts if edited else [])
    services.target = FakeGenieOneTarget({item.item_id: sd._fixture(trial, trial.wrong)})
    pipeline.run_phase("ask", RUN_1, config, services)
    asked, = store.observations(RUN_1)
    services.conversations = sd._AgentConversations(sd.AGENT, trial.wrong, QUESTION, asked.asked_at)
    pipeline.run_phase("grade", RUN_1, config, services)
    observed, = store.observations(RUN_1)
    assert observed.handoff.sql == (NET if edited else GROSS)
    checks = journey._scores(store, RUN_1, 1)
    assert checks["scope_match"]["outcome"] == checks["route_match"]["outcome"] == "pass"
    assert checks["rows_match"]["outcome"] == "fail"
    assert checks["correctness"]["reason"] == checks["facts_match"]["reason"] == "no_expected_facts"
    assert json.loads(checks["reference_wrong"]["evidence_json"])["pick"] == "reference_right"
    assert journey._accuracy(store, RUN_1)["value"] == 0
    if edited:
        assert [r.action for r in store.recommendations(RUN_1)] == []
        assert store.diagnoses(RUN_1) == []
    else:
        diagnosis, = store.diagnoses(RUN_1)
        rec, = store.recommendations(RUN_1)
        assert diagnosis.category == "wrong_query_in_agent"
        assert (rec.action, rec.target_ref, rec.evidence.question_ids) == (
            "seed_benchmark", f"agent:{sd.AGENT}", [item.item_id])
        # The same case is still inspectable if prepare found it in the agent's context.
        recorded = json.loads(store.get_run(RUN_1)["config_json"])
        recorded["contaminated"] = [{"question_id": item.item_id, "asset_ref": ORDERS}]
        store.update_run(RUN_1, config_json=json.dumps(recorded))
        pipeline.run_phase("grade", RUN_1, config, services)
        assert store.diagnoses(RUN_1) == [diagnosis]
        assert not store.recommendations(RUN_1)


@pytest.mark.parametrize("strength", ["certified", "defined"])
def test_replacing_a_reviewed_fact_with_a_key_value_cannot_support_a_claim_edit(generated, strength):  # noqa: F811
    """Isolate the grade → diagnosis boundary. Same gross result, net headline and key in both arms."""
    workspace, store, _, item = generated
    journey._save(store, item, journey.FIX.model_copy(update={"expected_answer": None}))
    config, services = journey._prepare(workspace, 2)
    pinned, = pipeline._graded_questions(RUN_1, services)
    pipeline.run_phase("ask", RUN_1, config, services)
    observed, = store.observations(RUN_1)
    observed = observed.model_copy(update={"final_answer": "Northeast net sales were $4,200,000."})
    reference = pipeline._reference(GROSS, services)
    ctx = pipeline.SlotContext(run_id=RUN_1, references={pinned.id: reference}, metadata=services.metadata)
    for facts in ([], journey.FIX.expected_facts):
        original = pinned.model_copy(update={"key_strength": strength, "expected_facts": facts})
        graded = with_key_facts(original, reference)
        assert graded.expected_facts == ["4500000"]
        scores = grade_question(graded, [observed], reference, ctx)
        outcomes = {s.check_id: s.outcome for s in scores if s.repeat}
        assert outcomes["rows_match"] == "pass" and outcomes["facts_match"] == "fail"
        pipeline._read_the_run([original], [graded], [observed], [observed], scores, ctx, services)
        assert [d.category for d in store.diagnoses(RUN_1)] == ([] if facts else ["unsupported_claim"])
        if facts:
            assert not store.recommendations(RUN_1)


def test_retirement_requires_the_review_to_match_the_actual_ask_not_an_optional_exact_link(generated):  # noqa: F811
    workspace, store, _, item = generated
    config, services = journey._prepare(workspace, 1, reply=journey._reply("4200000", NET), judge=True)
    pipeline.run_phase("ask", RUN_1, config, services)
    pinned, = pipeline._graded_questions(RUN_1, services)
    obs, = store.observations(RUN_1)
    reference = pipeline._reference(GROSS, services)
    graded = with_key_facts(pinned, reference)

    def answer(prompt, fields):
        if prompt.id == "reference_wrong":
            return Verdict(False, "Gross is not net.", pick="reference_wrong")
        return Verdict(True, "Synthetic agreement.")

    ctx = pipeline.SlotContext(run_id=RUN_1, references={pinned.id: reference}, metadata=services.metadata,
                               grader=FakeGrader(answer=answer), llm_endpoint="synthetic")
    scores = grade_question(graded, [obs], reference, ctx)
    for exact, judge, ask, keep in [
        ("a", "a", "a", True), (None, "a", "a", True), ("a", "a", "b", False),
        ("a", None, "a", False), ("b", "a", "a", False), (None, "a", None, False),
    ]:
        actual = obs.model_copy(update={"trace_id": ask})
        linked = [s.model_copy(update={"trace_id": judge if s.grader_kind == "ai" else exact}) if s.repeat else s
                  for s in scores]
        pipeline._read_the_run([pinned], [graded], [actual], [actual], linked, ctx, services)
        assert [r.action for r in store.recommendations(RUN_1)] == (["fix_reference"] if keep else [])
        assert gs.key_wrong_retirements(store, SCOPE, 2, [item.item_id]) == (
            {item.item_id: "key_wrong"} if keep else {})
    recorded = json.loads(store.get_run(RUN_1)["config_json"])
    recorded["contaminated"] = [{"question_id": item.item_id, "asset_ref": ORDERS}]
    store.update_run(RUN_1, config_json=json.dumps(recorded))
    pipeline._read_the_run([pinned], [graded], [obs], [obs], scores, ctx, services)
    assert [d.category for d in store.diagnoses(RUN_1)] == ["benchmark_fix"]
    assert not store.recommendations(RUN_1)
    assert gs.key_wrong_retirements(store, SCOPE, 2, [item.item_id]) == {}


@pytest.mark.parametrize("generated", [False, True], indirect=True, ids=["main", "held-out"])
@pytest.mark.parametrize("present", [(1,), (1, 3), (2, 3), (1, 2), (1, 2, 4), (3, 2, 1)])
def test_only_the_complete_planned_asks_can_retire_an_item(generated, monkeypatch, present):  # noqa: F811
    """The absent repeat has no score either. Grade and publish only what the store actually received."""
    workspace, store, _, item = generated
    _simulate_dispute(monkeypatch, "reference_wrong")
    config, services = journey._prepare(workspace, 1, repeats=3, judge=True)
    for repeat in present:
        obs = journey._reply("4200000", NET)(QUESTION, run_id=RUN_1, question_id=item.item_id,
                                              repeat=repeat, identity="synthetic")
        store.upsert_observation(obs, created_at=obs.asked_at)
    for phase in ("grade", "publish"):
        pipeline.run_phase(phase, RUN_1, config, services)
    if len(present) < 3:
        assert store.get_run(RUN_1)["status"] == "partial"
    assert {o.repeat for o in store.observations(RUN_1)} == set(present)
    assert [d.category for d in store.diagnoses(RUN_1)] == ["benchmark_fix"]
    complete = sorted(present) == [1, 2, 3]
    assert [r.action for r in store.recommendations(RUN_1)] == (["fix_reference"] if complete else [])
    assert gs.key_wrong_retirements(store, SCOPE, 2, [item.item_id]) == (
        {item.item_id: "key_wrong"} if complete else {})


def test_regeneration_carries_the_new_calculation_preserving_the_old_finding(generated, monkeypatch):  # noqa: F811
    workspace, store, ml, original = generated
    old_dataset = ml.datasets[benchmark_ref(CAT, SCH, SCOPE, 1)]
    old_digest = old_dataset.digest
    _simulate_dispute(monkeypatch, "reference_wrong")
    _run(workspace, 1, RUN_1, journey._reply("4200000", NET))
    old_scores = store.scores(RUN_1)
    old_fix, = store.recommendations(RUN_1)
    assert journey._scores(store, RUN_1)["rows_match"]["outcome"] == "fail"
    assert (old_fix.action, old_fix.evidence.question_ids) == ("fix_reference", [original.item_id])
    assert gs.key_wrong_retirements(store, SCOPE, 2, [original.item_id]) == {original.item_id: "key_wrong"}

    corrected = _candidate_version(generated)
    journey._approve(store, 2)
    # A new pair of writers proposes gross again. Only the old run's version has a key-wrong finding.
    previous = job.read_row(store, RUN_ID)
    store.insert_new(GENERATE_RUNS, [{**previous, "generate_run_id": RUN_2, "status": "queued", "phase": None,
                                      "benchmark_version": None, "summary_json": None, "finished_at": None}])
    workspace.engine.reads.clear()
    carried = journey._generate(store, sql=GROSS, run_id=RUN_2)
    assert GROSS in workspace.engine.reads
    assert carried == corrected.model_copy(update={"benchmark_version": 3})
    assert gs.key_wrong_retirements(store, SCOPE, 3, [original.item_id]) == {}
    _run(workspace, 3, journey.RUN_3, journey._reply("4200000", NET))
    _check_result(store, journey.RUN_3, carried, "4200000", "pass")
    assert gs.item_from_row(store.benchmark_items_at(1)[0]) == original
    assert gs.item_from_row(store.benchmark_items_at(2)[0]) == corrected
    assert (old_dataset.digest, old_dataset.merges) == (old_digest, 1)
    assert store.scores(RUN_1) == old_scores and store.recommendations(RUN_1) == [old_fix]


@pytest.mark.parametrize("generated", [False, True], indirect=True, ids=["main", "held-out"])
@pytest.mark.parametrize("other,position", [
    ("reference_wrong", 1), ("reference_right", 0), ("reference_right", 2), ("genie_one_correct", 1),
    ("both_right", 1), ("neither", 1), ("none_of_these", 1), (None, 1),
])
def test_which_disputes_reach_the_next_versions_retirement_reader(generated, monkeypatch, other, position):  # noqa: F811
    """Three identical answers, one change in the judge only. A key signal isn't a saved recommendation."""
    workspace, store, _, item = generated
    picks = ["reference_wrong"] * 3
    picks[position] = other
    responses = iter(picks)
    candidates = []

    def decide(prompt, fields):
        if prompt.id != "reference_wrong":
            return Verdict(True, "Same answer.")
        pick = next(responses)
        if pick is None:
            raise GraderError("Synthetic missing response.")
        return Verdict(False, "Synthetic dispute.", pick=pick)

    def record(verdicts, **version):
        evidence = generated_fix_evidence(verdicts, **version)
        candidates.append(evidence)
        return evidence

    grader = FakeGrader(answer=decide)
    context = pipeline.SlotContext
    monkeypatch.setattr(pipeline, "SlotContext", lambda **kw: context(**{**kw, "grader": grader}))
    # The scorers package also exports a function called reference_wrong.
    monkeypatch.setattr(import_module("genie_one_eval.scorers.reference_wrong"), "generated_fix_evidence", record)
    config, services = journey._prepare(workspace, 1, reply=journey._reply("4200000", NET), judge=True, repeats=3)
    for phase in ("ask", "grade"):
        pipeline.run_phase(phase, RUN_1, config, services)
    attempts = [journey._scores(store, RUN_1, i) for i in (1, 2, 3)]
    assert [r["rows_match"]["outcome"] for r in attempts] == ["fail"] * 3
    assert [json.loads(r["reference_wrong"]["evidence_json"]).get("pick") for r in attempts] == picks
    assert len({o.final_answer for o in store.observations(RUN_1)}) == 1
    if other is None:
        assert attempts[position]["reference_wrong"]["reason"] == "grader_error"
    # D2 characterization: a judge-only change can fail consistency even though the combined
    # answer rows explicitly exclude AI-only variation. Neither means Genie changed its answer.
    combined = journey._scores(store, RUN_1)
    differing = other not in (None, "reference_wrong")
    consistency = combined["consistency"]
    evidence = json.loads(consistency["evidence_json"])
    assert consistency["outcome"] == ("fail" if differing else "pass")
    assert evidence["checks_differ"] == (["reference_wrong"] if differing else [])
    assert not evidence["headline_values_differ"] and not evidence["citations_differ"]
    assert not json.loads(combined["rows_match"]["evidence_json"])["inconsistent"]
    # One dissenting or missing choice does not erase the per-question signal.
    assert candidates == [{item.item_id: {
        "scope_id": SCOPE, "scope_version": 3, "benchmark_version": 1, "item_id": item.item_id,
        "pattern_id": item.pattern_id, "retired_as": "key_wrong",
    }}]
    recs = store.recommendations(RUN_1)
    retirements = gs.key_wrong_retirements(store, SCOPE, version=2, carried=[item.item_id])
    if other == "reference_wrong":
        rec, = recs
        assert (rec.lever, rec.action, rec.evidence.question_ids) == ("benchmark_fix", "fix_reference", [item.item_id])
        carrier, = [e for e in rec.evidence.items if e.kind == "generated_benchmark_fix"]
        assert json.loads(carrier.detail) == candidates[0][item.item_id]
        assert retirements == {item.item_id: "key_wrong"}
    else:
        assert store.diagnoses(RUN_1) == [] and recs == [] and retirements == {}
    assert gs.key_wrong_retirements(store, SCOPE, version=3, carried=[item.item_id]) == {}


@pytest.mark.parametrize("snapshot,reference,outcome", [(False, "4250000", "fail"), (True, "4200000", "pass")])
def test_fixed_answer_does_not_freeze_q1_books(generated, monkeypatch, snapshot, reference, outcome):  # noqa: F811
    workspace, store, _, _ = generated
    _simulate_dispute(monkeypatch, "reference_right")
    fixed, = journey._save(store, _candidate_version(generated)).items
    assert fixed.correction == journey.FIX and fixed.benchmark_version == 3
    config, services = journey._prepare(workspace, 3, reply=journey._reply("4200000", NET), judge=True)
    question, = pipeline._graded_questions(RUN_1, services)
    assert question.expected_answer == journey.FIX.expected_answer
    assert question.expected_facts == journey.FIX.expected_facts and question.golden_route.sql == NET
    ledger = workspace.engine
    close = Ledger(ledger.orders)
    pipeline.run_phase("ask", RUN_1, config, services)
    ledger.orders += (PAID[1]._replace(amount=50_000),)
    assert ledger.execute(NET).rows == [["4250000"]]
    if snapshot:
        # Counterfactual warehouse read only. The same SQL runs over the actual pre-booking orders.
        live = ledger.execute

        def at_close(sql, params=()):
            return close.execute(sql, params) if sql == NET else live(sql, params)

        monkeypatch.setattr(ledger, "execute", at_close)
    pipeline.run_phase("grade", RUN_1, config, services)
    assert close.reads == ([NET] if snapshot else [])
    _check_result(store, RUN_1, fixed, reference, outcome)


def _prior_approval(rig, expected_ids, ready):
    """The two version datasets remain intact; only v1 members proven unchanged are asked."""
    workspace, store, ml, _ = rig
    members = [pipeline._rule_item(row) for row in store.benchmark_items_at(2)]
    row, = store.select(BENCHMARK_DECISIONS, scope_id=SCOPE)
    decisions = {row["pattern_id"]: review_rule.Decision(row["decision"], row["coverage_json"])}
    assert gs.decisions(store, SCOPE) == {journey.PATTERN: "approve"}
    assert review_rule.waiting_patterns(members, ()) == {journey.PATTERN}
    assert review_rule.waiting_patterns(members, decisions) == ({journey.PATTERN} if ready != expected_ids else set())
    assert {m.item_id for m in members if m.runnable} == expected_ids
    dataset = ml.datasets[benchmark_ref(CAT, SCH, SCOPE, 2)]
    assert {r["inputs"]["question_id"] for r in dataset.rows} == expected_ids
    if ready:
        config, services = journey._prepare(workspace, 2)
        for phase in ("ask", "grade"):
            pipeline.run_phase(phase, RUN_1, config, services)
        assert {s["question_id"] for s in store.scores(RUN_1) if s["check_id"] == "rows_match"} == ready
    else:
        with pytest.raises(pipeline.PreflightError, match="^benchmark_items nothing_ready$"):
            journey._prepare(workspace, 2)
    assert checks_of(store.questions(RUN_1)) == dict.fromkeys(ready, "rows_match")


@pytest.mark.parametrize("sql,seeded", [
    pytest.param(GROSS, False, id="ordinary-refresh"),
    pytest.param(NET, False, id="changed-formula"),
    pytest.param(GROSS, True, id="changed-provenance"),
])
def test_equal_previews_and_ids_cannot_prove_the_approved_meaning(generated, sql, seeded):  # noqa: F811
    workspace, store, _, original = generated
    ledger = workspace.engine
    ledger.orders = (*PAID[:2], PAID[2]._replace(refund=0), PAID[1]._replace(amount=50_000), *OTHER)
    seed = {"question": QUESTION, "provenance": "history", "source_ref": "synthetic-history"}
    item = _candidate_version(generated, sql, plan=sales_cell(seeds=[seed] if seeded else []))
    assert item.question == original.question
    assert item.qualification.key_at_generate.rows_sample == [["4550000"]]
    assert (original.golden_route == item.golden_route) is (sql == GROSS)
    provenance = ("real", seed["source_ref"]) if seeded else ("generated", None)
    assert (item.provenance.origin, item.provenance.source) == provenance
    unchanged = sql == GROSS and not seeded
    before, after = (pipeline._rule_item(store.benchmark_items_at(v)[0]) for v in (1, 2))
    assert (before.signature == after.signature) is unchanged
    _prior_approval(generated, {original.item_id}, {original.item_id} if unchanged else set())


@pytest.mark.parametrize("replace", [False, True], ids=["added-member", "entire-filter-replaced"])
def test_old_approval_never_admits_a_west_member_it_never_covered(generated, replace):  # noqa: F811
    workspace, store, _, original = generated
    plan = sales_cell(filters=[{**FILTERS[0], "values": ["West"]}, *FILTERS[1:]])
    west = _rebuild(workspace.engine, GROSS.replace("Northeast", "West"), plan=plan,
                    question=QUESTION.replace("Northeast", "West"))
    assert west.item_id != original.item_id and west.pattern_id == original.pattern_id
    assert west.qualification.key_at_generate.rows_sample == [["400000"]]
    gs.store_version(store, catalog=CAT, schema=SCH, experiment_id="100", scope_id=SCOPE, scope_version=3,
                     version=2, fresh=[west], retire={original.item_id: "stale"} if replace else {},
                     rejected=gs.rejected_patterns(store, SCOPE), target=2, seed=4, share=0)
    _prior_approval(generated, {west.item_id} if replace else {original.item_id, west.item_id},
                    set() if replace else {original.item_id})
