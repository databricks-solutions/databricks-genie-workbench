"""What the job actually checks, including when a person's correction conflicts with the stored route.

Characterization, not a proposed precedence rule. The writers, reader and wording judge can all agree on gross
sales. Finance's independent answer is $4.2M. Only the upstream replies and Databricks/MLflow services are fakes.
"""

import json
import socket
from uuid import UUID

import pytest
from genie_one_eval import pipeline, review_rule
from genie_one_eval.contracts.benchmark import Correction
from genie_one_eval.contracts.observation import (
    Citation,
    Column,
    Observation,
    QueryItem,
    QueryResult,
)
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.datasets.mlflow_uc import benchmark_ref
from genie_one_eval.generate import store as gs
from genie_one_eval.jobs import generate_entry as job
from genie_one_eval.report.scorecard import compute_measures
from genie_one_eval.rules.answer import checks_of, expectations_of
from genie_one_eval.scorers.ai import FakeGrader, ModelCalls, Verdict
from genie_one_eval.scorers.prompts import CORRECTNESS, REFERENCE_WRONG
from genie_one_eval.store.ddl import BENCHMARK_DECISIONS, GENERATE_RUNS
from genie_one_eval.store.sql import SqlError

from . import test_wi_m3g_08_gate_qualify as gate
from . import test_wi_m3g_10_phases as phases
from . import test_wi_m3g_26_generate_wiring as tables
from ._generation_sales import (
    COLUMNS,
    GROSS,
    NET,
    NOW,
    ORDERS,
    PAID,
    QUESTION,
    Ledger,
    sales_cell,
)
from ._run_config import run_config
from .fake_workspace import FakeWorkspaceClient
from .test_lane_k_approval_prepare import _decision
from .test_wi_m1_08_job_phases import RUN_1, RUN_2, _start
from .test_wi_m2_03_datasets_and_experiment import FOLDER, fake_mlflow  # noqa: F401
from .test_wi_m3g_05_route import writers
from .test_wi_m3g_09_store import CAT, SCH, SCOPE
from .test_wi_m3g_11_benchmark_prepare import DemoContexts

PATTERN = "orders.net_sales:aggregation"
RUN_3 = str(UUID(int=3, version=4))
SOURCE = {"kind": "table_or_metric_view", "ref": ORDERS}
ALTERNATE = {**SOURCE, "ref": "main.demo.order_replica"}
FIX = Correction(expected_answer="Northeast net sales were $4.2M.", expected_facts=["Net sales were $4,200,000."],
                 expected_sources=None, corrected_by="Synthetic reviewer", corrected_at=NOW,
                 draft_id="d" * 32, draft_revision=2)


def _generate(store, *, sql=GROSS, run_id=phases.RUN_ID, held=False):
    info = tables.orders_info()
    info.columns = [phases.column(name, kind) for name, kind in COLUMNS.items()]
    production = job.GeneratePhases(phases.client({ORDERS: info}), now=lambda: NOW)
    models = job.Completers(phrase=gate.Model(gate.PHRASER, phrase_question=gate.answer(question=QUESTION)),
                            writers=writers(sql, sql.replace("AS net_sales", "AS total")),
                            round_trip=gate.round_tripper(gate.answer(sql=sql)), quality=gate.helper(), repair=None)
    params = job.parse_params({**phases.ARGS, "experiment_folder": FOLDER, "holdout_share": "0.999" if held else "0",
                               "generate_run_id": run_id})
    status = job.generate(params, store, production, models, ModelCalls(), now=lambda: NOW)
    row = job.read_row(store, run_id)
    assert (status, row["status"]) == (0, "succeeded"), (row["error"], row["summary_json"])
    item, = store.benchmark_items_at(row["benchmark_version"])
    return gs.item_from_row(item)


@pytest.fixture
def generated(fake_mlflow, monkeypatch, request):  # noqa: F811
    def offline(*args, **kwargs):
        pytest.fail("unexpected network connection")

    monkeypatch.setattr(socket.socket, "connect", offline)
    monkeypatch.setattr(job, "trace_items", lambda **kw: 0)
    monkeypatch.setattr(pipeline, "_trace_run", lambda *args: None)
    ml = fake_mlflow(readback="uc_observed")
    scope = phases.scope_row(
        definition=phases.definition_doc(assets=[{"kind": "table", "ref": ORDERS}]),
        resolution=phases.resolution_doc(assets=[tables._asset(ORDERS, "table")]),
        plan=phases.plan_doc(cells=[sales_cell().model_dump(exclude_unset=True)], created_at=NOW.isoformat(),
                             rubric_items=[]))
    engine, store = phases._store(scope, warehouse=Ledger(), guarded=True)
    held = getattr(request, "param", False)
    item = _generate(store, held=held)
    assert item.holdout is held
    assert (item.pattern_id, item.key_strength, item.qualification.state) == (PATTERN, "inferred", "qualified")
    assert item.qualification.key_at_generate.rows_sample == [["4500000"]]
    _seed_scoring_ledger(store, item)
    return FakeWorkspaceClient(engine), store, ml, item


def _approve(store, version):
    """Model explicit approval using only this version's actual reviewable items."""
    seen = store.benchmark_items_at(version)
    store.merge(BENCHMARK_DECISIONS, [{**_decision(PATTERN, "approve", seen), "scope_id": SCOPE}])


def _seed_scoring_ledger(store, item):
    """Keep downstream grading coverage for a held-out row with pre-existing matching proof.

    The reviewer cannot create that state from a hidden-only version. Seed that ledger input
    explicitly for the grading tests, without changing visibility or relaxing the write rule.
    """
    if not item.holdout:
        _approve(store, item.benchmark_version)
        return
    with pytest.raises(ValueError, match="no reviewable pattern"):
        _approve(store, item.benchmark_version)
    proof = {"schema_version": 1, "benchmark_version": item.benchmark_version,
             "members": {item.item_id: review_rule.member(item).signature}}
    store.merge(BENCHMARK_DECISIONS, [{**_decision(PATTERN, "approve"), "scope_id": SCOPE,
                                       "coverage_json": json.dumps(proof)}])


def _save(store, item, correction=FIX):
    saved = gs.store_curated_version(store, catalog=CAT, schema=SCH, experiment_id="100", scope_id=SCOPE,
                                     version=item.benchmark_version + 1, corrections={item.item_id: correction})
    _seed_scoring_ledger(store, saved.items[0])
    return saved


def _reply(value="4500000", sql=GROSS, cited=ORDERS):
    """The asking group's one-row reply. Never take the answer from the reference executor."""
    def ask(question, *, run_id, question_id, repeat, identity, **kwargs):
        assert question == QUESTION
        col = Column(name="total", type_text="BIGINT")
        result = QueryResult(item_id="one", columns=[col], row_count=1, rows_sample=[[value]],
                             rows_hash=rows_hash([col.model_dump()], [[value]]))
        return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity,
                           status="completed", asked_at=NOW, completed_at=NOW, polls=1,
                           final_answer=f"Northeast net sales were ${int(value):,}.",
                           query_items=[QueryItem(item_id="one", sql=sql)], result=[result],
                           citations=[Citation(kind="table_or_metric_view", ref=cited, label="Sales",
                                               url="https://example.test/orders")])
    return ask


def _prepare(workspace, version, run_id=RUN_1, reply=None, *, judge=False, repeats=1):
    name = benchmark_ref(CAT, SCH, SCOPE, version)
    config = run_config(question_set_ref=name, experiment_folder=FOLDER, repeats=repeats,
                        llm_endpoint="synthetic-judge" if judge else None)
    services = _start(workspace, run_id, config)
    services.judge = services.drafter = services.session_judge = None
    services.prompts = None
    services.system_tables = None
    services.metadata = DemoContexts({ORDERS: "One row per booked order.", ALTERNATE["ref"]: "Same order grain."})
    services.target.ask = reply or _reply()
    pipeline.run_phase("prepare", run_id, config, services)
    return config, services


def _accuracy(store, run_id):
    questions = store.questions(run_id)
    checks = checks_of(questions)
    measures = compute_measures(store.scores(run_id), store.recommendations(run_id), checks,
                                diagnoses=store.diagnoses(run_id), answer_checks=checks,
                                judge_trusted=False)
    return next(m for m in measures if m["id"] == "answer_accuracy")


def _scores(store, run_id, repeat=0):
    return {s["check_id"]: s for s in store.scores(run_id) if s["repeat"] == repeat}


def _check_gross_answer(generated, version, run_id, correction=None):
    workspace, store, ml, original = generated
    answer = correction.expected_answer if correction else None
    facts = correction.expected_facts if correction else []
    dataset = ml.datasets[benchmark_ref(CAT, SCH, SCOPE, version)]
    record, = dataset.rows
    assert dataset.merges == 1
    assert record["inputs"] == {"question": QUESTION, "question_id": original.item_id}
    assert record["expectations"]["reference_sql"] == GROSS
    assert record["expectations"].get("expected_response") == answer
    assert record["expectations"].get("expected_facts", []) == facts
    config, services = _prepare(workspace, version, run_id)
    run = store.get_run(run_id)
    assert (run["scope_id"], run["scope_version"], run["benchmark_version"]) == (SCOPE, 3, version)
    row, = store.questions(run_id)
    expected = expectations_of(row)
    graded, = pipeline._graded_questions(run_id, services)
    assert (row["question_id"], graded.key_strength, expected["reference_sql"]) == (
        original.item_id, "inferred", GROSS)
    assert (graded.question, graded.golden_route, graded.holdout) == (QUESTION, original.golden_route, False)
    assert expected.get("expected_answer") == answer and graded.expected_answer == answer
    assert expected.get("expected_facts", []) == facts and graded.expected_facts == facts
    assert checks_of([row]) == {original.item_id: "rows_match"}
    for phase in ("ask", "grade", "publish"):
        pipeline.run_phase(phase, run_id, config, services)
    observation, = store.observations(run_id)
    assert (observation.question_id, observation.repeat, observation.turn) == (original.item_id, 1, None)
    assert observation.final_answer == "Northeast net sales were $4,500,000."
    combined = _scores(store, run_id)
    assert combined["rows_match"]["outcome"] == "pass"
    assert json.loads(combined["rows_match"]["evidence_json"])["reference"] == {
        "columns": ["net_sales"], "row_count": 1, "rows": [["4500000"]]}
    per_ask = _scores(store, run_id, 1)
    assert per_ask["reference_wrong"]["reason"] == "rows_matched"
    assert per_ask["facts_match"]["reason"] == "no_expected_facts"
    figure = _accuracy(store, run_id)
    assert (figure["evaluable"], figure["total"], figure["value"]) == (1, 1, 1)
    assert store.diagnoses(run_id) == [] and store.recommendations(run_id) == []


@pytest.mark.parametrize("edit", [
    pytest.param(FIX.model_copy(update={"expected_facts": []}), id="text-only"),
    pytest.param(FIX.model_copy(update={"expected_answer": None}), id="facts-only"),
    pytest.param(FIX, id="both"),
])
def test_the_saved_text_and_facts_do_not_replace_the_sql_even_after_regeneration(generated, edit):
    workspace, store, _, original = generated
    _check_gross_answer(generated, 1, RUN_1)
    corrected, = _save(store, original, edit).items
    assert corrected == original.model_copy(update={"benchmark_version": 2, "correction": edit})
    with pytest.raises(gs.StoreError, match="written once"):
        _save(store, original, edit)  # the engine refuses a duplicate save; the caller handles draft retry
    _check_gross_answer(generated, 2, RUN_2, edit)
    # New writers now subtract refunds. The item's identity omits SQL: its carried version wins.
    previous = job.read_row(store, phases.RUN_ID)
    store.insert_new(GENERATE_RUNS, [{**previous, "generate_run_id": RUN_2, "status": "queued", "phase": None,
                                      "benchmark_version": None, "summary_json": None, "finished_at": None}])
    carried = _generate(store, sql=NET, run_id=RUN_2)
    assert carried == corrected.model_copy(update={"benchmark_version": 3})
    assert NET in workspace.engine.reads
    _check_gross_answer(generated, 3, RUN_3, edit)
    assert gs.item_from_row(store.benchmark_items_at(1)[0]) == original
    assert gs.item_from_row(store.benchmark_items_at(2)[0]) == corrected
    assert _accuracy(store, RUN_1)["value"] == 1


@pytest.mark.parametrize("sources,cited,citation,route", [
    (None, ORDERS, "pass", "pass"),                  # no edit
    ([], ORDERS, "not_evaluable", "pass"),            # clear explicitly
    ([ALTERNATE], ORDERS, "fail", "pass"),           # still on the old route
    ([ALTERNATE], ALTERNATE["ref"], "pass", "fail"),
    ([SOURCE, ALTERNATE], ORDERS, "fail", "pass"),   # both required, not alternatives
])
def test_source_only_edit_changes_the_citation_check_not_the_route_or_the_answer(generated, sources, cited,
                                                                                citation, route):
    workspace, store, ml, original = generated
    edit = Correction(**{**FIX.model_dump(), "expected_answer": None, "expected_facts": [], "expected_sources": sources})
    saved = _save(store, original, edit)
    expected = ml.datasets[saved.dataset_name].rows[0]["expectations"]
    assert expected["expected_sources"] == ([SOURCE] if sources is None else sources)
    assert expected["expected_route"] == SOURCE
    assert "expected_response" not in expected
    config, services = _prepare(workspace, 2, reply=_reply(sql=GROSS.replace(ORDERS, cited), cited=cited))
    q, = pipeline._graded_questions(RUN_1, services)
    assert [s.model_dump() for s in q.expected_sources] == expected["expected_sources"]
    assert q.golden_route == original.golden_route
    for phase in ("ask", "grade"):
        pipeline.run_phase(phase, RUN_1, config, services)
    checks = _scores(store, RUN_1, 1)
    assert (checks["citation_match"]["outcome"], checks["route_match"]["outcome"]) == (citation, route)
    assert checks["rows_match"]["outcome"] == "pass"
    # diagnosis 1.32: the route is a requirement, so the right rows by another route are a wrong answer.
    assert _accuracy(store, RUN_1)["value"] == (1 if route == "pass" else 0)


@pytest.mark.parametrize("generated", [False, True], indirect=True, ids=["main", "held-out"])
@pytest.mark.parametrize("pick", [
    "reference_wrong", "reference_right", "genie_one_correct", "both_right", "neither", "none_of_these",
])
def test_net_reply_against_the_retained_gross_calculation_tracks_the_actual_fix(generated, monkeypatch, pick):
    workspace, store, _, item = generated
    _save(store, item)
    config, services = _prepare(workspace, 2, reply=_reply("4200000", NET), judge=True)
    q, = pipeline._graded_questions(RUN_1, services)
    assert q.holdout is item.holdout and q.expected_answer == FIX.expected_answer

    def decide(prompt, fields):
        if prompt.id == "reference_wrong":
            return Verdict(False, "Synthetic adjudication.", pick=pick)
        return Verdict(True, "Synthetic agreement.")

    grader = FakeGrader(answer=decide)
    context = pipeline.SlotContext
    monkeypatch.setattr(pipeline, "SlotContext", lambda **kw: context(**{**kw, "grader": grader}))
    for phase in ("ask", "grade"):
        pipeline.run_phase(phase, RUN_1, config, services)

    checked = _scores(store, RUN_1, 1)
    assert checked["rows_match"]["outcome"] == "fail"
    assert checked["correctness"]["outcome"] == "pass"
    correct, = [fields for ref, fields, _ in grader.calls if ref == CORRECTNESS.ref]
    assert correct["expected_response"] == FIX.expected_answer and "expected_facts" not in correct
    dispute, = [fields for ref, fields, _ in grader.calls if ref == REFERENCE_WRONG.ref]
    assert dispute["row_match"]["outcome"] == "fail" and dispute["expected_sources"] == [SOURCE]
    assert "expected_response" not in dispute and "expected_facts" not in dispute
    assert json.loads(checked["reference_wrong"]["evidence_json"])["pick"] == pick
    assert _accuracy(store, RUN_1)["failed_question_ids"] == [item.item_id]
    recs = store.recommendations(RUN_1)
    retirements = gs.key_wrong_retirements(store, SCOPE, version=3, carried=[item.item_id])
    if pick == "reference_wrong":
        diagnosis, = store.diagnoses(RUN_1)
        assert (diagnosis.question_id, diagnosis.step) == (item.item_id, 4)
        assert diagnosis.category == "benchmark_fix"
        rec, = recs
        assert (rec.lever, rec.action, rec.owner_role) == ("benchmark_fix", "fix_reference", "question_set_author")
        carrier, = [e for e in rec.evidence.items if e.kind == "generated_benchmark_fix"]
        assert json.loads(carrier.detail) == {"scope_id": SCOPE, "scope_version": 3, "benchmark_version": 2,
                                              "item_id": item.item_id, "pattern_id": PATTERN, "retired_as": "key_wrong"}
        assert retirements == {item.item_id: "key_wrong"}
        assert gs.key_wrong_retirements(store, SCOPE, version=4, carried=[item.item_id]) == {}
    else:
        # Previously all five non-retirement picks blamed an agent. Response confirms this
        # with the reply, and this observation has no agent hand-off. Neither side is proved.
        assert store.diagnoses(RUN_1) == []
        assert recs == []
        assert retirements == {}


@pytest.mark.parametrize(("refund", "net", "legacy"), [
    (300_000, "4200000", "fail"), (0, "4500000", "pass"), (450_000, "4050000", "fail"),
])
def test_legacy_correction_tracks_gross_not_confirmed_net(generated, refund, net, legacy):
    workspace, store, _, item = generated
    _save(store, item)
    ledger = workspace.engine
    ledger.orders = tuple(o._replace(refund=refund) if o == PAID[2] else o for o in ledger.orders)
    config, services = _prepare(workspace, 2, reply=_reply(net, NET))
    for phase in ("ask", "grade"):
        pipeline.run_phase(phase, RUN_1, config, services)
    rows = _scores(store, RUN_1)["rows_match"]
    assert json.loads(rows["evidence_json"])["reference"]["rows"] == [["4500000"]]
    assert rows["outcome"] == legacy
    assert store.recommendations(RUN_1) == []


def test_a_late_booking_after_ask_changes_the_graded_reference_not_the_preview(generated):
    workspace, store, _, original = generated
    ledger = workspace.engine
    ledger.reads.clear()
    ledger.orders += (PAID[1]._replace(amount=50000),)
    config, services = _prepare(workspace, 1, reply=_reply("4550000"))
    assert ledger.reads.count(GROSS) == 1
    pipeline.run_phase("ask", RUN_1, config, services)
    ledger.orders += (PAID[1]._replace(amount=10000),)
    pipeline.run_phase("grade", RUN_1, config, services)
    assert ledger.reads.count(GROSS) == 2
    verdict = _scores(store, RUN_1)["rows_match"]
    assert verdict["outcome"] == "fail"
    assert json.loads(verdict["evidence_json"])["reference"]["rows"] == [["4560000"]]
    assert gs.item_from_row(store.benchmark_items_at(1)[0]).qualification.key_at_generate.rows_sample == [["4500000"]]
    assert _accuracy(store, RUN_1)["failed_question_ids"] == [original.item_id]


@pytest.mark.parametrize("denied,reason", [(True, "reference_no_access"), (False, "reference_failed")])
def test_failed_reference_after_prepare_is_not_a_bad_answer(generated, monkeypatch, denied, reason):
    workspace, store, _, _ = generated
    config, services = _prepare(workspace, 1)
    pipeline.run_phase("ask", RUN_1, config, services)
    execute = services.store.executor.execute

    def fail_reference(sql, *args, **kwargs):
        if sql == GROSS:
            raise SqlError("Synthetic failure", access_denied=denied)
        return execute(sql, *args, **kwargs)

    monkeypatch.setattr(services.store.executor, "execute", fail_reference)
    pipeline.run_phase("grade", RUN_1, config, services)
    rows = _scores(store, RUN_1, 1)["rows_match"]
    assert (rows["outcome"], rows["reason"]) == ("not_evaluable", reason)
    figure = _accuracy(store, RUN_1)
    assert (figure["evaluable"], figure["value"], figure["failed_question_ids"]) == (0, None, [])
    assert store.recommendations(RUN_1) == []
