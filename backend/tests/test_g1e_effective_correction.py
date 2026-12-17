"""T4a: follow an owner's real curated save into a run. Characterize legacy grading, not a new override.

Use the sales journey's generated v1 and offline MLflow for both sides. As in tests/journeys, the app's
SQLite warehouse and the job's fake Delta stand in for one store. Transfer rows, never rebuild a route.
"""

import json

import pytest
from genie_one_eval import pipeline
from genie_one_eval.datasets.mlflow_uc import pin_version
from genie_one_eval.generate.store import item_from_row
from genie_one_eval.report.markdown import BENCHMARK_ACCURACY_LABEL, REPORT_FILE
from genie_one_eval.rules.answer import checks_of, expectations_of
from genie_one_eval.store.writer import to_param_value

from backend.services import auth
from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import _clear_read_caches
from backend.tests.test_g1e_benchmarks import FakeDraftStore
from backend.tests.test_g1e_generated_drafts import (
    KEY,
    OWNER,
    SCOPE,
    _edit,
    _name,
    _open,
    _save,
)
from backend.tests.test_q26c_curated_retry import _fail_set_target_once
from tests.journeys import journey_rig
from tests.journeys.conftest import (  # noqa: F401
    _no_active_experiment_carried_over,
    _no_live_prompt_registry,
    g1e,
)

# isort: split
# The journey fixtures above put the engine's test package on the path and install its offline jobs.
from unit import test_generated_ground_truth_journey as sales
from unit._generation_sales import GROSS, NET, PAID
from unit.test_generated_ground_truth_journey import (  # noqa: F401
    fake_mlflow,
    generated,
)

ANSWER = "Northeast net sales were $4,200,000."


@pytest.fixture
def app(g1e, generated, monkeypatch):  # noqa: F811
    g1e.delta, g1e.store, g1e.ml, g1e.original = generated
    monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", sales.FOLDER)
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    g1e.drafts = FakeDraftStore()
    monkeypatch.setattr(auth, "_get_default_client", lambda: pytest.fail("no default client in this rig"))
    monkeypatch.setattr(live, "principal_id", lambda _: "42")
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: g1e.drafts)
    monkeypatch.setattr(scopes, "_sp", lambda: g1e.ws)
    g1e.delta.engine.table("scopes").rows[0]["created_by"] = OWNER["X-Forwarded-Email"]
    g1e.warehouse.create_contract_tables()
    journey_rig.sync(g1e)
    return g1e


def _edited(app, **change):
    opened = _open(app)
    assert opened.status_code == 201, opened.text
    draft = opened.json()
    assert draft["base_version"] == 1
    edited = _edit(app, draft, 1, {"op": "edit", "question_id": app.original.item_id, **change})
    assert edited.status_code == 200, edited.text
    return edited.json()


def _reopen(app, version):
    _clear_read_caches()
    response = app.get(f"/benchmarks/{KEY}/versions/{version}/items", headers=OWNER)
    assert response.status_code == 200, response.text
    item, = response.json()
    return item


def _save_and_reload(app, draft, *, approve=True):
    saved = _save(app, draft, draft["revision"])
    assert saved.status_code == 200, saved.text
    ref = saved.json()["question_set_ref"]
    assert (saved.json()["version"], ref) == (2, _name(2))
    again = _save(app, draft, draft["revision"])
    assert again.status_code == 200 and again.json() == saved.json()
    app.drafts = FakeDraftStore()  # neither job nor reopened item can depend on an in-memory draft
    _clear_read_caches()
    # The fake job warehouse compares wire strings, SQLite returns integers for version columns.
    app.delta.engine.table("benchmark_items").rows[:] = [
        {k: to_param_value(v) for k, v in row.items()} for row in app.warehouse.rows("benchmark_items")
    ]
    row, = app.store.benchmark_items_at(2)
    item = item_from_row(row)
    fixed = item.correction
    assert (fixed.draft_id, fixed.draft_revision) == (draft["draft_id"], draft["revision"])
    assert fixed.corrected_by == OWNER["X-Forwarded-Email"]
    assert item == app.original.model_copy(update={"benchmark_version": 2, "correction": fixed})
    assert set(app.ml.datasets) == {_name(1), ref}
    dataset = app.ml.datasets[ref]
    assert dataset.merges == 1
    dataset.rows = json.loads(json.dumps(dataset.rows))
    record, = dataset.rows
    assert record["inputs"] == {"question_id": item.item_id, "question": item.question}
    expected = record["expectations"]
    assert expected["reference_sql"] == expected["golden_route"]["sql"] == GROSS
    assert expected["expected_route"] == sales.SOURCE
    # The text/source change requires renewed approval before the new benchmark can run.
    if approve:
        sales._approve(app.store, 2)
    return saved.json(), fixed, expected


@pytest.mark.parametrize("edit,citation", [
    pytest.param({"expected_answer": ANSWER}, "pass", id="text-only"),
    pytest.param({"expected_facts": [ANSWER]}, "pass", id="facts-only"),
    pytest.param({"expected_sources": [sales.ALTERNATE]}, "fail", id="source-only"),
    pytest.param({"expected_sources": [sales.SOURCE, sales.ALTERNATE]}, "fail", id="both-required"),
    pytest.param({"expected_sources": []}, "not_evaluable", id="clear-sources"),
])
def test_manual_correction_keeps_gross_as_the_legacy_answer_check(app, edit, citation):
    saved, fixed, record = _save_and_reload(app, _edited(app, **edit))
    answer, facts = edit.get("expected_answer"), edit.get("expected_facts", [])
    # Omission in the edit preserves the existing list; the real writer does not store None here.
    sources = edit.get("expected_sources", [sales.SOURCE])
    assert fixed.expected_answer == record.get("expected_response") == answer
    assert fixed.expected_facts == record.get("expected_facts", []) == facts
    assert fixed.model_dump()["expected_sources"] == record["expected_sources"] == sources

    # Independent of both the query under test and its preview. Only the fake Genie reply changes.
    gross = sum(order.amount for order in PAID)
    net = sum(order.amount - order.refund for order in PAID)
    assert (gross, net) == (4_500_000, 4_200_000)
    for run_id, amount, sql, outcome, accuracy in (
        (sales.RUN_1, net, NET, "fail", 0), (sales.RUN_2, gross, GROSS, "pass", 1),
    ):
        reads = app.delta.engine.reads
        reads.clear()
        config, services = sales._prepare(app.delta, saved["version"], run_id, sales._reply(str(amount), sql))
        run = app.store.get_run(run_id)
        assert config.question_set_ref == run["question_set_ref"] == saved["question_set_ref"]
        assert run["question_set_version"] == pin_version(app.ml.datasets[saved["question_set_ref"]].rows)
        assert (run["scope_id"], run["scope_version"], run["benchmark_version"]) == (SCOPE, 3, 2)
        prepared, = app.store.questions(run_id)
        assert checks_of([prepared]) == {app.original.item_id: "rows_match"}
        assert expectations_of(prepared)["reference_sql"] == GROSS
        graded, = pipeline._graded_questions(run_id, services)
        assert graded.golden_route == app.original.golden_route
        assert (graded.expected_answer, graded.expected_facts) == (answer, facts)
        assert [s.model_dump() for s in graded.expected_sources] == sources
        assert reads.count(GROSS) == 1
        for phase in ("ask", "grade", "publish"):
            pipeline.run_phase(phase, run_id, config, services)
        assert reads.count(GROSS) == 2 and NET not in reads
        observed, = app.store.observations(run_id)
        assert observed.result[0].rows_sample == [[str(amount)]]
        scores = sales._scores(app.store, run_id, 1)
        assert (scores["citation_match"]["outcome"], scores["route_match"]["outcome"]) == (citation, "pass")
        rows = sales._scores(app.store, run_id)["rows_match"]
        assert json.loads(rows["evidence_json"])["reference"]["rows"] == [[str(gross)]]
        assert rows["outcome"] == outcome
        measure = sales._accuracy(app.store, run_id)
        assert (measure["evaluable"], measure["total"], measure["value"]) == (1, 1, accuracy)
        report = app.delta.fake_files.files[app.store.volume_path("raw", run_id, REPORT_FILE)].decode()
        assert f"| {BENCHMARK_ACCURACY_LABEL} | {accuracy:.0%} | 1 of 1 evaluable |" in report
        if answer or facts:
            assert app.store.recommendations(run_id) == []

    journey_rig.sync(app)
    shown = _reopen(app, 2)
    assert (shown["expected_answer"], shown["expected_facts"], shown["expected_sources"]) == (answer, facts, sources)
    assert shown["correction"]["corrected_by"] == fixed.corrected_by
    assert "draft_id" not in shown["correction"] and "draft_revision" not in shown["correction"]
    for run_id, outcome in ((sales.RUN_1, "fail"), (sales.RUN_2, "pass")):
        detail = app.get(f"/runs/{run_id}", headers=OWNER)
        assert detail.status_code == 200, detail.text
        result, = detail.json()["questions"]
        assert (detail.json()["benchmark_version"], result["question_id"], result["answer_outcome"]) == (
            2, app.original.item_id, outcome)


def test_lost_draft_ack_reconciles_only_its_own_save_and_keeps_v1(app, generated):  # noqa: F811
    sales._check_gross_answer(generated, 1, sales.RUN_1)
    original = _reopen(app, 1)
    old_scores = app.store.scores(sales.RUN_1)
    old_report = app.store.volume_path("raw", sales.RUN_1, REPORT_FILE)
    old_bytes = app.delta.fake_files.files[old_report]
    draft = _edited(app, expected_answer=ANSWER)
    other = _edited(app, expected_answer=ANSWER)
    failed = _fail_set_target_once(app)
    assert _save(app, draft, 2).status_code >= 500 and failed
    assert app.drafts.rows[draft["draft_id"]]["base_version"] == 1
    _clear_read_caches()
    assert _save(app, other, 2).status_code == 409
    _save_and_reload(app, draft, approve=False)  # keep v1 approved for the independent v1 replay below
    assert _reopen(app, 1) == original and original["correction"] is None
    assert item_from_row(app.store.benchmark_items_at(1)[0]) == app.original
    sales._check_gross_answer(generated, 1, sales.RUN_2)
    assert app.store.scores(sales.RUN_1) == old_scores
    assert app.delta.fake_files.files[old_report] == old_bytes


def test_manual_answer_does_not_freeze_the_books_at_save_or_prepare(app):
    saved, _, _ = _save_and_reload(app, _edited(app, expected_answer=ANSWER))
    config, services = sales._prepare(app.delta, saved["version"], sales.RUN_1)
    pipeline.run_phase("ask", sales.RUN_1, config, services)
    # A paid booking arrives after the $4.5M gross reply. Same version, same data period, new result.
    ledger = app.delta.engine
    ledger.orders += (PAID[1]._replace(amount=50_000),)
    pipeline.run_phase("grade", sales.RUN_1, config, services)
    rows = sales._scores(app.store, sales.RUN_1)["rows_match"]
    assert (rows["outcome"], json.loads(rows["evidence_json"])["reference"]["rows"]) == ("fail", [["4550000"]])
    assert _reopen(app, 2)["expected_answer"] == ANSWER


def test_display_name_alone_is_not_a_source_change(app):
    draft = _edited(app, expected_sources=[{**sales.SOURCE, "name": "Paid orders"}])
    assert _save(app, draft, 2).status_code == 422
    assert set(app.ml.datasets) == {_name(1)}
    assert [row["benchmark_version"] for row in app.warehouse.rows("benchmark_items")] == [1]


def test_owner_is_rechecked_at_save(app):
    draft = _edited(app, expected_answer=ANSWER)
    app.warehouse.insert("scopes", scope_id=SCOPE, version=4, definition_json="{}",
                         created_by="another-owner", created_at=sales.NOW.isoformat())
    assert _save(app, draft, 2).status_code == 403
    assert set(app.ml.datasets) == {_name(1)}
    assert app.drafts.rows[draft["draft_id"]]["questions"][0]["expected_answer"] == ANSWER


@pytest.mark.parametrize("failure", ["create_dataset", "merge_records"])
def test_retry_cannot_mistake_an_interrupted_mlflow_write_for_a_complete_save(app, failure):
    """Unlike a lost draft acknowledgement, this version never finished."""
    draft = _edited(app, expected_answer=ANSWER)
    app.ml.fail.add(failure)
    assert _save(app, draft, 2).status_code == 502
    app.ml.fail.clear()
    target = app.drafts.rows[draft["draft_id"]]
    assert target["base_version"] == 1
    orphan, = [row for row in app.warehouse.rows("benchmark_items") if row["benchmark_version"] == 2]
    assert json.loads(orphan["correction_json"])["draft_id"] == draft["draft_id"]
    _clear_read_caches()
    retry = _save(app, draft, 2)
    assert retry.status_code == 409 and "question_set_ref" not in retry.json()
    assert target["base_version"] == 1 and target.get("saved_revision") is None
    reopened = app.get(f"/benchmarks/{KEY}/versions/2/items", headers=OWNER)
    if failure == "create_dataset":
        assert _name(2) not in app.ml.datasets and reopened.status_code == 404
    else:
        assert app.ml.datasets[_name(2)].rows == []
        assert reopened.status_code == 200 and reopened.json() == []
    assert _reopen(app, 1)["correction"] is None
