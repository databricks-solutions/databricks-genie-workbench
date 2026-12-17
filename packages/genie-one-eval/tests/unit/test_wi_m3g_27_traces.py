"""One MLflow trace per item a generate run built (package/mlflow_conventions.yaml 1.16
``generate_trace``, 1.20 ``one_per``, 1.21 ``reader``). Built after the store step from the item's qualification and the model calls recorded under
its cell (test_wi_m3g_27_call_records). Every trace is built into MLflow's local store under a tmp dir and read back;
nothing reaches a workspace. Synthetic data only.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import uuid
from pathlib import Path

import mlflow
import pytest
from .contract_yaml import load_yaml
from mlflow.tracking import fluent
from mlflow.tracking.default_experiment import registry as default_experiment

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.run import scope_key
from genie_one_eval.generate import store as generate_store
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.store.ddl import GENERATE_RUNS
from genie_one_eval.scorers.ai import CallRecord
from genie_one_eval.tracing import emit
from genie_one_eval.tracing import generate as gt

from .test_wi_m2_20_draft_trace import _everything_recorded, local_mlflow, spans_by_name  # noqa: F401 (fixture)
from . import test_wi_m3g_10_entry as entry
from .test_wi_m3g_10_entry import mlf  # noqa: F401 (the fixture)
from .test_wi_m3g_10_phases import _run, _store, client, completers, phases, through

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "mlflow_conventions.yaml"
SPEC = load_yaml(CONTRACT)["generate_trace"]
SCOPE = "finance_revenue"
USAGE = {"input_tokens": 120, "output_tokens": 30, "total_tokens": 150}


@pytest.fixture
def active(local_mlflow, monkeypatch):
    """The experiment the generate job activated at resolve (tracing.experiment.activate)."""
    monkeypatch.setenv("MLFLOW_EXPERIMENT_ID", local_mlflow)
    monkeypatch.setattr(fluent, "_active_experiment_id", local_mlflow)
    return local_mlflow


@pytest.fixture(scope="module")
def qualified():
    _, store = _store()
    run = through(phases(), _run(store), "qualify")
    keyed = [q for q in run.qualified if q.candidate.key is not None and q.qualification.state == "qualified"]
    assert keyed, "the rig's default plan qualifies a keyed item"
    return keyed[0]


def excluded(q, reason="quality:fail"):
    return dataclasses.replace(q, qualification=q.qualification.model_copy(
        update={"state": "excluded", "reasons": [reason, "leaks_context:fail"]}))


def keyless(q):
    return dataclasses.replace(q, candidate=dataclasses.replace(q.candidate, key=None))


def record(q, kind, *, usage=USAGE, answered=True, attempts=1, at=1_000):
    return CallRecord(subject=q.candidate.cell_id, kind=kind, purpose=conventions.PURPOSE_OF_KIND[kind],
                      prompt=f"{kind}@1", model="databricks-x", attempts=attempts, answered=answered, usage=usage,
                      started_ns=1_794_000_000_000_000_000 + at, ended_ns=1_794_000_000_000_000_000 + at + 500)


def write(experiment_id, items, records=(), **over):
    run_id = uuid.uuid4().hex
    args = dict(experiment_id=experiment_id, generate_run_id=run_id, scope=SCOPE, scope_version=3,
                benchmark_version=7, qualified=items, records=list(records))
    args.update(over)
    return run_id, gt.trace_items(**args)


def traces_of(run_id):
    mlflow.flush_trace_async_logging()
    found = mlflow.search_traces(filter_string=f"tag.`{conventions.GENERATE_RUN_ID}` = '{run_id}'",
                                 return_type="list")
    return [mlflow.get_trace(t.info.trace_id) for t in found]


def test_wi_m3g_27_a_kept_items_trace_follows_generate_trace(local_mlflow, active, qualified):
    q = qualified
    calls = [record(q, "generate_phrase", at=1), record(q, "generate_round_trip", at=2),
             record(q, "generate_quality", usage=None, at=3)]
    other = dataclasses.replace(calls[0], subject="c-ffffffffffffffff")
    run_id, unwritten = write(local_mlflow, [q], [*calls, other])
    assert unwritten == 0
    (trace,) = traces_of(run_id)
    spans = trace.data.spans
    root = next(s for s in spans if s.parent_id is None)
    assert (root.name, root.span_type) == ("generate.item", "CHAIN")
    assert root.inputs == {"cell_id": q.candidate.cell_id, "item_kind": q.candidate.item_kind}
    assert root.outputs == {"state": "qualified", "first_reason": None, "question": q.candidate.question}
    chats = [s for s in spans if s.span_type == "CHAT_MODEL"]
    assert [s.name for s in chats] == ["generate.phrase", "generate.round_trip", "generate.quality"]  # call order
    assert all(s.parent_id == root.span_id for s in spans if s is not root)
    for span, r in zip(chats, calls):
        assert span.inputs == {"prompt": r.prompt}
        assert span.outputs == {"outcome": "answered"}
        assert {k: span.attributes.get(k) for k in ("purpose", "prompt", "model", "attempts")} == {
            "purpose": r.purpose, "prompt": r.prompt, "model": "databricks-x", "attempts": 1}
        assert (span.start_time_ns, span.end_time_ns) == (r.started_ns, r.ended_ns)
    assert chats[0].attributes[conventions.TOKEN_USAGE_ATTRIBUTE] == USAGE
    assert conventions.TOKEN_USAGE_ATTRIBUTE not in chats[2].attributes  # unknown: unset, never 0
    (sql,) = [s for s in spans if s.name == "generate.route_sql"]
    assert sql.span_type == "TOOL"
    assert sql.inputs == {"route_kind": q.candidate.route.kind}
    assert sql.outputs == {"row_count": q.candidate.key.row_count, "rows_hash": q.candidate.key.rows_hash}
    tags = {k: v for k, v in trace.info.tags.items() if k.startswith("g1e.")}
    assert tags == {
        conventions.JOB: "generate", conventions.GENERATE_RUN_ID: run_id, conventions.SCOPE: SCOPE,
        conventions.SCOPE_VERSION: "3", conventions.BENCHMARK_VERSION: "7", conventions.ITEM_ID: q.candidate.item_id,
        conventions.CELL_ID: q.candidate.cell_id, conventions.PATTERN_ID: q.candidate.pattern_id,
        conventions.KEY_STRENGTH: q.candidate.key_strength, conventions.QUALIFICATION: "qualified"}
    assert set(tags) | {conventions.FIRST_REASON} == {t["key"] for t in SPEC["tags"]}
    assert not {k for k in trace.info.trace_metadata if k.startswith("g1e.")}  # metadata: none


def test_wi_m3g_27_each_purpose_is_a_chat_model_span_in_call_order(local_mlflow, active, qualified):
    # All five of an item's purposes, the corroborating writers and repair among them
    kinds = ["generate_corroborate", "generate_phrase", "generate_round_trip", "generate_repair", "generate_quality"]
    q = qualified
    run_id, _ = write(local_mlflow, [q], [record(q, k, at=i) for i, k in enumerate(kinds)])
    chats = [s for s in traces_of(run_id)[0].data.spans if s.span_type == "CHAT_MODEL"]
    assert [(s.name, s.attributes["purpose"]) for s in chats] == [
        (f"generate.{conventions.PURPOSE_OF_KIND[k]}", conventions.PURPOSE_OF_KIND[k]) for k in kinds]
    assert set(SPEC["spans"][1]["purpose"]) == {conventions.PURPOSE_OF_KIND[k] for k in kinds}  # every one


def test_wi_m3g_27_an_excluded_items_question_lands_nowhere(local_mlflow, active, qualified):
    q = excluded(qualified)
    run_id, _ = write(local_mlflow, [q], [record(q, "generate_phrase", answered=False, usage=None, attempts=2)])
    (trace,) = traces_of(run_id)
    root = next(s for s in trace.data.spans if s.parent_id is None)
    assert root.outputs == {"state": "excluded", "first_reason": "quality:fail", "question": None}
    assert trace.info.tags.get(conventions.FIRST_REASON) == "quality:fail"
    assert trace.info.tags[conventions.QUALIFICATION] == "excluded"
    text = _everything_recorded(trace)
    assert q.candidate.question not in text and q.candidate.question[:24] not in text
    (chat,) = [s for s in trace.data.spans if s.span_type == "CHAT_MODEL"]
    assert chat.outputs == {"outcome": "failed"} and chat.attributes["attempts"] == 2


def test_wi_m3g_27_no_key_value_sql_or_sample_lands_in_a_trace(local_mlflow, active, qualified):
    q = qualified
    run_id, _ = write(local_mlflow, [q], [record(q, "generate_phrase")])
    text = _everything_recorded(traces_of(run_id)[0])
    for row in q.candidate.key.rows_sample:
        for value in row:
            if isinstance(value, str) and len(value) > 3:
                assert value not in text, value
    assert q.candidate.route.sql is None or q.candidate.route.sql not in text
    assert "SELECT" not in text


def test_wi_m3g_27_an_item_with_no_key_has_no_route_sql_span(local_mlflow, active, qualified):
    run_id, _ = write(local_mlflow, [keyless(qualified)])
    names = {s.name for s in traces_of(run_id)[0].data.spans}
    assert names == {"generate.item"}


def _another(q):
    return dataclasses.replace(q, candidate=dataclasses.replace(q.candidate, item_id="i-" + "e" * 16,
                                                                cell_id="c-" + "e" * 16))


def test_wi_m3g_27_one_trace_per_item_and_none_without_items(local_mlflow, active, qualified):
    run_id, unwritten = write(local_mlflow, [qualified, _another(qualified)])
    assert unwritten == 0 and len(traces_of(run_id)) == 2
    run_id, unwritten = write(local_mlflow, [])
    assert unwritten == 0 and traces_of(run_id) == []


def test_wi_m3g_27_a_carried_items_excluded_rebuild_has_its_trace(local_mlflow, active, qualified):
    # 1.20 one_per: built, so traced, though the store keeps the carried row instead (benchmark 1.7 §5)
    q = excluded(qualified, "duplicate:duplicate_of")
    run_id, unwritten = write(local_mlflow, [q], [record(q, "generate_phrase")])
    reasons = [t.info.tags.get(conventions.FIRST_REASON) for t in traces_of(run_id)]
    assert (unwritten, reasons) == (0, ["duplicate:duplicate_of"])


def _versions(local_mlflow, qualified):
    """The 1.6b shape: version 1 builds the carried item and a draft; version 2 rebuilds the carried item, which the
    gate excludes as its duplicate, and builds a new item; version 3 builds nothing of either. Fresh item IDs: the
    module's experiment holds the other tests' traces."""
    carried, new = (dataclasses.replace(qualified, candidate=dataclasses.replace(
        qualified.candidate, item_id="i-" + uuid.uuid4().hex[:16], cell_id="c-" + uuid.uuid4().hex[:16])) for _ in "ab")
    v1, _ = write(local_mlflow, [carried], benchmark_version=1)
    v2, _ = write(local_mlflow, [excluded(carried, "duplicate:duplicate_of"), new], benchmark_version=2)
    return carried.candidate.item_id, new.candidate.item_id, v1, v2


def built_by(local_mlflow, item_id, version):
    mlflow.flush_trace_async_logging()
    trace = gt.building_trace(local_mlflow, item_id=item_id, benchmark_version=version)
    return None if trace is None else trace.info.tags[conventions.GENERATE_RUN_ID]


def test_wi_m3g_27_a_carried_row_finds_the_trace_of_the_run_that_built_it(local_mlflow, active, qualified):
    # 1.21 reader, the 1:11 review: by item_id and the building run, never the reading version
    carried, new, v1, v2 = _versions(local_mlflow, qualified)
    found = {(i, n): built_by(local_mlflow, i, n) for i in (carried, new) for n in (1, 2, 3)}
    assert found == {(carried, 1): v1, (carried, 2): v1, (carried, 3): v1,
                     (new, 1): None, (new, 2): v2, (new, 3): v2}


def test_wi_m3g_27_an_item_never_traced_or_a_refused_id_finds_no_trace(local_mlflow, active, qualified, monkeypatch):
    _versions(local_mlflow, qualified)
    assert built_by(local_mlflow, "i-" + "0" * 16, 2) is None
    searched: list[str] = []
    monkeypatch.setattr(gt.mlflow, "search_traces", lambda **kw: searched.append(kw["filter_string"]) or [])
    assert [built_by(local_mlflow, i, 2) for i in ("x' OR '1' = '1", "", "i-1`")] == [None, None, None]
    assert searched == []  # never put in a filter


def test_wi_m3g_27_the_reader_searches_the_contracts_form():
    form = load_yaml(CONTRACT)["search"]
    assert gt.building_trace_filter("<item_id>") in form


def test_wi_m3g_27_a_trace_that_fails_is_counted_and_logged_by_class_only(local_mlflow, active, qualified, monkeypatch,
                                                                         caplog):
    real = emit.start_child

    def failing(name, **kw):
        if conventions.span_text(name) == "generate.round_trip":
            raise RuntimeError(f"secret {qualified.candidate.question}")
        return real(name, **kw)

    monkeypatch.setattr(emit, "start_child", failing)
    q, other = qualified, _another(qualified)
    with caplog.at_level(logging.WARNING, logger="genie_one_eval.tracing.generate"):
        run_id, unwritten = write(local_mlflow, [q, other],
                                  [record(q, "generate_phrase", at=1), record(q, "generate_round_trip", at=2)])
    assert unwritten == 1  # the failed item's trace only; the other is written
    (written,) = [t for t in traces_of(run_id) if t.info.status == "OK"]
    assert written.info.tags[conventions.ITEM_ID] == other.candidate.item_id
    assert "secret" not in caplog.text and q.candidate.question not in caplog.text
    assert "RuntimeError" in caplog.text


def test_wi_m3g_27_no_experiment_writes_no_trace_and_counts_each(qualified, monkeypatch):
    started = []
    monkeypatch.setattr(emit, "start_root", lambda *a, **k: started.append(a))
    _, unwritten = write(None, [qualified, keyless(qualified)])
    assert (unwritten, started) == (2, [])  # never MLflow's default experiment (NO-DEFAULT-EXPERIMENTS)


def test_wi_m3g_27_a_purpose_off_the_contract_is_refused():
    assert conventions.span_text(conventions.generate_call_span_name("phrase")) == "generate.phrase"
    for bad in ("plan_brief", "judge", "", "phrase.x"):
        with pytest.raises(conventions.ConventionError):
            conventions.generate_call_span_name(bad)


def test_wi_m3g_27_a_trace_never_asks_for_mlflows_default_experiment(local_mlflow, active, qualified, monkeypatch):
    asked: list[str] = []
    monkeypatch.setattr(default_experiment, "get_experiment_id", lambda: asked.append("default"))
    monkeypatch.delenv("MLFLOW_EXPERIMENT_NAME", raising=False)
    run_id, unwritten = write(local_mlflow, [qualified], [record(qualified, "generate_phrase")])
    assert (unwritten, asked) == (0, [])  # each child span's experiment is the active one: none is looked up
    (trace,) = traces_of(run_id)
    assert trace.info.experiment_id == local_mlflow


def test_wi_m3g_27_an_experiment_that_isnt_the_active_one_gets_no_trace(local_mlflow, active, qualified,
                                                                        monkeypatch):
    started = []
    monkeypatch.setattr(emit, "start_root", lambda *a, **k: started.append(a))
    monkeypatch.setenv("MLFLOW_EXPERIMENT_ID", "another")
    _, unwritten = write(local_mlflow, [qualified, keyless(qualified)])
    assert (unwritten, started) == (2, [])  # its child spans would go to the active experiment, not this one


# --- the job: traces after the store step, counted in the summary ------------------------------------------------

def _entry_run(monkeypatch, traced, *, returns=0, raises=None):
    def trace_items(**kw):
        traced.append(kw)
        if raises is not None:
            raise raises
        return returns

    monkeypatch.setattr(rg, "trace_items", trace_items)
    _, store = entry._store()
    qualified = [entry._qualified(0), entry._qualified(1, "excluded")]
    phases = entry.FakePhases(store, routes=[entry._cell(0), entry._cell(1)], qualified=qualified,
                              plan=entry._plan((1, 1)))
    return store, qualified, entry._main(store, phases)


def test_wi_m3g_27_the_job_traces_each_stored_item_in_the_scopes_experiment(mlf, monkeypatch):
    traced: list[dict] = []
    store, qualified, status = _entry_run(monkeypatch, traced, returns=1)
    row = entry._row(store)
    assert status == 0 and row["status"] == "succeeded", row["error"]
    (kw,) = traced
    assert kw["qualified"] == qualified
    assert (kw["experiment_id"], kw["generate_run_id"], kw["scope"], kw["scope_version"], kw["benchmark_version"]) == (
        "exp-1", entry.RUN_ID, scope_key("finance-revenue"), 3, row["benchmark_version"])
    assert isinstance(kw["records"], list)
    assert entry._summary_of(store).traces_unwritten == 1


def test_wi_m3g_27_a_trace_step_that_raises_never_changes_the_run(mlf, monkeypatch):
    traced: list[dict] = []
    store, qualified, status = _entry_run(monkeypatch, traced, raises=RuntimeError("boom"))
    assert status == 0 and entry._row(store)["status"] == "succeeded"
    assert entry._summary_of(store).traces_unwritten == len(qualified)  # every item's trace, unwritten


def test_wi_m3g_27_a_store_step_that_wrote_nothing_traces_nothing(mlf, monkeypatch):
    def refused(s, **kw):
        raise rg.StoreError("benchmark_items: refused")

    monkeypatch.setattr(rg, "store_version", refused)
    traced: list[dict] = []
    store, _, status = _entry_run(monkeypatch, traced)
    assert status == 1 and traced == []
    assert entry._summary_of(store).traces_unwritten == 0


def test_wi_m3g_27_a_second_version_traces_what_its_run_built_not_its_carried_rows(mlf, monkeypatch):
    # 1.20 one_per, the 1.6b live check's 27 rows and 26 traces: a carried row keeps the trace of the run that built
    # it, and the rebuild the gate excludes as its duplicate, never stored, is traced by the run that built it again
    traced: list[dict] = []
    monkeypatch.setattr(rg, "trace_items", lambda **kw: traced.append(kw) or 0)
    engine, store = _store(guarded=True)
    built = [completers()]
    monkeypatch.setattr(rg, "build_completers", lambda w, params, calls, prompts, sleep=None: built[-1])
    assert rg.main(entry._argv(), store=store, workspace_client=client()) == 0
    second = str(uuid.UUID(int=2))
    store.merge(GENERATE_RUNS, [{**rg.read_row(store, entry.RUN_ID), "generate_run_id": second, "status": "queued",
                                 "phase": None, "benchmark_version": None, "summary_json": None, "finished_at": None,
                                 "error": None}])
    built.append(completers())
    assert rg.main(entry._argv(generate_run_id=second), store=store, workspace_client=client()) == 0
    first, again = ({q.candidate.item_id: q.qualification for q in kw["qualified"]} for kw in traced)
    rows = {r["item_id"]: json.loads(r["qualification_json"])["state"] for r in engine.table("benchmark_items").rows
            if str(r["benchmark_version"]) == "2"}
    # the carried items: runnable in the first version (its states read off its rows); the second run's own new
    # candidates (scope 1.27's fresh cells) are not carried and qualify on their own
    v1_states = {r["item_id"]: json.loads(r["qualification_json"])["state"]
                 for r in engine.table("benchmark_items").rows if str(r["benchmark_version"]) == "1"}
    carried = {i for i, state in rows.items() if state in generate_store.RUNNABLE and v1_states.get(i) in
               generate_store.RUNNABLE}
    assert carried and {i: first[i].state if i in first else None for i in carried} == {i: rows[i] for i in carried}
    rebuilt = {i: again[i].reasons[0] if i in again else None for i in carried}
    assert rebuilt == dict.fromkeys(carried, "duplicate:duplicate_of")
    fresh = {i for i, q in again.items() if q.state in generate_store.RUNNABLE}
    assert fresh == {i for i, state in rows.items() if state in generate_store.RUNNABLE} - carried


def test_wi_m3g_27_a_run_whose_traces_were_all_written_keeps_the_summarys_earlier_keys(mlf, monkeypatch):
    traced: list[dict] = []
    store, _, _ = _entry_run(monkeypatch, traced, returns=0)
    assert traced and "traces_unwritten" not in json.loads(entry._row(store)["summary_json"])  # benchmark 1.14
    assert entry._summary_of(store).traces_unwritten == 0


def test_wi_m3g_27_a_trace_step_that_hangs_never_holds_the_status_write(mlf, monkeypatch):
    # Review B P3-3: the trace step runs before the final status write, so a slow export delayed "succeeded" while
    # the contract says a phase never waits on it. Bounded: past TRACE_BOUND_S the items are counted unwritten.
    import threading
    import time

    release = threading.Event()

    def hangs(**kw):
        release.wait(30)
        return 0

    monkeypatch.setattr(rg, "trace_items", hangs)
    monkeypatch.setattr(rg, "TRACE_BOUND_S", 0.2, raising=False)  # the bound is what the fix adds
    started = time.monotonic()
    try:
        _, store = entry._store()  # the job as _entry_run runs it, without its own trace_items stand-in
        qualified = [entry._qualified(0), entry._qualified(1, "excluded")]
        phases = entry.FakePhases(store, routes=[entry._cell(0), entry._cell(1)], qualified=qualified,
                                  plan=entry._plan((1, 1)))
        status = entry._main(store, phases)
        elapsed = time.monotonic() - started
        assert status == 0 and entry._row(store)["status"] == "succeeded"
        assert elapsed < 10, f"the status write waited {elapsed:.1f}s on the trace step"
        assert entry._summary_of(store).traces_unwritten == len(qualified)
    finally:
        release.set()
