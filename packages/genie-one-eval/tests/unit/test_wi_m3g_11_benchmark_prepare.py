"""Prepare of a benchmark run records its scope from benchmark_items.

A generated benchmark version's dataset is pinned as any dataset is; its records' item ids are looked up in Delta
benchmark_items at that version. The run records scope_id, scope_version and benchmark_version; a refusal stops
prepare as ``prepare: benchmark_items <reason>`` before any question is written or asked. A curated run leaves the
three null. MLflow is the fake from test_wi_m2_03_datasets_and_experiment; the warehouse is the job-phase fake.

The benchmark_items rows and the version's dataset records are what generate's store step writes (generate/store.py
``item_row`` and ``dataset_record`` over a valid BenchmarkItem, the contract example): ``_item`` is the one builder
the other prepare tests import. The demo set's three questions are the items' questions, so the rig's target
answers them; their IDs are generated ones (``g-`` and 16 hex digits)."""

import copy
import json
from datetime import UTC, datetime

import pytest
from genie_one_eval.contracts.benchmark import BenchmarkItem
from genie_one_eval.contracts.question_set import load_question_set
from genie_one_eval.contracts.run import benchmark_parts
from genie_one_eval.datasets.mlflow_uc import benchmark_ref, records
from genie_one_eval.generate.store import dataset_record, item_from_row, item_row
from genie_one_eval.pipeline import PreflightError, run_phase
from genie_one_eval.scorers.context import FakeMetadataReader, TableMeta, context_text
from genie_one_eval.store.ddl import BENCHMARK_ITEMS, GENERATE_RUNS
from genie_one_eval.store.sql import SqlResult

from . import test_wi_m2_03_datasets_and_experiment as dataset_rig
from ._run_config import run_config
from .test_wi_m1_08_job_phases import (
    Q01_SQL,
    Q13_SQL,
    QS_PATH,
    RUN_1,
    _question_set,
    _start,
    _workspace,
)
from .test_wi_m3g_09_store import EXAMPLE

fake_mlflow = dataset_rig.fake_mlflow
DATASET, FOLDER = dataset_rig.DATASET, dataset_rig.FOLDER
BENCH = benchmark_ref("main", "genie_one_eval", "demo-airline", 2)  # main.genie_one_eval.benchmark_demo_airline__b2
# q02's stored route: the rig keys q02 by a write, which no store keeps (qualify never passes one), so its item's
# route is a read the rig's warehouse answers (registered by ``_stored``).
Q02_SQL = "SELECT AVG(fare_amount) FROM samples.nyctaxi.trips"
# The demo set's question id -> its item's route SQL and the one asset the route reads.
_DEMO = {"q13": (Q13_SQL, "demo_catalog.demo_commercial_gold.t100_segment"),
         "q01": (Q01_SQL, "samples.nyctaxi.trips"), "q02": (Q02_SQL, "samples.nyctaxi.trips")}
_DEMO_TEXT = {q.id: q.question for q in load_question_set(_question_set()).question_set.questions}


def item_id_of(qid: str) -> str:
    """The generated item ID of a demo question (q13 -> g-000000000000000d): demo order is item ID order."""
    return f"g-{int(qid[1:]):016x}"


ITEMS = tuple(item_id_of(q) for q in ("q13", "q01", "q02"))  # the version's items, in the demo set's order
DEMO_OF = {item_id_of(q): q for q in _DEMO}  # item ID -> the demo question it asks
# What the app reads as each demo asset's context (uc 1.32): a comment that holds none of the questions.
DEMO_CONTEXTS = {asset: f"The {asset.rsplit('.', 1)[1]} table, one row per record." for _, asset in _DEMO.values()}
AGENT_ID = "a" * 32  # a hand-off route's agent, when a test gives no other

# A route kind whose strength (or level, benchmark 1.19) is the key strength asked for (contracts/benchmark.py
# STRENGTH_OF_KIND, LEVELS_OF_KIND).
_KIND_OF = {"governed": "metric_view", "certified": "metric_view", "defined": "table_sql", "trusted": "curated_sql",
            "corroborated": "corroborated_sql", "inferred": "corroborated_sql", "routing": "agent"}


def _route(key_strength, sql, assets, agent):
    kind = _KIND_OF[key_strength]
    route = copy.deepcopy(EXAMPLE["golden_route"])
    if kind == "agent":
        agent = agent or AGENT_ID
        refs = [{"kind": "genie_agent", "ref": agent}]
        route.update(kind="agent", sql=None, run_as="eval_sp",
                     agent={"agent_id": agent, "conversation_id": "c", "message_id": "m",
                            "question_source": "model_written", "question_fallback": "no_agent_questions"})
    else:
        asset_kind = "metric_view" if kind == "metric_view" else "table"
        refs = [{"kind": asset_kind, "ref": ref} for ref in assets]
        route.update(kind=kind, sql=sql)
    route.update(asset_refs=refs, accepted_sources=copy.deepcopy(refs), measure=None, group_by=[], filters=[],
                 time_grain=None, as_of=None, timezone="UTC")
    if kind == "curated_sql":
        route["curated"] = {"source": "dashboard_dataset", "ref": "d1/ds1"}
    if kind == "corroborated_sql":
        route["corroboration"] = {"models": ["model-family-a", "model-family-b"], "agreed": True}
    return route


def benchmark_item(item_id, scope_id="demo-airline", scope_version=3, benchmark_version=2, *, key_strength="governed",
                   pattern_id=None, holdout=False, failed_before=(), sql=None, assets=None, agent=None) -> BenchmarkItem:
    """A demo question as a generated item, built from the contract example (test_wi_m3g_09_store's EXAMPLE): its route
    is of the kind ``key_strength`` fixes, over its demo asset (``assets`` names others) with its demo SQL (``sql``
    another); ``routing`` is a hand-off to ``agent``. ``failed_before`` is the checks its one repair pass fixed."""
    qid = DEMO_OF[item_id]
    demo_sql, demo_asset = _DEMO[qid]
    doc = copy.deepcopy(EXAMPLE)
    doc.update(item_id=item_id, scope_id=scope_id, scope_version=scope_version, benchmark_version=benchmark_version,
               question=_DEMO_TEXT[qid], restatement=f"{_DEMO_TEXT[qid]} (restated)", key_strength=key_strength,
               golden_route=_route(key_strength, demo_sql if sql is None else sql,
                                   (demo_asset,) if assets is None else tuple(assets), agent),
               pattern_id=pattern_id or f"demo.{qid}:lookup", holdout=holdout)
    if failed_before:
        doc["qualification"]["repair"] = {"attempted": True, "failed_before": list(failed_before), "outcome": "repaired"}
    return BenchmarkItem.model_validate(doc)


def _item(item_id, scope_id="demo-airline", scope_version=3, benchmark_version=2, **over):
    """The benchmark_items row generate's store step writes for ``benchmark_item`` (generate/store.py item_row):
    by default a governed, runnable item (benchmark 1.29) whose route is its demo question's."""
    item = benchmark_item(item_id, scope_id, scope_version, benchmark_version, **over)
    return item_row(item, version=benchmark_version, holdout=item.holdout,
                    created_at=datetime(2026, 11, 21, tzinfo=UTC))


class DemoContexts(FakeMetadataReader):
    """The app's metadata reader over the demo assets: each table's comment is its context text (uc 1.32), and none
    holds a question; an asset it doesn't know reads as None, a hand-off agent's context as ``agents`` says."""

    def __init__(self, texts=None, agents=None):
        super().__init__(tables={ref: TableMeta(full_name=ref, kind="table", comment=text)
                                 for ref, text in {**DEMO_CONTEXTS, **(texts or {})}.items()})
        self.agents = dict(agents or {})

    def context_text(self, full_name):
        meta = self.table(full_name)
        return None if meta is None else context_text(meta.comment, [])

    def agent_context_text(self, agent_id):
        return self.agents.get(agent_id)


def _stored(w, s, rows):
    """benchmark_items as generate's store step left ``rows``, in a workspace that can run the version: the rig's
    warehouse answers each demo route (q02's too) and the app reads each demo asset's context."""
    w.engine.register_query(Q02_SQL, SqlResult(columns=[{"name": "avg", "type_text": "DOUBLE"}], rows=[["12.5"]]))
    s.metadata = DemoContexts()
    s.store.insert_new(BENCHMARK_ITEMS, rows)


def _seed(f, name, rows=None):
    """The dataset as an earlier import or generate's store step left it: a curated name holds the demo set's records;
    a benchmark version's holds its items' records (generate/store.py dataset_record), ``rows`` or the default
    ``_item`` of each of ITEMS, with the IDs its benchmark_items rows have."""
    ds = f.create_dataset(name=name, experiment_id="100")
    if benchmark_parts(name) is None:
        ds.merge_records(records(load_question_set(_question_set()).question_set))
    else:
        ds.merge_records([dataset_record(item_from_row(r)) for r in (rows or [_item(i) for i in ITEMS])])
    f.experiments[f"{FOLDER}/demo_airline"] = "100"
    f.calls.clear()


def _generate_run(scope_id="demo-airline", benchmark_version=2):
    """The generate run that stored the version, as its store step wrote it (benchmark 1.26): prepare reads its rules."""
    placeholder = {"INT": 0, "BOOLEAN": False, "TIMESTAMP": "2026-11-21T00:00:00+00:00"}
    row = {c.name: (None if c.nullable else placeholder.get(c.type, "x")) for c in GENERATE_RUNS.columns}
    summary = {"schema_version": 1, "status": "succeeded", "planned": 3, "qualified": 3, "excluded_by_reason": {},
               "strength_split": {}, "holdout_count": 0, "retired_count": 0, "holdout_seed": 1, "holdout_share": 0.2}
    row.update(generate_run_id="0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e", scope_id=scope_id, scope_version=3,
               benchmark_version=benchmark_version, status="succeeded", summary_json=json.dumps(summary))
    return row


def _run(w, ref, rows):
    config = run_config(question_set_ref=ref, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER)
    s = _start(w, config=config)
    _stored(w, s, rows)
    if benchmark_parts(ref) is not None:  # a generated version has the generate run that stored it (uc 1.27 reads it)
        s.store.insert_new(GENERATE_RUNS, [_generate_run()])
    return s, config


def _run_row(w):
    """The one runs row; the fake returns every value as text, so the INT columns are read as ints."""
    (row,) = w.engine.table("runs").rows
    ints = ("scope_version", "benchmark_version")
    return {k: (int(v) if k in ints and v is not None else v) for k, v in row.items()}


def test_wi_m3g_11_a_benchmark_run_records_its_scope_scope_version_and_benchmark_version(fake_mlflow):
    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, BENCH, [_item(i) for i in ITEMS])
    run_phase("prepare", RUN_1, config, s)
    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    assert (row["scope"], row["scope_id"], row["scope_version"], row["benchmark_version"]) == (
        "demo_airline", "demo-airline", 3, 2)


Q13, Q01, Q02 = ITEMS


@pytest.mark.parametrize("rows, reason", [
    ([_item(i) for i in (Q13, Q01)], "item_not_found"),  # q02 isn't in the version
    ([_item(Q13), _item(Q01), _item(Q02, scope_id="other-scope")], "scope_disagrees"),
    ([_item(Q13), _item(Q01), _item(Q02, scope_version=4)], "scope_version_disagrees"),
    ([_item(i, scope_id="demo_airline_x") for i in ITEMS], "scope_key_mismatch"),
])
def test_wi_m3g_11_a_benchmark_run_whose_items_disagree_stops_prepare_before_any_question(fake_mlflow, rows, reason):
    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, BENCH, rows)
    with pytest.raises(PreflightError, match=rf"^benchmark_items {reason}$"):
        run_phase("prepare", RUN_1, config, s)
    row = _run_row(w)
    assert row["status"] == "failed"
    assert row["error"] == f"prepare: benchmark_items {reason}"
    assert row["scope_id"] is None and row["scope_version"] is None and row["benchmark_version"] is None
    assert w.engine.table("questions").rows == []  # nothing asked, nothing snapshotted
    assert w.engine.table("observations").rows == []


def test_wi_m3g_11_a_curated_dataset_run_leaves_the_three_scope_columns_null(fake_mlflow):
    f = fake_mlflow()
    _seed(f, DATASET)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, DATASET, [_item(i) for i in ITEMS])  # benchmark_items rows are never read for a curated name
    run_phase("prepare", RUN_1, config, s)
    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    assert (row["scope_id"], row["scope_version"], row["benchmark_version"]) == (None, None, None)


# benchmark 1.35 key_facts: keys of 1 row (at most KEY_FACTS_MAX_ROWS) that the demo answers state, so the Certified
# and the Defined item get expected facts at grade and the correctness judge is asked. The rig's own keys (q13's has
# 10 rows, q01's a wrong count) give none.
SMALL_KEYS = {
    Q13_SQL: SqlResult(columns=[{"name": "origin", "type_text": "STRING"}, {"name": "destination", "type_text": "STRING"},
                                {"name": "load_factor_pct", "type_text": "DOUBLE"}],
                       rows=[["SNA", "SFO", "90.6"]]),
    Q01_SQL: SqlResult(columns=[{"name": "trip_count", "type_text": "BIGINT"}], rows=[["21932"]]),
}


def _graded_benchmark_run(fake_mlflow, monkeypatch, keys=None):
    """A generated version run through prepare, ask and grade on the fake workspace, as run 6 on dev was: q13's item is
    Certified and its route accepts the table its answer cites; q01's is Defined and its route accepts a table its
    answer doesn't cite; q02's is Inferred, its pattern approved so it's asked. The AI checks' grader and the planted
    answers' judge are fakes (no model is called). ``keys`` replaces the warehouse's result of a route (SQL -> result).
    Returns the services, the workspace and the planted answers asked."""
    from genie_one_eval import pipeline
    from genie_one_eval.scorers.ai import FakeGrader, Verdict
    from genie_one_eval.store.ddl import BENCHMARK_DECISIONS

    from .test_lane_k_approval_prepare import _decision

    t100 = _DEMO["q13"][1]
    rows = [_item(Q13, key_strength="certified"),  # its route accepts the table its answer cites: pass
            _item(Q01, key_strength="defined", assets=(t100,)),  # its answer cites nyctaxi, off its route: fail
            _item(Q02, key_strength="inferred")]  # its pattern approved below, so it's asked; never paired
    f = fake_mlflow()
    _seed(f, BENCH, rows)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    for sql, result in (keys or {}).items():
        w.engine.register_query(sql, result)
    config = run_config(question_set_ref=BENCH, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER,
                        llm_endpoint="databricks-judge")
    s = _start(w, config=config)
    _stored(w, s, rows)
    s.store.insert_new(GENERATE_RUNS, [_generate_run()])
    s.store.insert_new(BENCHMARK_DECISIONS, [_decision("demo.q02:lookup", "approve", [rows[2]])])
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, "one sentence"))
    real = pipeline.SlotContext
    monkeypatch.setattr(pipeline, "SlotContext", lambda **kw: real(**{**kw, "grader": grader}))
    planted = []
    monkeypatch.setattr(s.judge, "ask", lambda prompt, fields, run_id: (planted.append(fields) or Verdict(False, "no"),
                                                                        None))

    for phase in ("prepare", "ask", "grade"):
        run_phase(phase, RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    assert sorted(r["question_id"] for r in w.engine.table("questions").rows) == sorted(ITEMS)
    return s, w, planted


def test_wi_m3g_11_a_benchmark_run_grades_route_match_from_its_stored_routes_never_not_built(fake_mlflow, monkeypatch):
    """What run 6 on dev should have shown (mlflow_conventions 1.25b): each asked question takes its stored item's
    route and key strength, at prepare and at grade (questions.expectations_json holds the question-set fields only),
    so route_match grades each answer that cites a source pass or fail and no row is not_built."""
    from genie_one_eval import pipeline

    s, _, _ = _graded_benchmark_run(fake_mlflow, monkeypatch)
    route = {(r["question_id"], int(r["repeat"])): r for r in s.store.scores(RUN_1) if r["check_id"] == "route_match"}
    answers = [o for o in s.store.observations(RUN_1) if o.repeat >= 1]
    assert answers and {(o.question_id, o.repeat) for o in answers} <= set(route)
    assert [k for k, r in route.items() if r["reason"] == "not_built"] == []
    assert {route[(Q13, o.repeat)]["outcome"] for o in answers if o.question_id == Q13} == {"pass"}
    assert {route[(Q01, o.repeat)]["outcome"] for o in answers if o.question_id == Q01} == {"fail"}
    # the levels calibration reads (benchmark 1.28: Certified or Defined pairs) are the stored items', at grade
    graded = {q.id: q for q in pipeline._graded_questions(RUN_1, s)}
    assert {i: graded[i].key_strength for i in ITEMS} == {Q13: "certified", Q01: "defined", Q02: "inferred"}
    assert graded[Q01].golden_route.accepted_sources[0].ref == _DEMO["q13"][1]


@pytest.mark.parametrize("reader", ["approval", "stored_items"])
def test_wi_m3g_11_a_stored_item_that_doesnt_parse_is_the_stores_own_error_never_an_mlflow_step(
        fake_mlflow, monkeypatch, reader):
    from genie_one_eval import run_keys

    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    rows = [_item(i) for i in ITEMS]
    if reader == "approval":
        rows[2]["golden_route_json"] = "{not json"
    else:
        # Publication and approval both parse rows. Only corrupt the subsequent
        # key read, so neither earlier refusal can mask its error classification.
        from genie_one_eval import pipeline

        approve = pipeline._awaiting_approval
        parse = run_keys.stored_items
        reached_key_read = []

        def bad_route(version_rows, benchmark):
            reached_key_read.append(True)
            first, *rest = version_rows
            return parse([{**first, "golden_route_json": "{not json"}, *rest], benchmark)

        def approve_then_corrupt(*args, **kwargs):
            result = approve(*args, **kwargs)
            monkeypatch.setattr(run_keys, "stored_items", bad_route)
            return result

        monkeypatch.setattr(pipeline, "_awaiting_approval", approve_then_corrupt)
    s, config = _run(w, BENCH, rows)

    with pytest.raises(Exception) as raised:
        run_phase("prepare", RUN_1, config, s)
    if reader == "stored_items":
        assert reached_key_read == [True]
    assert type(raised.value) is ValueError and str(raised.value) == "golden_route_json: not JSON"
    row = _run_row(w)
    assert (row["status"], row["error"]) == ("failed", "prepare: ValueError")
    assert w.engine.table("questions").rows == []
    assert w.engine.table("observations").rows == []


def test_wi_m3g_11_grade_stops_on_a_benchmark_question_with_no_stored_item_never_grading_it_without_its_route(
        fake_mlflow):
    from genie_one_eval.run_keys import StoredItemMissing

    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, BENCH, [_item(i) for i in ITEMS])
    run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    table = w.engine.table("benchmark_items")
    table.rows[:] = [r for r in table.rows if r["item_id"] != Q02]  # the snapshot holds q02's item; the table, no more

    with pytest.raises(StoredItemMissing):
        run_phase("grade", RUN_1, config, s)
    assert _run_row(w)["error"] == "grade: StoredItemMissing"  # named by its class (uc runs.error)
    assert s.store.scores(RUN_1) == []  # nothing graded


def test_judge1_a_benchmark_run_is_never_calibrated_and_asks_no_planted_answer(fake_mlflow, monkeypatch):
    """JUDGE-1: grade runs no per-run calibration. No calibrations row is written and no
    planted wrong answer is put to the judge; judge quality is a release test."""
    s, _, planted = _graded_benchmark_run(fake_mlflow, monkeypatch, keys=SMALL_KEYS)
    assert s.store.calibrations(RUN_1) == []
    assert planted == []
