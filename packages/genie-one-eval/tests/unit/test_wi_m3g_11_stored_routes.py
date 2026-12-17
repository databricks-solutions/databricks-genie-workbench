"""A dataset-pinned benchmark run recomputes each key from its stored item.

A pinned MLflow dataset's records keep only the expectations (datasets/mlflow_uc.py), never the golden route, so a
question read back from the dataset has no route. The route is the stored benchmark_items row's, keyed by item_id =
question_id: its SQL is re-executed before anything is asked. A route that no longer runs retires its question
``route_failed``; a question with no stored item is retired the same way. A curated run is unchanged.

The records go through the real round trip (generate/store.py ``dataset_record()`` into the fake dataset,
``question_from_record()`` back out) via the benchmark prepare fixtures; nothing here builds a Question by hand.
"""

import json

import pytest
from genie_one_eval.datasets.mlflow_uc import question_from_record
from genie_one_eval.errors import PreflightError
from genie_one_eval.generate.store import dataset_record, item_from_row
from genie_one_eval.pipeline import run_phase

from . import test_wi_m2_03_datasets_and_experiment as dataset_rig
from .test_wi_m1_08_job_phases import Q01_SQL, QS_PATH, RUN_1, _workspace
from .test_wi_m3g_11_benchmark_prepare import BENCH, ITEMS, _item, _run, _run_row, _seed

fake_mlflow = dataset_rig.fake_mlflow
DATASET = dataset_rig.DATASET

# Not a statement the fake warehouse knows: it refuses it, as a route whose table was dropped would be refused.
GONE = "SELECT origin FROM demo_catalog.demo_commercial_gold.retired_segment"
Q13, Q01, Q02 = ITEMS


def test_unfinished_generation_cannot_pin_only_some_runnable_records(fake_mlflow):
    rows = [_item(Q13), _item(Q01)]
    _seed(fake_mlflow(), BENCH, rows[:1])
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, BENCH, rows)
    with pytest.raises(PreflightError, match="^benchmark_items "):
        run_phase("prepare", RUN_1, config, s)
    assert not w.engine.table("questions").rows


@pytest.mark.parametrize("damage", ["missing_corrected", "missing_other", "wrong_source", "other_sql", None])
def test_source_only_correction_requires_a_complete_matching_pin_before_prepare(fake_mlflow, damage):
    rows = [_item(Q13), _item(Q01, holdout=True)]
    rows[0]["correction_json"] = json.dumps({
        "expected_answer": None, "expected_facts": [], "expected_sources": [],
        "corrected_by": "owner", "corrected_at": "2026-11-21T00:00:00Z",
        "draft_id": "draft", "draft_revision": 2,
    })
    f = fake_mlflow()
    _seed(f, BENCH, rows)
    records = f.datasets[BENCH].rows
    if damage == "missing_corrected":
        records.pop(0)
    elif damage == "missing_other":
        records.pop()
    elif damage == "wrong_source":
        records[0]["expectations"]["expected_sources"] = [{"kind": "page", "ref": "other"}]
    elif damage == "other_sql":
        records[1]["expectations"]["reference_sql"] = GONE
    else:
        records.reverse()
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, BENCH, rows)
    if damage:
        with pytest.raises(PreflightError, match="^benchmark_items "):
            run_phase("prepare", RUN_1, config, s)
        assert not w.engine.table("questions").rows and not w.engine.table("observations").rows
        assert Q01_SQL not in {sql for sql, _ in w.engine.statements}
    else:
        run_phase("prepare", RUN_1, config, s)
        assert {r["question_id"] for r in w.engine.table("questions").rows} == {Q13, Q01}


def test_wi_m3g_11_1_a_dataset_pinned_run_recomputes_each_key_from_its_stored_route(fake_mlflow):
    rows = [_item(Q13, sql=GONE), _item(Q01, sql=Q01_SQL), _item(Q02)]
    # The record of q13's item comes back from the round trip with no route at all: the key can only come from its item.
    back, _ = question_from_record(dataset_record(item_from_row(rows[0])), "target")
    assert back.golden_route is None and back.reference_sql == GONE

    f = fake_mlflow()
    _seed(f, BENCH, rows)  # each record's reference_sql is its item's route SQL, as generate's store wrote it
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, BENCH, rows)

    run_phase("prepare", RUN_1, config, s)

    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    executed = {sql for sql, _ in w.engine.statements}
    assert GONE in executed and Q01_SQL in executed  # each stored route was executed, not skipped
    assert json.loads(row["config_json"])["run_keys"] == {"retired": {Q13: "route_failed"}}  # AC-WI-M3G-11.2
    asked = {r["question_id"] for r in w.engine.table("questions").rows}
    assert Q13 not in asked  # retired: asked in no measure
    assert {Q01, Q02} <= asked


def test_wi_m3g_11_1_a_curated_run_recomputes_nothing_from_benchmark_items(fake_mlflow):
    f = fake_mlflow()
    _seed(f, DATASET)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, DATASET, [_item(i, sql=GONE) for i in ITEMS])  # a curated name never reads these items

    run_phase("prepare", RUN_1, config, s)

    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    assert GONE not in {sql for sql, _ in w.engine.statements}
    assert json.loads(row["config_json"])["run_keys"] == {"retired": {}}
