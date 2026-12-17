"""Prepare of an authored benchmark version (mlflow_conventions datasets.benchmark origin, uc 1.31).

A version whose records came from Chat or CSV isn't generate's: its records aren't benchmark_items, so prepare's
benchmark-scope step and its rubric, approval and contamination steps are skipped, and the run records no scope_id. A
version that mixes generated and authored records is refused before anything is asked, until phase 2.

The rig is WI-M3G-11's (the fake MLflow, the job-phase warehouse, the demo set's questions)."""

import pytest

from genie_one_eval.contracts.question_set import load_question_set

from ._run_config import run_config
from genie_one_eval.datasets.mlflow_uc import authored_record, benchmark_ref
from genie_one_eval.generate.store import dataset_record, item_from_row
from genie_one_eval.pipeline import PreflightError, run_phase

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _question_set, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import FOLDER, fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m3g_11_benchmark_prepare import ITEMS, _item, _run_row

AUTHORED = benchmark_ref("main", "genie_one_eval", "finance_checks", 1)


def _authored_records():
    return [authored_record(q, origin="chat", graded_by="42", verdict_trace_id="tr-1", verdict_assessment_id="a-1")
            for q in load_question_set(_question_set()).question_set.questions]


def _prepare(f, records):
    ds = f.create_dataset(name=AUTHORED, experiment_id="100")
    ds.merge_records(records)
    f.experiments[f"{FOLDER}/finance_checks"] = "100"
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    config = run_config(question_set_ref=AUTHORED, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER)
    s = _start(w, config=config)
    return w, s, config


def test_an_authored_version_runs_with_no_scope_and_reads_no_benchmark_items(fake_mlflow):
    f = fake_mlflow()
    w, s, config = _prepare(f, _authored_records())
    run_phase("prepare", RUN_1, config, s)
    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    assert (row["scope"], row["scope_id"], row["scope_version"], row["benchmark_version"]) == (
        "finance_checks", None, None, None)
    assert {r["question_id"] for r in w.engine.table("questions").rows} == {"q13", "q01", "q02"}


def test_a_version_mixing_generated_and_authored_records_is_refused_before_anything_is_asked(fake_mlflow):
    f = fake_mlflow()
    generated = [dataset_record(item_from_row(_item(ITEMS[0])))]
    w, s, config = _prepare(f, _authored_records()[1:] + generated)
    with pytest.raises(PreflightError, match=r"^benchmark_items mixed_origin$"):
        run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["error"] == "prepare: benchmark_items mixed_origin"
    assert w.engine.table("questions").rows == []
