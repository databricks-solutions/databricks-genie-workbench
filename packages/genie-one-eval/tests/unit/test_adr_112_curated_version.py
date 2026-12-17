"""ADR-112 phase 2b: a person's correction of a generated item, through the store's own carry path.

A draft on a generated benchmark's newest version N saves the curated version N+1 (package/benchmark.yaml
curated_version): every live item keeps its ID, route, holdout and review, and an edited one carries the correction.
The correction rides on the item, so the next generate, which carries every live item, keeps it, and a fresh rebuild of
the item never replaces it. The rig is WI-M3G-09's (the fake SQL engine and the fake MLflow)."""

from datetime import UTC, datetime

from genie_one_eval.contracts.benchmark import Correction
from genie_one_eval.generate import store as gs
from genie_one_eval.store import Store

from .test_wi_m2_03_datasets_and_experiment import fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m3g_09_store import CAT, EXP, SCH, SCOPE, _carried_duplicate, _item, _refused, _rows, _store, engine, mlf  # noqa: F401

FIXED = Correction(expected_answer="Net revenue rose 4 percent in the EMEA region.", expected_facts=["rose 4 percent"],
                   expected_sources=[{"kind": "table_or_metric_view", "ref": "main.finance.revenue"}],
                   corrected_by="owner@example.com", corrected_at=datetime(2026, 12, 4, tzinfo=UTC))
ONE, TWO, THREE = (f"g-{n:016x}" for n in (1, 2, 3))


def _curate(engine, version, corrections):
    return gs.store_curated_version(Store(engine, CAT, SCH), catalog=CAT, schema=SCH, experiment_id=EXP,
                                    scope_id=SCOPE, version=version, corrections=corrections)


def test_a_curated_version_carries_every_live_item_and_the_correction(engine, mlf):
    v1 = _store(engine, mlf, fresh=[_item(1), _item(2), _item(3, state="excluded")], target=5)
    held = {i.item_id: i.holdout for i in v1.items}
    out = _curate(engine, 2, {ONE: FIXED})
    by_id = {i.item_id: i for i in out.items}
    assert sorted(by_id) == [ONE, TWO]  # the excluded item isn't carried, as in any later version
    assert by_id[ONE].correction == FIXED and by_id[TWO].correction is None
    assert {i: by_id[i].holdout for i in by_id} == {i: held[i] for i in by_id}  # the slice doesn't move
    assert all(i.benchmark_version == 2 for i in out.items)
    record = {r["inputs"]["question_id"]: r for r in mlf.datasets[out.dataset_name].rows}[ONE]
    assert record["expectations"]["expected_response"] == FIXED.expected_answer
    assert record["expectations"]["expected_facts"] == ["rose 4 percent"]
    assert record["expectations"]["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.finance.revenue"}]
    assert "expected_response" not in {r["inputs"]["question_id"]: r for r in mlf.datasets[out.dataset_name].rows}[TWO][
        "expectations"]  # an uncorrected record is generate's, unchanged


def test_the_next_generate_keeps_the_correction_over_a_fresh_rebuild(engine, mlf):
    _store(engine, mlf, fresh=[_item(1), _item(2)], target=5)
    _curate(engine, 2, {ONE: FIXED})
    v3 = _store(engine, mlf, version=3, fresh=[_carried_duplicate(1), _item(4)], target=5)
    assert {i.item_id: i for i in v3.items}[ONE].correction == FIXED
    row = {r["item_id"]: r for r in _rows(engine) if str(r["benchmark_version"]) == "3"}[ONE]
    assert row["correction_json"]


def test_a_run_of_a_curated_version_reads_the_rubric_of_the_generate_run_before_it(fake_mlflow):
    """benchmark.yaml §11 rubric: a curated version has no generate run of its own, so prepare reads the newest earlier
    one's rubric instead of refusing summary_unreadable."""
    from genie_one_eval.datasets.mlflow_uc import benchmark_ref
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _workspace
    from .test_wi_m3g_11_benchmark_prepare import ITEMS, _item as item_row, _run, _run_row, _seed

    curated = benchmark_ref("main", "genie_one_eval", "demo-airline", 3)
    rows = [item_row(i, benchmark_version=3) for i in ITEMS]
    _seed(fake_mlflow(), curated, rows)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, curated, rows)  # stores the generate run of version 2 only
    run_phase("prepare", RUN_1, config, s)
    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    assert row["benchmark_version"] == 3


def test_a_curated_version_on_a_stale_base_or_an_unknown_item_writes_nothing(engine, mlf):
    _store(engine, mlf, fresh=[_item(1), _item(2)], target=5)
    _curate(engine, 2, {ONE: FIXED})
    before = len(_rows(engine))
    assert _refused(_curate, engine, 2, {TWO: FIXED})  # version 2 exists: written once
    assert _refused(_curate, engine, 4, {TWO: FIXED})  # out of order
    assert _refused(_curate, engine, 3, {THREE: FIXED})  # not a live item of version 2
    assert len(_rows(engine)) == before


def test_q26c_a_correction_names_the_draft_save_that_wrote_it_and_an_older_one_names_none(engine, mlf):
    """lane Q26c (curated_version.identity): the row keeps the draft and revision; a correction without them is
    written without the keys, so a row written before them reads back the same."""
    import json

    _store(engine, mlf, fresh=[_item(1), _item(2)], target=5)
    saved = FIXED.model_copy(update={"draft_id": "d" * 32, "draft_revision": 3})
    out = _curate(engine, 2, {ONE: saved, TWO: FIXED})
    rows = {r["item_id"]: json.loads(r["correction_json"]) for r in _rows(engine)
            if str(r["benchmark_version"]) == "2" and r["correction_json"]}
    assert (rows[ONE]["draft_id"], rows[ONE]["draft_revision"]) == ("d" * 32, 3)
    assert "draft_id" not in rows[TWO] and "draft_revision" not in rows[TWO]
    assert {i.item_id: i for i in out.items}[ONE].correction == saved
    record = {r["inputs"]["question_id"]: r for r in mlf.datasets[out.dataset_name].rows}[ONE]
    assert "draft_id" not in json.dumps(record)  # the dataset record never carries it
