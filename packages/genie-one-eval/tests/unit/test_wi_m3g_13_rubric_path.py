"""The saved plan's rubric rules reach grading, through one path.

generate's store step copies the plan's ``rubric_items`` into ``GenerateSummary.rubric_items`` (benchmark 1.26); prepare
of a run over that generated benchmark version reads them from its generate run's summary into
``runs.config_json.rubric_items`` (uc 1.27), kept as recorded on a re-run; grade passes them to every answer's
rubric judges. Synthetic data only; the judge is a FakeGrader and no model is called.
"""

from __future__ import annotations

import json

import pytest

from genie_one_eval.errors import PreflightError

from genie_one_eval import pipeline
from genie_one_eval.contracts import scope as sc
from genie_one_eval.contracts.benchmark import GenerateSummary

from ._run_config import run_config
from genie_one_eval.pipeline import run_phase
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.rubric import rubric_check_id
from genie_one_eval.store.ddl import BENCHMARK_ITEMS, GENERATE_RUNS

from .test_wi_m1_08_job_phases import RUN_1, _start, _target, _workspace
from .test_wi_m1_review_r1 import RUN, _reference_recovers_after_ask
from .test_wi_m2_03_datasets_and_experiment import DATASET, FOLDER, fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m3g_10_entry import FakePhases, _main, _plan, _row, _store, mlf  # noqa: F401 (the fixture)
from .test_wi_m3g_11_benchmark_prepare import BENCH, ITEMS, _item, _run_row, _seed, _stored

RULES = ["must state the fiscal period", "names the quarter"]


class RulePhases(FakePhases):
    """The generate job's phases with the plan's rubric rules set (the rest of the plan as the default one)."""

    def __init__(self, store, rubric, **kw):
        plan, estimate = _plan()
        plan = sc.parse_plan({**plan.model_dump(mode="json"), "rubric_items": rubric})
        super().__init__(store, plan=(plan, estimate), **kw)


def _generated_summary(rubric) -> tuple[str, dict]:
    """Generate's store step with the plan's rules: its generate run's row, as it was written."""
    _, store = _store()
    assert _main(store, RulePhases(store, rubric)) == 0
    row = _row(store)
    return row["status"], json.loads(row["summary_json"])


def _generate_row(summary: dict | None, benchmark_version: int = 2, status: str = "succeeded") -> dict:
    """A generate_runs row as generate wrote it for the benchmark version of the scope (every column the DDL names)."""
    placeholder = {"INT": 0, "BOOLEAN": False, "TIMESTAMP": "2026-11-21T00:00:00+00:00"}
    row = {c.name: (None if c.nullable else placeholder.get(c.type, "x")) for c in GENERATE_RUNS.columns}
    row.update(generate_run_id="0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e", scope_id="demo-airline", scope_version=3,
               benchmark_version=benchmark_version, status=status,
               summary_json=None if summary is None else json.dumps(summary))
    return row


def _prepared(w, fake, summary, config=None, ref=BENCH):
    """A benchmark run over the generated version, with its generate run's row in place, prepared once."""
    _seed(fake, ref)
    config = config or run_config(question_set_ref=ref, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER)
    s = _start(w, config=config)
    _stored(w, s, [_item(i) for i in ITEMS])
    if summary is not None:
        s.store.insert_new(GENERATE_RUNS, [_generate_row(summary)])
    return s, config


def _config_row(w) -> dict:
    return json.loads(_run_row(w)["config_json"])


# --- generate writes them (benchmark 1.26) ---------------------------------------------------------------------------


def test_wi_m3g_13_generate_copies_the_plans_rubric_items_into_the_versions_summary(mlf):  # noqa: F811
    status, summary = _generated_summary(RULES)
    assert status == "succeeded"
    assert summary.get("rubric_items") == RULES
    assert GenerateSummary.model_validate(summary).rubric_items == RULES


def test_wi_m3g_13_a_plan_without_rubric_items_writes_a_summary_without_them(mlf):  # noqa: F811
    _, summary = _generated_summary([])
    assert "rubric_items" not in summary


# --- prepare reads them (uc 1.27) -------------------------------------------------------------------------------------


def test_wi_m3g_13_a_benchmark_run_records_its_generate_runs_rubric_items(fake_mlflow):  # noqa: F811
    f = fake_mlflow()
    w = _workspace()
    del w.fake_files.files[next(p for p in w.fake_files.files if p.endswith("demo.yaml"))]
    s, config = _prepared(w, f, {"rubric_items": RULES, "schema_version": 1, "status": "succeeded", "planned": 3,
                                 "qualified": 3, "excluded_by_reason": {}, "strength_split": {}, "holdout_count": 0,
                                 "retired_count": 0, "holdout_seed": 1, "holdout_share": 0.2})
    run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    assert _config_row(w).get("rubric_items") == RULES


def test_wi_m3g_13_a_curated_run_records_no_rubric_items(fake_mlflow):  # noqa: F811
    f = fake_mlflow()
    _seed(f, DATASET)
    w = _workspace()
    del w.fake_files.files[next(p for p in w.fake_files.files if p.endswith("demo.yaml"))]
    config = run_config(question_set_ref=DATASET, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER)
    s = _start(w, config=config)
    s.store.insert_new(BENCHMARK_ITEMS, [_item(i) for i in ITEMS])
    run_phase("prepare", RUN_1, config, s)
    assert "rubric_items" not in _config_row(w)


def test_wi_m3g_13_a_version_with_no_rubric_rules_records_none(fake_mlflow):  # noqa: F811
    f = fake_mlflow()
    w = _workspace()
    del w.fake_files.files[next(p for p in w.fake_files.files if p.endswith("demo.yaml"))]
    s, config = _prepared(w, f, {"schema_version": 1, "status": "succeeded", "planned": 3, "qualified": 3,
                                 "excluded_by_reason": {}, "strength_split": {}, "holdout_count": 0,
                                 "retired_count": 0, "holdout_seed": 1, "holdout_share": 0.2})
    run_phase("prepare", RUN_1, config, s)
    assert "rubric_items" not in _config_row(w)


def test_wi_m3g_13_a_rerun_keeps_the_rubric_items_as_recorded(fake_mlflow):  # noqa: F811
    f = fake_mlflow()
    w = _workspace()
    del w.fake_files.files[next(p for p in w.fake_files.files if p.endswith("demo.yaml"))]
    summary = {"schema_version": 1, "status": "succeeded", "planned": 3, "qualified": 3, "excluded_by_reason": {},
               "strength_split": {}, "holdout_count": 0, "retired_count": 0, "holdout_seed": 1,
               "holdout_share": 0.2, "rubric_items": RULES}
    s, config = _prepared(w, f, summary)
    run_phase("prepare", RUN_1, config, s)
    # The generate run's row now says other rules: a re-run keeps what was recorded, it doesn't read them again.
    s.store.merge(GENERATE_RUNS, [{**_generate_row(summary), "summary_json": json.dumps({**summary,
                                                                                          "rubric_items": ["x"]})}])
    run_phase("prepare", RUN_1, config, s)
    assert _config_row(w).get("rubric_items") == RULES


def test_wi_m3g_13_a_benchmark_version_whose_generate_run_cannot_be_read_stops_prepare(fake_mlflow):  # noqa: F811
    f = fake_mlflow()
    w = _workspace()
    del w.fake_files.files[next(p for p in w.fake_files.files if p.endswith("demo.yaml"))]
    s, config = _prepared(w, f, None)  # no generate run stored this version
    with pytest.raises(PreflightError, match="benchmark_items summary_unreadable"):  # uc 1.28: a named refusal
        run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] == "failed"
    assert _run_row(w)["error"] == "prepare: benchmark_items summary_unreadable"
    assert w.engine.table("questions").rows == []  # nothing asked


def test_wi_m3g_13_a_summary_that_doesnt_parse_is_summary_unreadable_too(fake_mlflow):  # noqa: F811
    f = fake_mlflow()
    w = _workspace()
    del w.fake_files.files[next(p for p in w.fake_files.files if p.endswith("demo.yaml"))]
    s, config = _prepared(w, f, {"status": "succeeded"})  # a summary that isn't a GenerateSummary
    with pytest.raises(PreflightError, match="benchmark_items summary_unreadable"):
        run_phase("prepare", RUN_1, config, s)
    assert w.engine.table("questions").rows == []


# --- grade uses them -----------------------------------------------------------------------------------------------


def test_wi_m3g_13_grade_hands_the_runs_rubric_items_to_every_answers_checks(monkeypatch):
    seen: list[dict] = []
    real = pipeline.SlotContext

    def capture(**kw):
        seen.append(kw)
        return real(**kw)

    s, cfg, _, _ = _reference_recovers_after_ask(1, lambda i: f"{i}.23")
    s.store.update_run(RUN, config_json=json.dumps({**json.loads(s.store.get_run(RUN)["config_json"]),
                                                    "rubric_items": RULES}, sort_keys=True))
    monkeypatch.setattr(pipeline, "SlotContext", capture)
    pipeline._grade(RUN, cfg, s)
    assert seen and all(kw.get("rubric_items") == tuple(RULES) for kw in seen)


def test_wi_m3g_13_grade_hands_no_rubric_items_when_the_run_records_none(monkeypatch):
    seen: list[dict] = []
    real = pipeline.SlotContext

    def capture(**kw):
        seen.append(kw)
        return real(**kw)

    s, cfg, _, _ = _reference_recovers_after_ask(1, lambda i: f"{i}.23")
    monkeypatch.setattr(pipeline, "SlotContext", capture)
    pipeline._grade(RUN, cfg, s)
    assert seen and all(kw.get("rubric_items", ()) == () for kw in seen)


# --- end to end: generate -> prepare -> grade, offline ---------------------------------------------------------------


def test_wi_m3g_13_two_rules_reach_two_judges_per_answer_in_no_measure(mlf, monkeypatch, fake_mlflow):  # noqa: F811
    from genie_one_eval.report.scorecard import CHECKS

    status, summary = _generated_summary(RULES)  # generate's own MLflow double (mlf) ends here
    assert status == "succeeded" and summary.get("rubric_items") == RULES
    monkeypatch.undo()
    f = fake_mlflow()  # the benchmark run's MLflow double, which prepare's experiment step reads
    w = _workspace()
    del w.fake_files.files[next(p for p in w.fake_files.files if p.endswith("demo.yaml"))]
    config = run_config(question_set_ref=BENCH, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER,
                        llm_endpoint="databricks-judge")
    s = _start(w, config=config)
    s.target = _target()
    _stored(w, s, [_item(i) for i in ITEMS])
    s.store.insert_new(GENERATE_RUNS, [_generate_row(summary)])
    _seed(f, BENCH)
    run_phase("prepare", RUN_1, config, s)
    assert _config_row(w).get("rubric_items") == RULES
    run_phase("ask", RUN_1, config, s)
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, "one sentence"))
    real = pipeline.SlotContext

    def with_grader(**kw):
        return real(**{**kw, "grader": grader})  # the grader seam: the judge is the fake, the wiring is the run's

    monkeypatch.setattr(pipeline, "SlotContext", with_grader)
    run_phase("grade", RUN_1, config, s)
    answers = [o for o in s.store.observations(RUN_1) if o.repeat >= 1]
    rubric = [r for r in s.store.scores(RUN_1) if r["check_id"].startswith("rubric:")]
    assert len(answers) > 0
    assert sum(1 for r in rubric if r["repeat"] >= 1) == 2 * len(answers)
    assert {r["check_id"] for r in rubric} == {rubric_check_id(rule) for rule in RULES}
    assert {r["outcome"] for r in rubric} <= {"pass", "fail"}  # JUDGE-1: each rule's verdict is its outcome
    judged = [c for c in grader.calls if c[1].get("rubric_item") in RULES]  # the grader is shared with the other AI checks
    assert len(judged) == 2 * len(answers)  # one judge per rule per answer, none shared
    assert {c[1]["rubric_item"] for c in judged} == set(RULES)
    assert CHECKS["rubric:<rubric_id>"] == ("ai", None, True)  # in no measure
