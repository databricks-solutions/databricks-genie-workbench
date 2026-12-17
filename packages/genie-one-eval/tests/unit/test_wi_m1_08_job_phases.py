"""Job phases prepare -> ask -> grade -> publish."""

import json
import re
from pathlib import Path

import pytest
import yaml

from .contract_yaml import load_yaml

import genie_one_eval
from genie_one_eval import run_eval
from genie_one_eval.jobs.entry import run_task
from genie_one_eval.jobs.params import JobParamsError, parse_job_params
from genie_one_eval.pipeline import run_phase, services_from_workspace
from genie_one_eval.store.guard import OutsideSchemaError, SchemaGuard
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.sql import SqlResult
from genie_one_eval.targets.fake import FakeGenieOneTarget

from .fake_workspace import FakeWorkspaceClient
from .helpers import JOB_PARAMS_AHEAD, ahead_of, load_fixture

QS_PATH = "/Volumes/main/genie_one_eval/question_sets/demo.yaml"
JOB_PARAMS = Path(__file__).resolve().parents[4] / "contracts" / "package" / "job_params.yaml"
JOBS_DIR = Path(genie_one_eval.__file__).resolve().parent / "jobs"
Q13_SQL = "SELECT origin, destination, load_factor_pct, departures, passengers, seats FROM demo_catalog.demo_commercial_gold.t100_segment"
Q01_SQL = "SELECT COUNT(*) FROM samples.nyctaxi.trips"
ROGUE_SQL = "DELETE FROM main.finance.revenue"
RUN_1 = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"  # run IDs are UUIDs (the router's RunId)
RUN_2 = "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e"


def _question_set(**overrides):
    q13, q01, q02 = (load_fixture(n) for n in ("q13", "q01", "q02"))
    doc = {
        "schema_version": 1,
        "scope": "demo-airline",
        "kind": "target",
        "questions": [
            {"id": "q13", "question": q13["question"], "reference_sql": Q13_SQL,
             "expected_sources": [{"kind": "table_or_metric_view", "ref": "demo_catalog.demo_commercial_gold.t100_segment"}]},
            {"id": "q01", "question": q01["question"], "reference_sql": Q01_SQL},
            {"id": "q02", "question": q02["question"], "reference_sql": ROGUE_SQL},
        ],
    }
    doc.update(overrides)
    return yaml.safe_dump(doc).encode()


def _q13_reference():
    (res,) = [e["response"]["result"]["structuredContent"] for e in load_fixture("q13")["exchanges"]
              if (e.get("params") or {}).get("name") == "genie_get_query_result"][:1]
    return SqlResult(columns=res["columns"], rows=list(reversed(res["rows"])))


def _workspace():
    w = FakeWorkspaceClient()
    w.fake_files.files[QS_PATH] = _question_set()
    w.engine.register_query(Q13_SQL, _q13_reference())
    w.engine.register_query(Q01_SQL, SqlResult(columns=[{"name": "c", "type_text": "BIGINT"}], rows=[["-1"]]))
    return w


def _target(**kw):
    fixtures = {load_fixture(n)["question"]: load_fixture(n) for n in ("q13", "q01", "q02")}
    return FakeGenieOneTarget(fixtures, **kw)


def _config(**kw):
    # ADR-118 C1b: the shared builder gives one chosen asking group (no production default; see _run_config.py)
    from ._run_config import run_config

    return run_config(question_set_ref=QS_PATH, catalog="main", warehouse_id="wh-1", **kw)


def _start(w, run_id=RUN_1, config=None):
    """What the router does before run_now: create the tables and the queued run row."""
    config = config or _config()
    s = services_from_workspace(w, config, target=_target())
    s.store.ensure_tables()
    # the app's start writes the run's config, asking groups included: the job's phases read them from it
    # as run_eval starts a run: the kind and the chosen group's ID and name (group_ask.start_fields)
    from genie_one_eval.group_ask import start_fields

    fields = start_fields(config)
    recorded = {**json.loads(config.to_json()), **{k: v for k, v in fields.items() if k != "eval_identity"}}
    s.store.create_run(run_id=run_id, question_set_ref=config.question_set_ref, triggered_by="admin",
                       eval_identity=fields["eval_identity"], repeats=config.repeats,
                       config_json=json.dumps(recorded, sort_keys=True))
    return s


def _runs(w):
    return w.engine.table("runs").rows


def _m1_scores(w):
    return [r for r in w.engine.table("scores").rows if r["check_id"] in ("rows_match", "citation_match")]


# --- AC-WI-M1-08.1 -----------------------------------------------------------


def test_wi_m1_08_four_phases_reach_succeeded_with_observations_and_exact_scores():
    w = _workspace()
    run_id = run_eval(_config(), workspace_client=w, target=_target(), run_id=RUN_1, triggered_by="admin")
    (run,) = _runs(w)
    assert (run_id, run["status"], run["phase"], run["error"]) == (RUN_1, "succeeded", "publish", None)
    assert run["scope"] == "demo-airline" and len(run["question_set_version"]) == 64
    assert run["finished_at"] is not None and json.loads(run["config_json"])["schema_version"] == 1

    obs = w.engine.table("observations").rows
    assert sorted((o["question_id"], o["repeat"]) for o in obs) == [(q, r) for q in ("q01", "q02", "q13") for r in ("1", "2")]
    assert all(o["status"] == "completed" for o in obs)

    # The checks; the step slots' not_built rows are test_wi_m2_28_slots.py's.
    scores = {(s["question_id"], s["repeat"], s["check_id"]): s for s in _m1_scores(w)}
    assert len(scores) == 3 * 3 * 2  # repeats 1, 2 and the combined 0, two checks each
    assert scores[("q13", "0", "rows_match")]["outcome"] == "pass"  # rows match in another order
    assert scores[("q13", "0", "citation_match")]["outcome"] == "pass"
    assert scores[("q01", "0", "rows_match")]["outcome"] == "fail"
    assert scores[("q02", "0", "rows_match")]["outcome"] == "not_evaluable"
    assert all(s["grader_kind"] == "exact" for s in scores.values())
    raws = [p for p in w.fake_files.writes if p.startswith(f"/Volumes/main/genie_one_eval/raw/{RUN_1}/")
            and p.endswith(".json")]
    assert len(raws) == 6  # one raw payload per question per repeat
    assert f"/Volumes/main/genie_one_eval/raw/{RUN_1}/report.md" in w.fake_files.writes  # publish's report
    assert w.statement_execution.warehouse_ids == {"wh-1"}


def test_wi_m1_08_each_job_task_runs_its_phase_from_job_parameters():
    w = _workspace()
    _start(w)
    params = {"run_id": RUN_1, "catalog": "main", "schema": "genie_one_eval", "question_set_ref": QS_PATH,
              "repeats": "1", "concurrency": "2", "warehouse_id": "wh-1"}
    target = _target()
    for phase in ("prepare", "ask", "grade", "publish"):
        assert run_task(phase, params, workspace_client=w, target=target) == RUN_1
        assert _runs(w)[0]["phase"] == phase
    assert _runs(w)[0]["status"] == "succeeded"
    assert len(w.engine.table("observations").rows) == 3


# --- AC-WI-M1-08.2 -----------------------------------------------------------


def test_wi_m1_08_ask_rerun_after_a_failure_does_not_ask_completed_observations_again():
    w = _workspace()
    config = _config(concurrency=1)
    s = _start(w, config=config)
    run_phase("prepare", RUN_1, config, s)
    s.target = _target(crash_ids={"q13"}, timeout_ids={"q01"})
    run_phase("ask", RUN_1, config, s)  # A question that can't be asked is its own error; the others go on
    stored = {(r["question_id"], r["repeat"]): r["status"] for r in w.engine.table("observations").rows}
    # With no previous run every repeat is asked alone, first repeats in id order: q01 timed out and
    # q13 crashed, each recorded as an error; q02 completed in both repeats.
    assert stored == {("q01", "1"): "error", ("q02", "1"): "completed", ("q13", "1"): "error",
                      ("q01", "2"): "error", ("q02", "2"): "completed", ("q13", "2"): "error"}

    s.target = rerun = _target()
    run_phase("ask", RUN_1, config, s)
    # The errored repeats are asked again; the completed q02 repeats are not.
    assert rerun.calls == [("q01", 1), ("q13", 1), ("q01", 2), ("q13", 2)]
    stored = {(r["question_id"], r["repeat"]): r["status"] for r in w.engine.table("observations").rows}
    assert set(stored.values()) == {"completed"} and len(stored) == 6

    # A further re-run asks nothing at all.
    s.target = again = _target()
    run_phase("ask", RUN_1, config, s)
    assert again.calls == []


def test_wi_m1_08_grade_and_prepare_rerun_upsert_instead_of_duplicating():
    w = _workspace()
    s = _start(w)
    for phase in ("prepare", "ask", "grade", "prepare", "grade", "publish"):
        run_phase(phase, RUN_1, _config(), s)
    assert len(w.engine.table("questions").rows) == 3
    assert len(_m1_scores(w)) == 18
    assert len({(r["question_id"], r["repeat"], r["check_id"]) for r in w.engine.table("scores").rows}) == len(
        w.engine.table("scores").rows
    )  # the slot rows upsert too
    assert _runs(w)[0]["status"] == "succeeded"


# --- AC-WI-M1-08.3 -----------------------------------------------------------


def test_wi_m1_08_a_phase_failure_marks_the_run_failed_with_the_error_and_re_raises():
    w = _workspace()
    s = _start(w)
    del w.fake_files.files[QS_PATH]
    with pytest.raises(FileNotFoundError):
        run_phase("prepare", RUN_1, _config(), s)
    (run,) = _runs(w)
    assert run["status"] == "failed" and run["phase"] == "prepare"
    assert run["error"] == "prepare: FileNotFoundError"  # the class, never the path (D-RUNERR)
    assert run["finished_at"] is not None


def test_wi_m1_08_an_invalid_question_set_and_a_target_crash_are_recorded_too():
    w = _workspace()
    w.fake_files.files[QS_PATH] = _question_set(kind="benchmark")
    s = _start(w)
    with pytest.raises(ValueError):
        run_phase("prepare", RUN_1, _config(), s)
    assert _runs(w)[0]["error"] == "prepare: QuestionSetError"

    w.fake_files.files[QS_PATH] = _question_set()
    run_phase("prepare", RUN_1, _config(), s)
    assert (_runs(w)[0]["status"], _runs(w)[0]["error"]) == ("running", None)  # the re-run clears the old error
    s.target = _target(crash_ids={"q02"})
    run_phase("ask", RUN_1, _config(), s)  # ADR-118 (per-question failure): the crash is q02's error; the step completes
    assert _runs(w)[0]["error"] is None
    assert {r["status"] for r in w.engine.table("observations").rows if r["question_id"] == "q02"} == {"error"}


def test_wi_m1_08_errored_repeats_make_the_run_partial_or_failed():
    w = _workspace()
    run_eval(_config(), workspace_client=w, target=_target(timeout_ids={"q01"}), run_id=RUN_1)
    assert _runs(w)[0]["status"] == "partial"
    w2 = _workspace()
    run_eval(_config(), workspace_client=w2, target=_target(timeout_ids={"q01", "q02", "q13"}), run_id=RUN_2)
    run = _runs(w2)[0]
    assert run["status"] == "failed" and run["error"] == "ask: all 6 repeats errored"


# --- AC-WI-M1-08.4 -----------------------------------------------------------

_SCHEMA = "`main`.`genie_one_eval`"
_OURS = re.compile(r"^(CREATE SCHEMA IF NOT EXISTS|CREATE VOLUME IF NOT EXISTS|CREATE TABLE IF NOT EXISTS|ALTER TABLE|MERGE INTO|UPDATE|DESCRIBE TABLE|SELECT \* FROM"
                   # lane TS1 (uc 1.74): the job reads the trace table setting, the newest app_settings row, read only
                   r"|SELECT setting_key, value, reads, source, set_by, set_at FROM) (\S+)")


_SYSTEM_READ = re.compile(
    r"^SELECT [^;]* FROM system\.(access\.audit|ai_gateway\.usage|query\.history) WHERE [^;]*$"
    # publish's cost report (report/cost.py): the usage read priced by list_prices, read only, as the app
    r"|^SELECT [^;]* FROM system\.billing\.usage u LEFT JOIN system\.billing\.list_prices p [^;]*$"
    # Grade's certification tags for source_certified and deprecated_cited, one read per run (TableTagReader),
    # filtered to the cited assets: one (catalog, schema, table) per OR-ed group, each name a named parameter.
    r"|^SELECT catalog_name, schema_name, table_name, tag_name, tag_value FROM system\.information_schema\.table_tags"
    r" WHERE \(lower\(catalog_name\) = :c\d+ AND lower\(schema_name\) = :s\d+ AND lower\(table_name\) = :t\d+\)"
    r"( OR \(lower\(catalog_name\) = :c\d+ AND lower\(schema_name\) = :s\d+ AND lower\(table_name\) = :t\d+\))*$")


def test_wi_m1_08_every_write_targets_the_engine_schema_or_its_volume():
    w = _workspace()
    run_eval(_config(), workspace_client=w, target=_target(), run_id=RUN_1)
    # Each reference query, and prepare's EXPLAIN of it (the reference-data preflight).
    references = {Q13_SQL, Q01_SQL} | {f"EXPLAIN {s}" for s in (Q13_SQL, Q01_SQL)}
    seen_references = set()
    for sql, _ in w.engine.statements:
        m = _OURS.match(sql)
        if m:
            assert m.group(2) == _SCHEMA or m.group(2).startswith(_SCHEMA + "."), sql
            if m.group(1) == "ALTER TABLE":
                assert " ADD COLUMNS (" in sql
        elif _SYSTEM_READ.match(sql):
            pass  # grade's system-table joins: one SELECT, no write
        else:
            assert sql in references, f"unexpected statement: {sql}"
            seen_references.add(sql)
    assert seen_references == references
    assert all(ROGUE_SQL not in sql for sql, _ in w.engine.statements)  # never run, scored not evaluable
    assert w.fake_files.writes and all(p.startswith("/Volumes/main/genie_one_eval/") for p in w.fake_files.writes)
    q02 = [s for s in w.engine.table("scores").rows if s["question_id"] == "q02" and s["check_id"] == "rows_match"]
    # q02 cites an agent whose hand-off this workspace can't read (no Genie API), but its reference is the rogue
    # write, refused: the reference is decided first (diagnosis 1.8).
    assert {s["reason"] for s in q02} == {"reference_failed"}


@pytest.mark.parametrize(
    "sql",
    [
        "MERGE INTO `main`.`finance`.`revenue` AS t USING (SELECT 1) AS s ON 1=1 WHEN MATCHED THEN DELETE",
        "CREATE TABLE IF NOT EXISTS `main`.`other`.`x` (`a` STRING) USING DELTA COMMENT ''",
        "UPDATE `main`.`genie_one_eval_backup`.`runs` SET `status` = :status WHERE `run_id` = :run_id",
        "ALTER TABLE `main`.`genie_one_eval`.`runs` DROP COLUMN `error`",
        "DROP TABLE `main`.`genie_one_eval`.`runs`",
        "INSERT INTO main.finance.revenue VALUES (1)",
        "GRANT SELECT ON TABLE main.finance.revenue TO `someone`",
        "COMMENT ON TABLE main.finance.revenue IS 'changed'",
    ],
)
def test_wi_m1_08_the_schema_guard_refuses_statements_on_other_objects(sql):
    engine = FakeSqlEngine()
    with pytest.raises(OutsideSchemaError):
        SchemaGuard(engine, "main", "genie_one_eval").execute(sql)
    assert engine.statements == []  # refused before it reached the warehouse


# --- job parameters (package/job_params.yaml@1) --------------------------------


@pytest.mark.skipif(not JOB_PARAMS.is_file(), reason="contract files are not in this checkout")
def test_wi_m1_08_job_params_contract_example_parses_and_tasks_have_notebooks():
    contract = load_yaml(JOB_PARAMS)
    run_id, config = parse_job_params(contract["examples"][0])
    assert run_id == contract["examples"][0]["run_id"]
    assert (config.repeats, config.concurrency) == (2, 4)
    assert contract["tasks"] == ["prepare", "ask", "grade", "publish"]
    for task in contract["tasks"]:
        assert (JOBS_DIR / f"run_{task}.py").read_text().startswith("# Databricks notebook source")
    # 1.1: `required` is still the set; the keys are optional. Every declared key is known.
    from genie_one_eval.jobs.params import OPTIONAL, REQUIRED

    assert contract["schema"]["required"] == list(REQUIRED)
    ahead = ahead_of(contract, JOB_PARAMS_AHEAD)  # clear_history, while the file in force is before 1.3
    assert set(contract["schema"]["properties"]) == (set(REQUIRED) | set(OPTIONAL)) - ahead
    m2_volume, m2_dataset = contract["examples"][1:]
    _, config = parse_job_params(m2_volume)
    assert config.kind == "app"  # 1.6: no identity is a parameter, and a run with no asking groups is the app's kind
    assert (config.llm_endpoint, config.experiment_folder) == (m2_volume["llm_endpoint"], m2_volume["experiment_folder"])
    # A dataset question_set_ref parses, and needs an experiment folder.
    _, config = parse_job_params(m2_dataset)
    assert config.uses_dataset and config.question_set_ref == m2_dataset["question_set_ref"]
    with pytest.raises(JobParamsError, match="^question_set_ref: a dataset needs experiment_folder"):
        parse_job_params({**m2_dataset, "experiment_folder": ""})


@pytest.mark.skipif(not JOB_PARAMS.is_file(), reason="contract files are not in this checkout")
def test_wi_m1_08_job_params_keys_and_defaults_match_the_contract():
    from genie_one_eval.jobs.params import DEFAULTS, REQUIRED

    contract = load_yaml(JOB_PARAMS)
    schema = contract["schema"]
    assert list(REQUIRED) == schema["required"]
    ahead = ahead_of(contract, JOB_PARAMS_AHEAD)
    assert {k: v for k, v in DEFAULTS.items() if k not in ahead} == {
        k: str(p["default"]) for k, p in schema["properties"].items() if "default" in p}


# The version as the file on disk says, read here, not through helpers (the switch being checked).
JOB_PARAMS_ON_DISK = tuple(int(p) for p in str(load_yaml(JOB_PARAMS)["version"]).split("."))


@pytest.mark.xfail(JOB_PARAMS_ON_DISK < (1, 3), strict=True, reason="job_params 1.3 isn't the contract in force yet")
def test_wi_m1_08_the_contract_in_force_declares_clear_history():
    """Proves this file's loader read 1.3 when it is in force: fails on 1.2, passes on 1.3."""
    prop = load_yaml(JOB_PARAMS)["schema"]["properties"]["clear_history"]
    assert (prop["default"], prop["enum"]) == ("true", ["true", "false"])


@pytest.mark.parametrize(
    "change, message",
    [
        ({"persona": "x"}, "persona: unknown job parameter"),
        ({"run_id": None}, "run_id: required"),
        ({"repeats": "0"}, "repeats: must be a positive integer"),
        ({"concurrency": "four"}, "concurrency: must be a positive integer"),
        # job_params 1.6: the identity keys are retired; a router that sends one is refused by name
        ({"eval_identity": "persona-a"}, "eval_identity: unknown job parameter"),
        ({"eval_identity": "eval_sp"}, "eval_identity: unknown job parameter"),
        ({"eval_secret_scope": "g1e"}, "eval_secret_scope: unknown job parameter"),
        ({"experiment_folder": "/Shared/g1e"}, "experiment_folder: must be a workspace folder outside /Shared"),
    ],
)
def test_wi_m1_08_job_params_are_validated(change, message):
    params = {"run_id": "r", "catalog": "main", "question_set_ref": QS_PATH, "warehouse_id": "wh"}
    params.update(change)
    params = {k: v for k, v in params.items() if v is not None}
    with pytest.raises(JobParamsError) as e:
        parse_job_params(params)
    assert str(e.value) == message
