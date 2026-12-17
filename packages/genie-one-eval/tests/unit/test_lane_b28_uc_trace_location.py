"""Lane B28 (mlflow_conventions 1.42 experiment.trace_location, trace.id, trace.retire).

Unity Catalog trace storage is the default, in the install's own control schema, one table set (prefix g1e_trace):
every experiment the app or a job creates is created bound there; an existing one is used only when it is active and
bound there, else the next fresh name; a UC trace ID (trace:/<catalog>.<schema>.<prefix>/<hex>) is read whole, and a
UC trace is never deleted. Every MLflow call is a fake; synthetic names only, never a workspace's."""

from __future__ import annotations

import os
from types import SimpleNamespace

import mlflow
import pytest
from mlflow.entities.trace_location import UnityCatalog

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.tracing import experiment
from genie_one_eval.tracing import location as locations

HEX = "0123456789abcdef0123456789abcdef"
UC_ID = f"trace:/cat_a.schema_b.g1e_trace/{HEX}"
WAREHOUSE = conventions.TRACING_WAREHOUSE_SETTING
FOLDER = "/Users/app-sp/genie-one-eval"
HERE = UnityCatalog(catalog_name="cat_a", schema_name="schema_b", table_prefix="g1e_trace")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    experiment.reset_for_tests()
    monkeypatch.delenv(WAREHOUSE, raising=False)
    yield
    experiment.reset_for_tests()


@pytest.fixture
def databricks(monkeypatch):
    """A Databricks tracking URI, and the process told its control schema."""
    monkeypatch.setattr(mlflow, "get_tracking_uri", lambda: "databricks")
    experiment.bind_traces_to("cat_a", "schema_b", "wh-1")


def _found(experiment_id="1", stage="active", where=HERE):
    return SimpleNamespace(experiment_id=experiment_id, lifecycle_stage=stage, trace_location=where)


# --- the two trace-ID forms (trace.id) --------------------------------------------------------------------------

def test_b28_both_trace_id_forms_are_trace_ids_and_only_the_uc_one_has_a_location():
    assert locations.is_trace_id(f"tr-{HEX}") and locations.is_trace_id(UC_ID)
    assert not locations.is_trace_id("tr-1") and not locations.is_trace_id(f"trace:/{HEX}")
    assert locations.is_uc_trace_id(UC_ID) and not locations.is_uc_trace_id(f"tr-{HEX}")
    assert locations.location_of(UC_ID) == "cat_a.schema_b.g1e_trace"
    assert locations.location_of(f"tr-{HEX}") is None and locations.location_of(None) is None
    assert locations.location_of("trace:/") is None and locations.location_of("trace:/a/b/c") is None


def test_b28_the_location_is_the_control_schema_with_one_fixed_prefix():
    assert conventions.TRACE_TABLE_PREFIX == "g1e_trace"
    assert locations.full_prefix("cat_a", "schema_b") == "cat_a.schema_b.g1e_trace"
    assert locations.trace_tables("cat_a", "schema_b") == (
        "cat_a.schema_b.g1e_trace_otel_spans", "cat_a.schema_b.g1e_trace_otel_logs",
        "cat_a.schema_b.g1e_trace_otel_metrics", "cat_a.schema_b.g1e_trace_otel_annotations")


@pytest.mark.parametrize("catalog,schema", [(None, "s"), ("c", None), ("", "s"), ("c.d", "s"), ("c", "s`"),
                                            ("c", "s s")])
def test_b28_a_catalog_or_schema_that_isnt_a_plain_name_binds_nothing(monkeypatch, catalog, schema):
    monkeypatch.setattr(mlflow, "get_tracking_uri", lambda: "databricks")
    experiment.bind_traces_to(catalog, schema)
    assert experiment.unity_catalog() is None


def test_b28_the_installs_warehouse_is_mlflows_tracing_warehouse_unless_one_is_set(monkeypatch):
    experiment.bind_traces_to("cat_a", "schema_b", "wh-1")
    assert os.environ[WAREHOUSE] == "wh-1"
    monkeypatch.setenv(WAREHOUSE, "wh-deploy")
    experiment.bind_traces_to("cat_a", "schema_b", "wh-2")
    assert os.environ[WAREHOUSE] == "wh-deploy"


def test_b28_nothing_is_bound_off_databricks(monkeypatch):
    monkeypatch.setattr(mlflow, "get_tracking_uri", lambda: "sqlite:///x.db")
    experiment.bind_traces_to("cat_a", "schema_b")
    assert experiment.unity_catalog() is None


# --- ensure_experiment (experiment.trace_location) --------------------------------------------------------------

def test_b28_unbound_the_old_rule_holds(monkeypatch):
    created = []
    monkeypatch.setattr(mlflow, "get_experiment_by_name", lambda name: None)
    monkeypatch.setattr(mlflow, "create_experiment", lambda name, **kw: created.append((name, kw)) or "5")
    assert experiment.ensure_experiment(FOLDER, "demo") == "5"
    assert created == [(f"{FOLDER}/demo", {})]
    monkeypatch.setattr(mlflow, "get_experiment_by_name", lambda name: _found(stage="deleted", where=None))
    with pytest.raises(ValueError, match="isn't active"):
        experiment.ensure_experiment(FOLDER, "demo")


def test_b28_a_new_experiment_is_created_bound_to_the_control_schema(databricks, monkeypatch):
    created = []
    monkeypatch.setattr(mlflow, "get_experiment_by_name", lambda name: None)
    monkeypatch.setattr(mlflow, "create_experiment", lambda name, **kw: created.append((name, kw)) or "5")
    assert experiment.ensure_experiment(FOLDER, "demo") == "5"
    assert created == [(f"{FOLDER}/demo", {"trace_location": HERE})]


def test_b28_an_experiment_bound_there_is_used(databricks, monkeypatch):
    monkeypatch.setattr(mlflow, "get_experiment_by_name", lambda name: _found("8"))
    monkeypatch.setattr(mlflow, "create_experiment", lambda *a, **k: pytest.fail("nothing is created"))
    assert experiment.ensure_experiment(FOLDER, "demo") == "8"


def test_b28_a_deleted_unbound_or_elsewhere_bound_one_is_passed_over_for_a_fresh_name(databricks, monkeypatch):
    elsewhere = UnityCatalog(catalog_name="cat_a", schema_name="other", table_prefix="g1e_trace")
    existing = {f"{FOLDER}/demo": _found("1", where=None),             # made before this change: never bound now
                f"{FOLDER}/demo.2": _found("2", stage="deleted"),      # a failed binding's reserved name
                f"{FOLDER}/demo.3": _found("3", where=elsewhere)}
    created = []
    monkeypatch.setattr(mlflow, "get_experiment_by_name", existing.get)
    monkeypatch.setattr(mlflow, "create_experiment", lambda name, **kw: created.append((name, kw)) or "4")
    assert experiment.ensure_experiment(FOLDER, "demo") == "4"
    assert created == [(f"{FOLDER}/demo.4", {"trace_location": HERE})]


def test_b28_with_every_fresh_name_passed_over_it_raises(databricks, monkeypatch):
    monkeypatch.setattr(mlflow, "get_experiment_by_name", lambda name: _found(stage="deleted"))
    monkeypatch.setattr(mlflow, "create_experiment", lambda *a, **k: pytest.fail("nothing is created"))
    with pytest.raises(ValueError, match="no fresh experiment name"):
        experiment.ensure_experiment(FOLDER, "demo")
    assert len(experiment.fresh_names(f"{FOLDER}/demo")) == conventions.FRESH_NAMES == 6


def test_b28_bound_location_reads_the_experiments_binding(databricks, monkeypatch):
    found = {"1": _found("1"), "2": _found("2", where=None)}
    monkeypatch.setattr(mlflow, "get_experiment", found.get)
    assert experiment.bound_location("1") == "cat_a.schema_b.g1e_trace"
    assert experiment.bound_location("2") is None and experiment.bound_location("3") is None


def test_b28_the_apps_trace_destination_is_set_once_per_location(databricks, monkeypatch):
    set_ = []
    monkeypatch.setattr(mlflow, "set_experiment", lambda **kw: set_.append(kw))
    experiment.use_for_traces("5")
    experiment.use_for_traces("5")
    assert set_ == [{"experiment_id": "5", "trace_location": HERE}]


def test_b28_unbound_the_app_never_sets_a_destination(monkeypatch):
    monkeypatch.setattr(mlflow, "set_experiment", lambda **kw: pytest.fail("no set_experiment"))
    experiment.use_for_traces("5")


# --- the jobs tell the engine their own schema and warehouse ----------------------------------------------------

class _Told(Exception):
    pass


def _tell(monkeypatch):
    def told(*args):
        raise _Told(args)

    monkeypatch.setattr(experiment, "bind_traces_to", told)


def test_b28_each_evaluation_phase_binds_the_runs_control_schema(monkeypatch):
    from genie_one_eval.pipeline import run_phase

    _tell(monkeypatch)
    from ._run_config import run_config

    config = run_config(question_set_ref="/Volumes/main/genie_one_eval/question_sets/demo.yaml", catalog="main",
                        warehouse_id="wh-1", experiment_folder=FOLDER)
    with pytest.raises(_Told) as told:
        run_phase("prepare", "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", config, services=SimpleNamespace())
    assert told.value.args[0] == ("main", "genie_one_eval", "wh-1")


def test_b28_generate_binds_at_resolve_before_the_experiment(monkeypatch):
    from genie_one_eval.jobs import generate_entry

    _tell(monkeypatch)
    monkeypatch.setattr(experiment, "ensure_experiment", lambda *a: pytest.fail("bound first"))
    params = SimpleNamespace(experiment_folder=FOLDER, catalog="main", schema="genie_one_eval", warehouse_id="wh-1",
                             scope_id="s1")
    with pytest.raises(_Told) as told:
        generate_entry._phase_resolve(SimpleNamespace(params=params), phases=SimpleNamespace())
    assert told.value.args[0] == ("main", "genie_one_eval", "wh-1")


# --- replace_trace on a UC trace (trace.retire) -----------------------------------------------------------------

def _uc_case(monkeypatch, bound="cat_a.schema_b.g1e_trace"):
    from genie_one_eval.contracts.question_set import Question
    from genie_one_eval.tracing import build

    from .test_s004_wiring import _obs

    obs = _obs().model_copy(update={"trace_id": UC_ID, "trace_status": "ok"})
    tags = {conventions.RUN_ID: obs.run_id, conventions.QUESTION_ID: obs.question_id, conventions.REPEAT: "1"}
    current = SimpleNamespace(info=SimpleNamespace(trace_id=UC_ID, experiment_id=None, tags=tags))
    run = build.TraceRun(run_id=obs.run_id, scope="demo", set_kind="target", experiment_id="5", model_id=None)
    deleted = []
    monkeypatch.setattr(mlflow.MlflowClient, "delete_traces", lambda self, *a, **k: deleted.append(k) or 1)
    # replace_trace builds through record_trace_outcome -> build_trace (G13 part 1), so the stand-in is the build itself,
    # not record_trace: the build's read-back is the MLflow call a fake must not leave to run unmocked.
    monkeypatch.setattr(build, "build_trace", lambda o, q, r: f"trace:/cat_a.schema_b.g1e_trace/{'f' * 32}")
    if isinstance(bound, Exception):
        def unread(_):
            raise bound
        monkeypatch.setattr(experiment, "bound_location", unread)
    else:
        monkeypatch.setattr(experiment, "bound_location", lambda _: bound)
    question = Question(id="q13", question="Highest load factor route?", persona="default")
    return build, obs, question, run, current, deleted


def test_b28_a_uc_trace_in_the_runs_location_is_replaced_and_never_deleted(monkeypatch):
    build, obs, question, run, current, deleted = _uc_case(monkeypatch)
    new, error = build.replace_trace(obs, question, run, current)
    assert error is None and new.trace_id.endswith("f" * 32) and deleted == []


@pytest.mark.parametrize("bound,reason", [(None, "experiment"), ("cat_a.other.g1e_trace", "experiment"),
                                          (RuntimeError("unreadable"), "unreadable")])
def test_b28_a_uc_trace_elsewhere_is_refused_before_anything_is_built(monkeypatch, bound, reason):
    build, obs, question, run, current, deleted = _uc_case(monkeypatch, bound)
    monkeypatch.setattr(build, "build_trace", lambda *a: pytest.fail("nothing is built"))
    with pytest.raises(build.TraceOwnerError) as refused:
        build.replace_trace(obs, question, run, current)
    assert str(refused.value) == reason and deleted == []


# --- searches stay on tags unique to the run or item (search) ---------------------------------------------------

def test_b28_both_trace_searches_filter_on_a_run_or_item_tag():
    from genie_one_eval.tracing import build, generate

    from .test_s004_wiring import _obs

    assert f"tag.`{conventions.RUN_ID}` = '" in build._identity_filter(_obs())
    assert f"tag.`{conventions.ITEM_ID}` = 'item-1'" in generate.building_trace_filter("item-1")
