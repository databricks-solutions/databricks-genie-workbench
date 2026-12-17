"""MLflow evaluation datasets and one experiment per scope.

MLflow is a fake patched onto the real module attributes the engine calls, so no test reaches
a tracking server. Synthetic data only.
"""

import hashlib
import json
from contextlib import contextmanager
from types import SimpleNamespace

import mlflow
import mlflow.genai
import mlflow.genai.datasets
import pytest
import yaml
from mlflow.tracking import fluent

from genie_one_eval.contracts.question_set import load_question_set
from genie_one_eval.contracts.run import imported_key
from ._run_config import run_config
from genie_one_eval.datasets.mlflow_uc import DEFAULT_OWNER, import_question_set, pin_version, read_pinned, records
from genie_one_eval.pipeline import PreflightError, run_phase
from genie_one_eval.tracing import experiment

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _question_set, _start, _workspace

FOLDER = "/Users/6f1d2c3b-4a5e-4f60-8b7a-9c0d1e2f3a4b/genie-one-eval"
DATASET = "main.genie_one_eval.dataset_demo_airline"  # the plain name: a dataset set's only (question_set 1.3)
# The demo YAML's version and its dataset, the only name a YAML import writes.
VERSION = hashlib.sha256(_question_set()).hexdigest()
YAML_DATASET = f"{DATASET}__v{VERSION[:8]}"


class FakeDataset:
    """A dataset's records, keyed by question_id. ``merges`` counts writes; a store's ``fail`` set
    can plant a failure at ``merge_records`` or ``to_df``."""

    def __init__(self, name, n, owner=None):
        self.name, self.dataset_id, self.rows, self.reads, self.merges = name, f"d-{n}", [], 0, 0
        self.owner = owner

    @property
    def digest(self):
        return hashlib.sha256(json.dumps(self.rows, sort_keys=True).encode()).hexdigest()[:16]

    def merge_records(self, records):
        if self.owner is not None:
            self.owner._call("merge_records")
        self.merges += 1
        by_id = {r["inputs"]["question_id"]: r for r in self.rows}
        by_id.update({r["inputs"]["question_id"]: r for r in records})
        self.rows = list(by_id.values())
        return self

    def to_df(self):
        if self.owner is not None:
            self.owner._call("to_df")
        self.reads += 1
        mode = self.owner.readback if self.owner is not None else "as_written"
        return [_read_back(r, mode) for r in self.rows]


# How a dataset's records come back from the read.
# "as_written": the values as merged, the fake's default for the suites that aren't about the read (MLflow's own
# OSS store keeps JSON nulls and empty lists, mlflow/store/tracking/dbmodels/models.py MutableJSON).
# "uc_observed": the read on Databricks Unity Catalog, observed on dev on 2026-12-04 (read-only, one draft's record):
# an empty expected_facts list is dropped (MLflow's reserved expectation key); every other expectation comes back as
# written, nulls and empty lists included. The observation covered the expectations; inputs and tags are kept as written.
READBACKS = ("as_written", "uc_observed")


def _read_back(row, mode):
    if mode == "as_written":
        return dict(row)
    expectations = {k: v for k, v in row["expectations"].items() if not (k == "expected_facts" and v == [])}
    return {"inputs": dict(row["inputs"]), "expectations": expectations, "tags": dict(row["tags"])}


class FakeMlflow:
    """``activate`` stands in for tracing/experiment.py's (grade's own set_experiment stays MLflow's).
    ``resolving``: every call but the experiment's own lookup, creation and activation first resolves the active
    experiment, as MLflow 3.11.1's do (load_prompt's link, create_dataset, a judge's usage record): with none set,
    that asks the default experiment provider (test_wi_m2_03_no_default_experiment.py)."""

    _EXPERIMENT_CALLS = frozenset({"get_experiment_by_name", "create_experiment", "activate"})

    def __init__(self, fail=(), resolving=False, readback="as_written"):
        assert readback in READBACKS
        self.readback = readback
        self.experiments, self.datasets, self.runs, self.calls, self.fail = {}, {}, [], [], set(fail)
        self.models = []
        self.stages: dict[str, str] = {}  # experiment name -> lifecycle_stage, "active" when absent
        self._active = None
        self.resolving = resolving

    def _call(self, name):
        self.calls.append(name)
        if self.resolving and name not in self._EXPERIMENT_CALLS:
            fluent._get_experiment_id()
        if name in self.fail:
            raise RuntimeError(f"{name} failed: 503 from https://workspace.example.com/api/2.0/mlflow")

    def activate(self, experiment_id):
        self._call("activate")
        if experiment_id not in self.experiments.values():
            raise RuntimeError(f"Experiment with ID '{experiment_id}' does not exist.")
        fluent._active_experiment_id = experiment_id  # conftest's _no_active_experiment_carried_over undoes it

    def get_experiment_by_name(self, name):
        self._call("get_experiment_by_name")
        eid = self.experiments.get(name)
        return SimpleNamespace(experiment_id=eid, lifecycle_stage=self.stages.get(name, "active")) if eid else None

    def create_experiment(self, name):
        self._call("create_experiment")
        self.experiments[name] = str(100 + len(self.experiments))
        return self.experiments[name]

    def get_dataset(self, name=None, dataset_id=None):
        self._call("get_dataset")
        if name not in self.datasets:  # MLflow's own not-found, as its store raises it
            from mlflow.exceptions import MlflowException
            from mlflow.protos.databricks_pb2 import RESOURCE_DOES_NOT_EXIST

            raise MlflowException(f"dataset {name} not found", error_code=RESOURCE_DOES_NOT_EXIST)
        return self.datasets[name]

    def create_dataset(self, name=None, experiment_id=None, tags=None):
        self._call("create_dataset")
        assert tags is None  # no dataset-level tags on Databricks
        self.datasets[name] = FakeDataset(name, len(self.datasets) + 1, owner=self)
        self.datasets[name].experiment_ids = [experiment_id]
        return self.datasets[name]

    def add_dataset_to_experiments(self, dataset_id, experiment_ids):
        self._call("add_dataset_to_experiments")

    @contextmanager
    def start_run(self, experiment_id=None, run_name=None, **kw):
        self._call("start_run")
        run = {"experiment_id": experiment_id, "run_name": run_name, "tags": {}, "run_id": f"r{len(self.runs) + 1:031d}"}
        self.runs.append(run)
        self._active = run
        try:
            yield SimpleNamespace(info=SimpleNamespace(run_id=run["run_id"]))
        finally:
            self._active = None

    def set_tags(self, tags):
        self._call("set_tags")
        self._active["tags"].update(tags)

    def log_input(self, dataset=None, context=None, tags=None, model=None):
        self._call("log_input")
        self._active.setdefault("inputs", []).append({"dataset": dataset, "digest": dataset.digest, "context": context})

    # The context snapshot's LoggedModels: a name filter only, newest first.
    def search_logged_models(self, experiment_ids=None, filter_string=None, order_by=None, output_format="pandas", **kw):
        self._call("search_logged_models")
        found = [m for m in self.models if m.experiment_id in experiment_ids]
        if filter_string is not None:
            found = [m for m in found if filter_string == f"name = '{m.name}'"]
        return sorted(found, key=lambda m: m.creation_timestamp, reverse=True)

    def create_external_model(self, name=None, params=None, tags=None, experiment_id=None, **kw):
        self._call("create_external_model")
        model = SimpleNamespace(model_id=f"m-{len(self.models) + 1}", name=name, params=dict(params or {}),
                                tags=dict(tags or {}), experiment_id=experiment_id, creation_timestamp=len(self.models) + 1)
        self.models.append(model)
        return model


@pytest.fixture
def fake_mlflow(monkeypatch, tmp_path):
    # The calls above are faked; tracing isn't. A pipeline run here traces for real, so the
    # tracking store is a tmp one: nothing reaches the working directory's default store.
    previous = mlflow.get_tracking_uri()
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")

    def install(**kw):
        f = FakeMlflow(**kw)
        for attr in ("get_experiment_by_name", "create_experiment", "start_run", "set_tags", "log_input",
                     "search_logged_models", "create_external_model"):
            monkeypatch.setattr(mlflow, attr, getattr(f, attr))
        monkeypatch.setattr(experiment, "activate", f.activate)
        monkeypatch.setattr(mlflow.genai, "get_dataset", f.get_dataset)
        monkeypatch.setattr(mlflow.genai, "create_dataset", f.create_dataset)
        monkeypatch.setattr(mlflow.genai.datasets, "add_dataset_to_experiments", f.add_dataset_to_experiments)
        return f

    try:
        yield install
    finally:
        mlflow.set_tracking_uri(previous)


def _cfg(**kw):
    return run_config(**{"question_set_ref": QS_PATH, "catalog": "main", "warehouse_id": "wh-1", "experiment_folder": FOLDER, **kw})


def _runs(w):
    return w.engine.table("runs").rows


def _prepare(w, config):
    s = _start(w, config=config)
    run_phase("prepare", RUN_1, config, s)
    return s


# --- AC-WI-M2-03.1: the importer's records and dataset name ---------------------------------


def test_wi_m2_03_records_have_the_mlflow_record_shape():
    qs = load_question_set(_question_set()).question_set
    rows = records(qs)
    assert [r["inputs"]["question_id"] for r in rows] == ["q13", "q01", "q02"]
    first = rows[0]
    assert set(first) == {"inputs", "expectations", "tags"}
    assert set(first["inputs"]) == {"question", "question_id"}
    assert {"expected_facts", "reference_sql", "expected_sources", "expected_route"} <= set(first["expectations"])
    assert first["expectations"]["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "demo_catalog.demo_commercial_gold.t100_segment"}]
    assert first["expectations"]["expected_facts"] == [] and first["expectations"]["expected_route"] is None
    assert first["tags"] == {"set_kind": "target", "persona": "default", "owner": DEFAULT_OWNER}


def test_wi_m2_03_the_import_names_the_dataset_per_scope_and_sets_no_dataset_tags(fake_mlflow):
    f = fake_mlflow()
    raw = _question_set(scope="finance-revenue")
    loaded = load_question_set(raw)
    import_question_set(loaded.question_set, "main", "genie_one_eval", "101", version=loaded.version)
    name = f"main.genie_one_eval.dataset_finance_revenue__v{hashlib.sha256(raw).hexdigest()[:8]}"
    assert list(f.datasets) == [name]  # "-" written as "_", then the version (question_set 1.3)
    ds = f.datasets[name]
    assert ds.experiment_ids == ["101"] and len(ds.rows) == 3 and ds.merges == 1
    digest, dataset_id = ds.digest, ds.dataset_id
    f.calls.clear()
    import_question_set(loaded.question_set, "main", "genie_one_eval", "101", version=loaded.version)
    # Again, complete: written once, so nothing is created, linked or merged; digest and ID stay.
    assert f.calls == ["get_dataset", "to_df"] and ds.merges == 1
    assert (ds.digest, ds.dataset_id, list(f.datasets)) == (digest, dataset_id, [name])


# --- AC-WI-M2-03.2: prepare reads the dataset once and pins it -------------------------------


def test_wi_m2_03_prepare_pins_the_dataset_on_the_mlflow_run_and_runs_and_snapshots_it(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    _prepare(w, _cfg())
    assert list(f.datasets) == [YAML_DATASET]  # the version's dataset, never the plain name
    ds = f.datasets[YAML_DATASET]
    assert ds.reads == 1  # read once
    (run,) = _runs(w)
    assert run["question_set_version"] == pin_version(ds.rows)
    assert json.loads(run["config_json"])["dataset_ref"] == YAML_DATASET  # uc 1.12, with question_set_version
    (mlrun,) = f.runs
    assert mlrun["tags"]["g1e.dataset_id"] == ds.dataset_id and mlrun["tags"]["g1e.question_set_version"] == pin_version(ds.rows)
    assert mlrun["tags"]["g1e.run_id"] == RUN_1 and mlrun["tags"]["g1e.scope"] == "demo_airline"  # the key <s>
    assert run["scope"] == "demo-airline"  # runs.scope keeps the YAML's form (question_set 1.4)
    assert mlrun["tags"].get("g1e.target") == "genie_one_mcp"  # conventions run.tags: the ask target
    assert sorted(r["question_id"] for r in w.engine.table("questions").rows) == ["q01", "q02", "q13"]
    assert "mlflow_errors" not in json.loads(run["config_json"])


def test_wi_m2_03_a_later_merge_records_doesnt_change_the_runs_questions(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    config = _cfg()
    s = _prepare(w, config)
    before = sorted((r["question_id"], r["question"]) for r in w.engine.table("questions").rows)
    ds = f.datasets[YAML_DATASET]
    ds.merge_records([{"inputs": {"question": "A new one?", "question_id": "q99"}, "expectations": {}, "tags": {"set_kind": "target"}}])
    w.fake_files.files[QS_PATH] = _question_set(description="edited after the run started")
    run_phase("prepare", RUN_1, config, s)  # a prepare re-run keeps the pin
    assert sorted((r["question_id"], r["question"]) for r in w.engine.table("questions").rows) == before
    assert ds.reads == 1 and len(f.runs) == 1
    assert _runs(w)[0]["question_set_version"] != pin_version(ds.rows)  # the dataset moved on; the run didn't


def test_wi_m2_03_a_dataset_question_set_ref_runs_from_the_dataset(fake_mlflow):
    f = fake_mlflow()
    qs = load_question_set(_question_set()).question_set
    f.experiments[f"{FOLDER}/demo_airline"] = "100"
    ds = f.create_dataset(name=DATASET, experiment_id="100")
    ds.merge_records(records(qs))
    f.calls.clear()
    w = _workspace()
    del w.fake_files.files[QS_PATH]  # no YAML at all
    _prepare(w, run_config(question_set_ref=DATASET, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER))
    (run,) = _runs(w)
    assert (run["scope"], run["question_set_version"], run["mlflow_experiment_id"]) == ("demo_airline", pin_version(ds.rows), "100")
    assert "create_dataset" not in f.calls and ds.reads == 1
    assert {r["kind"] for r in w.engine.table("questions").rows} == {"target"}


# --- AC-WI-M2-03.3: the experiment and the run's name -----------------------------------------


def test_wi_m2_03_prepare_creates_the_scope_experiment_and_names_the_run(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    _prepare(w, _cfg())
    assert f.experiments == {f"{FOLDER}/{imported_key(QS_PATH)}": "100"}  # The set's own key, not the scope's
    (run,) = _runs(w)
    (mlrun,) = f.runs
    assert (run["mlflow_experiment_id"], run["mlflow_run_id"]) == ("100", mlrun["run_id"])
    assert mlrun["run_name"] == f"g1e-demo_airline-{RUN_1[:8]}" and mlrun["experiment_id"] == "100"


def test_wi_m2_03_an_existing_scope_experiment_is_reused(fake_mlflow):
    f = fake_mlflow()
    f.experiments[f"{FOLDER}/{imported_key(QS_PATH)}"] = "777"
    w = _workspace()
    _prepare(w, _cfg())
    assert "create_experiment" not in f.calls and _runs(w)[0]["mlflow_experiment_id"] == "777"


@pytest.mark.parametrize("folder", ["/Shared", "/Shared/genie-one-eval", "/Shared/"])
def test_wi_m2_03_an_experiment_folder_under_shared_is_refused_naming_the_parameter(fake_mlflow, folder):
    f = fake_mlflow()
    w = _workspace()
    config = _cfg(experiment_folder=folder)
    s = _start(w, config=config)
    with pytest.raises(ValueError, match="^experiment_folder: must be a workspace folder outside /Shared"):
        run_phase("prepare", RUN_1, config, s)
    assert f.calls == []  # refused before any MLflow call
    assert _runs(w)[0]["status"] == "failed" and _runs(w)[0]["error"] == "prepare: ValueError"


# --- AC-WI-M2-03.6 to 03.8: with a folder, MLflow is required --------------------


def _dataset_cfg():
    return run_config(question_set_ref=DATASET, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER)


def _seed_dataset(f):
    """The scope's dataset as an earlier import left it, for a dataset set's run."""
    ds = f.create_dataset(name=DATASET, experiment_id="100")
    ds.merge_records(records(load_question_set(_question_set()).question_set))
    f.calls.clear()


def _seed_version(f, ids=None, *, extra=None):
    """The demo YAML's version dataset as an earlier import left it: its records for ``ids`` (all
    when None), plus ``extra`` records that aren't the YAML's."""
    ds = f.create_dataset(name=YAML_DATASET, experiment_id="100")
    rows = [r for r in records(load_question_set(_question_set()).question_set)
            if ids is None or r["inputs"]["question_id"] in ids]
    ds.merge_records(rows + list(extra or []))
    f.calls.clear()
    return ds


def _history(**kw):
    from genie_one_eval.targets.fake import FakeGenieOneApi

    return FakeGenieOneApi([{"conversation_id": "c1", "update_time": "2020-01-01T00:00:00.000Z"}], **kw)


def _stopped_run(f, config, *, seed=False):
    """Prepare with the failure planted, through the services the job builds; the run's fakes."""
    from .test_wi_m1_08_job_phases import _target

    if seed:
        _seed_dataset(f)
    w = _workspace()
    if seed:
        del w.fake_files.files[QS_PATH]  # a dataset set reads no YAML
    s = _start(w, config=config)
    history = _history()
    s.target = _target(history=history)
    with pytest.raises(PreflightError) as stopped:
        run_phase("prepare", RUN_1, config, s)
    return w, s, history, stopped.value


def _assert_stopped_before_any_call(w, s, history, step):
    (run,) = _runs(w)
    assert (run["status"], run["error"]) == ("failed", f"prepare: mlflow_unavailable:{step} RuntimeError")
    assert "workspace.example.com" not in run["error"] and "503" not in run["error"]  # class only, never text
    assert history.requests == [], "history accessed before MLflow completed"
    assert history.principal_calls == 0
    assert s.target.probes == 0 and s.target.calls == []  # no probe, no ask
    assert w.engine.table("questions").rows == []  # no YAML fallback snapshot
    assert (run["mlflow_experiment_id"], run["mlflow_run_id"], run["question_set_version"]) == (None, None, None)
    recorded = json.loads(run["config_json"] or "{}").get("mlflow_errors") or []
    assert not [e for e in recorded if e.startswith(("prepare.experiment", "prepare.dataset", "prepare.run"))]


YAML_STEPS = [
    ({"get_experiment_by_name"}, "experiment"),
    ({"create_experiment"}, "experiment"),
    ({"create_dataset"}, "dataset_import"),
    ({"merge_records"}, "dataset_import"),  # the new version's records
    ({"to_df"}, "dataset_import"),  # an existing version's records, read to check written-once
    ({"start_run"}, "run"),
    ({"set_tags"}, "run"),
    ({"log_input"}, "run"),
]


@pytest.mark.parametrize("fail, step", YAML_STEPS)
def test_wi_m2_03_a_planted_mlflow_failure_stops_a_yaml_run_before_the_clear(fake_mlflow, fail, step):
    f = fake_mlflow(fail=fail)
    if "to_df" in fail:
        _seed_version(f, ["q13"])  # a partial earlier import: the version exists and is read first
    w, s, history, _ = _stopped_run(f, _cfg())
    _assert_stopped_before_any_call(w, s, history, step)


def test_wi_m2_03_a_pin_failure_stops_a_yaml_run_before_the_clear(fake_mlflow, monkeypatch):
    import genie_one_eval.datasets.mlflow_uc as uc

    fake_mlflow()

    def unreadable(name):
        raise RuntimeError("get_dataset failed: 503 from https://workspace.example.com/api/2.0/mlflow")

    monkeypatch.setattr(uc, "read_pinned", unreadable)  # the import worked; reading it back fails
    w, s, history, _ = _stopped_run(None, _cfg())
    _assert_stopped_before_any_call(w, s, history, "dataset_pin")


@pytest.mark.parametrize("fail, step", [({"get_experiment_by_name"}, "experiment"), ({"get_dataset"}, "dataset_pin"),
                                        ({"start_run"}, "run"), ({"log_input"}, "run")])
def test_wi_m2_03_a_planted_mlflow_failure_stops_a_dataset_run_before_the_clear(fake_mlflow, fail, step):
    f = fake_mlflow(fail=fail)
    f.experiments[f"{FOLDER}/demo_airline"] = "100"
    w, s, history, _ = _stopped_run(f, _dataset_cfg(), seed=True)
    _assert_stopped_before_any_call(w, s, history, step)
    assert "create_dataset" not in f.calls  # a dataset set has nothing to import


def test_wi_m2_03_a_bad_record_kind_stops_the_import_and_the_pin(fake_mlflow, monkeypatch):
    """A refused record (A-09) is the step's failure, by class only: never the record's text."""
    import genie_one_eval.datasets.mlflow_uc as uc

    f = fake_mlflow()
    real = uc.records
    monkeypatch.setattr(uc, "records", lambda qs: [{**r, "tags": {**r["tags"], "set_kind": "unrecognized"}} for r in real(qs)])
    w, s, history, _ = _stopped_run(f, _cfg())
    (run,) = _runs(w)
    assert run["error"] == "prepare: mlflow_unavailable:dataset_pin ValueError" and "unrecognized" not in run["error"]
    assert history.requests == [] and s.target.calls == [] and w.engine.table("questions").rows == []

    f2 = fake_mlflow()
    ds = f2.create_dataset(name=DATASET, experiment_id="100")
    ds.merge_records([{**r, "tags": {**r["tags"], "set_kind": "unrecognized"}}
                      for r in real(load_question_set(_question_set()).question_set)])
    w2, s2, history2, _ = _stopped_run(f2, _dataset_cfg())
    (run2,) = _runs(w2)
    assert run2["error"] == "prepare: mlflow_unavailable:dataset_pin ValueError" and history2.requests == []


def test_wi_m2_03_a_deleted_experiment_is_an_experiment_failure(fake_mlflow):
    f = fake_mlflow()
    f.experiments[f"{FOLDER}/{imported_key(QS_PATH)}"] = "100"
    f.stages[f"{FOLDER}/{imported_key(QS_PATH)}"] = "deleted"
    w, s, history, _ = _stopped_run(f, _cfg())
    (run,) = _runs(w)
    assert run["error"] == "prepare: mlflow_unavailable:experiment ValueError"
    assert history.requests == [] and "start_run" not in f.calls


def test_wi_m2_03_empty_pin_stops_prepare(fake_mlflow):
    f = fake_mlflow()
    f.create_dataset(name=DATASET, experiment_id="100")  # a dataset with no records
    f.calls.clear()
    w, s, history, _ = _stopped_run(f, _dataset_cfg())
    (run,) = _runs(w)
    assert run["error"] == "prepare: mlflow_unavailable:dataset_pin ValueError"
    assert history.requests == [] and "start_run" not in f.calls


def test_wi_m2_03_run_tag_failure_records_no_run_id(fake_mlflow):
    f = fake_mlflow(fail={"set_tags"})
    w, s, history, _ = _stopped_run(f, _cfg())
    (run,) = _runs(w)
    assert len(f.runs) == 1 and run["mlflow_run_id"] is None and run["error"].endswith("mlflow_unavailable:run RuntimeError")


def test_wi_m2_03_a_repair_after_an_mlflow_failure_prepares_in_full(fake_mlflow):
    """The failed run has no snapshot and no clearing record, so the repair does every step, in order."""
    f = fake_mlflow(fail={"start_run"})
    w, s, history, _ = _stopped_run(f, _cfg())
    f.fail.clear()
    run_phase("prepare", RUN_1, _cfg(), s)
    (run,) = _runs(w)
    assert run["status"] == "running" and run["mlflow_run_id"]
    # Prepare clears nothing; the asking run clears the group's history, as the group, when it asks
    assert json.loads(run["config_json"])["preflight"]["genie_one_history"]["reason"] == "asking_run"


# F-073 review r1 P1: a prepared snapshot with a folder set must carry its MLflow binding.
LEGACY = {
    "no_folder_retried_with_a_folder": {},
    "yaml_fallback_at_experiment": {"mlflow_errors": ["prepare.experiment: RuntimeError"]},
    "yaml_fallback_at_dataset_import_or_pin": {"mlflow_errors": ["prepare.dataset: RuntimeError"]},
    "yaml_fallback_at_run_opening": {"mlflow_errors": ["prepare.run: RuntimeError"]},
    "experiment_id_without_a_run_id": {"mlflow_experiment_id": "100"},
    "run_id_without_an_experiment_id": {"mlflow_run_id": "r0000000000000000000000000000001"},
    "blank_ids": {"mlflow_experiment_id": " ", "mlflow_run_id": ""},
}


@pytest.mark.parametrize("case", sorted(LEGACY))
def test_wi_m2_03_a_prepared_snapshot_without_its_mlflow_binding_stops_before_the_clear(fake_mlflow, case):
    """The state the earlier code (AC-WI-M2-03.4's YAML fallback) or a no-folder prepare left: the
    questions are snapshotted from the YAML and the run has no MLflow binding. Repaired with a
    folder set, prepare stops before any clear, probe or ask, with no MLflow call, and keeps the
    snapshot as it was: never re-pinned."""
    from .test_wi_m1_08_job_phases import _target

    f = fake_mlflow()
    w = _workspace()
    no_folder = run_config(question_set_ref=QS_PATH, catalog="main", warehouse_id="wh-1")
    s = _start(w, config=no_folder)
    history = _history()
    s.target = _target(history=history)
    run_phase("prepare", RUN_1, no_folder, s)  # the YAML snapshot, cleared once
    change = dict(LEGACY[case])
    errors = change.pop("mlflow_errors", None)
    if errors:
        recorded = json.loads(_runs(w)[0]["config_json"])
        s.store.update_run(RUN_1, config_json=json.dumps({**recorded, "mlflow_errors": errors}))
    if change:
        s.store.update_run(RUN_1, **change)
    before = dict(_runs(w)[0])
    questions = sorted((r["question_id"], r["question"]) for r in w.engine.table("questions").rows)
    sent, probes = list(history.requests), s.target.probes
    with pytest.raises(PreflightError):
        run_phase("prepare", RUN_1, _cfg(), s)  # the repair, with a folder set
    (run,) = _runs(w)
    assert (run["status"], run["error"]) == ("failed", "prepare: mlflow_unavailable:run UnregisteredSnapshot")
    assert f.calls == []  # no MLflow call: nothing imported, pinned or opened
    assert history.requests == sent and s.target.probes == probes and s.target.calls == []
    assert sorted((r["question_id"], r["question"]) for r in w.engine.table("questions").rows) == questions
    assert (run["question_set_version"], run["mlflow_experiment_id"], run["mlflow_run_id"]) == \
        (before["question_set_version"], before["mlflow_experiment_id"], before["mlflow_run_id"])


def test_wi_m2_03_a_bound_prepared_snapshot_is_reused_with_a_folder(fake_mlflow):
    """The control: a run prepared with its MLflow binding repairs with no new MLflow run."""
    f = fake_mlflow()
    w = _workspace()
    s = _prepare(w, _cfg())
    calls = len(f.calls)
    run_phase("prepare", RUN_1, _cfg(), s)
    (run,) = _runs(w)
    assert run["status"] == "running" and run["error"] is None and len(f.runs) == 1
    assert f.calls[calls:] == ["activate"]  # the recorded experiment, before the prompt sync (mlflow_conventions 1.14)


def test_wi_m2_03_the_snapshot_comes_before_the_clear(fake_mlflow):
    """ADR-111's order: every MLflow step of prepare is done before the first history request."""
    f = fake_mlflow()
    from .test_wi_m1_08_job_phases import _target

    w = _workspace()
    s = _start(w, config=_cfg())
    order = []
    history = _history()
    real_list = history.list_page
    history.list_page = lambda **kw: (order.append(("history", list(f.calls))), real_list(**kw))[1]
    s.target = _target(history=history)
    run_phase("prepare", RUN_1, _cfg(), s)
    run_phase("ask", RUN_1, _cfg(), s)  # The group's history is cleared by its asking run, after prepare's snapshot
    (_, mlflow_calls_by_then), *_ = order
    assert {"get_experiment_by_name", "create_dataset", "get_dataset", "start_run", "log_input"} <= set(mlflow_calls_by_then)


def test_wi_m2_03_no_experiment_folder_means_no_mlflow_call(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    config = run_config(question_set_ref=QS_PATH, catalog="main", warehouse_id="wh-1")
    _prepare(w, config)
    assert f.calls == [] and _runs(w)[0]["question_set_version"] == hashlib.sha256(_question_set()).hexdigest()


def test_wi_m2_03_a_no_folder_run_completes_with_the_mlflow_fields_null(fake_mlflow):
    """AC-WI-M2-03.7, 03.8: the path, every phase, no MLflow call."""
    from .test_wi_m1_08_job_phases import _target

    f = fake_mlflow()
    w = _workspace()
    config = run_config(question_set_ref=QS_PATH, catalog="main", warehouse_id="wh-1", repeats=1)
    s = _start(w, config=config)
    s.target = _target()
    for phase in ("prepare", "ask", "grade", "publish"):
        run_phase(phase, RUN_1, config, s)
    (run,) = _runs(w)
    assert run["status"] == "succeeded" and (run["mlflow_experiment_id"], run["mlflow_run_id"]) == (None, None)
    assert run["question_set_version"] == hashlib.sha256(_question_set()).hexdigest() and f.calls == []


# --- AC-WI-M2-24.6: the run's input is the pinned dataset -----------------------------------------


def test_wi_m2_24_open_run_logs_the_pinned_dataset(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    _prepare(w, _cfg())
    ds = f.datasets[YAML_DATASET]
    (mlrun,) = f.runs
    inputs = mlrun.get("inputs") or []
    assert len(inputs) == 1, f"the run logged {len(inputs)} inputs, not the one pinned dataset"
    (logged,) = inputs
    assert logged["dataset"] is ds and logged["context"] == "evaluation"
    assert logged["digest"] == ds.digest  # MLflow's own, lineage only (mlflow_conventions 1.13)
    assert _runs(w)[0]["question_set_version"] == mlrun["tags"]["g1e.question_set_version"] == pin_version(ds.rows)
    assert mlrun["tags"]["g1e.dataset_id"] == ds.dataset_id  # the tags stay beside the input
    assert f.calls.index("log_input") == f.calls.index("start_run") + 2  # right after open (start_run, set_tags)


OTHER = "/Volumes/main/genie_one_eval/question_sets/other.yaml"


@pytest.mark.parametrize("with_mlflow", [True, False])
def test_wi_m2_03_a_prepared_run_refuses_a_different_question_set_ref(fake_mlflow, with_mlflow):
    # Review r1 #6: pinned to MLflow or not, a retry with another set never re-points the run.
    f = fake_mlflow()
    w = _workspace()
    w.fake_files.files[OTHER] = _question_set(scope="other-scope")
    first = _cfg() if with_mlflow else run_config(question_set_ref=QS_PATH, catalog="main", warehouse_id="wh-1")
    s = _prepare(w, first)
    before = (dict(_runs(w)[0]), sorted(r["question_id"] for r in w.engine.table("questions").rows), list(f.calls))
    other = run_config(**{**first.__dict__, "question_set_ref": OTHER})
    with pytest.raises(Exception, match="question set changed .*question_set_ref"):
        run_phase("prepare", RUN_1, other, s)
    (run,) = _runs(w)
    assert run["status"] == "failed" and run["question_set_ref"] == QS_PATH and run["scope"] == "demo-airline"
    assert json.loads(run["config_json"])["question_set_ref"] == QS_PATH  # not rewritten with other.yaml
    assert sorted(r["question_id"] for r in w.engine.table("questions").rows) == before[1]
    assert f.calls == before[2]  # refused before any MLflow read


@pytest.mark.parametrize("set_kind", ["unrecognized", "", None, "TARGET"])
def test_wi_m2_03_a_dataset_record_with_an_unknown_set_kind_is_refused(fake_mlflow, set_kind):
    # Review r1 #7: each record's kind is checked against target | must_never_break before pinning.
    f = fake_mlflow()
    ds = f.create_dataset(name=DATASET)
    tags = {} if set_kind is None else {"set_kind": set_kind}
    ds.merge_records([{"inputs": {"question": "a", "question_id": "a"}, "expectations": {}, "tags": tags}])
    with pytest.raises(ValueError, match="tags.set_kind must be target or must_never_break"):
        read_pinned(DATASET)


def test_wi_m2_03_read_pinned_refuses_a_dataset_that_mixes_set_kinds(fake_mlflow):
    f = fake_mlflow()
    ds = f.create_dataset(name=DATASET)
    ds.merge_records([
        {"inputs": {"question": "a", "question_id": "a"}, "expectations": {}, "tags": {"set_kind": "target"}},
        {"inputs": {"question": "b", "question_id": "b"}, "expectations": {}, "tags": {"set_kind": "must_never_break"}},
    ])
    with pytest.raises(ValueError, match="^question_set_ref: dataset .* mixes set kinds"):
        read_pinned(DATASET)
