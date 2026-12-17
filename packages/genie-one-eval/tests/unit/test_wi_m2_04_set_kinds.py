"""The two set kinds load, run and stay apart (question_set 1.2).

One dataset per scope, kind and, from question_set 1.3, YAML version: a target set
goes to ``dataset_<scope>__v<sha8>``, a must_never_break set to
``dataset_<scope>__v<sha8>__must_never_break``. The name implies the kind; a record of another kind refuses the import or the pin, naming the dataset, and a
target set whose name would end in the suffix is refused before any MLflow call.
MLflow is the wi_m2_03 fake; question sets are synthetic.
"""

import hashlib
import json

import pytest
import yaml

from genie_one_eval.contracts.question_set import QuestionSetError, load_question_set
from genie_one_eval.contracts.run import dataset_ref

from ._run_config import run_config
from genie_one_eval.datasets.mlflow_uc import import_question_set, pin_version, read_pinned, records
from genie_one_eval.pipeline import run_all

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, RUN_2, _question_set, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import DATASET, FOLDER, fake_mlflow  # noqa: F401 (fixture)

MNB_PATH = "/Volumes/main/genie_one_eval/question_sets/demo-never-break.yaml"


def _set(kind: str, scope: str = "demo-airline", ids=("n1", "n2")) -> bytes:
    doc = {"schema_version": 1, "scope": scope, "kind": kind,
           "questions": [{"id": i, "question": f"Synthetic question {i}?"} for i in ids]}
    return yaml.safe_dump(doc).encode()


def _version_name(raw: bytes) -> str:
    """The dataset a YAML import writes (question_set 1.3): its scope and kind, then its version."""
    qs = load_question_set(raw).question_set
    return dataset_ref("main", "genie_one_eval", qs.scope, qs.kind, version=hashlib.sha256(raw).hexdigest())


def _import(raw: bytes, experiment_id: str = "101"):
    loaded = load_question_set(raw)
    return import_question_set(loaded.question_set, "main", "genie_one_eval", experiment_id, version=loaded.version)


def _rows(w, table, run_id):
    return [r for r in w.engine.table(table).rows if r["run_id"] == run_id]


def _run(w, run_id):
    (run,) = _rows(w, "runs", run_id)
    return run


# --- AC-20: both kinds load, each record carries its set kind -------------------


def test_wi_m2_04_a_target_and_a_must_never_break_set_of_one_scope_both_load_with_their_kind(fake_mlflow):
    target = load_question_set(_set("target", ids=("t1", "t2"))).question_set
    never = load_question_set(_set("must_never_break", ids=("n1", "n2"))).question_set
    assert (target.scope, target.kind) == ("demo-airline", "target")
    assert (never.scope, never.kind) == ("demo-airline", "must_never_break")
    assert [r["tags"]["set_kind"] for r in records(target)] == ["target", "target"]
    assert [r["tags"]["set_kind"] for r in records(never)] == ["must_never_break", "must_never_break"]

    for qs, raw in ((target, _set("target", ids=("t1", "t2"))), (never, _set("must_never_break", ids=("n1", "n2")))):
        f = fake_mlflow()  # each into its version's dataset of its own kind
        _import(raw)
        (ds,) = f.datasets.values()
        assert ds.name == _version_name(raw)
        assert [r["tags"]["set_kind"] for r in ds.rows] == [qs.kind] * 2
        pinned = read_pinned(ds.name)
        assert pinned.kind == qs.kind and [q.id for q in pinned.questions] == [q.id for q in qs.questions]


# --- AC-21: no kind, or another kind, fails naming `kind` -----------------------


@pytest.mark.parametrize(("kind", "problem"), [
    (None, "required"),
    ("benchmark", "must be target or must_never_break"),
    ("TARGET", "must be target or must_never_break"),
    ("", "must be target or must_never_break"),
    ("must-never-break", "must be target or must_never_break"),
])
def test_wi_m2_04_a_set_with_no_or_another_kind_fails_naming_kind(kind, problem):
    doc = yaml.safe_load(_set("target"))
    if kind is None:
        del doc["kind"]
    else:
        doc["kind"] = kind
    with pytest.raises(QuestionSetError) as err:
        load_question_set(yaml.safe_dump(doc))
    assert err.value.path == "kind" and str(err.value) == f"kind: {problem}"


# --- AC-32: one dataset per kind; a mismatch refuses import and pin ------------

MNB_DATASET = DATASET + "__must_never_break"


def test_wi_m2_04_the_two_kinds_of_one_scope_land_in_two_datasets_and_neither_holds_the_others(fake_mlflow):
    f = fake_mlflow()
    target_raw, never_raw = _set("target", ids=("t1",)), _set("must_never_break", ids=("n1", "n2"))
    _import(target_raw)
    _import(never_raw)
    target, never = _version_name(target_raw), _version_name(never_raw)
    assert never.endswith("__must_never_break") and not target.endswith("__must_never_break")  # the kind last
    assert sorted(f.datasets) == sorted([target, never])
    assert [(r["inputs"]["question_id"], r["tags"]["set_kind"]) for r in f.datasets[target].rows] == [("t1", "target")]
    assert sorted((r["inputs"]["question_id"], r["tags"]["set_kind"]) for r in f.datasets[never].rows) == [
        ("n1", "must_never_break"), ("n2", "must_never_break")]
    assert read_pinned(target).kind == "target" and read_pinned(never).kind == "must_never_break"


@pytest.mark.parametrize(("incoming", "held"), [("target", "must_never_break"), ("must_never_break", "target")])
def test_wi_m2_04_a_dataset_holding_another_kind_than_its_name_refuses_the_import_naming_it(fake_mlflow, incoming, held):
    f = fake_mlflow()
    raw = _set(incoming, ids=("h1", "i2"))
    name = _version_name(raw)
    ds = f.create_dataset(name=name)
    ds.merge_records([{"inputs": {"question": "h", "question_id": "h1"}, "expectations": {}, "tags": {"set_kind": held}}])
    before, calls, merges = [dict(r) for r in ds.rows], list(f.calls), ds.merges
    with pytest.raises(ValueError, match=r"^kind: ") as err:
        _import(raw)
    assert name in str(err.value) and held in str(err.value)
    assert ds.rows == before and ds.merges == merges  # nothing merged, not even the new id
    assert f.calls[len(calls):] == ["get_dataset", "to_df"]  # refused after reading it, before any write


@pytest.mark.parametrize(("name", "held"), [(DATASET, "must_never_break"), (MNB_DATASET, "target")])
def test_wi_m2_04_a_dataset_holding_another_kind_than_its_name_refuses_the_pin_naming_it(fake_mlflow, name, held):
    f = fake_mlflow()
    ds = f.create_dataset(name=name)
    ds.merge_records([{"inputs": {"question": "h", "question_id": "h1"}, "expectations": {}, "tags": {"set_kind": held}}])
    with pytest.raises(ValueError, match=r"^kind: ") as err:
        read_pinned(name)
    assert name in str(err.value) and held in str(err.value)


def test_wi_m2_04_a_target_set_whose_dataset_name_would_end_in_the_suffix_is_refused_before_mlflow(fake_mlflow):
    """The plain name (a dataset set's, question_set 1.3) is still refused for a target set ending in
    the suffix. A YAML import's name carries the version before any kind suffix, so a target
    version never ends in it, and the scope is read back unambiguously."""
    from genie_one_eval.contracts.run import dataset_scope

    f = fake_mlflow()
    with pytest.raises(ValueError, match=r"^kind: dataset main\.genie_one_eval\.dataset_demo__must_never_break ") as err:
        dataset_ref("main", "genie_one_eval", "demo--must-never-break", "target")
    assert "target" in str(err.value) or "must_never_break" in str(err.value)
    assert f.calls == [] and f.datasets == {}  # nothing created, nothing merged
    target_raw, never_raw = (_set(k, scope="demo--must-never-break") for k in ("target", "must_never_break"))
    _import(target_raw)
    _import(never_raw)
    target, never = _version_name(target_raw), _version_name(never_raw)
    assert sorted(f.datasets) == sorted([target, never])
    assert read_pinned(target).kind == "target" and read_pinned(never).kind == "must_never_break"
    assert dataset_scope(target) == dataset_scope(never) == "demo__must_never_break"


def test_wi_m2_04_a_must_never_break_dataset_ref_runs_in_the_scopes_one_experiment(fake_mlflow):
    # The scope comes from the ref without the kind or version suffix, so both kinds share one
    # experiment; a YAML version's dataset is a valid dataset ref (question_set 1.3).
    from genie_one_eval.pipeline import run_phase

    f = fake_mlflow()
    w = _workspace()
    refs = []
    for kind in ("target", "must_never_break"):
        _import(_set(kind))
        refs.append(_version_name(_set(kind)))
    f.calls.clear()
    for run_id, ref in zip((RUN_1, RUN_2), refs):
        if run_id == RUN_2:  # RUN_1 has finished: two runs of one identity never ask at once
            next(r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1)["status"] = "succeeded"
        config = run_config(question_set_ref=ref, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER,
                            clear_history=run_id == RUN_1)
        run_phase("prepare", run_id, config, _start(w, run_id=run_id, config=config))
    target, never = _run(w, RUN_1), _run(w, RUN_2)
    assert target["scope"] == never["scope"] == "demo_airline"  # no suffix is part of the scope
    assert (target["question_set_ref"], never["question_set_ref"]) == tuple(refs)
    assert len(f.experiments) == 1 and f.runs[0]["experiment_id"] == f.runs[1]["experiment_id"]
    assert "create_dataset" not in f.calls and "merge_records" not in f.calls  # a dataset set imports nothing
    assert [json.loads(r["config_json"])["dataset_ref"] for r in (target, never)] == refs  # uc 1.12
    assert [r["kind"] for r in _rows(w, "questions", RUN_1)] == ["target"] * 2
    assert [r["kind"] for r in _rows(w, "questions", RUN_2)] == ["must_never_break"] * 2


# --- AC-22: each runs on its own, its runs apart from the other kind's ----------


@pytest.mark.parametrize("tags", [{}, {"set_kind": "unrecognized"}, {"set_kind": None}])
def test_wi_m2_04_a_dataset_record_of_unknown_kind_also_refuses_the_import(fake_mlflow, tags):
    f = fake_mlflow()
    ds = f.create_dataset(name=_version_name(_set("target")))
    ds.merge_records([{"inputs": {"question": "a", "question_id": "a"}, "expectations": {}, "tags": tags}])
    before, merges = [dict(r) for r in ds.rows], ds.merges
    with pytest.raises(ValueError, match=r"^kind: .*unknown-kind") as err:
        _import(_set("target"))
    assert "unrecognized" not in str(err.value)  # no record text in the message
    assert ds.rows == before and ds.merges == merges


def test_wi_m2_04_same_kind_merges_into_the_existing_dataset(fake_mlflow):  # the refusal's control
    """question_set 1.3: a version of the same kind holding only this YAML's records is completed;
    another YAML of the same scope and kind is another version, so it never merges into it."""
    f = fake_mlflow()
    first, second = _set("must_never_break", ids=("a", "b")), _set("must_never_break", ids=("b",))
    ds = f.create_dataset(name=_version_name(first))
    ds.merge_records([r for r in records(load_question_set(first).question_set) if r["inputs"]["question_id"] == "a"])
    _import(first, "1")  # a partial earlier import of the same version: completed
    assert sorted(r["inputs"]["question_id"] for r in ds.rows) == ["a", "b"]
    _import(second, "1")
    assert sorted(f.datasets) == sorted([_version_name(first), _version_name(second)])
    assert sorted(r["inputs"]["question_id"] for r in ds.rows) == ["a", "b"]  # the first version untouched


def _two_runs(w, *, experiment_folder):
    """A target run, then a must_never_break run of the same scope, both through run_all."""
    w.fake_files.files[MNB_PATH] = _question_set(kind="must_never_break")
    out = {}
    for run_id, path in ((RUN_1, QS_PATH), (RUN_2, MNB_PATH)):
        config = run_config(question_set_ref=path, catalog="main", warehouse_id="wh-1", experiment_folder=experiment_folder)
        run_all(run_id, config, _start(w, run_id=run_id, config=config))
        out[run_id] = _run(w, run_id)
    return out


def test_wi_m2_04_a_must_never_break_set_runs_on_its_own_with_its_own_ref_and_version(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    runs = _two_runs(w, experiment_folder=FOLDER)
    target, never = runs[RUN_1], runs[RUN_2]
    assert target["status"] == never["status"] == "succeeded"
    assert (target["question_set_ref"], never["question_set_ref"]) == (QS_PATH, MNB_PATH)
    assert target["question_set_version"] != never["question_set_version"]
    assert target["scope"] == never["scope"] == "demo-airline"

    # Each pinned from its own dataset (question_set 1.2), neither holding the other's records.
    names = (_version_name(_question_set()), _version_name(_question_set(kind="must_never_break")))
    for run, name, kind in ((target, names[0], "target"), (never, names[1], "must_never_break")):
        ds = f.datasets[name]
        assert json.loads(run["config_json"])["dataset_ref"] == name
        assert run["question_set_version"] == pin_version(ds.rows) and run["mlflow_run_id"] is not None
        assert {r["tags"]["set_kind"] for r in ds.rows} == {kind}
        # No prepare step failed. The fake's experiment is fictional, so evaluate can't stand on
        # its traces and fails closed, recorded once; which exception it hits depends on the
        # tracking state earlier tests leave, so only the step is pinned.
        errors = json.loads(run["config_json"]).get("mlflow_errors") or []
        # The ask's own trace record may also name a trace this fictional experiment can't read back (ask.trace: ...)
        assert [e for e in errors if not e.startswith("ask.trace: ")] and all(
            e.startswith(("grade.evaluate: ", "ask.trace: ")) for e in errors)
        assert sum(e.startswith("grade.evaluate: ") for e in errors) == 1
    assert hashlib.sha256(_question_set(kind="must_never_break")).hexdigest() != never["question_set_version"]

    for run_id in (RUN_1, RUN_2):  # each ran its own questions and repeats
        obs = _rows(w, "observations", run_id)
        assert sorted((o["question_id"], o["repeat"]) for o in obs) == [(q, r) for q in ("q01", "q02", "q13") for r in ("1", "2")]


# --- AC-23 (engine side): questions.kind holds the set kind -----------------------


@pytest.mark.parametrize("with_mlflow", [True, False])
def test_wi_m2_04_prepare_writes_the_set_kind_on_every_question_row(fake_mlflow, with_mlflow):
    fake_mlflow()
    w = _workspace()
    _two_runs(w, experiment_folder=FOLDER if with_mlflow else None)
    assert [r["kind"] for r in _rows(w, "questions", RUN_1)] == ["target"] * 3
    assert [r["kind"] for r in _rows(w, "questions", RUN_2)] == ["must_never_break"] * 3
