"""F-073 option (c), AC-WI-M2-03.11 to 03.13: one dataset per YAML version, written once and never
deleted (question_set 1.3, mlflow_conventions 1.4, uc 1.12; the human's nine conditions,
.harness/human/2026-11-03-f073-option-c.md).

MLflow is the wi_m2_03 fake, except the real-store tests, which run MLflow 3.11.1 on a local SQLite
store (no workspace). Question sets are synthetic.
"""

import hashlib
import json
import re
from pathlib import Path

import mlflow
import mlflow.genai
import pytest
import yaml

from .contract_yaml import load_yaml

import genie_one_eval
from genie_one_eval.contracts.question_set import QuestionSetError, load_question_set
from genie_one_eval.contracts.run import (dataset_kind, dataset_ref, dataset_scope, dataset_version,
                                          imported_key, is_dataset_ref, validate_question_set_ref, version_tag)
from genie_one_eval.datasets.mlflow_uc import import_question_set, pin_version, read_pinned, records
from genie_one_eval.pipeline import PreflightError, run_phase

from ._run_config import run_config

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, RUN_2, _question_set, _start, _target, _workspace
from .test_wi_m2_03_datasets_and_experiment import (  # noqa: F401 (the fixture)
    DATASET, FOLDER, VERSION, YAML_DATASET, _cfg, _history, _runs, _seed_version, fake_mlflow)

REPO = Path(__file__).resolve().parents[4]
ENGINE = Path(genie_one_eval.__file__).resolve().parent


def _qs():
    return load_question_set(_question_set()).question_set


def _prepare(f, config=None, *, w=None, run_id=RUN_1, history=None):
    """prepare through the job's services; (workspace, services, history fake, the error or None)."""
    config = config or _cfg()
    if w is not None:  # the earlier run has finished: two runs of one identity never ask at once
        try:
            rows = w.engine.table("runs").rows
        except KeyError:  # no run yet
            rows = []
        for row in rows:
            if row["status"] == "running":
                row["status"] = "succeeded"
    w = w or _workspace()
    s = _start(w, run_id=run_id, config=config)
    history = history if history is not None else _history()
    s.target = _target(history=history)
    try:
        run_phase("prepare", run_id, config, s)
    except PreflightError as exc:
        return w, s, history, exc
    return w, s, history, None


def _run(w, run_id=RUN_1):
    (run,) = [r for r in _runs(w) if r["run_id"] == run_id]
    return run


def _assert_refused_with_nothing_written(f, w, s, history, err, ds, rows, merges):
    run = _run(w)
    assert err is not None, "the import wasn't refused"
    assert (run["status"], run["error"]) == ("failed", "prepare: mlflow_unavailable:dataset_import ValueError")
    assert ds.rows == rows and ds.merges == merges  # nothing written to the version
    assert list(f.datasets) == [YAML_DATASET] and "create_dataset" not in f.calls  # nor anywhere else
    assert "start_run" not in f.calls and w.engine.table("questions").rows == []  # no pin, no snapshot
    assert history.requests == [] and s.target.probes == 0 and s.target.calls == []  # before any clear or ask


# --- AC-WI-M2-03.11: written once -------------------------------------------------------------------


def test_wi_m2_03_a_new_version_is_created_and_pinned_and_recorded_as_the_dataset_ref(fake_mlflow):
    f = fake_mlflow()
    w, s, history, err = _prepare(f)
    assert err is None
    run = _run(w)
    ds = f.datasets[YAML_DATASET]
    assert list(f.datasets) == [YAML_DATASET] and ds.merges == 1 and len(ds.rows) == 3
    assert run["question_set_version"] == pin_version(ds.rows)
    assert json.loads(run["config_json"]).get("dataset_ref") == YAML_DATASET
    assert run["question_set_ref"] == QS_PATH  # a YAML run's ref stays the volume path (uc 1.12)


def test_wi_m2_03_a_complete_version_is_reused_with_no_write(fake_mlflow):
    f = fake_mlflow()
    w, *_ = _prepare(f)
    ds = f.datasets[YAML_DATASET]
    digest, dataset_id, merges = ds.digest, ds.dataset_id, ds.merges
    f.calls.clear()
    # A second run of the same file (RUN_1 still runs, so it opts out of clearing).
    w2, _, _, err = _prepare(f, _cfg(clear_history=False), run_id=RUN_2, w=w)
    assert err is None
    assert ds.merges == merges and (ds.digest, ds.dataset_id) == (digest, dataset_id)
    assert "create_dataset" not in f.calls and "merge_records" not in f.calls
    assert "add_dataset_to_experiments" not in f.calls  # linking is a write too: done once, at create
    assert _run(w, RUN_1)["question_set_version"] == _run(w, RUN_2)["question_set_version"] == pin_version(ds.rows)


def test_wi_m2_03_a_partial_earlier_import_is_completed_with_only_the_records_it_lacks(fake_mlflow):
    f = fake_mlflow()
    ds = _seed_version(f, ["q13"])
    held = [dict(r) for r in ds.rows]
    sent = []
    real = ds.merge_records
    ds.merge_records = lambda rows: (sent.append([r["inputs"]["question_id"] for r in rows]), real(rows))[1]
    w, _, _, err = _prepare(f)
    assert err is None
    assert sent == [["q01", "q02"]]  # only what it lacked, once
    assert [r for r in ds.rows if r["inputs"]["question_id"] == "q13"] == held  # the held record unchanged
    assert sorted(r["question_id"] for r in w.engine.table("questions").rows) == ["q01", "q02", "q13"]
    assert "create_dataset" not in f.calls


def test_wi_m2_03_an_edited_version_is_refused_and_nothing_is_written(fake_mlflow):
    """A record changed by hand in the version's dataset: its expectations aren't this YAML's."""
    f = fake_mlflow()
    edited = records(_qs())[0]
    edited["expectations"]["reference_sql"] = "SELECT 2"
    ds = _seed_version(f, ["q01", "q02"], extra=[edited])
    rows, merges = [dict(r) for r in ds.rows], ds.merges
    _assert_refused_with_nothing_written(f, *_prepare(f), ds, rows, merges)


def test_wi_m2_03_a_sha8_collision_is_refused_and_nothing_is_written(fake_mlflow):
    """Another file whose SHA-256 starts with the same 8 characters wrote this name first: it holds
    a question this YAML hasn't (condition 2)."""
    f = fake_mlflow()
    other = {"inputs": {"question": "A question from another file?", "question_id": "x9"},
             "expectations": {"expected_facts": [], "reference_sql": None, "expected_sources": [],
                              "expected_route": None, "order_sensitive": False, "rows_match": "projection",
                              "key_terms": []},
             "tags": {"set_kind": "target", "persona": "default", "owner": "question_set_author"}}
    ds = _seed_version(f, [], extra=[other])
    rows, merges = [dict(r) for r in ds.rows], ds.merges
    _assert_refused_with_nothing_written(f, *_prepare(f), ds, rows, merges)


@pytest.mark.parametrize("change", ["tags", "inputs", "expectations_key"])
def test_wi_m2_03_any_other_record_refuses_the_version(fake_mlflow, change):
    f = fake_mlflow()
    other = records(_qs())[1]
    if change == "tags":
        other["tags"]["owner"] = "someone_else"
    elif change == "inputs":
        other["inputs"]["question"] += " (reworded)"
    else:
        other["expectations"]["extra"] = "an expectation this YAML hasn't"
    ds = _seed_version(f, ["q13"], extra=[other])
    rows, merges = [dict(r) for r in ds.rows], ds.merges
    _assert_refused_with_nothing_written(f, *_prepare(f), ds, rows, merges)


def test_wi_m2_03_mlflow_own_tags_on_a_held_record_are_not_another_record(fake_mlflow):
    """The store adds mlflow.user to every record (MLflow 3.11.1); a held record with it is still
    this YAML's, and null-valued keys are the same as absent ones."""
    f = fake_mlflow()
    held = records(_qs())
    for r in held:
        r["tags"]["mlflow.user"] = "someone"
        r["expectations"] = {k: v for k, v in r["expectations"].items() if v is not None}
    ds = f.create_dataset(name=YAML_DATASET, experiment_id="100")
    ds.merge_records(held)
    merges = ds.merges
    f.calls.clear()
    w, _, _, err = _prepare(f)
    assert err is None and ds.merges == merges and _run(w)["status"] == "running"


def test_wi_m2_03_a_plain_named_dataset_is_never_written(fake_mlflow):
    """Condition 6: the scope's plain-named dataset (written before 1.3) is left as it is."""
    f = fake_mlflow()
    plain = f.create_dataset(name=DATASET, experiment_id="100")
    stale = {"inputs": {"question": "An old question?", "question_id": "old"}, "expectations": {},
             "tags": {"set_kind": "target"}}
    plain.merge_records([stale])
    rows, merges, reads = [dict(r) for r in plain.rows], plain.merges, plain.reads
    w, _, _, err = _prepare(f)
    assert err is None
    assert (plain.rows, plain.merges, plain.reads) == (rows, merges, reads)  # not written, not even read
    assert sorted(f.datasets) == sorted([DATASET, YAML_DATASET])
    assert "old" not in {r["question_id"] for r in w.engine.table("questions").rows}


def test_wi_m2_03_an_edited_yaml_is_a_new_version_and_the_old_one_stays(fake_mlflow):
    """The YAML-match rule on the engine's own fake: an edit is another
    version, so the removed question isn't pinned and the old version keeps every record."""
    f = fake_mlflow()
    w = _workspace()
    _prepare(f, w=w)
    old = f.datasets[YAML_DATASET]
    old_rows = [dict(r) for r in old.rows]
    doc = yaml.safe_load(_question_set())
    doc["questions"] = [q for q in doc["questions"] if q["id"] != "q02"]
    doc["questions"][0]["reference_sql"] = doc["questions"][0]["reference_sql"] + " LIMIT 10"
    raw = yaml.safe_dump(doc).encode()
    w.fake_files.files[QS_PATH] = raw
    _, _, _, err = _prepare(f, _cfg(clear_history=False), w=w, run_id=RUN_2)
    assert err is None
    new_name = f"{DATASET}__v{hashlib.sha256(raw).hexdigest()[:8]}"
    assert sorted(f.datasets) == sorted([YAML_DATASET, new_name])
    assert old.rows == old_rows  # the old version is never written or removed
    pinned = {r["question_id"]: r for r in w.engine.table("questions").rows if r["run_id"] == RUN_2}
    assert sorted(pinned) == ["q01", "q13"]
    assert json.loads(_run(w, RUN_2)["config_json"]).get("dataset_ref") == new_name
    assert _run(w, RUN_2)["question_set_version"] != _run(w, RUN_1)["question_set_version"]


# --- AC-WI-M2-03.13: the name, the scope and the loader ---------------------------------------------

SCOPES = ["demo-airline", "demo_airline", "finance-revenue", "a"]


@pytest.mark.parametrize("scope", SCOPES)
def test_wi_m2_03_every_version_and_kind_of_a_scope_has_the_same_scope(scope):
    names = [dataset_ref("main", "genie_one_eval", scope, kind, version=hashlib.sha256(seed).hexdigest())
             for kind in ("target", "must_never_break") for seed in (b"v1", b"v2", b"v3")]
    names.append(dataset_ref("main", "genie_one_eval", scope, "target"))  # the plain name too
    names.append(dataset_ref("main", "genie_one_eval", scope, "must_never_break"))
    assert len(set(names)) == 8
    assert {dataset_scope(n) for n in names} == {scope.replace("-", "_")}
    assert [dataset_kind(n) for n in names] == ["target"] * 3 + ["must_never_break"] * 3 + ["target", "must_never_break"]
    assert [dataset_version(n) for n in names[:3]] == [hashlib.sha256(s).hexdigest()[:8] for s in (b"v1", b"v2", b"v3")]
    assert dataset_version(names[-1]) is None
    assert all(is_dataset_ref(n, "main", "genie_one_eval") for n in names)


def test_wi_m2_03_two_versions_of_a_set_share_its_experiment_and_another_set_has_its_own(fake_mlflow):
    """An experiment is a benchmark's. Two versions of one YAML set share its experiment (its key); a second
    YAML file of the same scope is another set, with its own."""
    f = fake_mlflow()
    w = _workspace()
    mnb_path = "/Volumes/main/genie_one_eval/question_sets/demo-never-break.yaml"
    w.fake_files.files[mnb_path] = _question_set(kind="must_never_break")
    _prepare(f, w=w)
    w.fake_files.files[QS_PATH] = _question_set(description="a second version")
    off = _cfg(clear_history=False)  # RUN_1 still runs, so the later runs opt out of clearing
    _prepare(f, off, w=w, run_id=RUN_2)
    _prepare(f, run_config(**{**off.__dict__, "question_set_ref": mnb_path}), w=w,
             run_id="5e3d1c2b-0a4f-4e6d-8c7b-9a8f7e6d5c4b")
    assert len(f.datasets) == 3
    assert set(f.experiments) == {f"{FOLDER}/{imported_key(QS_PATH)}", f"{FOLDER}/{imported_key(mnb_path)}"}
    first, second, other = (r["experiment_id"] for r in f.runs)
    assert first == second != other


# --- condition 4, the scope key <s> (question_set 1.5's four cases, F-073 review r1 P1-2) -------------
# The demo scope is demo-airline, so its key is demo_airline. Each case is prepared through the job's
# services with the wi_m2_03 fake, and must name its run, g1e.scope tag and context snapshot from the key,
# never from the YAML's dashed form. MX-1: its experiment is the benchmark's: a YAML set's own key, and a
# dataset set's (no set recorded here) the scope's key.

KEY = "demo_airline"
MNB_PATH = "/Volumes/main/genie_one_eval/question_sets/demo-never-break.yaml"
RUN_3, RUN_4, RUN_5, RUN_6 = ("5e3d1c2b-0a4f-4e6d-8c7b-9a8f7e6d5c4b", "6f4e2d3c-1b5a-4f7e-9d8c-0b9a8f7e6d5c",
                              "7a5f3e4d-2c6b-4a8f-8e9d-1c0b9a8f7e6d", "8b6a4f5e-3d7c-4b9a-9f0e-2d1c0b9a8f7e")


def _assert_on_the_key(f, run_ids, w, keys):
    """Each run in its benchmark's experiment, <folder>/<key> (keys: one per run, in order), with g1e.scope <s>, the
    run name from <s>, and the context snapshot's LoggedModel g1e-<s> with g1e.scope <s>."""
    assert set(f.experiments) == {f"{FOLDER}/{k}" for k in keys}, "expected one experiment per benchmark key"
    assert len(f.runs) == len(run_ids) == len(keys)
    for run_id, key, mlrun in zip(run_ids, keys, f.runs):
        experiment_id = f.experiments[f"{FOLDER}/{key}"]
        assert mlrun["experiment_id"] == experiment_id
        assert mlrun["tags"]["g1e.scope"] == KEY and mlrun["run_name"] == f"g1e-{KEY}-{run_id[:8]}"
        assert _run(w, run_id)["mlflow_experiment_id"] == experiment_id
    assert f.models and {(m.name, m.tags.get("g1e.scope")) for m in f.models} == {(f"g1e-{KEY}", KEY)}


@pytest.mark.parametrize("kind", ["target", "must_never_break"])
def test_wi_m2_03_case_1_a_yaml_launch_of_a_dashed_scope_is_named_from_its_key(fake_mlflow, kind):
    f = fake_mlflow()
    w = _workspace()
    path = QS_PATH if kind == "target" else MNB_PATH
    w.fake_files.files[MNB_PATH] = _question_set(kind="must_never_break")
    _, _, _, err = _prepare(f, run_config(**{**_cfg().__dict__, "question_set_ref": path}), w=w)
    assert err is None
    _assert_on_the_key(f, [RUN_1], w, [imported_key(path)])
    assert _run(w)["scope"] == "demo-airline"  # runs.scope keeps the YAML's form (question_set 1.5)


def test_wi_m2_03_case_2_several_versions_of_each_set_share_its_experiment(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    w.fake_files.files[MNB_PATH] = _question_set(kind="must_never_break")
    off = _cfg(clear_history=False)  # one run is still running, so the later runs opt out of clearing
    runs = []
    for i, (path, edit) in enumerate([(QS_PATH, None), (QS_PATH, "v2"), (MNB_PATH, None), (MNB_PATH, "v2")]):
        if edit:
            w.fake_files.files[path] = _question_set(kind="must_never_break" if path == MNB_PATH else "target",
                                                     description=edit)
        run_id = (RUN_1, RUN_2, RUN_3, RUN_4)[i]
        config = run_config(**{**(off if i else _cfg()).__dict__, "question_set_ref": path})
        _, _, _, err = _prepare(f, config, w=w, run_id=run_id)
        assert err is None, run_id
        runs.append(run_id)
    assert len(f.datasets) == 4 and {dataset_scope(n) for n in f.datasets} == {KEY}
    _assert_on_the_key(f, runs, w, [imported_key(QS_PATH), imported_key(QS_PATH), imported_key(MNB_PATH),
                                    imported_key(MNB_PATH)])


def test_wi_m2_03_case_3_a_rerun_of_a_listed_version_ref_is_named_from_its_key(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    _prepare(f, w=w)  # the YAML launch that wrote the version
    ref = json.loads(_run(w)["config_json"]).get("dataset_ref")
    assert ref == YAML_DATASET
    f.calls.clear()
    config = run_config(question_set_ref=ref, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER,
                       clear_history=False)
    _, _, _, err = _prepare(f, config, w=w, run_id=RUN_2)
    assert err is None
    assert "create_dataset" not in f.calls and "merge_records" not in f.calls  # no import
    # no set recorded for this dataset ref (the run start records it from the file, backend run_key): the dataset's own key
    _assert_on_the_key(f, [RUN_1, RUN_2], w, [imported_key(QS_PATH), KEY])
    assert _run(w, RUN_2)["scope"] == KEY  # a dataset-set run's runs.scope is the key


@pytest.mark.parametrize("plain", [DATASET, DATASET + "__must_never_break"])
def test_wi_m2_03_case_4_an_existing_plain_named_ref_is_named_from_its_key(fake_mlflow, plain):
    f = fake_mlflow()
    kind = "must_never_break" if plain.endswith("__must_never_break") else "target"
    ds = f.create_dataset(name=plain, experiment_id=None)
    ds.merge_records(records(load_question_set(_question_set(kind=kind)).question_set))
    w = _workspace()
    _prepare(f, w=w)  # a YAML launch of the same scope first: its set's experiment, not the plain dataset's
    f.calls.clear()
    config = run_config(question_set_ref=plain, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER,
                       clear_history=False)
    _, _, _, err = _prepare(f, config, w=w, run_id=RUN_2)
    assert err is None
    assert "create_dataset" not in f.calls and "merge_records" not in f.calls  # no import writes it
    _assert_on_the_key(f, [RUN_1, RUN_2], w, [imported_key(QS_PATH), KEY])


def test_wi_m2_03_a_scope_with_no_dash_is_its_own_key(fake_mlflow):
    from genie_one_eval.contracts.run import scope_key

    assert scope_key("convenience_store") == "convenience_store" and scope_key(KEY) == KEY  # idempotent
    f = fake_mlflow()
    w = _workspace()
    w.fake_files.files[QS_PATH] = _question_set(scope="convenience_store")
    _, _, _, err = _prepare(f, w=w)
    assert err is None and list(f.experiments) == [f"{FOLDER}/{imported_key(QS_PATH)}"]  # The set's key
    assert _run(w)["scope"] == "convenience_store"


@pytest.mark.parametrize("scope", ["finance--v1a2b3c4d", "finance__v1a2b3c4d", "finance-_v1a2b3c4d",
                                   "finance_-v1a2b3c4d", "a__v00000000b", "x--vdeadbeef"])
def test_wi_m2_03_a_scope_holding_the_version_suffix_is_refused_at_load(scope):
    raw = yaml.safe_dump({"schema_version": 1, "scope": scope, "kind": "target",
                          "questions": [{"id": "q1", "question": "x"}]}).encode()
    with pytest.raises(QuestionSetError) as err:
        load_question_set(raw)
    assert str(err.value) == "scope: must not contain __v and 8 hex characters" and err.value.path == "scope"


@pytest.mark.parametrize("scope", ["finance--v1a2b3c4", "finance--vabcdefgh", "finance-v1a2b3c4d",
                                   "finance__x1a2b3c4d", "v1a2b3c4d", "finance--v1a2b3"])
def test_wi_m2_03_a_scope_near_the_version_suffix_still_loads(scope):  # the refusal's near misses
    raw = yaml.safe_dump({"schema_version": 1, "scope": scope, "kind": "target",
                          "questions": [{"id": "q1", "question": "x"}]}).encode()
    try:
        loaded = load_question_set(raw).question_set.scope
    except QuestionSetError as exc:
        loaded = f"refused: {exc}"
    assert loaded == scope


@pytest.mark.parametrize("version", ["", "1a2b3c4d", "A" * 64, "g" * 64, "0" * 63, "0" * 65, None, 7])
def test_wi_m2_03_a_version_that_isnt_a_sha256_is_refused(version):
    with pytest.raises(ValueError, match=r"^version: "):
        version_tag(version)


@pytest.mark.parametrize("ref, ok", [
    (YAML_DATASET, True),
    (YAML_DATASET + "__must_never_break", True),
    ("main.genie_one_eval.dataset_" + "a" * 64 + "__v" + "0" * 8 + "__must_never_break", True),  # 93 after dataset_
    ("main.genie_one_eval.dataset_" + "a" * 65 + "__v" + "0" * 8, False),
    (DATASET + "__v1a2b3c4d__v1a2b3c4d", False),  # a scope holding a version of its own
    (DATASET + "__vABCDEF12", False),
    (DATASET + "__v1a2b3c4", True),  # 7 hex: no version suffix, so part of a plain scope
])
def test_wi_m2_03_a_versioned_name_is_a_valid_dataset_ref(ref, ok):
    assert is_dataset_ref(ref, "main", "genie_one_eval") is ok
    if ok:
        assert validate_question_set_ref(ref, "main", "genie_one_eval") == ref


def test_wi_m2_03_a_versioned_dataset_ref_runs_as_a_dataset_set_with_no_import(fake_mlflow):
    f = fake_mlflow()
    _seed_version(f)
    f.experiments[f"{FOLDER}/demo_airline"] = "100"
    w = _workspace()
    del w.fake_files.files[QS_PATH]  # no YAML at all
    config = run_config(question_set_ref=YAML_DATASET, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER)
    w, _, _, err = _prepare(f, config, w=w)
    assert err is None
    run = _run(w)
    assert (run["scope"], run["mlflow_experiment_id"]) == ("demo_airline", "100")
    assert json.loads(run["config_json"]).get("dataset_ref") == YAML_DATASET == run["question_set_ref"]
    assert "create_dataset" not in f.calls and "merge_records" not in f.calls


def test_wi_m2_03_no_folder_records_no_dataset_ref(fake_mlflow):
    f = fake_mlflow()
    w, _, _, err = _prepare(f, run_config(question_set_ref=QS_PATH, catalog="main", warehouse_id="wh-1"))
    assert err is None and "dataset_ref" not in json.loads(_run(w)["config_json"]) and f.calls == []


def test_wi_m2_03_a_repaired_prepare_keeps_the_dataset_ref(fake_mlflow):
    f = fake_mlflow()
    w, s, _, _ = _prepare(f)
    run_phase("prepare", RUN_1, _cfg(), s)
    assert json.loads(_run(w)["config_json"]).get("dataset_ref") == YAML_DATASET


def test_wi_m2_03_the_dataset_ref_is_written_with_the_version(fake_mlflow, monkeypatch):
    """uc 1.12: written with question_set_version, so a prepare that stops later still names it."""
    import genie_one_eval.pipeline as pipeline

    f = fake_mlflow()

    def stop(*a, **kw):
        raise PreflightError("reference_access forbidden")

    monkeypatch.setattr(pipeline, "_reference_preflight", stop)  # after the snapshot's dataset ref, before anything is asked
    w, _, _, err = _prepare(f)
    assert err is not None
    run = _run(w)
    assert run["question_set_version"] == pin_version(f.datasets[YAML_DATASET].rows)
    assert json.loads(run["config_json"]).get("dataset_ref") == YAML_DATASET


# --- the real store: MLflow 3.11.1, local SQLite, no workspace ------------------------------------


@pytest.fixture
def real_store(monkeypatch, tmp_path):
    previous = mlflow.get_tracking_uri()
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    try:
        yield mlflow.create_experiment("real-store", artifact_location=(tmp_path / "artifacts").as_uri())
    finally:
        mlflow.set_tracking_uri(previous)


def _real_name():
    return f"genie_one_eval__v{VERSION[:8]}"  # a name the local store accepts (no catalog)


def test_wi_m2_03_on_the_real_store_a_second_import_writes_nothing(real_store, monkeypatch):
    """The real store adds mlflow.user to each record and changes the digest on any merge, even an
    identical one; the second import of the same file must leave the digest as it was."""
    import genie_one_eval.datasets.mlflow_uc as uc

    monkeypatch.setattr(uc, "dataset_ref", lambda *a, **kw: _real_name())
    uc.import_question_set(_qs(), "main", "genie_one_eval", real_store, version=VERSION)
    first = mlflow.genai.get_dataset(name=_real_name())
    held = uc._rows(first.to_df())
    assert held and all("mlflow.user" in uc._doc(r["tags"]) for r in held)  # what the comparison must ignore
    uc.import_question_set(_qs(), "main", "genie_one_eval", real_store, version=VERSION)
    again = mlflow.genai.get_dataset(name=_real_name())
    assert (again.digest, again.dataset_id) == (first.digest, first.dataset_id)
    assert len(uc._rows(again.to_df())) == 3


def test_wi_m2_03_on_the_real_store_an_edited_version_is_refused(real_store, monkeypatch):
    import genie_one_eval.datasets.mlflow_uc as uc

    monkeypatch.setattr(uc, "dataset_ref", lambda *a, **kw: _real_name())
    uc.import_question_set(_qs(), "main", "genie_one_eval", real_store, version=VERSION)
    ds = mlflow.genai.get_dataset(name=_real_name())
    edited = records(_qs())[0]
    edited["expectations"]["reference_sql"] = "SELECT 2"
    ds.merge_records([edited])  # by hand, in the version's dataset
    digest = mlflow.genai.get_dataset(name=_real_name()).digest
    with pytest.raises(ValueError, match="^dataset_import: "):
        uc.import_question_set(_qs(), "main", "genie_one_eval", real_store, version=VERSION)
    assert mlflow.genai.get_dataset(name=_real_name()).digest == digest  # nothing written


def test_wi_m2_03_on_the_real_store_a_pins_version_is_its_records_and_moves_only_when_one_changes(real_store, monkeypatch):
    """G-REC-12."""
    import genie_one_eval.datasets.mlflow_uc as uc

    monkeypatch.setattr(uc, "dataset_ref", lambda *a, **kw: _real_name())
    uc.import_question_set(_qs(), "main", "genie_one_eval", real_store, version=VERSION)
    first, again = read_pinned(_real_name()), read_pinned(_real_name())
    assert first.digest == again.digest == uc.pin_version(records(_qs()))  # the store's mlflow.user tags don't count
    edited = records(_qs())[0]
    edited["expectations"]["reference_sql"] = "SELECT 2"
    first.dataset.merge_records([edited])
    assert read_pinned(_real_name()).digest not in (first.digest, "")


def test_wi_m2_03_a_pins_version_ignores_order_and_mlflows_own_tags_but_not_any_other_change():
    """G-REC-12."""
    import genie_one_eval.datasets.mlflow_uc as uc

    rows = records(_qs())
    tagged = [{**r, "tags": {**r["tags"], "mlflow.user": "someone"}} for r in rows]
    assert uc.pin_version(rows) == uc.pin_version(list(reversed(rows))) == uc.pin_version(tagged)
    for change in ({"inputs": {**rows[0]["inputs"], "question": "Another question?"}},
                   {"tags": {**rows[0]["tags"], "persona": "another"}},
                   {"expectations": {**rows[0]["expectations"], "reference_sql": "SELECT 2"}}):
        assert uc.pin_version([{**rows[0], **change}, *rows[1:]]) != uc.pin_version(rows)
    assert uc.pin_version(rows[1:]) != uc.pin_version(rows)


GOLDEN_ROWS = [
    {"inputs": {"question": "How many stores opened in 2024?", "question_id": "q01"},
     "expectations": {"reference_sql": "SELECT count(*) FROM stores WHERE year(opened) = 2024",
                      "expected_facts": ["12 stores"]},
     "tags": {"set_kind": "target", "persona": "analyst"}},
    {"inputs": {"question": "Which region sold most?", "question_id": "q02"},
     "expectations": {"expected_facts": ["West"]}, "tags": {"set_kind": "target"}},
]


def test_wi_m2_03_a_pins_version_is_its_golden_value():
    """G-REC-12, question_set 1.9: 8 hex characters. Changing this value is a contract change: every earlier
    run's version would match nothing (an MLflow or pandas upgrade that moves it is one too)."""
    import genie_one_eval.datasets.mlflow_uc as uc

    assert uc.pin_version(GOLDEN_ROWS) == "4a1a4d3f"


def test_wi_m2_03_a_pins_version_reads_numpy_as_its_values_and_refuses_what_isnt_json():
    """G-REC-12, question_set 1.9: never a ``str()`` of a cell (numpy's repr elides past 1,000 elements)."""
    from datetime import UTC, datetime
    from decimal import Decimal

    import genie_one_eval.datasets.mlflow_uc as uc
    import numpy as np

    def with_terms(terms):
        return [{**GOLDEN_ROWS[0], "expectations": {**GOLDEN_ROWS[0]["expectations"], "key_terms": terms}}]

    terms = [f"t{i}" for i in range(2000)]
    changed = [*terms[:1000], "changed", *terms[1001:]]
    assert uc.pin_version(with_terms(np.array(terms))) == uc.pin_version(with_terms(terms))
    assert uc.pin_version(with_terms(np.array(changed))) != uc.pin_version(with_terms(np.array(terms)))
    # Top-level cells are normalized before the JSON encoder. Nested arrays
    # must make it through the encoder itself without losing the middle value.
    original = uc.pin_version(with_terms([np.array(terms)]))
    assert original == uc.pin_version(with_terms([terms]))
    assert original != uc.pin_version(with_terms([np.array(changed)]))
    assert uc.pin_version(with_terms([np.int64(1)])) == uc.pin_version(with_terms([1])) != uc.pin_version(with_terms(["1"]))
    for bad, error in ((Decimal(1), TypeError), (datetime(2026, 1, 1, tzinfo=UTC), TypeError), (float("nan"), ValueError),
                       (np.float64("inf"), ValueError), ({1, 2}, TypeError)):
        with pytest.raises(error):
            uc.pin_version(with_terms([bad]))


# --- AC-WI-M2-03.12: no delete, ever ---------------------------------------------------------------

DELETE_NAMES = re.compile(r"delete_(?:dataset|records)\b")


def _sources(root: Path) -> list[Path]:
    """Every source file under ``root`` outside a tests directory (test fakes are the only exception)."""
    return sorted(p for p in root.rglob("*") if p.is_file() and p.suffix in (".py", ".yaml", ".yml", ".sql")
                  and "tests" not in p.relative_to(root).parts and "__pycache__" not in p.parts)


def dataset_delete_names(*roots: Path) -> list[str]:
    hits = []
    for root in roots:
        for path in _sources(root):
            for n, line in enumerate(path.read_text(errors="replace").splitlines(), 1):
                if DELETE_NAMES.search(line):
                    hits.append(f"{path.relative_to(root.parent)}:{n}")
    return hits


def test_wi_m2_03_no_engine_or_backend_source_names_a_dataset_delete():
    """Condition 1: neither name in any reference form (call, attribute, import, string, comment)
    outside a test fake, in the engine's package and in backend/."""
    roots = (ENGINE, REPO / "backend")
    assert all(r.is_dir() for r in roots)
    assert len(_sources(ENGINE)) > 50 and len(_sources(REPO / "backend")) > 20  # the scan saw the trees
    assert dataset_delete_names(*roots) == []


@pytest.mark.parametrize("code", ["ds.delete_records(ids)\n", "mlflow.genai.datasets.delete_dataset(name=n)\n",
                                  "from mlflow.genai.datasets import delete_dataset\n",
                                  "NAME = 'delete_records'\n"])
def test_wi_m2_03_the_delete_guard_finds_each_name_in_datasets(tmp_path, code):
    pkg = tmp_path / "genie_one_eval"
    (pkg / "datasets").mkdir(parents=True)
    (pkg / "datasets" / "planted.py").write_text(code)
    (pkg / "tests").mkdir()
    (pkg / "tests" / "fake.py").write_text("def delete_records(self, ids): ...\n")  # a test fake: allowed
    assert dataset_delete_names(pkg) == ["genie_one_eval/datasets/planted.py:1"]


def test_wi_m2_03_the_contract_forbids_dataset_deletes_everywhere():
    doc = load_yaml(REPO / "contracts/package/mlflow_conventions.yaml")
    assert {"genai.delete_dataset", "genai.datasets.delete_dataset"} <= set(doc["forbidden_everywhere"])


def test_wi_m2_03_the_deleting_sites_stay_the_two_deleters():
    from .test_s005_deletion_guard import DELETING_SITES

    assert DELETING_SITES == frozenset({("history.py", "_deleter"), ("history.py", "clear_as_group"),
                                        ("tracing/build.py", "replace_trace")})
