"""F-073, AC-WI-M2-03.9 to 03.11 and 03.13 (qa's test, written to fail first): after a YAML set is
re-imported, the pinned dataset matches the YAML it was imported from (question_set 1.3, the human's
option (c): one dataset per YAML version, written once, never deleted).

Each import and pin goes through prepare's own MLflow step, ``pipeline._snapshot_with_mlflow``. That
way the test pins exactly the dataset prepare imports and pins, by whatever name and arguments
prepare uses. Two names are patched:
- ``tracing.experiment.ensure_experiment`` returns the experiment ID, or records the scope it was
  given (the condition 4 test);
- ``datasets.mlflow_uc.read_pinned`` is wrapped: the real pin runs, the test keeps it, and the step
  stops there, before the context snapshot and the MLflow run.

The importer and the pin run against a fake MLflow dataset store that keeps records across imports
the way MLflow 3.11.1's store does (``SqlAlchemyStore.upsert_dataset_records``):

- a record is keyed by the SHA-256 of its ``inputs`` (``json.dumps(..., sort_keys=True)``), not by
  ``question_id``, so a reworded question is a new record and the old one stays;
- a record whose inputs match is merged: ``expectations`` and ``tags`` are ``dict.update``d, never
  replaced, and an empty dict leaves them as they are;
- a record the new import doesn't send is kept;
- the digest is computed from the name and the last update time, so every write changes it;
- ``to_df`` returns a DataFrame with MLflow's columns, ``dataset_record_id`` among them;
  ``delete_records`` deletes by those IDs.

Every write (create, merge, delete, a new experiment link) is logged in ``FakeStore.writes``, so
"writes nothing" is checked on the store, not on the engine's word.

The owner's fake (``tests/unit/test_wi_m2_03_datasets_and_experiment.py``, ``FakeDataset``) keys
by ``question_id`` and replaces the whole record, so it can't see a record that outlives its
question. The expected questions here are the YAML's own, parsed by the contract loader, never the
importer's output. The versioned name is qa's own: question_set 1.3's rule applied to the file's
bytes.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass

import pytest
import yaml

pytest.importorskip("genie_one_eval.datasets.mlflow_uc")

import mlflow.genai  # noqa: E402
import mlflow.genai.datasets  # noqa: E402
import pandas as pd  # noqa: E402

from genie_one_eval import pipeline  # noqa: E402
from genie_one_eval.contracts.question_set import load_question_set  # noqa: E402
from genie_one_eval.contracts.run import RunConfig, dataset_scope, imported_key  # noqa: E402
from genie_one_eval.datasets import mlflow_uc  # noqa: E402
from genie_one_eval.tracing import experiment as experiment_module  # noqa: E402
from genie_one_eval.tracing.experiment import experiment_path  # noqa: E402

CATALOG, SCHEMA, SCOPE, EXPERIMENT = "main", "genie_one_eval", "qa-yaml-match", "exp-1"
FOLDER = "/Users/qa-yaml-match@example.com/genie-one-eval"
YAML_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/question_sets/qa_yaml_match.yaml"
MNB = "__must_never_break"
_COLUMNS = ["inputs", "outputs", "expectations", "tags", "source_type", "source_id", "source",
            "created_time", "dataset_record_id"]


class FakeStore:
    """The tracking store's dataset tables, shared by every handle to a dataset."""

    def __init__(self):
        self.datasets: dict[str, FakeDataset] = {}
        self.clock = 1_000
        self.next_record = 0
        self.writes: list[tuple] = []  # (op, dataset name[, records sent])

    def tick(self) -> int:
        self.clock += 1
        return self.clock


class FakeDataset:
    def __init__(self, store: FakeStore, name: str, experiment_id: str):
        self._store, self.name = store, name
        self.dataset_id = f"d-{len(store.datasets) + 1}"
        self.experiment_ids = [experiment_id]
        self.rows: dict[str, dict] = {}  # input hash -> record
        self._digest(store.tick())

    def _digest(self, at: int) -> None:
        # MLflow: the digest covers the name and last_update_time, so any write changes it.
        self.digest = hashlib.sha256(f"{self.name}:{at}".encode()).hexdigest()[:16]

    def merge_records(self, records):
        records = records.to_dict("records") if isinstance(records, pd.DataFrame) else list(records)
        self._store.writes.append(("merge", self.name, len(records)))
        for r in records:
            key = hashlib.sha256(json.dumps(r.get("inputs", {}), sort_keys=True).encode()).hexdigest()
            existing = self.rows.get(key)
            if existing is None:
                self._store.next_record += 1
                self.rows[key] = {
                    "inputs": json.loads(json.dumps(r.get("inputs", {}))),
                    "outputs": None,
                    "expectations": json.loads(json.dumps(r.get("expectations"))) if r.get("expectations") else None,
                    "tags": dict(r.get("tags") or {}) or None,
                    "source_type": "HUMAN",
                    "source_id": None,
                    "source": None,
                    "created_time": self._store.clock,
                    "dataset_record_id": f"dr-{self._store.next_record}",
                }
                continue
            # SqlEvaluationDatasetRecord.merge: update, never replace; an empty dict changes nothing.
            if new := r.get("expectations"):
                existing["expectations"] = {**(existing["expectations"] or {}), **json.loads(json.dumps(new))}
            if new := r.get("tags"):
                existing["tags"] = {**(existing["tags"] or {}), **new}
        self._digest(self._store.tick())
        return self

    def delete_records(self, record_ids) -> int:
        self._store.writes.append(("delete_records", self.name))
        ids = set(record_ids)
        before = len(self.rows)
        self.rows = {k: r for k, r in self.rows.items() if r["dataset_record_id"] not in ids}
        if len(self.rows) != before:
            self._digest(self._store.tick())
        return before - len(self.rows)

    def to_df(self):
        if not self.rows:
            return pd.DataFrame(columns=_COLUMNS)
        return pd.DataFrame([json.loads(json.dumps(r)) for r in self.rows.values()])


@pytest.fixture
def store(monkeypatch, tmp_path):
    """The fake store patched onto the module attributes the engine (or a fix) can call. Any other
    MLflow call goes to an empty local store under tmp_path, never a workspace."""
    monkeypatch.setenv("MLFLOW_TRACKING_URI", (tmp_path / "mlruns").as_uri())
    fake = FakeStore()

    def get_dataset(name=None, dataset_id=None):
        found = fake.datasets.get(name) if name is not None else next(
            (d for d in fake.datasets.values() if d.dataset_id == dataset_id), None)
        if found is None:
            raise RuntimeError(f"dataset {name or dataset_id} not found")  # MLflow raises, not None
        return found

    def create_dataset(name=None, experiment_id=None, tags=None):
        assert name not in fake.datasets
        fake.writes.append(("create", name))
        fake.datasets[name] = FakeDataset(fake, name, experiment_id)
        return fake.datasets[name]

    def delete_dataset(name=None, dataset_id=None):
        d = get_dataset(name=name, dataset_id=dataset_id)
        fake.writes.append(("delete_dataset", d.name))
        del fake.datasets[d.name]

    def add_dataset_to_experiments(dataset_id, experiment_ids):
        d = get_dataset(dataset_id=dataset_id)
        linked = sorted(set(d.experiment_ids) | set(experiment_ids))
        if linked != sorted(d.experiment_ids):
            fake.writes.append(("link", d.name))
        d.experiment_ids = linked
        return d

    for module in (mlflow.genai, mlflow.genai.datasets):
        monkeypatch.setattr(module, "get_dataset", get_dataset, raising=False)
        monkeypatch.setattr(module, "create_dataset", create_dataset, raising=False)
        monkeypatch.setattr(module, "delete_dataset", delete_dataset, raising=False)
    monkeypatch.setattr(mlflow.genai.datasets, "add_dataset_to_experiments", add_dataset_to_experiments)
    return fake


# --- prepare's MLflow step, stopped right after the pin ------------------------------------------

class _Stop(BaseException):
    """Raised by the patched calls to stop prepare's step. Not an Exception, so the step's own
    ``except Exception`` (the mlflow_unavailable mapping) never turns it into a refusal."""


class FakeFiles:
    def __init__(self):
        self.files: dict[str, bytes] = {}

    def read_bytes(self, path: str) -> bytes:
        return self.files[path]


class FakeRuns:
    """The run row, for a prepare that reads or records it (a fix may record config_json.dataset_ref)."""

    def __init__(self):
        self.row = {"run_id": "r-qa", "config_json": "{}"}

    def get_run(self, run_id):
        return dict(self.row)

    def update_run(self, run_id, **fields):
        self.row.update(fields)

    def record_question_set_version(self, dataset_ref, question_set_ref, version, owners):
        """uc 1.55: prepare's record of the version's owners at import."""
        self.version_owners = (dataset_ref, list(owners or []))


@dataclass(frozen=True)
class YamlFile:
    raw: bytes
    loaded: object  # the contract loader's LoadedQuestionSet

    @property
    def question_set(self):
        return self.loaded.question_set

    @property
    def versioned_name(self) -> str:
        """question_set 1.3: dataset_<s>__v<sha8>[__must_never_break], <sha8> the first 8 hex
        characters (lower case) of the file's SHA-256, - written as _. qa's own, from the bytes."""
        sha8 = hashlib.sha256(self.raw).hexdigest()[:8]
        name = f"{CATALOG}.{SCHEMA}.dataset_{self.question_set.scope.replace('-', '_')}__v{sha8}"
        return name + (MNB if self.question_set.kind == "must_never_break" else "")


@pytest.fixture
def prepare(store, monkeypatch):
    """``prepare(yaml_file)`` runs prepare's MLflow step on a YAML set with a folder and returns the
    pinned dataset (``read_pinned``'s result, before the step goes on)."""
    files, pins = FakeFiles(), []
    real_pin = mlflow_uc.read_pinned

    def pin_then_stop(name):
        pins.append(real_pin(name))
        raise _Stop

    monkeypatch.setattr(experiment_module, "ensure_experiment", lambda folder, scope: EXPERIMENT)
    monkeypatch.setattr(experiment_module, "activate", lambda experiment_id: None)  # mlflow_conventions 1.14
    monkeypatch.setattr(mlflow_uc, "read_pinned", pin_then_stop)

    def run(f: YamlFile):
        files.files[YAML_PATH] = f.raw
        config = RunConfig(question_set_ref=YAML_PATH, catalog=CATALOG, schema=SCHEMA, experiment_folder=FOLDER)
        services = pipeline.Services(store=FakeRuns(), files=files)
        before = len(pins)
        with pytest.raises(_Stop):
            pipeline._snapshot_with_mlflow("r-qa", config, services)
        assert len(pins) == before + 1, "prepare's step stopped before its pin"
        return pins[-1]

    run.real_pin = real_pin
    return run


def _q(qid: str, text: str, **fields) -> dict:
    return {"id": qid, "question": text, **fields}


def _yaml(questions: list[dict], kind: str = "target", scope: str = SCOPE) -> YamlFile:
    doc = {"schema_version": 1, "scope": scope, "kind": kind, "questions": questions}
    raw = yaml.safe_dump(doc, sort_keys=False).encode()
    return YamlFile(raw, load_question_set(raw))


Q01 = _q("q01", "How many flights left SFO in May?", reference_sql="SELECT 1",
         expected_facts=["412 flights"], key_terms=["SFO"],
         expected_sources=[{"kind": "table_or_metric_view", "ref": "demo.gold.flights"}],
         expected_route={"kind": "table_or_metric_view", "ref": "demo.gold.flights"})
Q02 = _q("q02", "Which carrier had the most delays?", reference_sql="SELECT 2", persona="ops")
Q03 = _q("q03", "What was the load factor on JFK-LAX?", reference_sql="SELECT 3",
         expected_facts=["87%"], order_sensitive=True, rows_match="exact")


def _shape(questions) -> dict:
    return {q.id: q.model_dump(mode="json") for q in questions}


def _expected(f: YamlFile) -> dict:
    return _shape(f.question_set.questions)


# --- AC-WI-M2-03.9: a removed question ---------------------------------------------------------

@pytest.mark.parametrize("kind", ["target", "must_never_break"])
def test_wi_m2_03_9_a_question_removed_from_the_yaml_is_not_in_the_next_pin(prepare, kind):
    first = prepare(_yaml([Q01, Q02, Q03], kind))
    assert sorted(_shape(first.questions)) == ["q01", "q02", "q03"]  # the control: all three pinned

    second_yaml = _yaml([Q01, Q03], kind)
    second = prepare(second_yaml)

    assert "q02" not in _shape(second.questions), "the removed question is still in the pinned dataset"
    assert _shape(second.questions) == _expected(second_yaml)
    assert second.digest != first.digest


def test_wi_m2_03_9_removing_every_question_but_one_pins_only_that_one(prepare):
    prepare(_yaml([Q01, Q02, Q03]))
    last_yaml = _yaml([Q03])
    pinned = prepare(last_yaml)
    assert _shape(pinned.questions) == _expected(last_yaml)


def test_wi_m2_03_9_a_removed_question_stays_out_after_a_third_import(prepare):
    prepare(_yaml([Q01, Q02, Q03]))
    prepare(_yaml([Q01, Q03]))
    third_yaml = _yaml([Q01, Q03])  # the same file again: nothing comes back
    pinned = prepare(third_yaml)
    assert _shape(pinned.questions) == _expected(third_yaml)


def test_wi_m2_03_9_a_reworded_question_pins_once_with_the_new_text(prepare):
    # MLflow keys records by inputs, and the question text is an input: the old wording is a
    # record the new YAML no longer has, the same as a removed question.
    prepare(_yaml([Q01, Q02]))
    reworded_yaml = _yaml([Q01, {**Q02, "question": "Which carrier had the most delayed departures?"}])
    pinned = prepare(reworded_yaml)
    assert _shape(pinned.questions) == _expected(reworded_yaml)


def test_wi_m2_03_9_the_other_kind_of_the_scope_is_untouched(prepare):
    # Re-importing the target set never takes a must_never_break question away: the kinds are
    # separate datasets (question_set 1.2), and from 1.3 so is each version.
    mnb_yaml = _yaml([Q02], "must_never_break")
    mnb_name = prepare(mnb_yaml).name
    prepare(_yaml([Q01, Q03]))
    prepare(_yaml([Q01]))
    mnb = prepare.real_pin(mnb_name)
    assert _shape(mnb.questions) == _expected(mnb_yaml)


# --- AC-WI-M2-03.10: changed expectations ------------------------------------------------------

CHANGES = {
    "reference_sql": {"reference_sql": "SELECT 1 AS changed"},
    "expected_facts": {"expected_facts": ["398 flights"]},
    "expected_facts_dropped": {"expected_facts": []},
    "key_terms_dropped": {"key_terms": []},
    "expected_sources": {"expected_sources": [{"kind": "page", "ref": "pages/flights"}]},
    "expected_route_dropped": {"expected_route": None},
    "order_sensitive": {"order_sensitive": True},
    "rows_match": {"rows_match": "exact"},
    "persona": {"persona": "analyst"},
}


@pytest.mark.parametrize("change", sorted(CHANGES))
def test_wi_m2_03_10_a_changed_expectation_is_what_the_next_pin_carries(prepare, change):
    prepare(_yaml([Q01, Q02]))
    edited = {k: v for k, v in {**Q01, **CHANGES[change]}.items() if v is not None}
    edited_yaml = _yaml([edited, Q02])
    pinned = prepare(edited_yaml)
    assert _shape(pinned.questions) == _expected(edited_yaml)


def test_wi_m2_03_10_removed_and_changed_in_one_edit(prepare):
    prepare(_yaml([Q01, Q02, Q03]))
    edited_yaml = _yaml([{**Q03, "expected_facts": ["86%"], "rows_match": "projection"}, Q01])
    pinned = prepare(edited_yaml)
    assert _shape(pinned.questions) == _expected(edited_yaml)


# --- AC-WI-M2-03.11: one dataset per YAML version, by question_set 1.3's name --------------------

@pytest.mark.parametrize("kind", ["target", "must_never_break"])
def test_wi_m2_03_11_prepare_writes_and_pins_only_each_versions_dataset(prepare, store, kind):
    v1, v2 = _yaml([Q01, Q02, Q03], kind), _yaml([Q01, Q03], kind)
    assert prepare(v1).name == v1.versioned_name
    assert prepare(v2).name == v2.versioned_name
    assert sorted(store.datasets) == sorted([v1.versioned_name, v2.versioned_name]), "a dataset other than the versions' was written"
    written = {w[1] for w in store.writes}
    assert written == {v1.versioned_name, v2.versioned_name}
    assert not any(op.startswith("delete") for op, *_ in store.writes)  # condition 1: never deleted
    assert all(d.experiment_ids == [EXPERIMENT] for d in store.datasets.values())


# --- AC-WI-M2-03.11, condition 2: written once, refused if it holds any other record --------------

def _seed(store: FakeStore, name: str, rows: list[dict]) -> FakeDataset:
    """A version's dataset as an earlier import (or a person) left it, written straight to the store."""
    store.datasets[name] = d = FakeDataset(store, name, EXPERIMENT)
    if rows:
        d.merge_records(rows)
    store.writes.clear()
    return d


V = [Q01, Q02, Q03]
OTHER_FILE = [_q("q01", "A question from another file?", reference_sql="SELECT 9")]


def _edit(rows: list[dict], part: str, key: str, value) -> list[dict]:
    rows = json.loads(json.dumps(rows))
    rows[0][part] = {**(rows[0][part] or {}), key: value}
    return rows


OTHER_RECORDS = {
    # each: this YAML's version dataset already holds a record that isn't one of this YAML's
    "an extra question": lambda rows: rows + mlflow_uc.records(_yaml(V + [_q("q99", "Added by hand?")]).question_set)[-1:],
    "an edited expectation": lambda rows: _edit(rows, "expectations", "reference_sql", "SELECT 1 AS edited"),
    "an edited persona tag": lambda rows: _edit(rows, "tags", "persona", "edited"),
    "a record of the other kind": lambda rows: _edit(rows, "tags", "set_kind", "must_never_break"),
    "a record with no tags": lambda rows: [{**rows[0], "tags": None}] + rows[1:],
    "another file with the same sha8": lambda rows: mlflow_uc.records(_yaml(OTHER_FILE).question_set),
}


@pytest.mark.parametrize("case", sorted(OTHER_RECORDS))
def test_wi_m2_03_11_a_version_holding_any_other_record_is_refused_and_nothing_written(prepare, store, case):
    f = _yaml(V)
    seeded = _seed(store, f.versioned_name, OTHER_RECORDS[case](mlflow_uc.records(f.question_set)))
    rows_before, digest_before = seeded.to_df().to_dict("records"), seeded.digest

    with pytest.raises(pipeline.PreflightError) as refused:
        prepare(f)

    assert re.fullmatch(r"mlflow_unavailable:dataset_import [A-Za-z_][A-Za-z0-9_]*", str(refused.value)), (
        f"not refused at the import, by class only: {refused.value}")
    assert store.writes == [], f"a refused import wrote {store.writes}"
    assert sorted(store.datasets) == [f.versioned_name]
    assert seeded.to_df().to_dict("records") == rows_before and seeded.digest == digest_before


def test_wi_m2_03_11_a_complete_version_is_pinned_with_no_write(prepare, store):
    """The control: every record is this YAML's, so nothing is written and the digest and
    dataset_id stay. The pin's version is its records' (question_set 1.8), never the moving digest."""
    f = _yaml(V)
    seeded = _seed(store, f.versioned_name, mlflow_uc.records(f.question_set))
    digest_before = seeded.digest
    pinned = prepare(f)
    assert store.writes == [], f"a complete version was written: {store.writes}"
    assert seeded.digest == digest_before
    assert (pinned.name, pinned.dataset_id, pinned.digest) == (
        f.versioned_name, seeded.dataset_id, mlflow_uc.pin_version(seeded.to_df().to_dict("records")))
    assert _shape(pinned.questions) == _expected(f)


def test_wi_m2_03_11_a_partial_earlier_import_is_completed_with_only_the_missing_records(prepare, store):
    f = _yaml(V)
    _seed(store, f.versioned_name, mlflow_uc.records(f.question_set)[:1])
    pinned = prepare(f)
    assert store.writes == [("merge", f.versioned_name, 2)], f"expected one merge of the 2 missing records: {store.writes}"
    assert pinned.name == f.versioned_name and _shape(pinned.questions) == _expected(f)


# --- AC-WI-M2-03.13, condition 4: one experiment per scope ---------------------------------------

@pytest.mark.parametrize("scope", ["qa_yaml_match", "qa-yaml-match"])
def test_wi_m2_03_13_every_version_and_kind_of_a_set_shares_its_one_experiment(store, monkeypatch, scope):
    """Prepare's own choice of experiment (the benchmark's key, not the scope's), for a YAML run of three versions
    of each kind and for a run on each of those versions' datasets, which the run start records with the set's key
    (benchmarks.run_key through file_of_version). All of them are the set's experiment. The scope's two plain names (the
    datasets left on dev before 1.3) no file imported: they keep the scope's experiment, as a dataset set's own key."""
    asked: list[str] = []

    def record_then_stop(folder, key_given):
        asked.append(experiment_path(folder, key_given))
        raise _Stop

    monkeypatch.setattr(experiment_module, "ensure_experiment", record_then_stop)
    files = FakeFiles()
    versions = [_yaml(qs, kind, scope) for kind in ("target", "must_never_break") for qs in ([Q01], [Q01, Q02], V)]
    plain = f"{CATALOG}.{SCHEMA}.dataset_{scope.replace('-', '_')}"
    set_key = {"benchmark_key": imported_key(YAML_PATH)}
    refs = ([(YAML_PATH, f, None) for f in versions] + [(f.versioned_name, None, set_key) for f in versions]
            + [(plain, None, None), (plain + MNB, None, None)])
    for ref, f, recorded in refs:
        if f is not None:
            files.files[YAML_PATH] = f.raw
        store_runs = FakeRuns()
        store_runs.row["config_json"] = json.dumps(recorded or {})
        config = RunConfig(question_set_ref=ref, catalog=CATALOG, schema=SCHEMA, experiment_folder=FOLDER)
        with pytest.raises(_Stop):
            pipeline._snapshot_with_mlflow("r-qa", config, pipeline.Services(store=store_runs, files=files))
    assert len(asked) == len(refs)
    by_experiment: dict[str, list[str]] = {}
    for (ref, f, _), path in zip(refs, asked):
        by_experiment.setdefault(path, []).append(f.versioned_name + " (YAML)" if f else ref)
    set_path = experiment_path(FOLDER, imported_key(YAML_PATH))
    assert set(by_experiment) == {set_path, experiment_path(FOLDER, scope.replace("-", "_"))}, by_experiment
    assert len(by_experiment[set_path]) == len(versions) * 2
    assert {dataset_scope(f.versioned_name) for f in versions} == {dataset_scope(plain)}


# --- control: the store fake behaves like MLflow's --------------------------------------------

def test_wi_m2_03_qa_fake_store_keeps_records_across_imports_as_mlflow_does(store):
    """The fake itself, pinned to MLflow 3.11.1's upsert, so a green run above can't come from a
    forgiving fake."""
    d = mlflow.genai.create_dataset(name="main.genie_one_eval.dataset_x", experiment_id=EXPERIMENT)
    d.merge_records([{"inputs": {"question_id": "a", "question": "A?"}, "expectations": {"k": 1, "j": 2}}])
    first = d.digest
    d.merge_records([{"inputs": {"question_id": "a", "question": "A?"}, "expectations": {"k": 3}},
                     {"inputs": {"question_id": "a", "question": "A2?"}, "expectations": {"k": 4}}])
    rows = d.to_df().to_dict("records")
    assert len(rows) == 2  # keyed by inputs: the reworded one is a second record
    by_text = {r["inputs"]["question"]: r for r in rows}
    assert by_text["A?"]["expectations"] == {"k": 3, "j": 2}  # merged, not replaced
    assert d.digest != first
    assert d.delete_records([by_text["A2?"]["dataset_record_id"]]) == 1
    assert [r["inputs"]["question"] for r in d.to_df().to_dict("records")] == ["A?"]
    assert [w[0] for w in mlflow.genai.datasets.get_dataset(name=d.name)._store.writes] == [
        "create", "merge", "merge", "delete_records"]  # every write is logged
