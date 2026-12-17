"""Run rows as the engine's prepare writes them (the reviewer's check).

``prepared_row`` runs ``genie_one_eval.pipeline._prepare`` itself on a YAML file or a dataset
ref, with fakes only at its boundaries: MLflow (the import, the pin, the run), the experiment,
the context snapshot, history clearing, the reference preflight and the probe. So the scope,
``question_set_version`` and ``config_json`` (``experiment_folder``, ``dataset_ref``) are the
ones prepare records: on a registered YAML run, ``question_set_version`` is the pinned
dataset's digest (pipeline.py ``_snapshot_with_mlflow``), never the file's SHA-256; on a
no-folder YAML run it's the file's SHA-256 (``_snapshot_yaml``).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

import pytest
import yaml


@dataclass
class Prepared:
    row: dict  # the runs columns prepare wrote
    kind: str
    question_ids: list[str]


class _Files:
    def __init__(self, files: dict[str, bytes]):
        self.files = files

    def read_bytes(self, path: str) -> bytes:
        return self.files[path]


class _NoSql:
    """The store's executor for these curated runs: prepare re-executes only a generated item's golden route
   , so a curated run sends it nothing, and a call would be a fault this fake must not hide."""

    def execute(self, *args, **kwargs):
        raise AssertionError("prepare ran SQL for a curated question")


class _Runs:
    """The runs row and question rows, as the engine's Store protocol reads and writes them."""

    def __init__(self, run_id: str):
        self.row = {"run_id": run_id, "config_json": json.dumps({"schema_version": 1})}
        self.kind, self.question_ids = None, []
        self.executor = _NoSql()  # the Store protocol's executor (pipeline.py re-executes keys through it)

    def get_run(self, run_id):
        return dict(self.row)

    def update_run(self, run_id, **fields):
        self.row.update(fields)

    def upsert_questions(self, run_id, kind, questions):
        self.kind, self.question_ids = kind, [q.id for q in questions]

    def questions(self, run_id):
        return []  # the preflight and probe are faked, so nothing reads them back

    def observations(self, run_id):
        return []

    def runs_in_progress(self, eval_identity, *, since, exclude_run_id):
        return []  # one run at a time: prepare stops a run while another of its identity is running

    def record_question_set_version(self, dataset_ref, question_set_ref, version, owners):
        self.version_owners = (dataset_ref, list(owners or []))  # uc 1.55: prepare's import record


def yaml_bytes(scope: str, kind: str, questions: list[tuple[str, str]]) -> bytes:
    return yaml.safe_dump({"schema_version": 1, "scope": scope, "kind": kind,
                           "questions": [{"id": i, "question": q} for i, q in questions]}).encode()


def sha8(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()[:8]


def prepared_row(monkeypatch, run_id: str, *, ref: str, catalog: str, schema: str,
                 files: dict[str, bytes], folder: str | None, digest: str = "",
                 pin_source: str | None = None) -> Prepared:
    """prepare's run row for ``ref``. ``digest`` is the pinned dataset's digest MLflow returns;
    ``pin_source`` is the volume path whose YAML a dataset ref's records come from."""
    pytest.importorskip("genie_one_eval")
    from genie_one_eval import pipeline
    from genie_one_eval.contracts.run import RunConfig
    from genie_one_eval.datasets import mlflow_uc
    from genie_one_eval.datasets.yaml import load_question_set
    from genie_one_eval.scorers import run as run_module
    from genie_one_eval.tracing import experiment as experiment_module

    def read_pinned(name):
        loaded = load_question_set(files[pin_source or ref])
        return mlflow_uc.PinnedDataset(name=name, dataset_id=f"ds-{name.rsplit('.', 1)[-1]}",
                                       digest=digest, kind=loaded.question_set.kind,
                                       questions=list(loaded.question_set.questions))

    with monkeypatch.context() as m:
        m.setattr(experiment_module, "ensure_experiment", lambda folder_, scope: "exp-1")
        m.setattr(experiment_module, "activate", lambda experiment_id: None)  # mlflow_conventions 1.14
        m.setattr(mlflow_uc, "import_question_set", lambda *a, **k: None)
        m.setattr(mlflow_uc, "read_pinned", read_pinned)
        m.setattr(run_module, "open_run", lambda *a, **k: f"mlflow-{run_id}")
        m.setattr(pipeline, "_context_snapshot", lambda *a, **k: ({"model_id": "m-1"}, None))
        m.setattr(pipeline, "_reference_preflight", lambda *a, **k: [])
        # These rows test the run row's shape. A dataset run's zone is read from its scope (5.2, uc 1.39), which
        # has its own tests in the genie-one-eval unit suite; this fake warehouse keeps no scopes table.
        m.setattr(pipeline, "_run_zone", lambda run_id, config, s: "unset")
        # (C2a): prepare neither clears nor probes as the app; each asking run does both, as its group.
        runs = _Runs(run_id)
        config = RunConfig(question_set_ref=ref, catalog=catalog, schema=schema,
                           experiment_folder=folder)
        pipeline._prepare(run_id, config, pipeline.Services(store=runs, files=_Files(files)))
    return Prepared(row=runs.row, kind=runs.kind, question_ids=runs.question_ids)
