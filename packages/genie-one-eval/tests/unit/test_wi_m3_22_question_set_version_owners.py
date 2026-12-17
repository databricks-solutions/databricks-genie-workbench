"""F-104, uc 1.55 question_set_versions: prepare records a YAML
version's owners with the version when it imports it to its dataset, written once, so a run pinned to that dataset is
owned by that version's owners. MLflow is the wi_m2_03 fake; question sets are synthetic."""

import hashlib
import json

from genie_one_eval.store.ddl import QUESTION_SET_VERSIONS, TABLES

from .test_wi_m1_08_job_phases import QS_PATH, RUN_2, _question_set
from .test_wi_m2_03_datasets_and_experiment import DATASET, fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m2_03_versions import _prepare, _workspace

OWNERS = ["group:finance-curators", "user:dana@example.com"]


def _versions(w) -> list[dict]:
    try:
        return w.engine.table("question_set_versions").rows
    except KeyError:
        return []


def _with_owners(owners):
    w = _workspace()
    w.fake_files.files[QS_PATH] = _question_set(owners=owners)
    return w, hashlib.sha256(w.fake_files.files[QS_PATH]).hexdigest()


def test_wi_m3_22_the_table_is_the_engines():
    assert QUESTION_SET_VERSIONS in TABLES
    assert QUESTION_SET_VERSIONS.primary_key == ("dataset_ref",)


def test_wi_m3_22_prepare_records_the_versions_owners_with_its_dataset(fake_mlflow):
    w, version = _with_owners(OWNERS)
    w, _, _, err = _prepare(fake_mlflow(), w=w)
    assert err is None
    (row,) = _versions(w)
    assert row["dataset_ref"] == f"{DATASET}__v{version[:8]}"
    assert (row["question_set_ref"], row["question_set_version"]) == (QS_PATH, version)
    assert json.loads(row["owners_json"]) == OWNERS


def test_wi_m3_22_a_version_with_no_owners_records_an_empty_list(fake_mlflow):
    w, _ = _with_owners(None)
    w.fake_files.files[QS_PATH] = _question_set()
    w, _, _, err = _prepare(fake_mlflow(), w=w)
    assert err is None
    (row,) = _versions(w)
    assert json.loads(row["owners_json"]) == []


def test_wi_m3_22_a_second_run_of_the_version_keeps_its_one_row(fake_mlflow):
    f = fake_mlflow()
    w, _ = _with_owners(OWNERS)
    w, _, _, err = _prepare(f, w=w)
    assert err is None
    w, _, _, err = _prepare(f, w=w, run_id=RUN_2)
    assert err is None
    assert len(_versions(w)) == 1
