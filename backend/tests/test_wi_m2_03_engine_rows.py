"""review r1 P1-1, the reviewer's check: run rows the engine's prepare writes, through the
backend's version labels, names, list and compare (api 1.13, uc 1.12, question_set 1.4).

Every row comes from ``genie_one_eval.pipeline._prepare`` (``_g1e_engine_rows``), with each
pinned dataset's MLflow digest deliberately unlike its file's SHA-256. Two versions of one
scope, for each kind, each as: registered YAML runs (equal and different digests), a dataset-set
re-run of the version's dataset, and a YAML run with no folder. Every ordered pair is
compared: the same version gives 200, another gives the 409 naming both labels.
"""

from __future__ import annotations

import hashlib
import json
from itertools import permutations

import pytest

from backend.tests._g1e_engine_rows import prepared_row, sha8, yaml_bytes
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    CATALOG,
    QS_DIR,
    SCHEMA,
    contract,
    g1e,
    validate_against,
)

SCOPE = "finance-revenue"
P1, P2 = f"{QS_DIR}/f1.yaml", f"{QS_DIR}/f2.yaml"
FOLDER = "/Users/app/genie-one-eval"
DIGEST_A, DIGEST_B, DIGEST_C = "d1d1d1d1", "d2d2d2d2", "d3d3d3d3"


def rid(n: int) -> str:
    return f"{n:08x}-0000-4000-8000-00000000e000"


def _insert(wh, n: int, prepared, ref: str) -> str:
    row = prepared.row
    wh.insert("runs", run_id=rid(n), scope=row.get("scope"), question_set_ref=ref,
              question_set_version=row.get("question_set_version"), status="succeeded",
              phase="publish", triggered_by="admin@example.com", eval_identity="app", repeats=2,
              config_json=row["config_json"], job_run_id=None,
              mlflow_experiment_id=row.get("mlflow_experiment_id"),
              mlflow_run_id=row.get("mlflow_run_id"),
              started_at=f"2026-11-03T10:{n:02d}:00+00:00", finished_at=None, cost_json=None,
              error=None)
    for qid in prepared.question_ids:
        wh.insert("questions", run_id=rid(n), question_id=qid, kind=prepared.kind,
                  question=f"Question {qid}?", expectations_json=None, persona="default")
    return rid(n)


@pytest.fixture(params=["target", "must_never_break"])
def engine_runs(request, g1e):
    """Eight runs prepare wrote, by name, and each one's expected version group."""
    kind = request.param
    g1e.warehouse.create_contract_tables()
    files = {P1: yaml_bytes(SCOPE, kind, [("q1", "How much revenue?"), ("q2", "Which region?")]),
             P2: yaml_bytes(SCOPE, kind, [("q1", "How much revenue?"), ("q2", "Which country?")])}
    common = {"catalog": CATALOG, "schema": SCHEMA, "files": files}
    mp = g1e.monkeypatch

    def prep(n, ref, **kwargs):
        return prepared_row(mp, rid(n), ref=ref, **common, **kwargs)

    a = prep(1, P1, folder=FOLDER, digest=DIGEST_A)
    name_1 = json.loads(a.row["config_json"])["dataset_ref"]
    b = prep(2, P2, folder=FOLDER, digest=DIGEST_A)  # another version, an equal digest
    name_2 = json.loads(b.row["config_json"])["dataset_ref"]
    rows = {
        "yaml_1": (a, P1, 1),
        "yaml_2": (b, P2, 2),
        "yaml_1_again": (prep(3, P1, folder=FOLDER, digest=DIGEST_B), P1, 1),  # another digest
        "yaml_2_again": (prep(4, P2, folder=FOLDER, digest=DIGEST_C), P2, 2),
        "rerun_1": (prep(5, name_1, folder=FOLDER, digest=DIGEST_A, pin_source=P1), name_1, 1),
        "rerun_2": (prep(6, name_2, folder=FOLDER, digest=DIGEST_C, pin_source=P2), name_2, 2),
        "no_folder_1": (prep(7, P1, folder=None), P1, 1),
        "no_folder_2": (prep(8, P2, folder=None), P2, 2),
    }
    ids = {}
    for n, (key, (prepared, ref, _)) in enumerate(rows.items(), start=1):
        ids[key] = _insert(g1e.warehouse, n, prepared, ref)
    g1e.engine = {"kind": kind, "files": files, "rows": rows, "ids": ids,
                  "names": (name_1, name_2),
                  "labels": {1: f"v{sha8(files[P1])}", 2: f"v{sha8(files[P2])}"}}
    return g1e


def test_wi_m2_03_engine_rows_record_a_digest_unlike_the_file_sha(engine_runs):
    e = engine_runs.engine
    suffix = "__must_never_break" if e["kind"] == "must_never_break" else ""
    for key, (prepared, _, group) in e["rows"].items():
        version = prepared.row["question_set_version"]
        file_sha = hashlib.sha256(e["files"][P1 if group == 1 else P2]).hexdigest()
        if key.startswith("no_folder"):
            assert version == file_sha, key  # _snapshot_yaml: the file's SHA-256
            assert "dataset_ref" not in json.loads(prepared.row["config_json"]), key
        else:
            assert version in (DIGEST_A, DIGEST_B, DIGEST_C) and version[:8] != file_sha[:8], key
            assert json.loads(prepared.row["config_json"])["dataset_ref"] == e["names"][group - 1]
    for group, name in enumerate(e["names"], start=1):
        assert name == (f"{CATALOG}.{SCHEMA}.dataset_finance_revenue__"
                        f"{e['labels'][group]}{suffix}")


def test_wi_m2_03_engine_rows_compare_by_their_labels(engine_runs):
    e = engine_runs.engine
    document = contract("api/openapi.yaml")
    for first, second in permutations(e["rows"], 2):
        g1, g2 = e["rows"][first][2], e["rows"][second][2]
        response = engine_runs.get(f"/runs/{e['ids'][first]}/compare?with={e['ids'][second]}")
        if g1 == g2:
            assert response.status_code == 200, (first, second, response.text)
            validate_against(document, "RunComparison", response.json())
        else:
            assert response.status_code == 409, (first, second)
            assert response.json() == {"detail": (
                f"These runs used different versions of {SCOPE} ({e['labels'][g1]} and "
                f"{e['labels'][g2]}), so they aren't compared like for like.")}, (first, second)


def test_wi_m2_03_engine_rows_names_in_the_list_and_detail(engine_runs):
    e = engine_runs.engine
    labels = e["labels"]
    expected = {
        "yaml_1": f"f1 ({labels[1]})", "yaml_1_again": f"f1 ({labels[1]})",
        "no_folder_1": f"f1 ({labels[1]})", "rerun_1": f"{SCOPE} ({labels[1]})",
        "yaml_2": f"f2 ({labels[2]})", "yaml_2_again": f"f2 ({labels[2]})",
        "no_folder_2": f"f2 ({labels[2]})", "rerun_2": f"{SCOPE} ({labels[2]})",
    }
    listed = {r["run_id"]: r["question_set_name"] for r in engine_runs.get("/runs").json()}
    assert {key: listed[e["ids"][key]] for key in expected} == expected
    for key, name in expected.items():
        detail = engine_runs.get(f"/runs/{e['ids'][key]}").json()
        assert detail["run"]["question_set_name"] == name, key


def test_wi_m2_03_engine_rows_list_each_version_once(engine_runs):
    e = engine_runs.engine
    name_1, name_2 = e["names"]
    datasets = [q for q in engine_runs.get("/question-sets").json() if q["source"] == "dataset"]
    # The second version was first pinned later, so it comes first.
    assert [(d["ref"], d["name"]) for d in datasets] == [
        (name_2, f"{SCOPE} ({e['labels'][2]})"), (name_1, f"{SCOPE} ({e['labels'][1]})")]
    assert {d["kind"] for d in datasets} == {e["kind"]}
