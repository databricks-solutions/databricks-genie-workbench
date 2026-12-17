""", app-backend's part: GET /question-sets lists the
evaluation datasets runs have used, from Delta (`runs`, `questions`), never through MLflow
, and POST /runs takes the dataset names it lists.
"""

from __future__ import annotations

import ast
import inspect

import pytest

from backend.services import genie_one_eval_question_sets as question_sets
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    CATALOG,
    QS_DIR,
    RUN_A,
    RUN_B,
    RUN_C,
    SCHEMA,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_m2_fixtures import insert_questions, insert_run

RUN_D = "44444444-4444-4444-8444-444444444444"
FINANCE = f"{CATALOG}.{SCHEMA}.dataset_finance_revenue"
SUPPORT = f"{CATALOG}.{SCHEMA}.dataset_support"
VALID_SET = b"""schema_version: 1
scope: finance-revenue
kind: target
questions:
  - id: q1
    question: What was net revenue last quarter?
"""


@pytest.fixture
def sets(g1e):
    g1e.warehouse.create_contract_tables()
    g1e.ws.files_content = {f"{QS_DIR}/finance.yaml": VALID_SET}
    return g1e


def _listed(rig) -> list[dict]:
    response = rig.get("/question-sets")
    assert response.status_code == 200, response.text
    body = response.json()
    for item in body:
        validate_against(contract("api/openapi.yaml"), "QuestionSetInfo", item)
    return body


def test_wi_m2_03_datasets_are_listed_once_after_the_files(sets):
    wh = sets.warehouse
    insert_run(wh, RUN_A, ref=FINANCE, version="v-old", started_at="2026-10-29T10:00:00+00:00")
    insert_questions(wh, RUN_A, ["q1", "q2"])
    insert_run(wh, RUN_B, ref=FINANCE, version="v-new", started_at="2026-10-30T10:00:00+00:00")
    insert_questions(wh, RUN_B, ["q1", "q2", "q3"])
    insert_run(wh, RUN_C, ref=SUPPORT, version="v-s", started_at="2026-10-30T11:00:00+00:00")
    insert_questions(wh, RUN_C, ["s1"], kind="must_never_break")

    body = _listed(sets)

    assert [(i["ref"], i["source"]) for i in body] == [
        (f"{QS_DIR}/finance.yaml", "volume"), (FINANCE, "dataset"), (SUPPORT, "dataset")]
    finance, support = body[1], body[2]
    assert finance == {"ref": FINANCE, "name": "finance_revenue", "scope": "finance-revenue",
                       "kind": "target", "question_count": 3, "version": "v-new",
                       "error": None, "source": "dataset"}
    assert (support["name"], support["kind"], support["question_count"]) == (
        "support", "must_never_break", 1)


def test_wi_m2_03_the_newest_run_with_a_version_decides(sets):
    wh = sets.warehouse
    insert_run(wh, RUN_A, ref=FINANCE, version="v1", started_at="2026-10-29T10:00:00+00:00")
    insert_questions(wh, RUN_A, ["q1", "q2"])
    # Newer, but prepare hasn't filled its version yet.
    insert_run(wh, RUN_B, ref=FINANCE, version=None, started_at="2026-10-30T10:00:00+00:00")

    [dataset] = [i for i in _listed(sets) if i["source"] == "dataset"]

    assert (dataset["version"], dataset["question_count"]) == ("v1", 2)


def test_wi_m2_03_a_dataset_with_no_version_yet_is_listed_without_one(sets):
    insert_run(sets.warehouse, RUN_A, ref=FINANCE, version=None)

    [dataset] = [i for i in _listed(sets) if i["source"] == "dataset"]

    assert (dataset["version"], dataset["question_count"], dataset["kind"]) == (None, None, None)


@pytest.mark.parametrize("ref", [
    f"other.{SCHEMA}.dataset_finance", f"{CATALOG}.other.dataset_finance",
    f"{CATALOG}.{SCHEMA}.dataset_", f"{CATALOG}.{SCHEMA}.datasetx_finance",
    f"{CATALOG}.{SCHEMA}.dataset_Finance", f"{CATALOG}.{SCHEMA}.dataset_finance.extra",
    f"{CATALOG}.{SCHEMA}.dataset_finance-revenue", f"x{CATALOG}.{SCHEMA}.dataset_finance",
    f"{CATALOG}.{SCHEMA}x.dataset_finance", "dataset_finance"])
def test_wi_m2_03_a_near_miss_name_is_neither_listed_nor_started(sets, ref):
    insert_run(sets.warehouse, RUN_A, ref=ref, version="v1")

    assert [i for i in _listed(sets) if i["source"] == "dataset"] == []
    assert not question_sets.is_dataset_ref(load_settings(), ref)
    response = sets.post("/runs", json={"question_set_ref": ref})
    assert response.status_code == 422, response.text
    assert sets.ws.run_now_calls == []


def test_wi_m2_03_datasets_list_even_when_the_volume_is_missing(sets):
    sets.ws.volume_exists = False
    insert_run(sets.warehouse, RUN_A, ref=FINANCE, version="v1")

    assert [i["ref"] for i in _listed(sets)] == [FINANCE]


def test_wi_m2_03_no_runs_table_lists_only_the_files(g1e):
    g1e.ws.files_content = {f"{QS_DIR}/finance.yaml": VALID_SET}
    assert [i["source"] for i in _listed(g1e)] == ["volume"]


def test_wi_m2_03_the_route_makes_no_mlflow_call(sets):
    insert_run(sets.warehouse, RUN_A, ref=FINANCE, version="v1")
    _listed(sets)

    assert not any("mlflow" in call.lower() for call in sets.ws.calls)
    tree = ast.parse(inspect.getsource(question_sets))
    imported = [n for node in ast.walk(tree) if isinstance(node, ast.Import)
                for n in (a.name for a in node.names)]
    imported += [node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)]
    assert not any(name.split(".")[0] == "mlflow" for name in imported)
    assert not any(isinstance(node, ast.Name) and node.id == "mlflow" for node in ast.walk(tree))
    # Datasets come from Delta: SELECTs on runs and questions only.
    reads = [s for s in sets.warehouse.statements if "runs" in s or "questions" in s]
    assert reads and all(s.startswith("SELECT ") for s in sets.warehouse.statements)


def test_wi_m2_03_post_runs_takes_a_listed_dataset(sets):
    insert_run(sets.warehouse, RUN_D, ref=FINANCE, version="v1")
    [dataset] = [i for i in _listed(sets) if i["source"] == "dataset"]

    response = sets.post("/runs", json={"question_set_ref": dataset["ref"]})

    assert response.status_code == 200, response.text
    assert sets.ws.run_now_calls[-1]["job_parameters"]["question_set_ref"] == FINANCE
    started = [r for r in sets.warehouse.rows("runs") if r["run_id"] != RUN_D]
    assert [r["question_set_ref"] for r in started] == [FINANCE]
