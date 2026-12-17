"""Contract tests: package/job_params.yaml@1.1.

1.1 is additive: the keys stay required and three optional keys default to "".

Pins the job's name, task keys and parameter schema, and checks the example
against the other contracts it touches (RunId, the question_sets volume path).
The task entry points are checked once packages/genie-one-eval/src/genie_one_eval/jobs/
lands on the trunk.
"""

from __future__ import annotations

import re

import pytest

from ._contracts import G1E_SRC, assert_pin, errors, load_contract, openapi_doc, parse_version, validator

REL = "package/job_params.yaml"
TASKS = ["prepare", "ask", "grade", "publish"]
JOBS_DIR = G1E_SRC / "jobs"

needs_jobs = pytest.mark.skipif(
    not JOBS_DIR.is_dir(),
    reason="needs packages/genie-one-eval/src/genie_one_eval/jobs/ (WI-M1-08, F-019), not on the trunk yet",
)


@pytest.fixture(scope="module")
def contract() -> dict:
    return load_contract(REL)


@pytest.fixture(scope="module")
def v(contract):
    return validator(contract["schema"])


@pytest.fixture()
def example(contract) -> dict:
    return dict(contract["examples"][0])


def test_pins_job_params_v1(contract):
    assert_pin(REL, contract)


def test_job_name_and_tasks_in_order(contract):
    assert contract["job_name"] == "genie-one-eval-runner"
    assert contract["tasks"] == TASKS


M1_KEYS = {"run_id", "catalog", "schema", "question_set_ref", "repeats", "concurrency", "warehouse_id"}
M2_KEYS = {"llm_endpoint", "experiment_folder"}
# 1.6: the identity keys are retired from the runner. A run asks as its asking groups.
RETIRED_KEYS = {"eval_identity", "eval_secret_scope"}


def test_m1_parameter_set_is_closed(contract):
    # 1.1: the keys are exactly the required set; the keys are optional, default "", and the
    # set stays closed, so the router can't send a key the job doesn't declare.
    schema = contract["schema"]
    assert schema["additionalProperties"] is False
    assert set(schema["required"]) == M1_KEYS
    assert set(schema["properties"]) == M1_KEYS | M2_KEYS | _history_keys(contract)
    for key in M2_KEYS:
        assert schema["properties"][key].get("default") == "", key


def _history_keys(contract) -> set[str]:
    """1.3 adds clear_history. Keyed on the version, so a 1.3 file without it still fails."""
    return {"clear_history"} if parse_version(contract["version"]) >= (1, 3) else set()


def test_clear_history_is_optional_true_or_false_default_true(contract, v, example):
    # job_params 1.3: optional, enum "true" | "false", default "true"; absent means "true".
    schema = contract["schema"]
    if not _history_keys(contract):
        assert "clear_history" not in schema["properties"]
        return
    prop = schema["properties"]["clear_history"]
    assert prop.get("enum") == ["true", "false"] and prop.get("default") == "true"
    assert "clear_history" not in schema["required"]
    for value in ("true", "false"):
        assert errors(v, example | {"clear_history": value}) == [], value
    for value in ("True", "yes", "", True):
        assert errors(v, example | {"clear_history": value}), value


def test_m1_key_set_alone_is_still_valid(v, contract):
    """Additive: an router's parameters (examples[0]) validate under 1.1."""
    assert set(contract["examples"][0]) == M1_KEYS
    assert errors(v, contract["examples"][0]) == []


def test_retired_identity_keys_are_not_declared(contract):
    # 1.6: the runner declares no identity and no secret scope; the asking group is in runs.config_json.
    schema = contract["schema"]
    assert not RETIRED_KEYS & set(schema["properties"])
    assert not RETIRED_KEYS & set(schema["required"])
    for example in contract["examples"]:
        assert not RETIRED_KEYS & set(example)


@pytest.mark.parametrize("key", sorted(RETIRED_KEYS))
def test_a_retired_identity_key_is_refused(v, example, key):
    assert errors(v, example | {key: "app"}), key


def test_job_params_1_7_generate_job_declares_no_secret_scope_and_no_secret_keys(contract):
    # 1.7 (AU-4 decision 4): generate's hand-off asks are asked as the generate run's asking group; no job
    # parameter names a secret scope, and the contract retires eval_secret_keys with it.
    assert parse_version(contract["version"]) >= (1, 7)
    assert "eval_secret_scope" not in contract["generate_job"]["schema"]["properties"]
    assert "eval_secret_keys" not in contract


def test_every_parameter_is_a_string(contract):
    # Jobs job parameters are strings; numbers travel as digit strings.
    for name, prop in contract["schema"]["properties"].items():
        assert prop["type"] == "string", name


def test_examples_validate(contract, v):
    for doc in contract["examples"]:
        assert errors(v, doc) == []


def test_defaults_validate(contract, v, example):
    for name, prop in contract["schema"]["properties"].items():
        if "default" in prop:
            assert errors(v, example | {name: prop["default"]}) == [], name


@pytest.mark.parametrize(
    "change,why",
    [
        ({"llm_model": "x"}, "an undeclared key"),
        ({"repeats": 2}, "repeats as a number, not a string"),
        ({"repeats": "0"}, "zero repeats"),
        ({"repeats": "02"}, "leading zero"),
        ({"concurrency": "four"}, "non-numeric concurrency"),
        ({"eval_identity": "persona_sp"}, "an identity other than app or eval_sp"),
        ({"experiment_folder": "/Shared/genie-one-eval"}, "an experiment folder under /Shared"),
        ({"experiment_folder": "/Shared"}, "the /Shared folder itself"),
        ({"question_set_ref": "main.genie_one_eval.finance"}, "a dataset name without the dataset_ prefix"),
    ],
    ids=lambda x: x if isinstance(x, str) else None,
)
def test_rejects(v, example, change, why):
    assert errors(v, example | change), why


@pytest.mark.parametrize("key", ["run_id", "catalog", "question_set_ref", "warehouse_id"])
def test_rejects_missing(v, example, key):
    example.pop(key)
    assert errors(v, example)


def test_example_run_id_matches_the_api_run_id(example):
    pattern = openapi_doc()["components"]["parameters"]["RunId"]["schema"]["pattern"]
    assert re.fullmatch(pattern, example["run_id"])


def test_example_question_set_ref_is_in_the_question_sets_volume(example):
    assert re.fullmatch(
        rf"/Volumes/{re.escape(example['catalog'])}/{re.escape(example['schema'])}/question_sets/[^/]+\.yaml",
        example["question_set_ref"],
    )


def test_uc_schema_default_matches(contract):
    assert contract["schema"]["properties"]["schema"]["default"] == "genie_one_eval"


@needs_jobs
@pytest.mark.parametrize("task", TASKS)
def test_each_task_has_its_entry_point(task):
    # Contract owner note: read by packages/genie-one-eval/src/genie_one_eval/jobs/run_*.py.
    assert (JOBS_DIR / f"run_{task}.py").is_file(), f"jobs/run_{task}.py is missing"


@needs_jobs
def test_jobs_read_every_declared_parameter(contract):
    source = "\n".join(p.read_text() for p in JOBS_DIR.rglob("*.py"))
    unread = [k for k in contract["schema"]["properties"] if not re.search(rf"['\"]{k}['\"]", source)]
    assert not unread, f"declared job parameters no task reads: {unread}"
