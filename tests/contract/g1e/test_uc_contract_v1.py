"""Contract tests: uc/genie_one_eval.yaml@1.4; 1.2 added the
diagnoses and recommendations tables, and check IDs moved to package/diagnosis.yaml.

Mock target: the contract file itself, checked for internal rules (keys, types,
additive-only DDL) and against the enums the API, observation, question-set and
job-parameter contracts declare for the same values. `DESCRIBE TABLE` against a
deployed schema runs in qa-03. The store's DDL is checked once
packages/genie-one-eval/src/genie_one_eval/store/ lands on the trunk.
"""

from __future__ import annotations

import re

import pytest

from ._contracts import G1E_SRC, assert_pin, load_contract, openapi_doc

REL = "uc/genie_one_eval.yaml"
STORE_DIR = G1E_SRC / "store"
TYPES = {"STRING", "INT", "BIGINT", "DOUBLE", "BOOLEAN", "TIMESTAMP", "DATE"}
JSON_COLUMNS = {
    "runs": {"config_json", "cost_json", "publication_meta_json"},
    "questions": {"expectations_json"},
    "observations": {"observation"},
    "scores": {"evidence_json"},
    "diagnoses": {"secondary_json"},
    "recommendations": {"evidence_json", "expected_effect_json", "prerequisites_json"},
    "question_evaluation_results": {"findings_json", "proposal_ids_json", "evidence_refs_json"},
    "run_evaluation_results": {"member_question_ids_json"},
}

needs_store = pytest.mark.skipif(
    not STORE_DIR.is_dir(),
    reason="needs packages/genie-one-eval/src/genie_one_eval/store/ (WI-M1-07, F-018), not on the trunk yet",
)


@pytest.fixture(scope="module")
def contract() -> dict:
    return load_contract(REL)


def _table(contract, name) -> dict:
    return next(t for t in contract["tables"] if t["name"] == name)


def _column(contract, table, column) -> dict:
    return next(c for c in _table(contract, table)["columns"] if c["name"] == column)


def enum_in_comment(comment: str) -> set[str]:
    """Values listed as 'a | b | c' in a column comment, without a 'Label:' prefix or trailing notes."""
    text = re.sub(r"^[^|:]*:\s*", "", comment) if ":" in comment.split("|", 1)[0] else comment
    text = re.split(r";|\s\(|\.\s", text, maxsplit=1)[0]
    return {v.strip(" .") for v in text.split("|")}


def _api_enum(schema: str, prop: str) -> set:
    return {x for x in openapi_doc()["components"]["schemas"][schema]["properties"][prop]["enum"] if x is not None}


def test_pins_uc_v1(contract):
    assert_pin(REL, contract)
    assert contract["schema"] == "${schema}" and contract["catalog"] == "${catalog}"


M1_TABLES = ["runs", "questions", "observations", "scores"]
M2_TABLES = ["diagnoses", "recommendations"]
# uc 1.16, in the contract's order
M3_TABLES = ["personas", "memory_results", "scopes", "benchmark_items", "benchmark_decisions", "generate_runs"]
# uc 1.19, in the contract's order
UX2_TABLES = ["baselines", "fix_applications", "verifications"]
# uc 1.25: the generate job's progress row (benchmark 1.16 GenerateProgress)
PROGRESS_TABLES = ["generate_progress", "eval_identity_snapshots", "eval_identity_assets", "calibrations",
                   "scope_owner_entries", "persona_assume_checks",
                   "map_snapshots", "benchmarks",  # uc 1.25, 1.33, 1.34, 1.35, 1.37, 1.38, 1.45
                   "question_set_versions"]  # uc 1.55
# 1.163 (ADR-119 decision 6): the app's own log of each run of a scope's grant statements, after the rest.
GRANT_RUNS_TABLES = ["grant_runs",
                     "app_settings"]  # uc 1.74: the app's own settings, after the rest
# uc 1.84: versioned authoritative evaluation publication tables, appended after app_settings
PUBLICATION_TABLES = ["question_evaluation_results", "run_evaluation_results"]


def test_m1_tables_and_volumes(contract):
    # The tables keep their order; adds exactly two after them, exactly six after those, uc 1.19
    # exactly three after those and uc 1.25 one more (additive).
    assert [t["name"] for t in contract["tables"]] == (
        M1_TABLES + M2_TABLES + M3_TABLES + UX2_TABLES + PROGRESS_TABLES + GRANT_RUNS_TABLES + PUBLICATION_TABLES)
    assert {v["name"] for v in contract["volumes"]} == {"question_sets", "raw"}


@pytest.mark.parametrize("table", M1_TABLES + M2_TABLES + M3_TABLES + UX2_TABLES + PROGRESS_TABLES + GRANT_RUNS_TABLES + PUBLICATION_TABLES)
def test_table_is_well_formed(contract, table):
    t = _table(contract, table)
    names = [c["name"] for c in t["columns"]]
    assert len(names) == len(set(names)), "duplicate column"
    for c in t["columns"]:
        assert c["type"] in TYPES, (c["name"], c["type"])
        assert isinstance(c["nullable"], bool) and c.get("comment"), c["name"]
    key_nulls = t.get("key_nulls", {})  # uc 1.40: a nullable key column names the value a null stands for
    for key in t["primary_key"]:
        assert key in names, f"primary key {key} is not a column"
        if _column(contract, table, key)["nullable"]:
            assert key in key_nulls, f"primary key {key} is nullable and key_nulls doesn't name it"
        assert key not in key_nulls or key in t["primary_key"], f"key_nulls names {key}, not a key column"
    assert set(key_nulls) <= set(t["primary_key"]), "key_nulls names a column that isn't a key"
    assert all(isinstance(v, str) and v for v in key_nulls.values()), "key_nulls values are non-empty strings"


@pytest.mark.parametrize("table,cols", sorted(JSON_COLUMNS.items()))
def test_json_columns_are_string(contract, table, cols):
    for col in cols:
        assert _column(contract, table, col)["type"] == "STRING", col


def test_keys_match_the_documents(contract):
    assert _table(contract, "runs")["primary_key"] == ["run_id"]
    assert _table(contract, "questions")["primary_key"] == ["run_id", "question_id"]
    assert _table(contract, "observations")["primary_key"] == ["run_id", "question_id", "repeat", "persona", "turn"]
    assert _table(contract, "observations").get("key_nulls") == {"persona": "base", "turn": "0"}  # uc 1.40, 1.50
    assert _table(contract, "scores")["primary_key"] == ["run_id", "question_id", "repeat", "check_id", "persona",
                                                         "turn"]  # uc 1.56
    assert _table(contract, "scores").get("key_nulls") == {"persona": "base", "turn": "0"}
    assert _table(contract, "diagnoses")["primary_key"] == ["run_id", "question_id", "persona"]
    # uc 1.41: a persona's scores and diagnoses are its own; recommendations stay base-only (keyed by recommendation_id)
    assert _table(contract, "diagnoses").get("key_nulls") == {"persona": "base"}
    assert _table(contract, "recommendations")["primary_key"] == ["recommendation_id"]


# --- the same values across contracts -----------------------------------------------

def test_enum_parser():
    assert enum_in_comment("queued | running | failed (ADR-105).") == {"queued", "running", "failed"}
    assert enum_in_comment("prepare | ask; null before the job starts.") == {"prepare", "ask"}
    assert enum_in_comment("Set kind: target | must_never_break.") == {"target", "must_never_break"}
    assert enum_in_comment("M1: rows_match | citation_match.") == {"rows_match", "citation_match"}
    assert enum_in_comment("M1: rows_match | citation_match. The combined verdict.") == {"rows_match", "citation_match"}


def test_run_status_matches_the_api(contract):
    values = enum_in_comment(_column(contract, "runs", "status")["comment"])
    assert values == _api_enum("RunSummary", "status") == _api_enum("RunProgress", "status")


def test_run_phase_matches_the_api_and_job_tasks(contract):
    tasks = set(load_contract("package/job_params.yaml")["tasks"])
    values = enum_in_comment(_column(contract, "runs", "phase")["comment"])
    assert values == tasks == _api_enum("RunSummary", "phase") == _api_enum("PhaseStatus", "name")


def test_run_error_phase_is_a_job_task_or_start(contract):
    # v1.1: the router writes "start: <message>" when POST /runs fails to start the job.
    tasks = set(load_contract("package/job_params.yaml")["tasks"])
    comment = _column(contract, "runs", "error")["comment"]
    m = re.search(r"phase is ([a-z_ |]+?), or (\w+) when", comment)
    assert m, comment
    assert {v.strip() for v in m.group(1).split("|")} == tasks
    assert m.group(2) == "start" and "start" not in tasks


def test_observation_status_matches_everywhere(contract):
    obs = set(load_contract("package/observation.yaml")["schema"]["properties"]["status"]["enum"])
    values = enum_in_comment(_column(contract, "observations", "status")["comment"])
    assert values == obs == _api_enum("RepeatResult", "status")


def test_score_outcome_matches_the_api(contract):
    values = enum_in_comment(_column(contract, "scores", "outcome")["comment"])
    assert values == _api_enum("CheckOutcome", "outcome")


def test_check_ids_match_the_api(contract):
    # From uc 1.2 the check IDs live in package/diagnosis.yaml; scores.check_id and
    # CheckOutcome.check_id point there and name the same pair.
    diagnosis = load_contract("package/diagnosis.yaml")
    ids = [c["id"] for c in diagnosis["check_ids"]]
    assert len(ids) == len(set(ids)), "duplicate check id"
    m1 = {c["id"] for c in diagnosis["check_ids"] if c["since"] == "M1"}
    assert m1 == {"rows_match", "citation_match"}

    score_comment = _column(contract, "scores", "check_id")["comment"]
    assert "package/diagnosis.yaml" in score_comment
    written = re.search(r"M1 wrote (\w+) and (\w+)", score_comment)
    assert written and set(written.groups()) == m1, score_comment

    api_desc = openapi_doc()["components"]["schemas"]["CheckOutcome"]["properties"]["check_id"]["description"]
    assert "package/diagnosis.yaml" in api_desc
    api_m1 = re.search(r"M1: ([a-z_ |]+)\)", api_desc)
    assert api_m1 and {v.strip() for v in api_m1.group(1).split("|")} == m1


def test_question_kind_matches_the_question_set(contract):
    qs = set(load_contract("package/question_set.yaml")["schema"]["properties"]["kind"]["enum"])
    assert enum_in_comment(_column(contract, "questions", "kind")["comment"]) == qs == _api_enum("QuestionResult", "kind")


def test_repeats_column_and_job_parameter_agree(contract):
    assert _column(contract, "runs", "repeats")["type"] == "INT"
    assert _column(contract, "observations", "repeat")["type"] == "INT"
    jp = load_contract("package/job_params.yaml")["schema"]["properties"]["repeats"]
    assert jp["default"] == "2"


def test_raw_volume_path_matches_the_observation_example(contract):
    example = load_contract("package/observation.yaml")["examples"][0]
    assert re.fullmatch(
        rf"/Volumes/[^/]+/genie_one_eval/raw/{re.escape(example['run_id'])}/{re.escape(example['question_id'])}/{example['repeat']}\.json",
        example["raw_ref"],
    )


# --- real modules ------------------------------------------------------------------

def _store_source() -> str:
    return "\n".join(p.read_text() for p in STORE_DIR.rglob("*.py"))


@needs_store
def test_store_names_every_table_and_column(contract):
    source = _store_source()
    missing = [f"{t['name']}.{c['name']}" for t in contract["tables"] for c in t["columns"]
               if not re.search(rf"\b{c['name']}\b", source)] + [t["name"] for t in contract["tables"]
                                                                   if not re.search(rf"\b{t['name']}\b", source)]
    assert not missing, f"contract names the store never mentions: {missing}"


@needs_store
def test_store_has_no_destructive_ddl():
    # Additive only: never drop, rename, truncate or replace (contract rules, AC-WI-M1-07.1/.2).
    bad = re.findall(r"\b(DROP\s+(?:TABLE|COLUMN|SCHEMA|VOLUME)|RENAME\s+(?:TO|COLUMN)|TRUNCATE\s+TABLE|"
                     r"CREATE\s+OR\s+REPLACE\s+TABLE)\b", _store_source(), flags=re.I)
    assert not bad, bad
