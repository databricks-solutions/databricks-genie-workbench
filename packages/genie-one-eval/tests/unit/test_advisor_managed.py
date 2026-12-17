"""Offline checks for the admin's Genie v2 Advisor configuration."""

import json
import re
from contextlib import closing
from copy import deepcopy

import pytest
from genie_one_eval.advisor.definition import build_advisor_definition
from genie_one_eval.advisor.managed import (
    advisor_space_matches,
    serialized_advisor_space,
)
from genie_one_eval.store.advisor_views import ADVISOR_VIEW_NAMES, VIEW_COLUMNS

from ._advisor_sql import sqlite_select
from .test_advisor_views import _db, _seed


@pytest.fixture
def definition():
    return build_advisor_definition(
        serving_catalog="synthetic",
        serving_schema="review",
        knowledge_volume_path="/Volumes/synthetic/review/advisor_guide",
    )


def test_admin_payload_is_canonical_without_mutating_the_input(definition):
    original = deepcopy(definition)
    serialized = serialized_advisor_space(definition)
    assert isinstance(serialized, str)
    assert serialized == serialized_advisor_space(json.loads(json.dumps(original, sort_keys=True)))
    assert definition == original
    space = json.loads(serialized)
    assert set(space) == {"version", "config", "data_sources", "instructions"}
    assert space["version"] == 2
    sources = space["data_sources"]
    assert set(sources) == {"tables", "volumes"}
    assert len(sources["tables"]) == 4
    for table, view in zip(sources["tables"], sorted(ADVISOR_VIEW_NAMES), strict=True):
        assert table == {
            "identifier": f"synthetic.review.{view}",
            "column_configs": [{"column_name": name} for name in sorted(VIEW_COLUMNS[view])],
        }
    volume, = sources["volumes"]
    assert volume["path"] == "/Volumes/synthetic/review/advisor_guide"
    assert set(volume) <= {"path", "description"}

    assert set(space["config"]) == {"sample_questions"}
    samples = space["config"]["sample_questions"]
    assert [item["question"] for item in samples] == [[q] for q in original["example_questions"]]
    instructions = space["instructions"]
    assert set(instructions) == {"text_instructions", "example_question_sqls"}
    block, = instructions["text_instructions"]
    assert all(line.endswith("\n") for line in block["content"])
    text = "".join(block["content"])
    for line in [*original["instructions"], *original["glossary"].values()]:
        assert line in text
    for pair in original["paired_examples"]:
        for key in ("unsupported_case", "proven_case"):
            assert pair[key]["scenario"] in text
            assert pair[key]["required_response_rule"] in text

    ids = set()
    for group in (samples, [block], instructions["example_question_sqls"]):
        group_ids = [item["id"] for item in group]
        assert group_ids == sorted(group_ids)
        for item_id in group_ids:
            assert re.fullmatch("[0-9a-f]{32}", item_id) and item_id not in ids
            ids.add(item_id)


def test_sql_examples_execute_against_governed_views_without_guessed_parameters():
    definition = build_advisor_definition(serving_catalog="main")
    space = json.loads(serialized_advisor_space(definition))
    examples = space["instructions"]["example_question_sqls"]
    assert len(examples) == len(definition["sql_snippets"]) == 5
    db, _, _ = _db(governed=True)
    with closing(db):
        pub = _seed(db)
        selection = {
            "run_ref": pub.run_id, "publication_ref": pub.publication_id, "asker_ref": "base",
            "cohort": "overall", "question_ref": "a", "proposal_ref": "unselected",
            "retest_run_ref": "unselected", "retest_publication_ref": "unselected",
        }
        for example, reference in zip(examples, definition["sql_snippets"], strict=True):
            assert example["question"] == [reference["description"]]
            assert example["sql"] == [reference["sql"]]
            names = sorted(set(re.findall(r":(\w+)", reference["sql"])))
            assert example["parameters"] == [{"name": name, "type_hint": "STRING"} for name in names]
            sql = sqlite_select(example["sql"][0])
            params = {name: selection[name] for name in names}
            rows = db.execute(sql, params).fetchall()
            if reference["id"] == "run_headline_measures":
                answer, = (r for r in rows if r["measure_id"] == "answer_accuracy")
                assert (answer["numerator"], answer["denominator"]) == (0, 4)
            assert not db.execute(sql, params | {"publication_ref": "unrelated"}).fetchall()


def _replace(root, path, value):
    for key in path[:-1]:
        root = root[key]
    root[path[-1]] = value


@pytest.mark.parametrize(("path", "replacement"), [
    (("schema_version",), True),
    (("policy_version",), "unsupported"),
    (("capabilities", "enable_viz"), 0),
    (("connectors",), []),
    (("data_sources", "metric_views"), []),
    (("data_sources", "tables", 0, "identifier"), "advisor_run_measures"),
    (("data_sources", "tables", 0, "identifier"), "bad-name.review.advisor_run_measures"),
    (("data_sources", "tables", 2, "identifier"), "other.review.advisor_review_findings"),
    (("data_sources", "tables", 1, "columns"), ["raw_ref"]),
    (("data_sources", "volumes"), ["/Volumes/synthetic/review/advisor_guide/folder"]),
    (("instructions", 0), "Return free text."),
    (("glossary", "correct_vs_checked"), "Treat missing as zero."),
    (("paired_examples", 0, "proven_case", "scenario"), "Invent a fix."),
    (("example_questions", 0), "Consult another source."),
    (("sql_snippets", 0, "sql"), "SELECT 1"),
    (("sql_snippets", 2, "description"), "Consult another source."),
])
def test_no_noncanonical_input_reaches_the_payload(definition, path, replacement):
    original = serialized_advisor_space(definition)
    _replace(definition, path, replacement)
    with pytest.raises(ValueError):
        serialized_advisor_space(definition)
    assert advisor_space_matches(definition, original) is False


@pytest.mark.parametrize("override", [
    {"serving_schema": "GeNie_One_EVAL"},
    {"knowledge_volume_path": "/Volumes/main/GeNie_One_EVAL/advisor_guide"},
    {"knowledge_volume_path": "/Volumes/main/review/RAW"},
    {"knowledge_volume_path": "/Volumes/main/review/Question_Sets"},
    {"knowledge_volume_path": "/Volumes/main/review/GENIE_ONE_EVAL"},
])
def test_even_rebuilt_definitions_cannot_attach_engine_sources(override):
    with pytest.raises(ValueError):
        serialized_advisor_space(build_advisor_definition(serving_catalog="main", **override))


@pytest.mark.parametrize("field", ["tables", "volumes"])
def test_never_repair_missing_duplicate_or_malformed_sources(definition, field):
    items = definition["data_sources"][field]
    for invalid in ([], [*items, items[0]], [None], [[]], tuple(items), None):
        definition["data_sources"][field] = invalid
        with pytest.raises(ValueError):
            serialized_advisor_space(definition)


def test_match_ignores_only_json_format_and_object_key_order(definition):
    text = serialized_advisor_space(definition)
    space = json.loads(text)
    assert advisor_space_matches(definition, text) is True
    reordered = dict(reversed(space.items()))
    reordered["instructions"] = dict(reversed(space["instructions"].items()))
    assert advisor_space_matches(definition, json.dumps(reordered, indent=4)) is True
    space["data_sources"]["tables"].reverse()
    assert advisor_space_matches(definition, json.dumps(space)) is False
    assert advisor_space_matches(build_advisor_definition(serving_catalog="other"), text) is False


@pytest.mark.parametrize(("path", "replacement"), [
    (("version",), 2.0),
    (("connectors",), []),
    (("data_sources", "mcp_connections"), [{"connection_name": "other"}]),
    (("data_sources", "tables", 0, "column_configs"), {}),
    (("data_sources", "volumes", 0, "path"), "/Volumes/synthetic/review/other"),
    (("instructions", "sql_functions"), []),
    (("instructions", "text_instructions", 0, "content"), ["New rule."]),
    (("instructions", "example_question_sqls", 0, "sql"), ["SELECT 1"]),
    (("config", "sample_questions"), [[]]),
])
def test_match_detects_drift_including_unexpected_empty_keys(definition, path, replacement):
    payload = json.loads(serialized_advisor_space(definition))
    _replace(payload, path, replacement)
    assert advisor_space_matches(definition, json.dumps(payload)) is False


def test_duplicate_keys_at_any_depth_fail_even_when_last_value_matches(definition):
    text = json.dumps(json.loads(serialized_advisor_space(definition)))
    for key in ('"version"', '"tables"', '"identifier"', '"id"', '"sql"'):
        duplicate = text.replace(f"{key}: ", f"{key}: null, {key}: ", 1)
        assert json.loads(duplicate) == json.loads(text)
        assert advisor_space_matches(definition, duplicate) is False


def test_malformed_inputs_fail_closed(definition):
    text = serialized_advisor_space(definition)
    for invalid in (None, [], {}, "{}", {"data_sources": []}, {"data_sources": {"tables": [{}]}}):
        with pytest.raises(ValueError):
            serialized_advisor_space(invalid)
        assert advisor_space_matches(invalid, text) is False
    for invalid in (None, [], json.loads(text), text.encode(), "", text[:-1], "[]", "null", "[" * 2000):
        assert advisor_space_matches(definition, invalid) is False
