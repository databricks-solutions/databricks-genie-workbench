"""A draft question's expected tools, set like its expected sources. An add or edit sets
them, the draft's check refuses one off the contract naming the field, save writes them as the record's
expected_tool_calls, the version's items and a draft opened from it read them back, a CSV column expected_tools adds
them, and a generated benchmark's draft refuses them for now. Synthetic data only."""

from __future__ import annotations

import pytest

from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import _add, _draft, _edit, _save, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_g1e_benchmark_csv import _upload

TOOLS = [{"name": "uc_search", "kind": "tool"}, {"name": "finance-mcp", "kind": "mcp", "display_name": "Finance MCP"}]


def test_m11_a_questions_expected_tools_go_from_the_edit_to_the_saved_version_and_back(rig):
    draft = _draft(rig)
    edited = _edit(rig, draft, 1, _add(expected_answer="3.9 million dollars.", expected_tools=TOOLS))
    assert edited.status_code == 200, edited.text
    assert edited.json()["questions"][0]["expected_tools"] == TOOLS
    assert _save(rig, draft, 2).status_code == 200
    (record,) = next(iter(rig.datasets.by_name.values()))
    assert [c["name"] for c in record["expectations"]["expected_tool_calls"]] == ["uc_search", "finance-mcp"]
    (item,) = rig.get("/benchmarks/finance_checks/versions/1/items", headers=MEMBER).json()
    assert item["expected_tools"] == TOOLS
    reopened = _draft(rig, name="again", benchmark_id="finance_checks")
    assert reopened["questions"][0]["expected_tools"] == TOOLS


def test_m11_an_edit_replaces_the_tools_and_an_empty_list_clears_them(rig):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(expected_tools=TOOLS))
    changed = _edit(rig, draft, 2, {"op": "edit", "question_id": "q-net-revenue", "expected_tools": TOOLS[:1]})
    assert changed.json()["questions"][0]["expected_tools"] == TOOLS[:1]
    cleared = _edit(rig, draft, 3, {"op": "edit", "question_id": "q-net-revenue", "expected_tools": []})
    assert cleared.json()["questions"][0]["expected_tools"] == []
    _save(rig, draft, 4)
    (record,) = next(iter(rig.datasets.by_name.values()))
    assert "expected_tool_calls" not in record["expectations"]  # no tools: nothing is expected or checked


@pytest.mark.parametrize("bad", [{"name": "x", "kind": "plugin"}, {"name": "has space", "kind": "tool"},
                                 {"kind": "tool"}])
def test_m11_an_expected_tool_off_the_contract_is_refused_and_nothing_is_written(rig, bad):
    draft = _draft(rig)
    response = _edit(rig, draft, 1, _add(expected_tools=[bad]))
    assert response.status_code == 422
    assert "expected_tools" in response.text
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_m11_a_generated_benchmarks_draft_refuses_expected_tools_for_now(rig, monkeypatch):
    from backend.tests import test_g1e_generated_drafts as gen

    generated = gen.generated.__wrapped__(rig, monkeypatch)
    draft = gen._open(generated).json()
    response = gen._edit(generated, draft, 1, {"op": "edit", "question_id": gen.ITEM, "expected_tools": TOOLS})
    assert response.status_code == 422 and "expected_tools" in response.text
    assert generated.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_m11_a_csv_column_expected_tools_adds_them(rig):
    draft = _draft(rig)
    csv_text = "question,expected_tools\nWhich region led?,uc_search; mcp:finance-mcp; skill:forecast\n"
    response = _upload(rig, draft, 1, csv_text)
    assert response.status_code == 200, response.text
    (question,) = response.json()["questions"]
    assert question["expected_tools"] == [{"name": "uc_search", "kind": "tool"}, {"name": "finance-mcp", "kind": "mcp"},
                                          {"name": "forecast", "kind": "skill"}]


def test_m11_a_csv_value_off_the_name_rule_refuses_its_row_naming_the_column(rig):
    draft = _draft(rig)
    response = _upload(rig, draft, 1, "question,expected_tools\nWhich region led?,plugin:x; has space\n")
    (row,) = response.json()["rows"]
    assert row["status"] == "refused" and row["reason"].startswith("expected_tools")
