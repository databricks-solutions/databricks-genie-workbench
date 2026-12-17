"""Lane Q12 (F-105's seam; api, question_set and mlflow_conventions 1.39): a draft question's per-persona ground truth.
An add or edit sets a persona's expectation (or null removes it), the draft's check refuses one off the contract naming
the persona's field, save writes them as the record's expectations.personas, a run reads them back as the question's
personas, and a draft opened from the version holds them again. A generated benchmark's draft refuses them for now.
Synthetic data only."""

from __future__ import annotations

import pytest

from genie_one_eval.datasets import mlflow_uc

from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import _add, _draft, _edit, _save, rig  # noqa: F401 - rig is a fixture

QID = "q-net-revenue"
EMEA = {"expect": "answer", "expected_answer": "About 1.2 million.", "expected_facts": ['"1.2 million"'],
        "expected_sources": [{"kind": "table_or_metric_view", "ref": "syn_cat.syn_fin.mv_revenue_emea", "name": "EMEA"}]}


def _personas(response) -> dict:
    return response.json()["questions"][0]["personas"]


def test_q12_a_persona_s_ground_truth_goes_from_the_edit_to_the_saved_version_a_run_and_a_reopened_draft(rig):
    draft = _draft(rig)
    edited = _edit(rig, draft, 1, _add(personas={"emea": EMEA, "outsider": {"expect": "refusal"}}))
    assert edited.status_code == 200, edited.text
    assert _personas(edited)["emea"]["expected_answer"] == "About 1.2 million."
    assert _personas(edited)["outsider"]["expect"] == "refusal"
    assert _save(rig, draft, 2).status_code == 200
    (record,) = next(iter(rig.datasets.by_name.values()))
    question, _ = mlflow_uc.question_from_record(record, "target")
    assert question.personas["emea"].expected_facts == ['"1.2 million"']
    assert question.personas["outsider"].expect == "refusal"
    reopened = _draft(rig, name="again", benchmark_id="finance_checks")
    assert reopened["questions"][0]["personas"]["emea"]["expected_sources"][0]["name"] == "EMEA"


def test_q12_an_edit_replaces_a_named_persona_whole_keeps_the_others_and_null_removes_one(rig):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(personas={"emea": EMEA, "outsider": {"expect": "refusal"}}))
    changed = _edit(rig, draft, 2, {"op": "edit", "question_id": QID, "personas": {"emea": {"expect": "partial"}}})
    assert changed.status_code == 200, changed.text
    assert _personas(changed) == {"emea": {"expect": "partial"}, "outsider": {"expect": "refusal"}}
    removed = _edit(rig, draft, 3, {"op": "edit", "question_id": QID, "personas": {"outsider": None}})
    assert set(_personas(removed)) == {"emea"}


def test_q12_a_question_without_personas_reads_empty_and_saves_as_before(rig):
    draft = _draft(rig)
    edited = _edit(rig, draft, 1, _add())
    assert _personas(edited) == {}
    _save(rig, draft, 2)
    (record,) = next(iter(rig.datasets.by_name.values()))
    assert "personas" not in record["expectations"]


@pytest.mark.parametrize("entry, field", [
    ({"expect": "maybe"}, "expect"),
    ({"expect": "answer", "expected_facts": ["revenue was fine"]}, "personas.emea.expected_facts[0]"),
])
def test_q12_a_persona_entry_off_the_contract_is_refused_naming_its_field_and_nothing_is_written(rig, entry, field):
    draft = _draft(rig)
    response = _edit(rig, draft, 1, _add(personas={"emea": entry}))
    assert response.status_code == 422
    assert field in response.text
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_q12_a_persona_s_snippet_source_is_refused_naming_its_field(rig):
    """kept a persona's snippet; lane B28m (question_set 1.31) refuses it, for a persona as for the
    question: a snippet has no lasting ID a later run can match."""
    draft = _draft(rig)
    source = {"kind": "snippet", "ref": "s-1"}
    edited = _edit(rig, draft, 1, _add(personas={"emea": {"expect": "answer", "expected_sources": [source]}}))
    assert edited.status_code == 422 and "personas.emea.expected_sources[0].kind" in edited.text
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_q12_a_persona_id_off_the_pattern_is_refused_naming_the_personas(rig):
    draft = _draft(rig)
    response = _edit(rig, draft, 1, _add(personas={"Not An Id": {"expect": "answer"}}))
    assert response.status_code == 422 and "personas" in response.text
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 1


def test_q12_a_generated_benchmarks_draft_refuses_personas_for_now(rig, monkeypatch):
    from backend.tests import test_g1e_generated_drafts as gen

    generated = gen.generated.__wrapped__(rig, monkeypatch)
    draft = gen._open(generated).json()
    response = gen._edit(generated, draft, 1, {"op": "edit", "question_id": gen.ITEM, "personas": {"emea": EMEA}})
    assert response.status_code == 422 and "personas" in response.text
    assert generated.drafts.rows[draft["draft_id"]]["revision"] == 1
