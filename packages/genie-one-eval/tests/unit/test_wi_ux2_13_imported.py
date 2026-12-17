"""AC-WI-UX2-13.5 and 13.6's contract half (1.7h): a version's imported sets (benchmark 1.17 §10)."""

from __future__ import annotations

from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from pydantic import ValidationError

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts import question_set as qs

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
needs_contracts = pytest.mark.skipif(not CONTRACT.exists(), reason="the contracts aren't in this tree")

SET = {"kind": "must_never_break", "file": "mnb-finance.yaml", "ref": "/Volumes/c/s/question_sets/mnb-finance.yaml",
       "version": "a" * 64, "question_count": 10}
QUESTION = {"set_kind": "target", "question_id": "q-1", "question": "What was revenue?", "has_reference_sql": False}
SUMMARY = {"schema_version": 1, "status": "succeeded", "planned": 2, "qualified": 2, "excluded_by_reason": {},
           "strength_split": {"governed": 2}, "holdout_count": 0, "retired_count": 0, "holdout_seed": 1,
           "holdout_share": 0.2}


def _examples() -> dict:
    return load_yaml(CONTRACT)["examples"]


@needs_contracts
def test_wi_ux2_13_imported_examples_validate():
    ex = _examples()
    sets = bm.ImportedSets.model_validate(ex["ImportedSets"])
    assert (sets.target.file, sets.target.question_count, sets.must_never_break) == ("q4-finance.yaml", 12, None)
    assert bm.ImportedQuestion.model_validate(ex["ImportedQuestion"]).has_reference_sql is True


def test_wi_ux2_13_a_summary_without_imported_sets_reads_as_none_and_isnt_written():
    summary = bm.GenerateSummary.model_validate(SUMMARY)
    assert summary.imported_sets is None
    assert "imported_sets" not in summary.model_dump(mode="json", exclude_unset=True)


def test_wi_ux2_13_a_summary_holds_at_most_one_set_per_kind():
    summary = bm.GenerateSummary.model_validate(
        {**SUMMARY, "imported_sets": {"target": None, "must_never_break": SET}})
    assert summary.imported_sets.must_never_break.question_count == 10
    assert summary.qualified == 2  # counted apart: the set adds to no count


@pytest.mark.parametrize("sets, match", [
    ({"target": SET, "must_never_break": None}, "target holds a must_never_break set"),
    ({"target": None}, "must_never_break\n  Field required"),
    ({"target": None, "must_never_break": [SET]}, "valid dictionary"),
])
def test_wi_ux2_13_imported_sets_fail_closed(sets, match):
    with pytest.raises(ValidationError, match=match):
        bm.ImportedSets.model_validate(sets)


@pytest.mark.parametrize("change, match", [
    ({"kind": "benchmark"}, "'target' or 'must_never_break'"),
    ({"file": "dir/mnb.yaml"}, "should match pattern"),
    ({"file": "mnb.json"}, "should match pattern"),
    ({"version": "A" * 64}, "should match pattern"),
    ({"question_count": 0}, "greater than or equal to 1"),
    ({"ref": ""}, "at least 1 character"),
    ({"note": "x"}, "Extra inputs"),
])
def test_wi_ux2_13_imported_set_rules_fail_closed(change, match):
    with pytest.raises(ValidationError, match=match):
        bm.ImportedSet.model_validate({**SET, **change})


@pytest.mark.parametrize("change, match", [
    ({"question_id": "-q"}, "should match pattern"),
    ({"question": ""}, "at least 1 character"),
    ({"has_reference_sql": "false"}, "valid boolean"),
    ({"item_id": "g-de7ffde4147f6cda"}, "Extra inputs"),
])
def test_wi_ux2_13_imported_question_rules_fail_closed(change, match):
    with pytest.raises(ValidationError, match=match):
        bm.ImportedQuestion.model_validate({**QUESTION, **change})


def test_wi_ux2_13_imported_sets_follow_question_set_and_from_adds_import():
    assert bm.SET_QUESTION_ID_PATTERN == qs.QUESTION_ID_PATTERN
    assert set(bm.SET_KINDS) == set(qs.QuestionSet.model_fields["kind"].annotation.__args__)
    assert bm.ITEM_FROM == ("generated", "real", "import")
