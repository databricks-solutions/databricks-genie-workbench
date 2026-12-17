"""Curator labels. Drafts are AI output, a label counts only once a human confirms it, and agreement
is computed over confirmed labels per check (calibration.py reads the pairs). Offline: no MLflow here.

The record keys (``item_id``, ``check``, ``value``, ``evidence``, ``model``) are this module's own file shape, pending
a contract name (see the lead's report); the rules around them come from the ACs.
"""

import pytest

from genie_one_eval.scorers import labels
from genie_one_eval.scorers.labels import LabelImportError, agreement, confirm, counts_toward_agreement, import_drafts

NEW_MLFLOW = "3.17.2"  # the pinned MLflow (mlflow_conventions mlflow_version)
OLD_MLFLOW = "3.11.1"  # below the review queue API
MODEL = "databricks:/synthetic-drafter"


def _record(item_id="q-1", check="facts_match", value=True, evidence="Answer states 3.9M, result row has 3.9M",
            model=MODEL):
    return {"item_id": item_id, "check": check, "value": value, "evidence": evidence, "model": model}


def _drafts(n, check="facts_match", value=True):
    return [_record(item_id=f"q-{i}", check=check, value=value) for i in range(n)]


def _confirmed(n, *, grader=True, check="facts_match", value=True, reviewer="curator-1"):
    """n confirmed labels, each with the grader's verdict (pass when grader is True)."""
    out = []
    for lab in import_drafts(_drafts(n, check=check, value=value), mlflow_version=NEW_MLFLOW):
        out.append((confirm(lab, reviewer=reviewer), grader))
    return out


def test_wi_m3_25_1_a_drafted_label_imports_as_ai_drafted_with_its_evidence_and_no_confirmer():
    (lab,) = import_drafts([_record()], mlflow_version=NEW_MLFLOW)
    assert lab.drafted_by == "ai"
    assert lab.evidence == "Answer states 3.9M, result row has 3.9M"
    assert lab.confirmed_by is None
    assert lab.reviewer is None
    assert not counts_toward_agreement(lab)


@pytest.mark.parametrize("evidence", ["", "   ", None])
def test_wi_m3_25_1_a_label_with_no_evidence_is_rejected_naming_the_check(evidence):
    with pytest.raises(LabelImportError) as err:
        import_drafts([_record(check="groundedness", evidence=evidence)], mlflow_version=NEW_MLFLOW)
    assert "groundedness" in str(err.value)


def test_wi_m3_25_3_a_confirmation_is_stored_as_human_with_the_reviewer():
    (lab,) = import_drafts([_record()], mlflow_version=NEW_MLFLOW)
    done = confirm(lab, reviewer="curator-1")
    assert done.confirmed_by == "human"
    assert done.reviewer == "curator-1"
    assert done.value is True
    assert not done.flipped
    assert counts_toward_agreement(done)


def test_wi_m3_25_3_a_flip_records_the_new_value_and_keeps_the_draft():
    (lab,) = import_drafts([_record(value=True)], mlflow_version=NEW_MLFLOW)
    flipped = confirm(lab, reviewer="curator-1", value=False)
    assert flipped.value is False
    assert flipped.draft is True
    assert flipped.flipped
    assert flipped.confirmed_by == "human"


def test_wi_m3_25_3_the_drafter_model_cannot_confirm_its_own_label():
    (lab,) = import_drafts([_record(model=MODEL)], mlflow_version=NEW_MLFLOW)
    with pytest.raises(ValueError):
        confirm(lab, reviewer=MODEL)
    with pytest.raises(ValueError):
        confirm(lab, reviewer="ai")
    with pytest.raises(ValueError):
        confirm(lab, reviewer="")


def test_wi_m3_25_4_only_confirmed_labels_count_and_drafts_do_not_move_kappa():
    confirmed = _pairs("facts_match", [i % 2 == 0 for i in range(30)],
                       [(i % 2 == 0) if i >= 3 else (i % 2 != 0) for i in range(30)])
    # drafts that disagree with the grader on every case must not change the report
    drafts = import_drafts(_drafts(40, value=False), mlflow_version=NEW_MLFLOW)
    without = agreement(confirmed, check="facts_match")
    with_drafts = agreement(confirmed + [(lab, True) for lab in drafts], check="facts_match")
    assert without.kappa is not None
    assert with_drafts.confirmed == 30
    assert with_drafts.kappa == without.kappa


def test_wi_m3_25_4_fewer_than_30_confirmed_labels_is_not_evaluable():
    report = agreement(_confirmed(29), check="facts_match")
    assert report.confirmed == 29
    assert report.kappa is None
    assert report.status == "not evaluable: fewer than 30 confirmed labels"


def _pairs(check, values, graders):
    """Confirmed labels with the given curator values, paired with the grader's verdict per case."""
    drafts = import_drafts(
        [_record(item_id=f"{check}-{i}", check=check, value=v) for i, v in enumerate(values)],
        mlflow_version=NEW_MLFLOW,
    )
    return [(confirm(lab, reviewer="curator-1"), g) for lab, g in zip(drafts, graders)]


def test_wi_m3_25_4_cohens_kappa_is_reported_per_check():
    n = 30
    # facts: the grader is right on 27 of 30 confirmed labels
    facts = _pairs("facts_match", [i % 2 == 0 for i in range(n)],
                   [(i % 2 == 0) if i >= 3 else (i % 2 != 0) for i in range(n)])
    # sufficiency: the grader is right on 15 of 30, and no better than chance on the balanced split
    suff = _pairs("context_sufficiency", [i % 2 == 0 for i in range(n)], [i % 3 == 0 for i in range(n)])
    facts_report = agreement(facts, check="facts_match")
    suff_report = agreement(suff, check="context_sufficiency")
    assert facts_report.status == "evaluable"
    assert suff_report.status == "evaluable"
    assert facts_report.kappa is not None and suff_report.kappa is not None
    assert suff_report.kappa < facts_report.kappa


def test_wi_m3_25_4_a_drafted_label_is_never_counted_as_confirmed():
    """Plant target: a drafted label counted as confirmed."""
    (lab,) = import_drafts([_record()], mlflow_version=NEW_MLFLOW)
    assert counts_toward_agreement(lab) is False


def test_wi_m3_25_4_a_label_confirmed_by_its_drafters_own_model_is_not_counted():
    """Plant target: a label confirmed by its drafter's own model counted."""
    (lab,) = import_drafts([_record(model=MODEL)], mlflow_version=NEW_MLFLOW)
    self_confirmed = labels.Label(**{**lab.__dict__, "confirmed_by": "human", "reviewer": MODEL})
    assert counts_toward_agreement(self_confirmed) is False


def test_wi_m3_25_5_all_matching_at_30_or_more_flags_possible_bias_and_the_flip_rate():
    pairs = _confirmed(30, grader=True, value=True)
    # 3 of the 30 curators flipped the draft to False against a grader that said True: 27 agree, 3 disagree
    flipped = []
    for i, (lab, grader) in enumerate(pairs):
        if i < 3:
            lab = labels.Label(**{**lab.__dict__, "value": False, "flipped": True})
        flipped.append((lab, grader))
    report = agreement(flipped, check="facts_match")
    assert report.status == "evaluable"
    assert report.possible_bias is False
    assert report.flip_rate == pytest.approx(3 / 30)

    matching = agreement(_confirmed(30, grader=True, value=True), check="facts_match")
    assert matching.possible_bias is True
    assert matching.flip_rate == 0.0


def test_wi_m3_25_5_all_matching_under_30_does_not_flag_bias():
    report = agreement(_confirmed(29, grader=True, value=True), check="facts_match")
    assert report.possible_bias is False
