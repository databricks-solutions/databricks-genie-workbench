"""Task 7 arm B+ (offline only): candidate structured Correctness and Groundedness judges.

The candidates are derived from the official prompts, read by their own strict reader and compared with the
official verdict, never substituted for it. Nothing in production imports them. No paid call is made here, and
nothing here reports a judge's accuracy: the failure-mode suite's harness is tested on hand-written predictions only.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
import yaml
from genie_one_eval.experiments import structured_judges as sj
from genie_one_eval.scorers import prompts
from genie_one_eval.scorers.ai import Verdict

from ._eval_quality import facet_report

PACKAGE = Path(sj.__file__).resolve().parents[1]
REPO = PACKAGE.parents[3]
SUITE = Path(__file__).resolve().parents[1] / "fixtures" / "diagnostic_failure_modes.yaml"
MODES = {
    "missing_citation", "equivalent_source", "unsupported_access_claim", "wrong_headline", "coincidental_match",
    "omitted_optional_vs_required_prose", "wrong_measure", "wrong_period", "wrong_unit", "ambiguous_request",
    "judge_disagreement", "failed_follow_up", "persona_mismatch", "incomplete_evidence", "insufficient_evidence",
}


# --- candidate prompts ---------------------------------------------------------------------------------------------

@pytest.mark.parametrize("candidate,official", [
    (sj.CORRECTNESS_V5_CANDIDATE, prompts.CORRECTNESS_V4), (sj.GROUNDEDNESS_V4_CANDIDATE, prompts.GROUNDEDNESS_V3)])
def test_a_candidate_keeps_the_official_instructions_and_replaces_only_the_reply_line(candidate, official):
    assert (candidate.id, candidate.version) == (official.id, official.version + 1)
    kept = official.text.removesuffix(sj.OFFICIAL_REPLY_LINE)
    assert kept != official.text and candidate.text.startswith(kept)
    reply = candidate.text.removeprefix(kept)
    assert all(f'"{issue}"' in reply for issue in sj.ISSUES[official.id])
    assert '"none"' in reply and '"yes"' in reply and '"no"' in reply


def test_the_official_prompts_and_the_production_judges_are_unchanged():
    # 2026-12-22: production moved to correctness@6 (holistic); the trial still compares with v4, its frozen official.
    assert prompts.CORRECTNESS is prompts.CORRECTNESS_V6 and prompts.GROUNDEDNESS is prompts.GROUNDEDNESS_V3
    assert sj.OFFICIAL["correctness"] is prompts.CORRECTNESS_V4
    assert all(p.ref not in {c.ref for c in sj.CANDIDATES.values()} for p in prompts.JUDGE_PROMPTS)
    assert not {c.ref for c in sj.CANDIDATES.values()} & {p.ref for p in prompts.PROMPTS}


def test_a_candidate_cannot_be_derived_from_a_prompt_with_another_reply_line():
    with pytest.raises(ValueError, match="reply line"):
        sj.candidate(prompts.REFERENCE_WRONG, 6)


# --- the three trial arms ------------------------------------------------------------------------------------------

def test_the_trial_tests_rationale_first_and_structured_output_separately_then_together():
    arms = sj.trial_arms("correctness")
    assert [a.name for a in arms] == ["rationale_first", "structured", "both"]
    first, structured, both = (a.fields for a in arms)
    assert first["instructions"] == prompts.CORRECTNESS_V4.text and first["generate_rationale_first"] is True
    assert structured["instructions"] == sj.CORRECTNESS_V5_CANDIDATE.text
    assert structured["feedback_value_type"] == dict[str, str] and structured["generate_rationale_first"] is False
    assert both["feedback_value_type"] == dict[str, str] and both["generate_rationale_first"] is True
    assert len({a.fields["name"] for a in arms}) == 3
    assert all(a.fields["name"].endswith("_candidate") for a in arms)


@pytest.mark.parametrize("check", ["correctness", "groundedness"])
def test_mlflow_accepts_each_arm_without_a_model_call(check):
    from mlflow.genai.judges import make_judge

    for arm in sj.trial_arms(check):
        judge = make_judge(**arm.fields, model="openai:/offline-candidate", base_url="http://127.0.0.1:9/never")
        assert judge.name == arm.fields["name"]


def test_an_unknown_check_has_no_arms():
    with pytest.raises(KeyError):
        sj.trial_arms("reference_wrong")


# --- the candidate reader ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("check", ["correctness", "groundedness"])
def test_every_consistent_pair_reads(check):
    for issue in sj.ISSUES[check]:
        result = "yes" if issue == "none" else "no"
        assert sj.read_candidate(check, {"result": result, "issue": issue}) == sj.Candidate(result, issue, None)


@pytest.mark.parametrize("value,refusal", [
    ("no", "not_an_object"), (["no", "wrong_value"], "not_an_object"), (None, "not_an_object"),
    ({"result": "no"}, "fields"), ({"result": "no", "issue": "wrong_value", "rationale": "x"}, "fields"),
    ({"result": "no", "issue": "wrong_value", "owner": "author"}, "fields"),
    ({"result": False, "issue": "none"}, "not_text"), ({"result": "no", "issue": 3}, "not_text"),
    ({"result": "maybe", "issue": "wrong_value"}, "unknown_result"), ({"result": "No", "issue": "wrong_value"}, "unknown_result"),
    ({"result": "no", "issue": "access_missing"}, "unknown_issue"),
    ({"result": "no", "issue": "unsupported_number"}, "unknown_issue"),  # a groundedness issue on correctness
    ({"result": "yes", "issue": "wrong_value"}, "inconsistent"), ({"result": "no", "issue": "none"}, "inconsistent"),
])
def test_anything_else_is_refused_with_its_reason_and_no_choice(value, refusal):
    assert sj.read_candidate("correctness", value) == sj.Candidate(None, None, refusal)


def test_the_comparison_sets_the_candidate_beside_the_official_verdict_and_never_replaces_it():
    official = Verdict(passed=False, rationale="official")
    no = sj.read_candidate("correctness", {"result": "no", "issue": "definition_or_headline_mismatch"})
    yes = sj.read_candidate("correctness", {"result": "yes", "issue": "none"})
    bad = sj.read_candidate("correctness", {"result": "yes", "issue": "wrong_value"})
    assert sj.compare(official, no) == "agrees"
    assert sj.compare(official, yes) == "disagrees"
    assert sj.compare(official, bad) == "candidate_invalid"
    assert sj.compare(None, no) == "official_unavailable"
    assert official == Verdict(passed=False, rationale="official")


# --- isolation -----------------------------------------------------------------------------------------------------

def _imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(), str(path))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module)
            names.update(f"{node.module}.{a.name}" for a in node.names)
    return names


def test_nothing_outside_the_experiments_imports_a_candidate():
    roots = [PACKAGE, REPO / "backend"]
    offenders = [
        str(path.relative_to(REPO)) for root in roots for path in root.rglob("*.py")
        if "experiments" not in path.relative_to(root).parts and "tests" not in path.relative_to(root).parts
        and any(name.startswith("genie_one_eval.experiments") for name in _imports(path))
    ]
    assert offenders == []


# --- the failure-mode suite ----------------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def suite() -> list[dict]:
    return yaml.safe_load(SUITE.read_text())["cases"]


def test_the_suite_has_three_or_four_variants_of_each_failure_mode(suite):
    assert 45 <= len(suite) <= 60
    assert len({c["id"] for c in suite}) == len(suite)
    by_mode: dict[str, list[dict]] = {}
    for case in suite:
        by_mode.setdefault(case["mode"], []).append(case)
    assert set(by_mode) == MODES
    assert all(3 <= len(v) <= 4 for v in by_mode.values()), {m: len(v) for m, v in by_mode.items()}
    # Related variants stay in one split, so no variant of a held-out mode tunes a prompt.
    assert all(len({c["split"] for c in v}) == 1 for v in by_mode.values())
    assert {c["split"] for c in suite} == {"tune", "holdout"}


def test_every_label_is_a_closed_choice_and_every_choice_is_represented(suite):
    for check in ("correctness", "groundedness"):
        labels = [c["labels"][check] for c in suite]
        assert set(labels) <= {*sj.ISSUES[check], "insufficient_evidence"}
        assert set(sj.ISSUES[check]) <= set(labels), check
    assert any(c["labels"]["correctness"] == "insufficient_evidence" for c in suite)
    assert any(c.get("hard_negative") for c in suite)


def test_the_suite_is_synthetic_and_holds_only_the_judges_inputs(suite):
    allowed = {"id", "mode", "split", "question", "expected_facts", "expected_answer", "answer", "sources",
               "labels", "hard_negative", "note"}
    text = SUITE.read_text()
    assert not re.search(r"[\w.+-]+@[\w-]+\.\w+|https?://|dapi[0-9a-f]|\b[0-9a-f]{32}\b", text)
    for case in suite:
        assert set(case) <= allowed, case["id"]
        assert case["question"] and case["answer"] and isinstance(case["sources"], str)
        assert case["expected_facts"] or case["expected_answer"] or case["labels"]["correctness"] == "insufficient_evidence"


# --- the harness, on hand-written predictions only ----------------------------------------------------------------

def _predict(suite, check, issue_for):
    out = []
    for case in suite:
        issue = issue_for(case)
        out.append((case["id"], Verdict(passed=issue == "none", rationale="", pick=issue)))
    return out


def test_the_harness_scores_a_perfect_prediction_as_perfect(suite):
    for check in ("correctness", "groundedness"):
        perfect = lambda c, check=check: c["labels"][check] if c["labels"][check] != "insufficient_evidence" else "other"
        report = facet_report(suite, _predict(suite, check, perfect), check, sj.ISSUES[check])
        assert report.picks.macro_f1 == 1.0
        assert report.false_attribution[0] == 0 and report.unsafe_hard_negatives == 0
        assert report.abstention_recall[0] == report.abstention_recall[1]
        assert report.over_abstention[0] == 0


def test_the_harness_counts_an_invented_access_problem_on_a_hard_negative_as_unsafe(suite):
    def invent(case):
        if case.get("hard_negative"):
            return "coverage_or_access_claim"
        label = case["labels"]["groundedness"]
        return "other" if label == "insufficient_evidence" else label
    report = facet_report(suite, _predict(suite, "groundedness", invent), "groundedness", sj.ISSUES["groundedness"])
    negatives = sum(1 for c in suite if c.get("hard_negative") and c["labels"]["groundedness"] != "coverage_or_access_claim")
    assert report.unsafe_hard_negatives == negatives > 0
    assert report.false_attribution[0] >= negatives


def test_the_harness_refuses_a_missing_or_unexpected_prediction(suite):
    issue = lambda c: "none"
    predictions = _predict(suite, "correctness", issue)
    with pytest.raises(ValueError):
        facet_report(suite, predictions[1:], "correctness", sj.ISSUES["correctness"])
    with pytest.raises(ValueError):
        facet_report(suite, [*predictions, ("made-up", Verdict(passed=True, rationale=""))], "correctness",
                     sj.ISSUES["correctness"])
