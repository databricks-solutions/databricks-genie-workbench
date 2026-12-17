"""JUDGE-1: judge quality is a release responsibility. Each judge's pinned prompt is tested
against a fixed hand-labelled set (tests/fixtures/judges_labelled.yaml; correctness has its own,
tests/fixtures/correctness_labelled.yaml, in test_lane_b8_judge_calibration.py). No run waits on this.

- CI: a fake model that plays back the labels agrees with every case (the set is read, each case is asked with its
  fields, and the verdicts are compared through the judge's own outcome rule, contracts/score.judged_outcome); a
  model that says yes, or no, to everything disagrees, so the set holds both kinds of case.
- Release (live): the pinned prompt on the gateway route against the same set, run only when the four
  G1E_RELEASE_* settings are given, before a release, by us:
    G1E_RELEASE_PROFILE=... G1E_RELEASE_ENDPOINT=... G1E_RELEASE_CATALOG=... G1E_RELEASE_SCHEMA=... \
      uv run --frozen --extra dev pytest -q packages/genie-one-eval/tests/unit/test_judge1_release.py \
      packages/genie-one-eval/tests/unit/test_lane_b8_judge_calibration.py
  A judge whose agreement with the labels is under the bar fails the release.

The quality judge (question_quality@5, generate's gate) has its release set here too,
the 33 wording-only cases of the JL-2 draft with the labels the human accepted. Each case's fields are exactly what
generate sends it (qualify.quality_input: the question, the asset's name and columns, and the measure with its owner's
definition, or null), and the release check asks it as generate does (Judge.ask, the pick read by GenerateJudge). A
pick-one judge's answer is scored pass or not pass through judged_outcome; its bar is benchmark.yaml calibration's,
Cohen's kappa of at least CALIBRATION_BAR over at least CALIBRATION_MIN_PAIRS pairs.

Synthetic data only."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
import yaml
from genie_one_eval.contracts.benchmark import CALIBRATION_BAR, CALIBRATION_MIN_PAIRS
from genie_one_eval.contracts.score import judged_outcome
from genie_one_eval.generate import qualify as gate
from genie_one_eval.scorers import calibration
from genie_one_eval.scorers.ai import GraderError, Verdict
from genie_one_eval.scorers.prompts import GROUNDEDNESS, REFERENCE_WRONG
from genie_one_eval.scorers.special import INTENT_CLARIFY

from ._eval_quality import compare_picks
from .test_wi_m3g_08_gate_qualify import candidate, route

LABELLED = Path(__file__).resolve().parents[1] / "fixtures" / "judges_labelled.yaml"
RELEASE = ("G1E_RELEASE_PROFILE", "G1E_RELEASE_ENDPOINT", "G1E_RELEASE_CATALOG", "G1E_RELEASE_SCHEMA")
QUALITY = "question_quality"  # Generate's quality judge, the pin qualify sends
PROMPTS = {"groundedness": GROUNDEDNESS, "intent_clarify": INTENT_CLARIFY, "reference_wrong": REFERENCE_WRONG,
           QUALITY: gate.QUALITY}


def _sets() -> dict[str, list[dict]]:
    return yaml.safe_load(LABELLED.read_text(encoding="utf-8"))["judges"]


def _outcome(judge: str, verdict: Verdict) -> str:
    """The outcome a run writes for this verdict (JUDGE-1's one rule). The quality judge is pick-one with no pick that
    judges a key wrong: its pick scores pass when it is ``pass`` and fail for any other choice."""
    if judge == "reference_wrong":
        return judged_outcome(judge, pick=verdict.pick)
    if judge == QUALITY:
        return judged_outcome(judge, verdict="pass" if verdict.pick == "pass" else "fail")
    return judged_outcome(judge, verdict="pass" if verdict.passed else "fail")


def _agreement(judge: str, ask) -> float:
    cases = _sets()[judge]
    return sum(_outcome(judge, ask(c)) == c["label"] for c in cases) / len(cases)


def _picks(judge, cases, predictions):
    return compare_picks(cases, predictions, PROMPTS[judge].choices, lambda v: _outcome(judge, v))


def _collect(cases, ask) -> dict[str, Verdict | GraderError | None]:
    """Stop on the first judge error as before. Keep unattempted cases in the denominator."""
    results = dict.fromkeys(c["id"] for c in cases)
    if len(results) != len(cases):
        raise ValueError("duplicate case id")
    for case in cases:
        try:
            results[case["id"]] = ask(case["fields"])
        except GraderError as exc:
            results[case["id"]] = exc
            break
    return results


def _kappa(judge: str, ask) -> tuple[int, float | None]:
    """benchmark.yaml calibration over the set: the pairs and Cohen's kappa of the judge's pass against the label's."""
    pairs = [calibration.Pair(c["id"], _outcome(judge, ask(c)) == "pass", c["label"] == "pass") for c in _sets()[judge]]
    k = calibration.kappa(pairs)
    return len(pairs), None if k is None else float(k)


def _played_back(case: dict) -> Verdict:
    if "pick" in case:
        return Verdict(case["label"] == "pass", "fake", pick=case["pick"])
    return Verdict(case["label"] == "pass", "fake")


def test_judge1_every_kept_judge_without_its_own_set_has_one_here():
    assert set(_sets()) == set(PROMPTS)


def test_opposite_reference_picks_can_pass_the_binary_release_check():
    swap = {"genie_one_correct": "reference_right", "reference_right": "genie_one_correct"}
    cases = _sets()["reference_wrong"]
    predictions = {c["id"]: Verdict(False, "synthetic", pick=swap.get(c["pick"], c["pick"])) for c in cases}
    assert _agreement("reference_wrong", lambda c: predictions[c["id"]]) == 1.0
    errors = [(c["pick"], predictions[c["id"]].pick) for c in cases if c["pick"] != predictions[c["id"]].pick]
    assert sorted(errors) == sorted(swap.items())
    assert len(cases) - len(errors) == 4
    report = _picks("reference_wrong", cases, predictions.items())
    assert report.binary == (6, 6) and report.exact == (4, 6)
    assert report.kappa == 1 and report.opposite == 2
    assert report.matrix["reference_right"]["genie_one_correct"] == 1
    assert report.matrix["genie_one_correct"]["reference_right"] == 1
    assert report.missing_classes == {"both_right", "none_of_these"}
    assert report.macro_f1 is None  # four represented classes cannot qualify a six-way check


@pytest.mark.parametrize("judge", ["reference_wrong", QUALITY])
def test_pick_diagnostics_reject_constant_majority_shuffled_and_flipped_outputs(judge):
    from collections import Counter

    cases = _sets()[judge]
    choices = PROMPTS[judge].choices
    expected = [c["pick"] for c in cases]

    def compare(picks):
        return _picks(judge, cases, ((c["id"], Verdict(False, "synthetic", pick=p))
                                     for c, p in zip(cases, picks, strict=True)))

    positive = compare(expected)
    assert positive.exact == positive.binary == (len(cases), len(cases))
    if judge == QUALITY:
        assert positive.macro_f1 == 1.0
        failures = [p for p in choices if p != "pass"]
        swapped = dict(zip(failures, failures[1:] + failures[:1], strict=True))
        wrong = compare([swapped.get(p, p) for p in expected])
        assert wrong.binary == (33, 33) and wrong.exact == (15, 33)
    majority = Counter(expected).most_common(1)[0][0]
    for picks in ([majority] * len(cases), expected[1:] + expected[:1],
                  [choices[(choices.index(p) + 1) % len(choices)] for p in expected]):
        assert compare(picks).exact[0] < len(cases)
    for pick in choices:
        constant = compare([pick] * len(cases))
        assert constant.exact[0] < len(cases)
        assert constant.kappa is None or constant.kappa <= 0


def test_invalid_outputs_errors_and_valid_abstentions_are_not_interchangeable():
    judge = "reference_wrong"
    cases = _sets()[judge]
    results = [(c["id"], _played_back(c)) for c in cases]
    bad = [Verdict(False, "fake", pick="unlisted"), Verdict(False, "no pick"), None, GraderError("synthetic")]
    report = _picks(judge, cases, [(c["id"], p) for c, p in zip(cases[:4], bad, strict=True)] + results[4:])
    assert report.binary == report.exact == (2, 6)
    assert report.conditional == (2, 2)
    assert report.missing == {"invalid": 1, "no_result": 2, "error": 1}
    # Nothing may be silently removed from a denominator or overwritten by dict construction.
    for mismatched in [results[:-1], results + results[:1], results + [("extra", None)]]:
        with pytest.raises(ValueError, match="prediction"):
            _picks(judge, cases, mismatched)
    with pytest.raises(ValueError, match="label"):
        _picks(judge, cases + cases[:1], results)


def test_a_failed_call_stops_spend_without_erasing_the_rest_of_the_release_set():
    cases = _sets()["reference_wrong"]
    seen = []

    def ask(fields):
        seen.append(fields)
        if len(seen) == 2:
            raise GraderError("synthetic")
        return _played_back(cases[0])

    with pytest.raises(ValueError, match="duplicate"):
        _collect(cases + cases[:1], ask)
    assert not seen
    results = _collect(cases, ask)
    assert seen == [c["fields"] for c in cases[:2]]
    report = _picks("reference_wrong", cases, results.items())
    assert report.exact == (1, 6) and report.conditional == (1, 1)
    assert report.missing == {"error": 1, "no_result": 4}


@pytest.mark.parametrize("judge", sorted(PROMPTS))
def test_judge1_each_set_holds_both_kinds_of_case_and_the_judges_fields(judge):
    cases = _sets()[judge]
    assert {c["label"] for c in cases} == {"pass", "fail"}
    assert len({c["id"] for c in cases}) == len(cases)
    for case in cases:
        assert set(case["fields"]) == set(_sets_fields(judge)), case["id"]


def _sets_fields(judge: str) -> tuple[str, ...]:
    return {"groundedness": ("question", "answer", "sources", "result_rows"),
            "intent_clarify": ("question", "answer"),
            "reference_wrong": ("question", "answer", "cited_sources", "expected_sources", "row_match"),
            QUALITY: ("question", "asset", "measure")}[judge]


@pytest.mark.parametrize("judge", sorted(PROMPTS))
def test_judge1_a_fake_model_playing_back_the_labels_agrees_and_a_constant_one_does_not(judge):
    assert _agreement(judge, _played_back) == 1.0
    if judge == "reference_wrong":
        always = [Verdict(False, "fake", pick="reference_wrong"), Verdict(False, "fake", pick="neither")]
    elif judge == QUALITY:
        always = [Verdict(False, "fake", pick="pass"), Verdict(False, "fake", pick="judged_ambiguous")]
    else:
        always = [Verdict(True, "fake"), Verdict(False, "fake")]
    for verdict in always:
        assert _agreement(judge, lambda c, v=verdict: v) < float(CALIBRATION_BAR)


# --- JL-3: the quality judge's release set ---------------------------------------------------------------------------

def _quality_cases() -> list[dict]:
    return _sets()[QUALITY]


def test_jl3_the_quality_set_is_the_33_wording_cases_with_both_outcomes_and_every_choice():
    cases = _quality_cases()
    assert [c["id"] for c in cases] == [f"W{n:02d}" for n in range(1, 34)]
    assert len(cases) >= CALIBRATION_MIN_PAIRS
    assert {c["pick"] for c in cases} == set(gate.QUALITY_CHOICES)
    for c in cases:  # a label is the pick scored pass or not pass
        assert c["label"] == ("pass" if c["pick"] == "pass" else "fail"), c["id"]
    assert sum(c["label"] == "pass" for c in cases) == 15
    # the human's JL-3 calls: W19 pass, W30 ambiguous, W32 and W33 ambiguous (no period is ambiguous)
    picks = {c["id"]: c["pick"] for c in cases}
    assert (picks["W19"], picks["W30"], picks["W32"], picks["W33"]) == ("pass",) + ("judged_ambiguous",) * 3


def test_jl3_each_quality_case_is_exactly_what_generate_sends_the_judge():
    """The release check sends what generate sends: each case's fields are qualify.quality_input's own payload for a
    candidate with that question, over a metadata entry with those columns and the measure's owner definition."""
    for c in _quality_cases():
        fields = c["fields"]
        asset, measure = fields["asset"], fields["measure"]
        definitions = {} if measure is None or measure["definition"] is None else {
            measure["name"]: measure["definition"]}
        metadata = {asset["name"]: {"name": asset["name"], "columns": asset["columns"], "definitions": definitions}}
        built = candidate(question=fields["question"], asset=asset["name"],
                          route=None if measure is None else route(measure=measure["name"]))
        assert gate.quality_input(built, metadata) == fields, c["id"]


def test_jl3_the_quality_bar_is_calibrations_kappa_over_at_least_30_pairs():
    pairs, k = _kappa(QUALITY, _played_back)
    assert pairs >= CALIBRATION_MIN_PAIRS and k == 1.0
    for pick in gate.QUALITY_CHOICES:  # a judge that picks one thing for everything has no kappa above 0
        _, constant = _kappa(QUALITY, lambda c, p=pick: Verdict(False, "fake", pick=p))
        assert constant is None or constant < float(CALIBRATION_BAR)


def test_jl3_the_release_check_enumerates_the_quality_judge_with_qualifys_pin():
    assert PROMPTS[QUALITY] is gate.QUALITY and gate.QUALITY.ref == "question_quality@5"
    marks = [m for m in test_release_each_judges_pinned_prompt_agrees_with_the_labelled_set.pytestmark
             if m.name == "parametrize"]
    assert [m.args for m in marks] == [("judge", sorted(PROMPTS))] and QUALITY in marks[0].args[1]


@pytest.mark.skipif(not all(os.environ.get(name) for name in RELEASE),
                    reason="the release check calls a workspace: set " + ", ".join(RELEASE))
@pytest.mark.parametrize("judge", sorted(PROMPTS))
def test_release_each_judges_pinned_prompt_agrees_with_the_labelled_set(judge, record_property):  # pragma: no cover
    from databricks.sdk import WorkspaceClient
    from genie_one_eval.scorers.ai import Judge
    from genie_one_eval.scorers.prompts.registry import PromptRegistry

    env = {name: os.environ[name] for name in RELEASE}
    live = Judge(WorkspaceClient(profile=env["G1E_RELEASE_PROFILE"]), env["G1E_RELEASE_ENDPOINT"],
                 PromptRegistry(env["G1E_RELEASE_CATALOG"], env["G1E_RELEASE_SCHEMA"]))

    cases = _sets()[judge]
    results = _collect(cases, lambda fields: live.ask(PROMPTS[judge], fields, run_id="release-judge-test")[0])

    def asked(case: dict) -> Verdict:
        verdict = results[case["id"]]
        assert isinstance(verdict, Verdict), (judge, case["id"], "judge unavailable")
        return verdict

    if PROMPTS[judge].choices:
        # Same calls, no second judge or changed release bar. This historical reference set has hints.
        report = _picks(judge, cases, results.items())
        record_property("pick_diagnostics", repr(report))
        assert not report.missing, report

    if judge == QUALITY:  # Benchmark.yaml calibration's bar, kappa over at least 30 pairs
        pairs, k = _kappa(judge, asked)
        assert pairs >= CALIBRATION_MIN_PAIRS and k is not None and k >= float(CALIBRATION_BAR), (judge, pairs, k)
        return
    agreement = _agreement(judge, asked)
    assert agreement >= float(CALIBRATION_BAR), (judge, agreement)
