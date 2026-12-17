"""T9/E9 offline comparator. RT-1 measures changes in answers, not whether a citation returned."""

from dataclasses import dataclass, replace

import pytest
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.sources import citation_match
from genie_one_eval.verify import verdict as v

from .test_eval_to_fix import ASSETS, CASES, _reading, replay
from .test_wi_m1_08_job_phases import RUN_1, RUN_2


@dataclass(frozen=True)
class _Reading:
    """One recorded observation plus synthetic comparability facts not supplied by the action today."""

    citation: Score
    answer: str | None
    identity: str
    close: str | None = "2026-Q1"
    version: int = 1
    eligible: bool = True


def _read(given, run_id, question_id):
    trial = replay(given, "none_of_these")
    observation = trial.observations[0].model_copy(update={"run_id": run_id, "question_id": question_id})
    question = trial.case.question.model_copy(update={"id": question_id})
    return _Reading(citation_match(observation, question), _reading(trial)[1], observation.identity)


def _direct(before, after):
    """The prediction is that the missing refund citation returns, not that the answer changes."""
    if before is None or after is None:
        return "missing_read"
    old, new = before.citation, after.citation
    if (not before.eligible or not after.eligible or not before.close or after.close != before.close
            or before.version != after.version or not before.identity or before.identity != after.identity
            or (old.run_id, new.run_id) != (RUN_1, RUN_2) or old.question_id != new.question_id
            or old.grader_ref != new.grader_ref or not old.grader_ref
            or any(s.check_id != "citation_match" or s.turn is not None or s.repeat != 1
                   or (s.persona or "base") != "base" for s in (old, new))):
        return "not_comparable"
    for check in (old, new):
        evidence = check.evidence
        if (check.outcome not in ("pass", "fail") or not evidence.get("expected")
                or not isinstance(evidence.get("missing"), list) or evidence.get("unobserved")
                or evidence.get("agent_tables_unknown") or (check.outcome == "fail") != bool(evidence["missing"])):
            return "unreadable"
    target = ["table_or_metric_view", ASSETS["refunds"]]
    if old.evidence["expected"] != new.evidence["expected"] or target not in old.evidence["expected"]:
        return "changed_expectation"
    if target not in old.evidence["missing"]:
        return "not_a_baseline_miss"
    return "still_missing" if target in new.evidence["missing"] else "recovered"


MISSING = CASES["omitted_refund_citation"]["given"]
CITED = {**MISSING, "cited": ["refunds", "orders"]}
WRONG = {**MISSING, "answer": "Northeast net sales were $4,500,000.", "result": 4500000, "result_formula": "gross"}


@pytest.mark.parametrize("earlier,later,official,direct", [
    (MISSING, CITED, v.NO_EFFECT, "recovered"),
    (WRONG, MISSING, v.VERIFIED, "still_missing"),
])
def test_direct_check_and_answer_impact_can_move_independently(earlier, later, official, direct):
    # Six synthetic membership slots to exercise RT-1's sample rule. These are NOT independent labels.
    members = [f"affected-{i}" for i in range(6)]
    controls = [f"control-{i}" for i in range(6)]
    old = {k: _read(earlier, RUN_1, k) for k in members}
    new = {k: _read(later, RUN_2, k) for k in members}
    before = {k: r.answer for k, r in old.items()} | dict.fromkeys(controls, "fail")
    now = {k: r.answer for k, r in new.items()} | dict.fromkeys(controls, "fail")
    verdict = v.decide(members, before, now, v.Guard(v.CHECKED), controls)
    assert (verdict.result, verdict.control_read, verdict.control_recovered) == (official, 6, 0)
    assert [_direct(old[k], new[k]) for k in members] == [direct] * 6
    assert v.decide(members, before, now, v.Guard(v.CHECKED, breaks=("protected",)), controls).result == v.REGRESSED


def test_direct_recovery_needs_the_same_required_source_and_an_observable_pair():
    a, b = _read(MISSING, RUN_1, "sales"), _read(CITED, RUN_2, "sales")
    assert _direct(a, replace(b, answer=None)) == "recovered"  # the citation has its own readable evidence
    assert _direct(a, None) == "missing_read"
    assert _direct(_read(CITED, RUN_1, "sales"), b) == "not_a_baseline_miss"
    # The specific citation recovered even though a separate source is now missing.
    partial = _read({**CITED, "cited": ["refunds"]}, RUN_2, "sales")
    assert partial.citation.outcome == "fail" and _direct(a, partial) == "recovered"
    removed = _read({**CITED, "expected": ["orders"]}, RUN_2, "sales")
    assert removed.citation.outcome == "pass" and _direct(a, removed) == "changed_expectation"
    for changed in (replace(b, close=None), replace(b, close="2026-Q2"), replace(b, identity="other"),
                    replace(b, version=2), replace(b, eligible=False)):
        assert _direct(a, changed) == "not_comparable"
    for field, value in (("question_id", "other"), ("repeat", 0), ("run_id", RUN_1), ("persona", "analyst"),
                         ("grader_ref", "new"), ("turn", 3), ("check_id", "rows_match")):
        assert _direct(a, replace(b, citation=b.citation.model_copy(update={field: value}))) == "not_comparable"
    unread = b.citation.model_copy(update={"outcome": "not_evaluable"})
    assert _direct(a, replace(b, citation=unread)) == "unreadable"
    assert _direct(a, replace(b, citation=b.citation.model_copy(update={"evidence": {}}))) == "unreadable"


def test_direct_effect_reuses_shared_scalar_claim_helper_with_identical_behavior():
    from genie_one_eval.rules.review import compare_scalar_claim, extract_scalar_claim
    from genie_one_eval.verify import direct_effect

    sales_trial = replay(CASES["refunds_omitted_in_agent"]["given"], "reference_right")
    q = sales_trial.case.question
    obs = sales_trial.observations[0]
    assert direct_effect._claim(q, obs) == extract_scalar_claim(q.question, obs, handoff_agent_only=True)
    claim = direct_effect._claim(q, obs)
    assert claim is not None
    assert claim[0] == "Northeast net sales"
    assert str(claim[1].value) == "4500000" and claim[1].unit == "$"
    assert compare_scalar_claim(claim[1], 4500000) is True
    assert compare_scalar_claim(claim[1], 4200000) is False
    # Negation, multiple numbers, and percentages abstain identically in both callers.
    for bad_answer in (
        "Northeast net sales were not $4,200,000.",
        "Northeast net sales were $4,500,000. Correction: $4,200,000.",
        "Northeast net sales were 42%.",
    ):
        bad_obs = obs.model_copy(update={"final_answer": bad_answer})
        assert direct_effect._claim(q, bad_obs) is None
        assert extract_scalar_claim(q.question, bad_obs, handoff_agent_only=True) is None
    # Plausibly rounded amount abstains cleanly.
    rounded_obs = obs.model_copy(update={"final_answer": "Northeast net sales were $4M."})
    rounded_claim = direct_effect._claim(q, rounded_obs)
    assert rounded_claim is not None
    assert compare_scalar_claim(rounded_claim[1], 4200000) is None
    # Parity with original direct_effect._claim: cue words inside the question's own verbatim subject are accepted.
    q_excl = q.model_copy(update={"question": "What were net sales excluding refunds in Q1?"})
    obs_excl = obs.model_copy(update={"final_answer": "net sales excluding refunds were $4,500,000."})
    excl_claim = direct_effect._claim(q_excl, obs_excl)
    assert excl_claim is not None and excl_claim[0] == "net sales excluding refunds"
    assert str(excl_claim[1].value) == "4500000" and excl_claim[1].unit == "$"
    q_not = q.model_copy(update={"question": "What were orders not cancelled in Q1?"})
    obs_not = obs.model_copy(update={"final_answer": "orders not cancelled were 42."})
    not_claim = direct_effect._claim(q_not, obs_not)
    assert not_claim is not None and not_claim[0] == "orders not cancelled" and str(not_claim[1].value) == "42"
