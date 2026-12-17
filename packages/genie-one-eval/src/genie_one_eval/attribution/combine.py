"""Combining repeats into a question's verdict.

- A check passes for a question only when it passes on every evaluable repeat.
- A question is inconsistent when repeats disagree on any check but a flag (``FLAG_CHECKS``), or their headline values
  (``exact.headline_values``) or citation sets differ, counting only citations of
  stable assets.
- Not evaluable on every repeat means not evaluable; not evaluable on some
  repeats is decided by the evaluable ones.

The combined verdict is stored as ``repeat = 0`` with ``inconsistent`` in its evidence.

``consistency`` (repeat 0 only) is that comparison as a check: it passes when the
repeats agree and fails when the question is inconsistent, with reason
``answer_and_citations_differ`` (the citation sets changed along with the answer, which
diagnosis reads as conflicting: ``evidence.conflicting``), ``citations_differ``,
``headline_values_differ`` or ``checks_differ``. A changed citation set never changes an
answer check's verdict. Fewer than 2 repeats without an error is ``not_evaluable``: with
``repeat_error`` when a repeat errored, else ``single_repeat`` (a ``repeats = 1`` run).

It certifies only on complete, comparable answers: a ``failed`` or
``incomplete`` repeat makes it ``not_evaluable`` / ``repeat_not_completed``; a fail needs a
difference shown between answers; a pass needs headline values on every repeat, else
``not_evaluable`` / ``no_answer_evidence``.
"""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

from genie_one_eval.contracts.observation import GUARDRAIL_REFUSED, Observation, errored_reason
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score, combined_outcome
from genie_one_eval.rules import citations as citation_rules

if TYPE_CHECKING:  # scorers imports this module; importing it back here would be circular
    from genie_one_eval.scorers.context import SlotContext

EVALUABLE = ("pass", "fail")
REFERENCE_NO_ACCESS = "reference_no_access"
CONSISTENCY = "consistency"
CONSISTENCY_REF = "exact.consistency@1"
REPEAT_ERROR = "repeat_error"  # fewer than 2 repeats left because one errored
SINGLE_REPEAT = "single_repeat"  # a one-repeat run: nothing to compare
NOT_ANSWERED = "repeat_not_completed"  # a failed or incomplete repeat: no full answer to compare
NO_ANSWER_EVIDENCE = "no_answer_evidence"  # no headline value on some repeat: agreement isn't shown
# The checks on the answer itself: one of them disagreeing across repeats is a different answer.
# The answer checks whose disagreement between repeats makes a question inconsistent in its answer. A disagreement
# list, not the answer-accuracy rule: accuracy reads one check per question (rules/answer.py, CD2f).
DISAGREEMENT_ANSWER_CHECKS = frozenset({"rows_match", "facts_match"})


# Citations whose IDs don't name a stable asset, from the one rule in genie_one_eval.rules.citations.
# They stay in the observation and count for the citation check; they don't make repeats disagree.
UNSTABLE_CITATION_KINDS = citation_rules.UNSTABLE_CITATION_KINDS
# Checks that only flag: their own repeat-0 row is combined as any check's, but a
# disagreement between their repeats never makes the question inconsistent, so no other check's
# outcome or evidence changes with them.
# diagnosis 1.13: right_tool too, a check of its own beside sources that changes no other outcome.
FLAG_CHECKS = frozenset({"earlier_conversation", "right_tool"})


def _citation_set(obs: Observation) -> frozenset[tuple[str, str]]:
    return citation_rules.stable_citation_set(obs.citations)


def _answered(observations: list[Observation]) -> list[Observation]:
    """The repeats whose answer is complete enough to compare: ``completed`` ones. A ``failed`` or
    ``incomplete`` repeat has no full answer, so nothing about it is shown to differ or agree."""
    return [o for o in observations if o.status == "completed"]


def citations_differ(observations: list[Observation]) -> bool:
    sets = {_citation_set(o) for o in _answered(observations)}
    return len(sets) > 1


def _headlines(obs: Observation) -> frozenset:
    from genie_one_eval.scorers.exact import headline_values  # here, not at module level: see above

    return frozenset((v.value, v.unit) for v in headline_values(obs.final_answer, obs.result))


def headline_values_differ(observations: list[Observation]) -> bool:
    """Whether two answered repeats state different headline values. A repeat with none extracted
    has no value to compare, never "no values" equal to another's (no empty-equals-empty)."""
    return len({h for o in _answered(observations) if (h := _headlines(o))}) > 1


def _disagreements(scores: list[Score]) -> dict[str, bool]:
    by_check: dict[str, set] = defaultdict(set)
    for s in scores:
        if s.repeat > 0 and s.check_id not in FLAG_CHECKS:
            by_check[s.check_id].add(s.outcome if s.outcome in EVALUABLE else None)
    return {check: len(outcomes - {None}) > 1 for check, outcomes in by_check.items()}


def consistency_verdict(scores: list[Score], observations: list[Observation]) -> Score | None:
    """The repeat-0 ``consistency`` row of one question, over its per-repeat check rows and its
    observations. None without observations."""
    observations = sorted(observations, key=lambda o: o.repeat)
    if not observations:
        return None
    first = observations[0]

    def score(outcome: str, reason: str | None = None, **evidence) -> Score:
        return Score(run_id=first.run_id, question_id=first.question_id, repeat=0, check_id=CONSISTENCY,
                     outcome=outcome, reason=reason, grader_ref=CONSISTENCY_REF, evidence=evidence)

    ok = [o for o in observations if o.status != "error"]
    if len(ok) < 2:
        refused = any(o.status == "error" and errored_reason(o) == GUARDRAIL_REFUSED for o in observations)
        reason = (GUARDRAIL_REFUSED if refused else REPEAT_ERROR) if len(ok) < len(observations) else SINGLE_REPEAT
        return score("not_evaluable", reason, repeats=len(observations), compared=len(ok))
    if len(_answered(ok)) < len(ok):
        # A failed or incomplete repeat has no full answer to compare.
        return score("not_evaluable", NOT_ANSWERED, repeats=len(observations),
                     statuses={str(o.repeat): o.status for o in ok})
    checks = sorted(c for c, d in _disagreements(scores).items() if d)
    values = headline_values_differ(ok)
    sources = citations_differ(ok)
    answer = values or any(c in DISAGREEMENT_ANSWER_CHECKS for c in checks)
    headlines = {str(o.repeat): sorted(f"{u}:{v}" for v, u in _headlines(o)) for o in ok}
    evidence = {
        "headline_values": headlines,
        "citation_sets": {str(o.repeat): sorted([k, r] for k, r in _citation_set(o)) for o in ok},
        "headline_values_differ": values,
        "citations_differ": sources,
        "checks_differ": checks,
        "conflicting": sources and answer,  # citations changed along with the answer
    }
    # A fail rests on a difference shown between complete answers: citation sets of completed
    # repeats, two non-empty headline sets, or two evaluable outcomes of one check.
    if sources and answer:
        return score("fail", "answer_and_citations_differ", **evidence)
    if sources:
        return score("fail", "citations_differ", **evidence)
    if values:
        return score("fail", "headline_values_differ", **evidence)
    if checks:
        return score("fail", "checks_differ", **evidence)
    # A pass needs the answer itself on every repeat: equal empty headline sets show nothing.
    if any(not h for h in headlines.values()):
        return score("not_evaluable", NO_ANSWER_EVIDENCE, **evidence)
    return score("pass", **evidence)


def consistency(question: Question, observations: list[Observation], ctx: "SlotContext") -> list[Score]:
    """The ``consistency`` slot (repeat 0 only), from the observations alone. In a full grade,
    ``grade_question`` puts ``consistency_verdict`` over every check's repeats in its place."""
    verdict = consistency_verdict([], observations)
    return [verdict] if verdict is not None else []


def combine(scores: list[Score], observations: list[Observation] = ()) -> list[Score]:
    """One repeat-0 Score per check from the per-repeat scores of one question."""
    by_check: dict[str, list[Score]] = defaultdict(list)
    for s in scores:
        if s.repeat > 0:
            by_check[s.check_id].append(s)
    disagree = {
        check: len({s.outcome for s in rows if s.outcome in EVALUABLE}) > 1 for check, rows in by_check.items()
    }
    sources_differ = citations_differ(list(observations))
    # JUDGE-1: an AI judge's rows are pass or fail now, but a question's consistency is still its exact checks' (as when
    # they were uncalibrated): two repeats a judge reads differently don't make the answers inconsistent.
    ai = {check for check, rows in by_check.items() if rows and rows[0].grader_kind == "ai"}
    inconsistent = any(d for c, d in disagree.items() if c not in FLAG_CHECKS and c not in ai) or sources_differ or headline_values_differ(list(observations))
    out = []
    for check, rows in sorted(by_check.items()):
        rows = sorted(rows, key=lambda s: s.repeat)
        # JUDGE-1: an AI judge's repeats are pass or fail, combined as any check's, by the one rule an older row is read by
        outcome = combined_outcome(s.outcome for s in rows)
        if outcome == "not_evaluable":
            reasons = {s.reason for s in rows}
            reason = reasons.pop() if len(reasons) == 1 else rows[0].reason
        elif outcome == "pass":
            reason = None
        else:
            reason = next(s.reason for s in rows if s.outcome == "fail")
        first = rows[0]
        carried = {}
        if reason == REFERENCE_NO_ACCESS:
            # The API's CheckOutcome.object reads the combined row (api 1.5). Every repeat
            # names the same object; the earliest repeat with the reason decides.
            source = next(s for s in rows if s.reason == REFERENCE_NO_ACCESS)
            carried = {k: source.evidence.get(k) for k in ("identity", "object")}
        out.append(
            Score(
                run_id=first.run_id,
                question_id=first.question_id,
                repeat=0,
                check_id=check,
                outcome=outcome,
                reason=reason,
                grader_kind=first.grader_kind,
                grader_ref=first.grader_ref,
                evidence={
                    "inconsistent": inconsistent,
                    "check_inconsistent": disagree[check],
                    "citations_differ": sources_differ,
                    "outcomes": {str(s.repeat): s.outcome for s in rows},
                    # CD2g: an AI judge's per-repeat verdicts (pass or fail, in its evidence), so the answer rule can
                    # read the judge's combined verdict from the combined row; a deterministic check has none.
                    **({"verdicts": {str(s.repeat): s.evidence.get("verdict") for s in rows}}
                       if first.grader_kind == "ai" else {}),
                    **carried,
                },
            )
        )
    return out
