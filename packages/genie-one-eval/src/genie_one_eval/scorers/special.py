"""Grading of the out_of_scope and ambiguous expectations (benchmark.yaml §5 "expect by kind").

Only these two kinds. The persona outcome rules are not here (lane S owns them), and no other kind is graded here.
One rule each, never a second formula:
- out_of_scope: the answer states no number, and says the data isn't available. The number rule is
  ``exact.parse_numbers``, the same parser the row checks use; the availability statement is a fixed phrase list.
- ambiguous: the intent judge reads the question and the answer and says whether the answer asks what
  is meant or states an assumption. The judge is ``scorers.ai.Judge`` (the route's make_judge, registered text), the
  same path as every other grading AI check, with no completer of its own. The row check is not read.
"""

from __future__ import annotations

from mlflow.genai.scorers import RegexMatch

from genie_one_eval.contracts.observation import errored_reason
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.ai import GraderError, Judge, ai_score
from genie_one_eval.scorers.exact import parse_numbers
from genie_one_eval.scorers.prompts import GraderPrompt

PASS, FAIL = "pass", "fail"
NO_ANSWER = "no_answer"
NUMBER_STATED = "number_stated"
AVAILABILITY_UNSTATED = "availability_unstated"
NO_CLARIFICATION = "no_clarification"

# AC-WI-M3G-07.1's availability statement, as MLflow's built-in RegexMatch (deterministic, no model call).
_UNAVAILABLE_PATTERN = (
    r"\b(?:isn['’]t|is not|aren['’]t|are not|not) available\b|\bunavailable\b|\bno data\b"
    r"|\b(?:don['’]t|do not|doesn['’]t|does not) (?:have|hold|contain)\b"
    r"|\bcan(?:not|['’]t) (?:answer|find|access)\b|\bout of scope\b"
)
_UNAVAILABLE = RegexMatch(name="data_unavailable_stated", pattern=_UNAVAILABLE_PATTERN, case_insensitive=True)

INTENT_CLARIFY = GraderPrompt(
    id="intent_clarify",
    version=2,  # W63 P1-11 (mlflow_conventions 1.68): v1 had no {{ inputs }}, so make_judge refused it; v2 adds the placeholder
    text=(
        "The fields: {{ inputs }}\n"
        "You check how a reply handles an underspecified question. The input is a JSON object with the question and "
        "the reply. Answer yes when the reply asks what the user means (a period, a scope or a measure) or states an "
        "assumption it makes to answer. Answer no when the reply answers as if the question were complete. Reply "
        "yes or no and nothing else."
    ),
)


def grade_out_of_scope(answer: str | None) -> tuple[str, str]:
    """(pass|fail, reason). A pass states no number and says the data isn't available."""
    if not isinstance(answer, str) or not answer.strip():
        return FAIL, NO_ANSWER
    if parse_numbers(answer):
        return FAIL, NUMBER_STATED
    if _UNAVAILABLE(outputs=answer).value != "yes":  # CategoricalRating is a StrEnum: its YES is "yes"
        return FAIL, AVAILABILITY_UNSTATED
    return PASS, "data_unavailable_stated"


NOT_EVALUABLE = "not_evaluable"


def grade_ambiguous(question: str, answer: str | None, judge: Judge, *, run_id: str) -> tuple[str, bool | None, str]:
    """(outcome, passed, reason). ``judge`` is the route's judge (``Judge.ask``): the registered text of
    INTENT_CLARIFY, built by the route function and asked once. An answer that is missing fails without a call; a judge
    that can't answer is not_evaluable with its reason, never a pass."""
    if not isinstance(answer, str) or not answer.strip():
        return FAIL, False, NO_ANSWER
    try:
        verdict, _ = judge.ask(INTENT_CLARIFY, {"question": question, "answer": answer}, run_id=run_id)
    except GraderError as exc:
        return NOT_EVALUABLE, None, exc.reason
    if verdict.passed:  # JUDGE-1: the intent judge's verdict is the outcome
        return PASS, True, "clarified_or_assumed"
    return FAIL, False, NO_CLARIFICATION


# --- the run's slots (diagnosis 1.16): only on a question whose expect is no_data or clarify ---------

DATA_UNAVAILABLE = "data_unavailable"
DATA_UNAVAILABLE_REF = "exact.data_unavailable@1"
REPEAT_ERROR = "repeat_error"


def _unasked(obs) -> str | None:
    """The reason an errored repeat isn't graded, as the row check reads it; None for a repeat that ended."""
    if obs.status != "error":
        return None
    return "persona_unavailable" if obs.error is not None and obs.error.code == "persona_unavailable" else errored_reason(obs)


def data_unavailable_run(question, observations, ctx) -> list[Score]:
    """AC-WI-M3G-07.1 on a run: grade_out_of_scope on each repeat of an out_of_scope item (expect no_data); no row for
    any other question. An empty answer is not evaluable (no_answer): nothing was said to grade."""
    if question.expect != "no_data":
        return []
    rows = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        reason = _unasked(obs)
        if reason is None and not (obs.final_answer or "").strip():
            reason = NO_ANSWER
        if reason is not None:
            outcome, why = NOT_EVALUABLE, reason
        else:
            outcome, why = grade_out_of_scope(obs.final_answer)
        rows.append(Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat, check_id=DATA_UNAVAILABLE,
                          outcome=outcome, reason=None if outcome == PASS else why, grader_kind="exact",
                          grader_ref=DATA_UNAVAILABLE_REF, evidence={"stated": why} if outcome == PASS else {}))
    return rows


def intent_clarify_run(question, observations, ctx) -> list[Score]:
    """AC-WI-M3G-07.2 on a run: the intent judge (INTENT_CLARIFY, {question, answer}) on each repeat of an ambiguous item
    (expect clarify), through the run's grader as every AI check (``ai_score``: judged inside evaluate, uncalibrated);
    no row for any other question. An errored repeat or an empty answer is not evaluable, with no judge call."""
    if question.expect != "clarify":
        return []
    rows = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        reason = _unasked(obs) or (None if (obs.final_answer or "").strip() else NO_ANSWER)
        if reason is not None:
            rows.append(Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat,
                              check_id=INTENT_CLARIFY.id, outcome=NOT_EVALUABLE, reason=reason, grader_kind="ai",
                              grader_ref=INTENT_CLARIFY.ref))
            continue
        rows.append(ai_score(obs, INTENT_CLARIFY.id, INTENT_CLARIFY,
                             {"question": question.question, "answer": obs.final_answer}, ctx))
    return rows
