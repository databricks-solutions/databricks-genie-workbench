"""A reading of existing checks, never an instruction to change an asset or a grade."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from genie_one_eval.contracts.benchmark import NOT_LEVELS
from genie_one_eval.contracts.checkable import ParsedNumber, parse_numbers
from genie_one_eval.contracts.observation import (
    HANDOFF_NO_ACCESS,
    HANDOFF_NO_ACCESS_LEGACY,
    RESULT_SET_INCOMPLETE,
    Observation,
    errored_reason,
    shown_complete,
)
from genie_one_eval.contracts.persona import PERSONA_GROUND_TRUTH
from genie_one_eval.contracts.recommendation import LEVERS, ExpectedEffect
from genie_one_eval.contracts.rows import ValueOverflow, rows_hash
from genie_one_eval.contracts.rows import _kind as _row_kind
from genie_one_eval.contracts.score import Score, combined_outcome, judged_outcome
from genie_one_eval.rules.answer import (
    CONVERSATION,
    CORRECTNESS,
    FACTS_MATCH,
    NOT_SCORED,
    ROWS_MATCH,
    VALUES_FOUND,
    answer_check,
    answer_verdict,
)
from genie_one_eval.rules.citations import stable_citation_set

ReviewStep = Literal["review_expectation", "clarify_question", "review_sources", "investigate_answer", "none"]
ROWS_FAIL_REASONS = ("column_count", "row_count", "rows_differ")
# Reviewed vocabulary. A new prompt needs a deliberate compatibility check, not an implicit upgrade.
REVIEW_REF = "reference_wrong@5"
REVIEW_HASH = (
    "c0f77650" "c4bab95c" "a4ce48b1" "79623164"
    "bf537883" "75367dbc" "dbc858ac" "91a0c53b"
)
CHOICES = ("genie_one_correct", "reference_wrong", "reference_right", "both_right", "neither", "none_of_these")

ReviewDirection = Literal["improve_benchmark", "investigate"]
ReviewCode = Literal[
    "add_expectation",
    "review_expectation",
    "clarify_question",
    "check_answer_difference",
    "check_definition",
    "check_headline_mismatch",
    "compare_sources",
    "verify_claims",
    "check_calculation",
    "judge_disagreement",
    "saved_grade_difference",
    "review_failed_check",
]
ReviewCoverage = Literal["complete", "partial", "unavailable"]

IMPROVE_CODES: frozenset[str] = frozenset({
    "add_expectation",
    "review_expectation",
    "clarify_question",
})
INVESTIGATE_CODES: frozenset[str] = frozenset({
    "check_answer_difference",
    "check_definition",
    "check_headline_mismatch",
    "compare_sources",
    "verify_claims",
    "check_calculation",
    "judge_disagreement",
    "saved_grade_difference",
    "review_failed_check",
})

BLOCKED_REASONS: frozenset[str] = frozenset({
    "access_blocked",
    "reference_no_access",
    "persona_unavailable",
})
INCOMPLETE_REASONS: frozenset[str] = frozenset({
    "repeat_error",
    "repeat_not_completed",
    "trace_stale",
    "no_trace",
    "grader_error",
    "no_llm_endpoint",
    "reference_failed",
    "reference_no_access",
    "access_blocked",
    "access_unknown",
    "persona_unavailable",
    "turn_errored",
    "no_graded_turn",
    "no_expected_values",
    "prompt_registry_unavailable",
    "prompt_mismatch",
    "judge_needs_gateway",
    "judge_unavailable",
    "guardrail_refused",
    "conversation_not_continued",
    "result_set_incomplete",
    "no_result",
    "handoff_unread",
    "handoff_ambiguous",
    "handoff_result_incomplete",
    "handoff_no_sql",
    "value_overflow",
    "projection_too_large",
    HANDOFF_NO_ACCESS,
    HANDOFF_NO_ACCESS_LEGACY,
})
ADVISORY_NON_MISS_CHECKS: frozenset[str] = frozenset({
    "source_certified",
    "scope_match",
    "earlier_conversation",
    "recommendation",
})
AI_DISAGREEMENT_CHECKS: tuple[str, ...] = ("correctness", "groundedness", "context_sufficiency")

_CODE_ORDER: dict[str, int] = {
    "add_expectation": 0,
    "review_expectation": 1,
    "clarify_question": 2,
    "check_calculation": 10,
    "check_headline_mismatch": 11,
    "check_answer_difference": 12,
    "check_definition": 13,
    "compare_sources": 14,
    "verify_claims": 15,
    "judge_disagreement": 16,
    "saved_grade_difference": 17,
    "review_failed_check": 18,
}
_AMBIGUOUS_CLAIM_CUE = re.compile(
    r"\b(?:not|instead\s+of|correction|actually|rather\s+than|excluding)\b",
    re.IGNORECASE,
)
_ISO_DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
_DATE_COLUMN_NAME = re.compile(r"(?:^|_)(?:date|dt|timestamp|ts)(?:$|_)", re.IGNORECASE)


@dataclass(frozen=True)
class ReviewReason:
    direction: ReviewDirection
    code: ReviewCode
    check_id: str | None = None
    asker_ref: str | None = None
    repeat: int | None = None
    turn: int | None = None
    answer_passed: bool | None = None

    def __post_init__(self) -> None:
        if self.direction == "improve_benchmark":
            if self.code not in IMPROVE_CODES:
                raise ValueError(f"{self.code!r} is not an improve_benchmark review code")
        elif self.direction == "investigate":
            if self.code not in INVESTIGATE_CODES:
                raise ValueError(f"{self.code!r} is not an investigate review code")
        else:
            raise ValueError(f"unknown review direction: {self.direction!r}")
        if self.repeat is not None and (type(self.repeat) is not int or self.repeat < 1):
            raise ValueError("repeat must be a positive integer")
        if self.turn is not None and (type(self.turn) is not int or self.turn < 1):
            raise ValueError("turn must be a positive integer")

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"direction": self.direction, "code": self.code}
        if self.check_id is not None:
            out["check_id"] = self.check_id
        if self.asker_ref is not None:
            out["asker_ref"] = self.asker_ref
        if self.repeat is not None:
            out["repeat"] = self.repeat
        if self.turn is not None:
            out["turn"] = self.turn
        if self.answer_passed is not None:
            out["answer_passed"] = self.answer_passed
        return out


@dataclass(frozen=True)
class QuestionReview:
    question_id: str
    asker_ref: str
    primary: ReviewDirection | None
    reasons: tuple[ReviewReason, ...]
    coverage: ReviewCoverage
    incomplete: bool
    incomplete_reasons: tuple[str, ...]
    blocked: bool
    held_out: bool = False
    has_verified_checks: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "question_id": self.question_id,
            "asker_ref": self.asker_ref,
            "primary": self.primary,
            "reasons": [r.to_dict() for r in self.reasons],
            "coverage": self.coverage,
            "incomplete": self.incomplete,
            "incomplete_reasons": list(self.incomplete_reasons),
            "blocked": self.blocked,
            "held_out": self.held_out,
        }


def supported_action(lever: str, action: str) -> bool:
    return lever in LEVERS and action in LEVERS[lever][2]


def promised_check(effect: dict, category: str, lever: str, action: str) -> str:
    """Project only a validated promise, never internal evidence links or an inferred default."""
    parsed = ExpectedEffect.model_validate(effect)
    prediction = parsed.prediction
    supported = {
        "agent_calculation": ("wrong_query_in_agent", "auto_optimize_seeds", "seed_benchmark"),
        "required_citation": ("conflicting_definitions", "page", "consolidate_pages"),
    }
    if (prediction is None or len(set(parsed.question_ids)) != len(parsed.question_ids)
            or supported.get(prediction.kind) != (category, lever, action)):
        raise ValueError("prediction doesn't match this suggestion")
    return prediction.kind


def reference_choice(rows: Score, review: Score) -> str | None:
    """Require the same attempted comparison. The combined verdict is not a judge vote."""
    pick = review.evidence.get("pick")
    if (rows.check_id != "rows_match" or rows.outcome != "fail" or rows.reason not in ROWS_FAIL_REASONS
            or rows.grader_kind != "exact" or not rows.repeat or review.check_id != "reference_wrong"
            or review.grader_kind != "ai" or review.repeat != rows.repeat or review.turn != rows.turn
            or (review.persona or "base") != (rows.persona or "base")
            or review.run_id != rows.run_id or review.question_id != rows.question_id
            or rows.trace_id not in (None, review.trace_id)
            or not isinstance(pick, str) or pick not in CHOICES
            or review.outcome != judged_outcome(review.check_id, pick=pick)
            or review.evidence.get("rows_match", rows.reason) != rows.reason
            or review.grader_ref not in (None, REVIEW_REF)
            or review.evidence.get("prompt", REVIEW_REF) != REVIEW_REF
            or review.evidence.get("prompt_hash", REVIEW_HASH) != REVIEW_HASH):
        return None
    return pick


def review_step(scores: Iterable[Score], *, planned_repeats: int | None = None,
                observed: Mapping[int, str | None] | None = None) -> ReviewStep:
    """One question, one asker. Specific guidance needs agreement on the *choice*, not pass/fail."""
    checks = list(scores)
    attempts = [s for s in checks if s.repeat]
    failures = {s.check_id for s in checks if s.outcome == "fail"}
    if "rows_match" in failures:
        pairs: dict[int, dict[str, Score]] = {}
        if len({(s.run_id, s.question_id, s.persona or "base", s.turn) for s in checks}) != 1:
            return "investigate_answer"
        for s in attempts:
            pair = pairs.setdefault(s.repeat, {})
            if s.check_id in ("reference_wrong", "rows_match"):
                if s.check_id in pair:
                    return "investigate_answer"
                pair[s.check_id] = s
        if (not pairs or (planned_repeats is not None and len(pairs) != planned_repeats)
                or set(pairs) != set(range(1, len(pairs) + 1)) or any(len(p) != 2 for p in pairs.values())):
            return "investigate_answer"
        # Matching each judge to its row isn't enough if two repeats claim the same trace.
        if observed is not None and (observed.keys() != pairs.keys()
                                     or any(not trace or not trace.strip() for trace in observed.values())
                                     or len(set(observed.values())) != len(observed)):
            return "investigate_answer"
        choices = set()
        for repeat, pair in pairs.items():
            rows, judge = pair["rows_match"], pair["reference_wrong"]
            if observed is None:
                if rows.trace_id != judge.trace_id:
                    return "investigate_answer"
            elif (observed[repeat] != judge.trace_id
                  or judge.grader_ref != REVIEW_REF or judge.evidence.get("prompt_hash") != REVIEW_HASH
                  or judge.evidence.get("prompt") != REVIEW_REF or judge.evidence.get("rows_match") != rows.reason
                  or type(judge.evidence.get("schema_version")) is not int or judge.evidence["schema_version"] != 1):
                return "investigate_answer"
            choices.add(reference_choice(rows, judge))
        if choices == {"reference_wrong"} or choices == {"genie_one_correct"}:
            return "review_expectation"
        if choices == {"both_right"}:
            return "clarify_question"
        return "investigate_answer"
    if "citation_match" in failures:
        return "review_sources"
    if failures & {"correctness", "groundedness", "facts_match", "conversation", "consistency"}:
        return "investigate_answer"
    return "none"


def stored_review_step(records: Iterable[dict], planned: int | None, observed: Mapping[int, str | None]) -> ReviewStep:
    """Use the same pure decision on warehouse-shaped rows. Legacy/partial origins can't settle a dispute."""
    checks = (Score.model_validate({**record, "turn": None}) for record in records)
    return review_step(checks, planned_repeats=planned, observed=observed)


# --- shared pure scalar claim & headline comparison -------------------------------------------


def extract_scalar_claim(
    question_text: str,
    obs: Observation,
    *,
    handoff_agent_only: bool = False,
) -> tuple[str, ParsedNumber] | None:
    """Extract a single unambiguous scalar claim from a whole scalar response.

    A bare value or the question's own subject repeated verbatim with its verb is supported,
    plain or bold. Abstains (``None``) on percentages, dates, multiple numbers, or negation /
    self-correction cues. Shared with ``verify/direct_effect.py`` so one pure grammar governs both.
    """
    text = (obs.final_answer or "").strip()
    if handoff_agent_only:
        for c in obs.citations:
            if c.kind == "agent" and obs.handoff and c.ref == obs.handoff.agent_id:
                text = text.removesuffix(f" [{c.label}]({c.url})")
    else:
        if text.endswith("."):
            text = text[:-1].rstrip()
        changed = True
        while changed:
            changed = False
            for c in obs.citations:
                for suffix in (f" [{c.label}]({c.url})", f"[{c.label}]({c.url})"):
                    if text.endswith(suffix):
                        text = text.removesuffix(suffix).rstrip()
                        changed = True
    text = text.removesuffix(".").strip()
    if not text or _ISO_DATE.search(text):
        return None
    numbers = parse_numbers(text)
    if len(numbers) != 1 or numbers[0].unit == "%":
        return None
    number, = numbers
    subject = ""
    outside = text
    q_prefix = question_text.removesuffix("?") + " "
    for value in (number.text, f"**{number.text}**"):
        if text == value:
            subject = ""
            outside = text
            break
        if text.endswith(" " + value):
            cand_subject, _, verb = text.removesuffix(" " + value).rpartition(" ")
            if cand_subject and verb in ("is", "are", "was", "were") and q_prefix.startswith(f"What {verb} {cand_subject} "):
                subject = cand_subject
                outside = text[len(subject):]
                break
    else:
        return None
    if _AMBIGUOUS_CLAIM_CUE.search(outside):
        return None
    return subject, number


def compare_scalar_claim(stated: ParsedNumber, cell: Any) -> bool | None:
    """Compare one stated scalar figure against a single scalar result cell.

    Returns ``True`` on exact numerical equality, ``False`` on a proven difference outside
    plausible rounding, and ``None`` on percentages, dates, booleans, non-numeric cells, or
    plausibly rounded values (``2 * abs(stated - actual) <= stated.quantum``).
    """
    if stated.unit == "%" or cell is None or isinstance(cell, bool):
        return None
    raw = str(cell).strip()
    if not raw or "%" in raw or _ISO_DATE.search(raw):
        return None
    values = parse_numbers(raw)
    if len(values) != 1 or values[0].unit or values[0].text != raw:
        return None
    actual = values[0]
    if stated.value == actual.value:
        return True
    if 2 * abs(stated.value - actual.value) <= stated.quantum:
        return None
    return False


def headline_matches_scalar_result(question_text: str, obs: Observation) -> bool | None:
    """Compare an answer's unambiguous scalar headline against its linked single-cell SQL result.

    Requires a completed, traced observation with one complete single-cell result whose hash
    matches its kept row. Abstains (``None``) whenever any precondition or ambiguity fails.
    """
    if (
        obs.status != "completed"
        or obs.error is not None
        or not (obs.trace_id or "").strip()
        or obs.trace_status != "ok"
        or RESULT_SET_INCOMPLETE in (obs.path_reasons or [])
        or len(obs.result) != 1
    ):
        return None
    result = obs.result[0]
    if (
        not shown_complete(result)
        or result.row_count != 1
        or len(result.columns) != 1
        or len(result.rows_sample) != 1
        or len(result.rows_sample[0]) != 1
    ):
        return None
    col = result.columns[0]
    if _row_kind(col.type_text) in ("date", "timestamp", "boolean") or _DATE_COLUMN_NAME.search(col.name or ""):
        return None
    try:
        expected_hash = rows_hash([c.model_dump() for c in result.columns], result.rows_sample)
    except ValueOverflow:
        return None
    if not result.rows_hash or result.rows_hash != expected_hash:
        return None
    claim = extract_scalar_claim(question_text, obs, handoff_agent_only=False)
    if claim is None:
        return None
    return compare_scalar_claim(claim[1], result.rows_sample[0][0])


# --- pure review_findings projection ----------------------------------------------------------


def _normalize_asker(value: str | None) -> str:
    cleaned = (value or "").strip()
    if not cleaned or cleaned in ("base", "default"):
        return "base"
    return cleaned if cleaned.startswith("persona:") else f"persona:{cleaned}"


def _coerce_score(row: Score | Mapping[str, Any]) -> Score:
    if isinstance(row, Score):
        return row
    if not isinstance(row, Mapping):
        raise TypeError("malformed score row")
    data = dict(row)
    if "evidence" in data and data["evidence"] is not None:
        if not isinstance(data["evidence"], Mapping):
            raise ValueError("malformed score evidence")
        data["evidence"] = dict(data["evidence"])
    else:
        raw = data.get("evidence_json")
        if isinstance(raw, str) and raw.strip():
            parsed = json.loads(raw)
            if not isinstance(parsed, dict):
                raise ValueError("malformed score evidence_json")
            data["evidence"] = parsed
        elif raw is None or raw == "":
            data["evidence"] = {}
        else:
            raise ValueError("malformed score evidence_json")
    turn = data.get("turn")
    if (type(turn) is int and turn == 0) or (isinstance(turn, str) and turn.strip() == "0"):
        data["turn"] = None
    return Score.model_validate(data)


def _coerce_observation(row: Observation | Mapping[str, Any]) -> Observation:
    if isinstance(row, Observation):
        return row
    if not isinstance(row, Mapping):
        raise TypeError("malformed observation row")
    data = dict(row)
    turn = data.get("turn")
    if (type(turn) is int and turn == 0) or (isinstance(turn, str) and turn.strip() == "0"):
        data["turn"] = None
    return Observation.model_validate(data)


_PASS_FAIL_AI_CHECKS: frozenset[str] = frozenset({
    "correctness",
    "groundedness",
    "context_sufficiency",
    "intent_clarify",
    "knowledge_retention",
    "conversation_completeness",
})


def _has_malformed_ai_evidence(score: Score) -> bool:
    """True when a pass/fail AI judge score carries malformed verdict metadata."""
    ev = score.evidence
    if not isinstance(ev, Mapping):
        return True
    if score.check_id not in _PASS_FAIL_AI_CHECKS:
        return False
    verdicts = ev.get("verdicts")
    if verdicts is not None:
        if not isinstance(verdicts, Mapping):
            return True
        if any(v is not None and v not in ("pass", "fail") for v in verdicts.values()):
            return True
    return ev.get("verdict") not in (None, "pass", "fail")


def _ai_verdict(score: Score) -> str | None:
    if score.check_id == CORRECTNESS and ("verdicts" in score.evidence or "verdict" in score.evidence):
        return answer_verdict(CORRECTNESS, [{"check_id": CORRECTNESS, "evidence": score.evidence}], trusted=True)
    if score.outcome in ("pass", "fail"):
        return score.outcome
    if score.outcome not in ("not_evaluable", "uncalibrated"):
        return None
    verdicts = score.evidence.get("verdicts")
    if isinstance(verdicts, Mapping) and verdicts:
        vals = list(verdicts.values())
        if any(v not in ("pass", "fail") for v in vals):
            return None
        if any(v == "fail" for v in vals):
            return "fail"
        if all(v == "pass" for v in vals):
            return "pass"
        return None
    verdict = score.evidence.get("verdict")
    return verdict if verdict in ("pass", "fail") else None


def _normalized_answer(text: str | None) -> str:
    return " ".join((text or "").split())


def _effective_expectations(
    expectations: Mapping[str, Any], target_asker: str = "base"
) -> tuple[Mapping[str, Any], Any]:
    """Return ``(effective_expectations, persona_expect)`` for ``target_asker``."""
    effective: Mapping[str, Any] = expectations
    persona_expect: Any = None
    if target_asker != "base":
        persona_id = target_asker.removeprefix("persona:")
        for key in ("personas", "persona_expectations"):
            personas = expectations.get(key)
            if isinstance(personas, Mapping):
                entry = personas.get(persona_id)
                if entry is None:
                    entry = personas.get(target_asker)
                if isinstance(entry, Mapping):
                    persona_expect = entry.get("expect")
                    merged = dict(expectations)
                    for field in PERSONA_GROUND_TRUTH:
                        if entry.get(field) is not None:
                            merged[field] = entry[field]
                    effective = merged
                    break
    return effective, persona_expect


def _eligible_for_add_expectation(expectations: Mapping[str, Any], target_asker: str = "base") -> bool:
    effective, persona_expect = _effective_expectations(expectations, target_asker)
    if answer_check(effective) is not None:
        return False
    key_strength = expectations.get("key_strength")
    if NOT_LEVELS.get(key_strength) == NOT_SCORED or key_strength == "routing":
        return False
    if expectations.get("turns"):
        return False
    ref_sql = expectations.get("reference_sql")
    if isinstance(ref_sql, str) and ref_sql.strip():
        return False
    return expectations.get("expect") in (None, "answer") and persona_expect in (None, "answer")


def _repeat_evidence_consistent(
    score: Score, attempts: list[Score], planned: int, verdict: str,
) -> bool:
    """Validate the evidence supplied for a required check; do not regrade it.

    Legacy exact summaries can stand alone. Correctness is different: the verdict
    *is* its evidence. A scalar verdict can only account for a single repeat.
    """
    def covers_plan(values: Any) -> bool:
        return (isinstance(values, Mapping) and len(values) == planned
                and all(str(i) in values for i in range(1, planned + 1)))

    evidence = score.evidence
    if score.outcome in ("pass", "fail") and score.outcome != verdict:
        return False
    verdicts = None
    if score.check_id == CORRECTNESS:
        verdicts = evidence.get("verdicts", {"1": evidence.get("verdict")})
        if not covers_plan(verdicts) or evidence.get("verdict", verdict) != verdict:
            return False
    allowed = ("fail", "not_evaluable") if score.check_id == FACTS_MATCH else ("pass", "fail")
    outcomes = evidence.get("outcomes")
    if "outcomes" in evidence:
        if not covers_plan(outcomes):
            return False
        if verdicts is not None:
            # Prior to JUDGE-1 an evaluated repeat was stored as uncalibrated.
            if any(v not in ("uncalibrated", verdicts[k]) for k, v in outcomes.items()):
                return False
        elif any(v not in allowed for v in outcomes.values()) or combined_outcome(outcomes.values()) != verdict:
            return False
    if not attempts:
        return True
    if len(attempts) != planned or combined_outcome(a.outcome for a in attempts) != verdict:
        return False
    for attempt in attempts:
        key = str(attempt.repeat)
        if verdicts is not None:
            if verdicts.get(key) != attempt.outcome or attempt.evidence.get("verdict", attempt.outcome) != attempt.outcome:
                return False
        elif outcomes is not None and outcomes.get(key) != attempt.outcome:
            return False
        if attempt.outcome not in allowed or (attempt.outcome == "not_evaluable" and attempt.reason != VALUES_FOUND):
            return False
    return True


def _check_coverage(
    *,
    expectations: Mapping[str, Any],
    target_asker: str,
    by_check: Mapping[str, Score],
    attempts: Mapping[str, list[Score]],
    planned_repeats: int | None,
) -> tuple[set[str], str | None, str | None]:
    """Read the required checks and the official answer at one grain (question or turn).

    Distinguishes required checks that failed to run or produced no verdict from
    deliberately non-applicable checks (e.g. citation_match=no_expected_sources
    when expected_sources is empty, or not_scored drafts).
    """
    gaps: set[str] = set()
    effective, persona_expect = _effective_expectations(expectations, target_asker)
    is_not_scored = NOT_LEVELS.get(expectations.get("key_strength")) == NOT_SCORED
    item_expect = expectations.get("expect")
    basis = verdict = None

    def require(score: Score | None, result: str | None) -> None:
        if score is None or result is None:
            reason = score.reason if score else None
            gaps.add(reason if reason in INCOMPLETE_REASONS else "missing_required_check")
        elif type(planned_repeats) is int and planned_repeats > 0 and not _repeat_evidence_consistent(
            score, attempts.get(score.check_id, []), planned_repeats, result,
        ):
            gaps.add("inconsistent_grading_evidence")

    def require_outcome(check_id: str) -> None:
        score = by_check.get(check_id)
        outcome = score.outcome if score else None
        if score and check_id in _PASS_FAIL_AI_CHECKS:
            outcome = _ai_verdict(score)
        require(score, outcome if outcome in ("pass", "fail") else None)

    # 1. Required primary answer / outcome check.
    # Draft strength excludes an answer from accuracy, not the special scorers.
    # A refusal/partial outcome is graded only for a persona (never a base ask).
    if item_expect in ("out_of_scope", "no_data"):
        require_outcome("data_unavailable")
    elif item_expect in ("clarify", "ambiguous"):
        require_outcome("intent_clarify")
    elif item_expect not in (None, "answer") or persona_expect not in (None, "answer"):
        if (target_asker != "base" and item_expect in (None, "answer", "partial", "refusal")
                and persona_expect in (None, "answer", "partial", "refusal")):
            require_outcome("persona_outcome")
        else:
            gaps.add("missing_required_check")
    elif not is_not_scored:
        basis = answer_check(effective)
        if basis is not None:
            rows = (s.model_dump() for s in by_check.values() if s.check_id in (basis, CORRECTNESS))
            verdict = answer_verdict(basis, rows, trusted=True)
            deciding = by_check.get(basis)
            if (basis == FACTS_MATCH and deciding is not None
                    and deciding.outcome == "not_evaluable" and deciding.reason == VALUES_FOUND):
                require(deciding, deciding.outcome)
                deciding = by_check.get(CORRECTNESS)
            require(deciding, verdict)

    # 2. Conversation source/tool checks belong to the individual turns.
    if (not is_not_scored and basis != CONVERSATION and item_expect in (None, "answer")
            and persona_expect in (None, "answer")):
        if effective.get("expected_sources"):
            require_outcome("citation_match")
        if expectations.get("expected_tools"):
            require_outcome("right_tool")

    return gaps, basis, verdict


def _dispute_step(
    dispute_scores: list[Score],
    obs_list: list[Observation],
    *,
    planned_repeats: int | None,
    observed_traces: Mapping[int, str | None] | None,
) -> ReviewStep:
    obs_by_repeat: dict[int, Observation] = {}
    for o in obs_list:
        if o.turn is not None:
            continue
        if o.repeat in obs_by_repeat:
            return "investigate_answer"
        obs_by_repeat[o.repeat] = o

    normalized_scores = [
        s.model_copy(update={"persona": _normalize_asker(s.persona)})
        for s in dispute_scores
    ]

    if observed_traces is not None:
        if obs_by_repeat:
            if set(obs_by_repeat) != set(observed_traces):
                return "investigate_answer"
            for rep, trace in observed_traces.items():
                obs = obs_by_repeat.get(rep)
                if (
                    obs is None
                    or obs.status != "completed"
                    or obs.error is not None
                    or obs.trace_status != "ok"
                    or not (obs.trace_id or "").strip()
                    or obs.trace_id != trace
                ):
                    return "investigate_answer"
        return review_step(normalized_scores, planned_repeats=planned_repeats, observed=observed_traces)

    step = review_step(normalized_scores, planned_repeats=planned_repeats, observed=None)
    if step in ("review_expectation", "clarify_question") and obs_by_repeat:
        attempt_repeats = {s.repeat for s in normalized_scores if s.repeat > 0 and s.check_id == "reference_wrong"}
        if set(obs_by_repeat) != attempt_repeats:
            return "investigate_answer"
        for rep in attempt_repeats:
            obs = obs_by_repeat[rep]
            if obs.status != "completed" or obs.error is not None:
                return "investigate_answer"
        has_trace = (
            any(o.trace_id is not None or o.trace_status is not None for o in obs_by_repeat.values())
            or any(s.trace_id is not None for s in normalized_scores if s.repeat > 0 and s.check_id == "reference_wrong")
        )
        if has_trace:
            seen_traces: set[str] = set()
            for s in normalized_scores:
                if s.repeat > 0 and s.check_id == "reference_wrong":
                    obs = obs_by_repeat.get(s.repeat)
                    if (
                        obs is None
                        or obs.status != "completed"
                        or obs.error is not None
                        or obs.trace_status != "ok"
                        or not (obs.trace_id or "").strip()
                        or obs.trace_id in seen_traces
                        or s.trace_id != obs.trace_id
                    ):
                        return "investigate_answer"
                    seen_traces.add(obs.trace_id)
    return step


def _sort_key(reason: ReviewReason) -> tuple[int, int, str, int, int, str]:
    return (
        0 if reason.direction == "improve_benchmark" else 1,
        _CODE_ORDER[reason.code],
        reason.check_id or "",
        reason.repeat or 0,
        reason.turn or 0,
        "" if reason.answer_passed is None else str(reason.answer_passed),
    )


def _failure_reason(score: Score, asker: str, answer: str | None) -> ReviewReason | None:
    """The same check routes the same way on a question and on a conversation turn."""
    check = score.check_id
    if check in ADVISORY_NON_MISS_CHECKS:  # diagnosis 1.32: a route miss, off_route too, is a reason to review
        return None
    outcome = _ai_verdict(score) if check in _PASS_FAIL_AI_CHECKS else score.outcome
    if outcome != "fail":
        return None
    code: ReviewCode = "review_failed_check"
    if check in (FACTS_MATCH, CORRECTNESS):
        code = "check_answer_difference"
    elif check == "citation_match":
        code = "compare_sources"
    elif check == "groundedness":
        code = "verify_claims"
    elif check == ROWS_MATCH:
        code = "check_calculation"
    return ReviewReason(
        direction="investigate", code=code, check_id=check, asker_ref=asker,
        turn=score.turn, repeat=score.repeat or None,
        answer_passed=(answer == "pass") if check == "citation_match" and answer is not None else None,
    )


def review_findings(
    *,
    question_id: str,
    asker_ref: str,
    expectations: Mapping[str, Any] | None,
    combined_scores: Iterable[Score | Mapping[str, Any]],
    answer_basis: str | None,
    answer_outcome: str | None,
    held_out: bool = False,
    question_text: str | None = None,
    attempt_scores: Iterable[Score | Mapping[str, Any]] = (),
    observations: Iterable[Observation | Mapping[str, Any]] = (),
    planned_repeats: int | None = None,
    observed_traces: Mapping[int, str | None] | None = None,
    saved_grade_disagrees: bool | None = None,
    run_id: str | None = None,
) -> QuestionReview:
    """Project all independent review findings for one pinned ``(question_id, asker_ref)``.

    Evaluates every check independently without masking, preserves ``review_step`` for
    reference disputes, separates incomplete/blocked runs from wrong answers, and never
    mutates official verdicts or proposals. As in publication, ``attempt_scores``
    may include turn summaries (repeat 0, positive turn). They are never attempts.
    """
    target_asker = _normalize_asker(asker_ref)
    if expectations is None or not isinstance(expectations, Mapping):
        return QuestionReview(
            question_id=question_id,
            asker_ref=target_asker,
            primary=None,
            reasons=(),
            coverage="unavailable",
            incomplete=True,
            incomplete_reasons=("unreadable_input",),
            blocked=False,
            held_out=held_out,
            has_verified_checks=False,
        )

    def _unavailable(reason: str) -> QuestionReview:
        return QuestionReview(
            question_id=question_id,
            asker_ref=target_asker,
            primary=None,
            reasons=(),
            coverage="unavailable",
            incomplete=True,
            incomplete_reasons=(reason,),
            blocked=False,
            held_out=held_out,
            has_verified_checks=False,
        )

    try:
        coerced_combined = [_coerce_score(row) for row in combined_scores]
        coerced_attempts = [_coerce_score(row) for row in attempt_scores]
        coerced_obs = [_coerce_observation(item) for item in observations]
    except Exception:  # noqa: BLE001 -- a failed evidence read must not certify a partial set of rows
        return _unavailable("malformed_grading_evidence")

    coerced_combined.extend(s for s in coerced_attempts if s.turn is not None and s.repeat == 0)
    raw_combined = [
        s
        for s in coerced_combined
        if s.question_id == question_id and _normalize_asker(s.persona) == target_asker and s.repeat == 0
    ]
    raw_attempts = [
        s
        for s in coerced_attempts
        if s.question_id == question_id and _normalize_asker(s.persona) == target_asker and s.repeat > 0
    ]
    raw_obs = [
        o
        for o in coerced_obs
        if o.question_id == question_id and _normalize_asker(o.persona) == target_asker and o.repeat > 0
    ]

    if run_id is not None:
        bound_run_id: str | None = run_id
    else:
        all_runs = {r.run_id for r in (*raw_combined, *raw_attempts, *raw_obs)}
        if len(all_runs) > 1:
            return _unavailable("ambiguous_run_id")
        bound_run_id = next(iter(all_runs), None)

    if bound_run_id is not None:
        combined_list = [s for s in raw_combined if s.run_id == bound_run_id]
        attempt_list = [s for s in raw_attempts if s.run_id == bound_run_id]
        obs_list = [o for o in raw_obs if o.run_id == bound_run_id]
    else:
        combined_list, attempt_list, obs_list = raw_combined, raw_attempts, raw_obs

    if not combined_list and not attempt_list and not obs_list:
        return _unavailable("no_evaluation_evidence")

    if any(_has_malformed_ai_evidence(s) for s in (*combined_list, *attempt_list)):
        return _unavailable("malformed_grading_evidence")

    # Run, question and asker are already bound above.
    observed: dict[tuple[int, int | None], Observation] = {}
    for o in obs_list:
        obs_key = (o.repeat, o.turn)
        if obs_key in observed:
            return _unavailable("duplicate_observation")
        observed[obs_key] = o

    combined_by_turn: dict[int | None, dict[str, Score]] = defaultdict(dict)
    for s in combined_list:
        if s.check_id in combined_by_turn[s.turn]:
            return _unavailable("duplicate_combined_score")
        combined_by_turn[s.turn][s.check_id] = s
    by_check = combined_by_turn[None]

    attempts_by_turn: dict[int | None, dict[str, list[Score]]] = defaultdict(dict)
    seen_attempt_keys: set[tuple[int, int | None, str]] = set()
    for s in attempt_list:
        att_key = (s.repeat, s.turn, s.check_id)
        if att_key in seen_attempt_keys:
            return _unavailable("duplicate_attempt_score")
        seen_attempt_keys.add(att_key)
        attempts_by_turn[s.turn].setdefault(s.check_id, []).append(s)

    # --- incomplete & blocked detection (strictly distinct from deliberate non-applicability) ---
    incomplete_set: set[str] = set()
    for obs in obs_list:
        if obs.status != "completed" or obs.error is not None:
            if obs.error is not None and obs.error.code == "persona_unavailable":
                incomplete_set.add("persona_unavailable")
            elif obs.status == "error" or obs.error is not None:
                incomplete_set.add(errored_reason(obs))
            else:
                incomplete_set.add("repeat_not_completed")

    # Only completed observations can establish coverage. A score, a different
    # repeat, or one complete turn from another session cannot stand in for one.
    turns_spec = expectations.get("turns")
    turn_inputs: dict[int, Mapping[str, Any]] = {}
    graded_turns: set[int] | None = None
    expected_turns: set[int | None] = {None}
    if turns_spec:
        conv_score = by_check.get(CONVERSATION)
        if conv_score is not None:
            if conv_score.evidence.get("turn_errored"):
                incomplete_set.add("turn_errored")
            if conv_score.evidence.get("access_unknown_turns"):
                incomplete_set.add("access_unknown")
        if not isinstance(turns_spec, list):
            return _unavailable("unreadable_input")
        expected_turns = set()
        for idx, entry in enumerate(turns_spec, start=1):
            turn = entry.get("turn", idx) if isinstance(entry, Mapping) else idx
            if type(turn) is not int or turn < 1 or turn in expected_turns:
                return _unavailable("unreadable_input")
            expected_turns.add(turn)
            turn_inputs[turn] = entry if isinstance(entry, Mapping) else {}
        if conv_score is not None and conv_score.outcome == "pass":
            evidence = conv_score.evidence
            if evidence.get("wrong_turns"):
                incomplete_set.add("inconsistent_grading_evidence")
            if "graded_turns" in evidence:
                graded = evidence["graded_turns"]
                if (not isinstance(graded, list) or not graded
                        or any(type(t) is not int or t not in turn_inputs for t in graded)
                        or len(set(graded)) != len(graded)):
                    incomplete_set.add("inconsistent_grading_evidence")
                else:
                    graded_turns = set(graded)
    if type(planned_repeats) is not int or planned_repeats < 1:
        incomplete_set.add("unknown_repeat_plan")
    elif (
        len(obs_list) != planned_repeats * len(expected_turns)
        or any(o.repeat > planned_repeats or o.turn not in expected_turns for o in obs_list)
        or any(s.repeat > planned_repeats for s in attempt_list)
    ):
        # Duplicate (repeat, turn) pairs were rejected above; the exact size
        # plus membership proves the full grid without materializing it.
        incomplete_set.add("repeat_not_completed")

    for s in (*combined_list, *attempt_list):
        if s.turn is not None and s.turn not in turn_inputs:
            incomplete_set.add("unexpected_turn")
        if s.outcome == "not_evaluable" and s.reason in INCOMPLETE_REASONS:
            incomplete_set.add(s.reason)

    gaps, basis, verdict = _check_coverage(
        expectations=expectations, target_asker=target_asker, by_check=by_check,
        attempts=attempts_by_turn[None], planned_repeats=planned_repeats,
    )
    incomplete_set.update(gaps)
    confirmed_answer = answer_outcome
    if target_asker != "base" and answer_basis == "persona_outcome":
        role = by_check.get("persona_outcome")
        if role is None or answer_outcome not in ("pass", "fail") or role.outcome != answer_outcome:
            incomplete_set.add("missing_required_check")
            confirmed_answer = None
    elif basis is not None and (basis != answer_basis or verdict != answer_outcome):
        incomplete_set.add("inconsistent_grading_evidence")
        confirmed_answer = None
    if not by_check and not incomplete_set:
        incomplete_set.add("missing_grading_evidence")

    has_verified_checks = any(
        s.check_id not in ADVISORY_NON_MISS_CHECKS
        and (
            s.outcome in ("pass", "fail")
            or (s.grader_kind == "ai" and _ai_verdict(s) in ("pass", "fail"))
        )
        for s in by_check.values()
    )

    # --- evaluate all 11 independent decision rules ---
    handled_checks: set[str] = set()
    reasons: list[ReviewReason] = []

    # Rule 1: add_expectation (eligible authored items only)
    if _eligible_for_add_expectation(expectations, target_asker):
        reasons.append(ReviewReason(direction="improve_benchmark", code="add_expectation", asker_ref=target_asker))

    # Rule 2 & Rule 3: rows_match fail (dispute via review_step) or rows_match pass (headline check)
    rows_score = by_check.get(ROWS_MATCH)
    if rows_score is not None and rows_score.outcome == "fail":
        handled_checks.update({ROWS_MATCH, "reference_wrong"})
        dispute_scores = [
            s
            for s in (*combined_list, *attempt_list)
            if s.check_id in (ROWS_MATCH, "reference_wrong") and s.turn is None
        ]
        step = _dispute_step(
            dispute_scores,
            obs_list,
            planned_repeats=planned_repeats,
            observed_traces=observed_traces,
        )
        if step == "review_expectation":
            reasons.append(
                ReviewReason(direction="improve_benchmark", code="review_expectation", check_id=ROWS_MATCH, asker_ref=target_asker)
            )
        elif step == "clarify_question":
            reasons.append(
                ReviewReason(direction="improve_benchmark", code="clarify_question", check_id=ROWS_MATCH, asker_ref=target_asker)
            )
        else:
            reasons.append(
                ReviewReason(direction="investigate", code="check_calculation", check_id=ROWS_MATCH, asker_ref=target_asker)
            )
    elif rows_score is not None and rows_score.outcome == "pass":
        handled_checks.update({ROWS_MATCH, "reference_wrong"})
        if question_text:
            for obs in sorted((o for o in obs_list if o.turn is None), key=lambda o: o.repeat):
                if headline_matches_scalar_result(question_text, obs) is False:
                    reasons.append(
                        ReviewReason(
                            direction="investigate",
                            code="check_headline_mismatch",
                            check_id=ROWS_MATCH,
                            asker_ref=target_asker,
                            repeat=obs.repeat,
                            answer_passed=True,
                        )
                    )

    # Legacy no_expected_values never hands the answer to Correctness. The
    # coverage gap remains; do not invent an answer difference from that judge.
    facts_score = by_check.get(FACTS_MATCH)
    if (basis == FACTS_MATCH and facts_score is not None
            and facts_score.outcome == "not_evaluable" and facts_score.reason == "no_expected_values"):
        handled_checks.add(CORRECTNESS)

    # Rule 8: judge_disagreement across completed identical-answer, identical-stable-citation repeats
    completed_obs = [o for o in obs_list if o.status == "completed" and o.error is None and o.turn is None]
    obs_by_rep = {o.repeat: o for o in completed_obs}
    sig_groups: dict[tuple[str, frozenset[tuple[str, str]]], list[int]] = defaultdict(list)
    for obs in completed_obs:
        sig_groups[(_normalized_answer(obs.final_answer), stable_citation_set(obs.citations))].append(obs.repeat)

    disagreement_checks: set[str] = set()
    for repeats in sig_groups.values():
        rep_set = set(repeats)
        if len(rep_set) < 2:
            continue
        for check_id in AI_DISAGREEMENT_CHECKS:
            verdicts: set[str] = set()
            for s in attempt_list:
                if s.turn is not None or s.check_id != check_id or s.grader_kind != "ai" or s.repeat not in rep_set:
                    continue
                obs = obs_by_rep[s.repeat]
                if s.trace_id and obs.trace_id and s.trace_id != obs.trace_id:
                    continue
                v = _ai_verdict(s)
                if v in ("pass", "fail"):
                    verdicts.add(v)
            if verdicts == {"pass", "fail"}:
                disagreement_checks.add(check_id)

    for check_id in sorted(disagreement_checks):
        reasons.append(
            ReviewReason(direction="investigate", code="judge_disagreement", check_id=check_id, asker_ref=target_asker)
        )

    consistency_score = by_check.get("consistency")
    if (
        consistency_score is not None
        and consistency_score.outcome == "fail"
        and consistency_score.reason == "checks_differ"
        and not consistency_score.evidence.get("citations_differ")
        and not consistency_score.evidence.get("headline_values_differ")
    ):
        differing = consistency_score.evidence.get("checks_differ")
        if isinstance(differing, list) and differing and set(differing) <= disagreement_checks:
            handled_checks.add("consistency")

    # Rule 9: saved_grade_difference (only when explicitly True)
    if saved_grade_disagrees is True:
        reasons.append(
            ReviewReason(direction="investigate", code="saved_grade_difference", check_id=answer_basis, asker_ref=target_asker)
        )

    # Rule 10: multi-turn conversation fail
    conv_score = by_check.get(CONVERSATION)
    wrong_turns: set[int] = set()
    if conv_score is not None and conv_score.outcome == "fail":
        handled_checks.add(CONVERSATION)
        raw_turns = conv_score.evidence.get("wrong_turns")
        if isinstance(raw_turns, list):
            wrong_turns = {t for t in raw_turns if type(t) is int and t >= 1}
        if wrong_turns:
            for t in sorted(wrong_turns):
                reasons.append(
                    ReviewReason(
                        direction="investigate",
                        code="review_failed_check",
                        check_id=CONVERSATION,
                        asker_ref=target_asker,
                        turn=t,
                    )
                )
        else:
            reasons.append(
                ReviewReason(
                    direction="investigate",
                    code="review_failed_check",
                    check_id=CONVERSATION,
                    asker_ref=target_asker,
                    turn=None,
                )
            )

    # Rules 4–7 and 11: independent checks, including the exhaustive fallback.
    for check_id, score in by_check.items():
        if check_id not in handled_checks and (reason := _failure_reason(score, target_asker, confirmed_answer)):
            reasons.append(reason)

    # A conversation grades answers only. A turn's citation, tool or other
    # failure remains independent, including when every graded answer passed.
    for turn, turn_input in turn_inputs.items():
        checks = combined_by_turn[turn]
        attempts = attempts_by_turn[turn]
        gaps, turn_basis, turn_verdict = _check_coverage(
            expectations=turn_input, target_asker=target_asker, by_check=checks,
            attempts=attempts, planned_repeats=planned_repeats,
        )
        incomplete_set.update(gaps)
        if graded_turns is not None and turn_basis is not None and turn not in graded_turns:
            incomplete_set.add("inconsistent_grading_evidence")
        if turn_verdict is not None and (turn_verdict == "fail") != (turn in wrong_turns):
            incomplete_set.add("inconsistent_grading_evidence")
        facts = checks.get(FACTS_MATCH)
        for check_id in checks.keys() | attempts.keys():
            # The named wrong turn already explains this answer check, not any
            # independent miss. A values_found handoff is decided by correctness.
            if turn in wrong_turns and check_id == turn_basis:
                continue
            if (check_id == CORRECTNESS and turn_basis == FACTS_MATCH and facts is not None
                    and (facts.reason == "no_expected_values" or (turn in wrong_turns and facts.reason == VALUES_FOUND))):
                continue
            if check_id == "reference_wrong" and ROWS_MATCH in checks:
                continue
            summary = checks.get(check_id)
            if summary and (reason := _failure_reason(summary, target_asker, turn_verdict)):
                reasons.append(reason)
                continue
            # No confirming summary: keep a bound failure, never certify coverage
            # or count repeat zero as an attempt.
            for score in attempts.get(check_id, []):
                if reason := _failure_reason(score, target_asker, turn_verdict):
                    incomplete_set.add("inconsistent_grading_evidence")
                    obs = observed.get((score.repeat, turn))
                    if (obs and obs.status == "completed" and obs.error is None
                            and (score.trace_id is None or (obs.trace_status == "ok" and obs.trace_id == score.trace_id))):
                        reasons.append(reason)

    incomplete_reasons = tuple(sorted(incomplete_set))
    blocked = any(r in BLOCKED_REASONS for r in incomplete_reasons)
    incomplete = bool(incomplete_reasons)
    coverage: ReviewCoverage = "complete"
    if incomplete:
        coverage = "partial" if by_check else "unavailable"

    ordered = tuple(sorted(dict.fromkeys(reasons), key=_sort_key))
    if any(r.direction == "improve_benchmark" for r in ordered):
        primary: ReviewDirection | None = "improve_benchmark"
    elif ordered:
        primary = "investigate"
    else:
        primary = None

    return QuestionReview(
        question_id=question_id,
        asker_ref=target_asker,
        primary=primary,
        reasons=ordered,
        coverage=coverage,
        incomplete=incomplete,
        incomplete_reasons=incomplete_reasons,
        blocked=blocked,
        held_out=held_out,
        has_verified_checks=has_verified_checks,
    )


def project_queue_review(review: QuestionReview) -> QuestionReview | None:
    """Project a question's review into the Fixes optimization queue, enforcing holdout isolation."""
    if review.held_out:
        kept = tuple(r for r in review.reasons if r.direction == "improve_benchmark")
        if not kept:
            return None
        return QuestionReview(
            question_id=review.question_id,
            asker_ref=review.asker_ref,
            primary="improve_benchmark",
            reasons=kept,
            coverage=review.coverage,
            incomplete=review.incomplete,
            incomplete_reasons=review.incomplete_reasons,
            blocked=review.blocked,
            held_out=True,
            has_verified_checks=review.has_verified_checks,
        )
    return review if review.reasons else None


def is_clean_confirmed(
    reviews: Iterable[QuestionReview],
    *,
    coverage: ReviewCoverage = "complete",
    incomplete_count: int = 0,
    withheld_count: int = 0,
    unresolved_proposals: int = 0,
    failed_applicable_checks: int = 0,
) -> bool:
    """True only when complete coverage is established with zero findings, zero incomplete/blocked
    items, zero withheld items, zero unresolved proposals, and at least one verified evaluated question."""
    items = list(reviews)
    if (
        not items
        or coverage != "complete"
        or incomplete_count != 0
        or withheld_count != 0
        or unresolved_proposals != 0
        or failed_applicable_checks != 0
    ):
        return False
    if not any(item.has_verified_checks for item in items):
        return False
    return all(
        item.coverage == "complete"
        and not item.incomplete
        and not item.blocked
        and not item.reasons
        and item.primary is None
        for item in items
    )
