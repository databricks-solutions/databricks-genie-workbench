"""Which check grades a question's answer, and whether it counts: the one rule (the human's CD2f and CD2g).

- A question with reference SQL is graded by its rows_match verdict, unchanged. Its expected facts, if any, are never
  counted again: one check per question.
- A question without reference SQL but with confirmed expected facts is graded by the chain: a facts_match
  fail is wrong; facts_match values_found hands the verdict to the Correctness judge's pass or fail.
- phase 2a: a question with neither, but an expected answer (MLflow's expected_response, a Chat question saved
  Right), is graded by the Correctness judge alone.
- A question with no reference SQL, no confirmed facts and no expected answer is not checked, and counts in no figure.
- a generated question whose stored level is draft (Not scored: no key) is not checked either, whatever its
  record carries (benchmark.yaml §1: draft counts in no Answer accuracy figure), so every figure reads the by-level
  scorecard's questions.

Lane B8, the human's HG1 (amends CD2g): expected facts and an expected answer are human ground truth. Only a person
writes them (Chat, a CSV row, Fix facts, an edit, accept_answer, an authored file, a generated item's correction);
generate writes neither (generate/store.py dataset_record carries them only from a correction). So the Correctness
judge's verdict on them counts directly: no calibration gate, and the answer reads ``checked``. A generated item's
machine key, its golden route's reference SQL, is graded by rows_match as before: no judge, so nothing to calibrate.
JUDGE-1: no run is calibrated; the scorecard shows no judge-trust line, and an AI verdict
counts wherever its check counts. Judge quality is the repo's own release test on fixed labelled sets
(tests/unit/test_lane_b8_judge_calibration.py, tests/unit/test_judge1_release.py), never a gate a run waits on.
``judge_trusted`` stays for that test's bar. ``trusted`` is still taken by answer_verdict and
answer_status, so no reader's call changes, and no check reads it.

Every reader that decides answer accuracy or the answer's status asks this module: the results headline, summaries,
measures and route strip, the backend and engine scorecards, verify's readings and the report. No other list of
answer checks exists for accuracy.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any

from genie_one_eval.contracts.benchmark import CALIBRATION_BAR, CALIBRATION_MIN_PAIRS, NOT_LEVELS

ROWS_MATCH = "rows_match"
FACTS_MATCH = "facts_match"
CORRECTNESS = "correctness"
ROUTE_MATCH = "route_match"  # diagnosis 1.32: a failed route makes a counted answer wrong
CONVERSATION = "conversation"  # ADR-113 (package/diagnosis.yaml check_ids.conversation): a conversation's verdict
VALUES_FOUND = "values_found"  # facts_match's not_evaluable reason: every value was found, so the judge decides
CALIBRATED_STATUS = "calibrated"
CHECKED, NOT_CHECKED, UNCALIBRATED = "checked", "not_checked", "uncalibrated"
NOT_SCORED = "not_scored"  # benchmark.yaml §1b not_levels: draft's, a question with no key


def _text(value: Any) -> bool:
    return isinstance(value, str) and value.strip() != ""


def answer_check(expectations: Mapping[str, Any]) -> str | None:
    """The check that grades a question's answer, given its expectations (reference_sql, expected_facts,
    expected_answer). phase 2a: a question with neither SQL nor facts but an expected answer (a Chat question
    saved Right, MLflow's expected_response) is graded by the Correctness judge alone.: a conversation
    (expectations with turns) is graded by its conversation verdict, whatever its turn 1 holds: it counts once.
    (benchmark.yaml §1 key_strengths: draft "Counts in no Answer accuracy figure"): a generated question whose
    stored level has none (draft, Not scored; prepare writes it, uc 1.64 expectations_json.key_strength) has no key, so
    it is not checked, whatever SQL its record carries (a disagreed corroborated_sql keeps models[0]'s)."""
    if NOT_LEVELS.get(expectations.get("key_strength")) == NOT_SCORED:
        return None
    if expectations.get("turns"):
        return CONVERSATION
    if _text(expectations.get("reference_sql")):
        return ROWS_MATCH
    facts = expectations.get("expected_facts") or []
    if any(_text(fact) for fact in facts):
        return FACTS_MATCH
    if _text(expectations.get("expected_answer")):
        return CORRECTNESS
    return None


def judge_trusted(calibration: Mapping[str, Any] | None) -> bool:
    """Whether a run's Correctness judge is calibrated: its calibrations row is calibrated, with at least the minimum
    pairs and kappa at or above the bar (contracts/benchmark.py). None (no row) is not calibrated."""
    if calibration is None or calibration.get("status") != CALIBRATED_STATUS:
        return False
    pairs = calibration.get("pairs")
    kappa = calibration.get("kappa")
    if pairs is None or kappa is None or int(pairs) < CALIBRATION_MIN_PAIRS:
        return False
    return float(kappa) >= float(CALIBRATION_BAR)


def _evidence(row: Mapping[str, Any]) -> dict:
    raw = row.get("evidence_json", row.get("evidence"))
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str) and raw.strip():
        loaded = json.loads(raw)
        return loaded if isinstance(loaded, dict) else {}
    return {}


def answer_verdict(check: str | None, check_rows: Iterable[Mapping[str, Any]], *, trusted: bool) -> str | None:
    """A question's one answer verdict, ``pass`` or ``fail``, or None when it counts in no figure.

    ``check``: the question's answer check (``answer_check``). ``check_rows``: the question's combined (repeat 0) rows,
    each with check_id, outcome, reason and evidence. ``trusted`` (the run's judge calibration) no longer gates a
    verdict (human ground truth decides). A facts_match fail is wrong, while values_found hands the verdict to the
    Correctness judge's pass or fail in its evidence; an expected answer alone takes the judge's verdict.

    diagnosis 1.32 (the human, 2026-12-22): the route is a requirement. A question that counts (it has an answer
    check) is wrong when its route_match failed (route_differs, or off_route on a generated item), whatever its answer
    says: the right answer by the wrong route is wrong. A conversation's verdict row decides as before.
    """
    rows = {row["check_id"]: row for row in check_rows}
    content = _content_verdict(check, rows)
    route = rows.get(ROUTE_MATCH)
    if check in (ROWS_MATCH, FACTS_MATCH, CORRECTNESS) and route is not None and route["outcome"] == "fail":
        return "fail"
    return content


def content_verdict(check: str | None, check_rows: Iterable[Mapping[str, Any]]) -> str | None:
    """The verdict on what the answer says, before the route counts (diagnosis 1.32): the route-and-relay figure's
    "right answer, another route" reads it, since the answer verdict of such a question is now wrong."""
    return _content_verdict(check, {row["check_id"]: row for row in check_rows})


def route_missed(check_rows: Iterable[Mapping[str, Any]]) -> bool:
    """Whether the question's combined route_match row failed: the requirement answer_verdict reads."""
    return any(row["check_id"] == ROUTE_MATCH and row["outcome"] == "fail" for row in check_rows)


def _content_verdict(check: str | None, rows: Mapping[str, Mapping[str, Any]]) -> str | None:
    """The verdict on what the answer says: rows_match, or the facts check and the Correctness judge."""
    if check == ROWS_MATCH:
        row = rows.get(ROWS_MATCH)
        return row["outcome"] if row is not None and row["outcome"] in ("pass", "fail") else None
    if check == FACTS_MATCH:
        facts = rows.get(FACTS_MATCH)
        if facts is None:
            return None
        if facts["outcome"] == "fail":
            return "fail"
        if facts["outcome"] == "not_evaluable" and facts.get("reason") == VALUES_FOUND:
            judged = rows.get(CORRECTNESS)
            return _judge_verdict(_evidence(judged)) if judged is not None else None
    if check == CORRECTNESS:  # ADR-112 phase 2a: the judge's verdict on the expected answer (it counts directly)
        judged = rows.get(CORRECTNESS)
        return _judge_verdict(_evidence(judged)) if judged is not None else None
    if check == CONVERSATION:  # The conversation's verdict row, its one figure
        row = rows.get(CONVERSATION)
        return row["outcome"] if row is not None and row["outcome"] in ("pass", "fail") else None
    return None


def _judge_verdict(evidence: Mapping[str, Any]) -> str | None:
    """The Correctness judge's combined verdict (CD2g): pass when every repeat's verdict passes, fail when any fails;
    None without verdicts. A combined row holds each repeat's verdict in ``verdicts`` (attribution/combine.py); a single
    verdict in ``verdict`` is read as it is."""
    verdicts = evidence.get("verdicts")
    values = list(verdicts.values()) if isinstance(verdicts, Mapping) else [evidence.get("verdict")]
    if not values or any(v not in ("pass", "fail") for v in values):
        return None
    return "pass" if all(v == "pass" for v in values) else "fail"


def answer_status(expectations: Mapping[str, Any], *, trusted: bool) -> str:
    """The question's answer status, in the glossary's terms: not_checked with nothing to check against, else checked.
    ``uncalibrated`` is no longer returned (a judge on human ground truth counts directly); ``trusted`` is unread."""
    return NOT_CHECKED if answer_check(expectations) is None else CHECKED


def expectations_of(row: Mapping[str, Any]) -> dict:
    """A questions row's expectations, from its ``expectations_json`` text (or a dict already)."""
    raw = row.get("expectations_json")
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str) and raw.strip():
        loaded = json.loads(raw)
        return loaded if isinstance(loaded, dict) else {}
    return {}


def checks_of(question_rows: Iterable[Mapping[str, Any]]) -> dict[str, str | None]:
    """Each question's answer check, by question_id, from its questions rows: the one rule applied to the rows."""
    return {row["question_id"]: answer_check(expectations_of(row)) for row in question_rows}
