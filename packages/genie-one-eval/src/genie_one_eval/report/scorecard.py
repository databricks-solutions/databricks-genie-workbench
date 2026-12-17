"""The scorecard's 6 measures, from ``scores``, ``diagnoses`` and ``recommendations`` rows
.

A pure function over rows: it reads what the store returns and nothing else, so it makes
no MLflow and no network call. The backend computes the same numbers from Delta without
importing this module.

Rules (contract package/diagnosis.yaml@1.3):

- Only repeat-0 scores rows (the combined verdicts) are read.
- A question is evaluable for a measure when at least one of its exact-tier checks mapped to
  that measure is ``pass`` or ``fail``; it passes when every such check passes.
- An ai- or decision-tier check counts in no exact measure here; an AI judge's verdict (JUDGE-1: pass or fail, no
  calibration gate) counts where its own figure reads it, and the answer rule reads correctness's.
- A check whose contract entry has ``in_measure: false`` counts in no measure. In 1.2 and later
  that's ``facts_match``: it can fail or abstain but never pass (ADR-030 option A), so in Answer
  accuracy it would add failures and never passes. Answer accuracy is then evaluable only
  through ``rows_match``.
- A measure the contract marks ``m2: not_run`` is ``not_run``: no value, 0 evaluable.
- Fix confidence counts misses (evaluable = total = misses). A miss is a question with a
  ``diagnoses`` row for the run, a Benchmark fix included; a failed question no rule places has
  no diagnosis and isn't counted. A miss passes when a recommendation with confidence Likely
  lists it in ``expected_effect.question_ids``; ``evidence.question_ids`` doesn't count.
- ``value`` is passed / evaluable, null when evaluable is 0 (status ``no_evaluable``).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.rules.answer import answer_verdict
from genie_one_eval.rules.published_results import published_failures

ANSWER_ACCURACY = "answer_accuracy"  # the measure whose checks the one answer rule (rules/answer.py) selects per question
# check_id -> (tier, measure or None, in_measure), as diagnosis.yaml check_ids (in_measure
# defaults to true). A contract change is a one-line edit here;
# tests/unit/test_wi_m2_11_scorecard.py compares this with the file.
CHECKS: dict[str, tuple[str, str | None, bool]] = {
    "rows_match": ("exact", "answer_accuracy", True),
    "citation_match": ("exact", "source_quality", True),
    "facts_match": ("exact", "answer_accuracy", False),
    "correctness": ("ai", None, True),
    "defined_term_cited": ("exact", "source_quality", True),
    "context_sufficiency": ("ai", None, True),
    "groundedness": ("ai", None, True),
    "reference_wrong": ("ai", None, True),
    "right_tool": ("exact", None, True),  # diagnosis 1.13: beside sources, in no measure
    "knowledge_retention": ("ai", None, True),  # diagnosis 1.12: a session judge, no measure, uncalibrated
    "conversation_completeness": ("ai", None, True),  # diagnosis 1.12: a session judge, no measure, uncalibrated
    "conversation": ("exact", None, True),  # diagnosis 1.14: a conversation's verdict, its answer check
    "freshness": ("exact", "source_quality", True),
    "definition_agreement": ("decision", None, True),
    "consistency": ("exact", "consistency", True),
    "source_exists": ("exact", "context_readiness", True),
    "route_match": ("exact", None, True),
    "scope_match": ("exact", None, True),  # diagnosis 1.19: no measure; it names causes only
    "persona_outcome": ("exact", None, True),  # diagnosis 1.21: no measure; its access leak names a cause
    "recommendation": ("exact", None, True),
    "earlier_conversation": ("exact", None, True),  # diagnosis 1.5: a flag, no measure
    "source_certified": ("exact", None, True),  # diagnosis 1.7: the checks feed no measure
    "deprecated_cited": ("exact", None, True),
    "relay_match": ("exact", None, True),
    "data_unavailable": ("exact", None, True),  # diagnosis 1.16: an out_of_scope item's check
    "intent_clarify": ("ai", None, True),  # diagnosis 1.16: an ambiguous item's intent judge
    "rubric:<rubric_id>": ("ai", None, True),
}

# (id, label, unit, m2 status), in the contract's order.
MEASURES: tuple[tuple[str, str, str, str], ...] = (
    ("answer_accuracy", "Answer accuracy", "questions", "computed"),
    ("source_quality", "Source quality", "questions", "computed"),
    ("consistency", "Consistency", "questions", "computed"),
    ("conversation_quality", "Conversation quality", "questions", "not_run"),
    ("fix_confidence", "Fix confidence", "misses", "computed"),
    ("context_readiness", "Context readiness", "questions", "not_run"),
)

FIX_CONFIDENCE = "fix_confidence"
LIKELY = "Likely"
_DECIDED = ("pass", "fail")


def _as_row(score) -> Mapping:
    if isinstance(score, Mapping):
        return score
    return score.model_dump()  # a contracts.score.Score


def _as_recommendation(rec) -> Recommendation:
    if isinstance(rec, Recommendation):
        return rec
    return Recommendation.from_row(rec)  # raises on an unknown schema_version, naming the column


def _as_diagnosis(diagnosis) -> Diagnosis:
    if isinstance(diagnosis, Diagnosis):
        return diagnosis
    return Diagnosis.from_row(diagnosis)  # raises on an unknown schema_version, naming the column


def _measure(spec: tuple[str, str, str, str], *, evaluable: int, passed: int, total: int, failed: Iterable[str]) -> dict:
    mid, label, unit, m2 = spec
    if m2 == "not_run":
        return {"id": mid, "label": label, "unit": unit, "status": "not_run", "value": None,
                "evaluable": 0, "total": total, "failed_question_ids": []}
    return {
        "id": mid,
        "label": label,
        "unit": unit,
        "status": "computed" if evaluable else "no_evaluable",
        "value": passed / evaluable if evaluable else None,
        "evaluable": evaluable,
        "total": total,
        "failed_question_ids": sorted(failed),
    }


def compute_measures(
    scores: Iterable[Mapping],
    recommendations: Iterable[Recommendation | Mapping] = (),
    question_ids: Iterable[str] | None = None,
    *,
    diagnoses: Iterable[Diagnosis | Mapping],
    answer_checks: Mapping[str, str | None],
    judge_trusted: bool,
) -> list[dict]:
    """The 6 api ``Measure`` dicts, in diagnosis.yaml's order.

    ``scores``: one run's ``scores`` rows as ``Store.scores`` returns them (dicts, or Score
    objects). ``diagnoses``: that run's Diagnosis objects or ``diagnoses`` rows, required, so a
    caller that forgets them fails instead of getting Fix confidence over no misses.
    ``recommendations``: that run's Recommendation objects or ``recommendations`` rows.
    ``question_ids``: the run's questions; by default the distinct IDs in ``scores``. Rows for
    questions outside ``question_ids`` are ignored.
    ``answer_checks``: each question's answer check, from the one rule (rules/answer.py checks_of),
    required. Answer accuracy counts only the check the rule names for
    that question; a question the map names no check for is not checked and counts in no figure.
    """
    rows = [_as_row(s) for s in scores]
    diags = [_as_diagnosis(d) for d in diagnoses]
    recs = [_as_recommendation(r) for r in recommendations]
    run_ids = {r["run_id"] for r in rows} | {d.run_id for d in diags} | {r.run_id for r in recs}
    if len(run_ids) > 1:
        raise ValueError(f"run_id: rows from more than one run: {sorted(run_ids)}")
    questions = set(question_ids) if question_ids is not None else {r["question_id"] for r in rows}

    # question -> measure -> outcomes of its exact checks for that measure (repeat 0, decided).
    by_measure: dict[str, dict[str, list[str]]] = {spec[0]: {} for spec in MEASURES}
    by_question: dict[str, list[dict]] = {}  # the combined rows of each question, for the answer rule (CD2g)
    for r in rows:
        if r["repeat"] != 0 or r["question_id"] not in questions:
            continue
        by_question.setdefault(r["question_id"], []).append(r)
        tier, measure, in_measure = CHECKS.get(r["check_id"], (None, None, False))
        if tier != "exact" or measure is None or r["outcome"] not in _DECIDED or measure == ANSWER_ACCURACY:
            continue
        if not in_measure:
            continue
        by_measure[measure].setdefault(r["question_id"], []).append(r["outcome"])
    # CD2g: the answer measure's one verdict per question, by the one rule (rules/answer.py answer_verdict), counted
    # only when the run's Correctness judge is trusted.
    for question_id, question_rows in by_question.items():
        verdict = answer_verdict(answer_checks.get(question_id), question_rows, trusted=judge_trusted)
        if verdict is not None:
            by_measure[ANSWER_ACCURACY][question_id] = [verdict]

    # A miss is a placed miss: a diagnoses row. The link is the questions a fix should flip.
    misses = {d.question_id for d in diags if d.question_id in questions}
    likely = {q for rec in recs if rec.confidence == LIKELY for q in rec.expected_effect.question_ids}

    out = []
    for spec in MEASURES:
        if spec[0] == FIX_CONFIDENCE:
            fixed = misses & likely
            out.append(_measure(spec, evaluable=len(misses), passed=len(fixed), total=len(misses), failed=misses - fixed))
            continue
        evaluated = by_measure[spec[0]]
        failed = {q for q, outcomes in evaluated.items() if not all(o == "pass" for o in outcomes)}
        out.append(_measure(spec, evaluable=len(evaluated), passed=len(evaluated) - len(failed),
                            total=len(questions), failed=failed))
    return out


def measures_from_published(
    measure_rows: Iterable[Mapping],
    question_rows: Iterable[Mapping],
    *,
    cohort: str = "overall",
    asker_ref: str = "base",
) -> list[dict]:
    """Project the 6 api ``Measure`` dicts authoritatively from committed published rows (uc 1.84).

    Preserves exact cohort separation (pass ``cohort='overall'`` for main non-holdout cohort or
    ``cohort='holdout'`` for the separate holdout cohort). Never recomputes verdicts from raw scores.
    """
    by_id = {
        r["measure_id"]: r
        for r in measure_rows
        if r.get("cohort") == cohort and r.get("asker_ref") == asker_ref
    }
    q_by_id = {
        r["question_id"]: r
        for r in question_rows
        if r.get("asker_ref") == asker_ref
    }
    out: list[dict] = []
    for mid, label, unit, m2 in MEASURES:
        m_row = by_id.get(mid)
        if m_row is None:
            out.append({
                "id": mid,
                "label": label,
                "unit": unit,
                "status": "not_run" if m2 == "not_run" else "no_evaluable",
                "value": None,
                "evaluable": 0,
                "total": 0,
                "failed_question_ids": [],
            })
            continue
        out.append({
            "id": mid,
            "label": label,
            "unit": unit,
            "status": m_row["status"],
            "value": m_row["value"],
            "evaluable": int(m_row["denominator"]),
            "total": int(m_row["total"]),
            "failed_question_ids": published_failures(m_row, q_by_id),
        })
    return out
