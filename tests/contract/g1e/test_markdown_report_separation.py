"""Task 6 contract tests: Markdown report separation & A-37 leak-scan compliance.

Verifies `report/markdown.py` cleanly separates:
- Placed diagnoses with fixes
- Failed checks needing review
- Unchecked (no ground truth)

Strictly within A-37 leak-scan rules: IDs, closed check/reason codes, counts, and engine-authored
diagnosis reasons ONLY — never question text, answers, raw judge rationales, emails, URLs, or tokens.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.recommendation import (
    DraftOutcome,
    Evidence,
    ExpectedEffect,
    Prerequisites,
    Recommendation,
    recommendation_id,
)
from genie_one_eval.report import markdown
from genie_one_eval.rules.answer import answer_check

RUN_ID = "00000000-0000-4000-8000-0000000000f6"


def _cost() -> dict:
    return {
        "schema_version": 1,
        "genie_calls": 6,
        "warehouse_statements": 4,
        "grader_calls": {"ai": 2},
        "actual": {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None},
    }


def _score(qid: str, check: str, outcome: str, *, reason: str | None = None, kind: str = "exact", evidence: dict | None = None) -> dict:
    return {
        "run_id": RUN_ID,
        "question_id": qid,
        "repeat": 0,
        "check_id": check,
        "outcome": outcome,
        "grader_kind": kind,
        "reason": reason,
        "evidence": evidence or {},
    }


def test_markdown_report_separates_placed_diagnoses_failed_review_and_unchecked_within_a37_rules() -> None:
    questions = ["q-placed", "q-review", "q-unchecked", "q-clean"]
    scores = [
        _score("q-placed", "rows_match", "fail"),
        _score("q-review", "correctness", "fail", kind="ai", evidence={"rationale": "SECRET_RAW_JUDGE_TEXT user@secret.example.com"}),
        _score("q-review", "citation_match", "fail"),
        _score("q-unchecked", "facts_match", "not_evaluable", reason="no_expected_facts"),
        _score("q-clean", "rows_match", "pass"),
    ]
    diag = Diagnosis(
        run_id=RUN_ID,
        question_id="q-placed",
        step=2,
        category="missing_context",
        owner_role="curator",
        asset_ref="table:main.synthetic.flights",
        reason="Missing definition for operated flights.",
        confidence="exact",
        provisional=True,
        inconsistent=False,
        secondary=[],
    )
    rec = Recommendation(
        recommendation_id=recommendation_id(RUN_ID, "page", "table:main.synthetic.flights", "missing_context"),
        run_id=RUN_ID,
        category="missing_context",
        lever="page",
        action="create_page",
        target_ref="table:main.synthetic.flights",
        owner_role="curator",
        owner_ref="data-curators",
        proposed_content="# Define operated flights",
        evidence=Evidence(
            category="missing_context",
            step=2,
            question_ids=["q-placed"],
            items=[],
            draft=DraftOutcome(status="template", reason="no_llm_endpoint", prompt=None),
        ),
        expected_effect=ExpectedEffect(question_ids=["q-placed"]),
        reach="asset",
        prerequisites=Prerequisites(items=[]),
        confidence="Likely",
        verification_status="pending",
    )
    answer_checks = {
        "q-placed": answer_check({"reference_sql": "SELECT 1"}),
        "q-review": answer_check({"expected_facts": ["604 flights"]}),
        "q-unchecked": answer_check({}),
        "q-clean": answer_check({"reference_sql": "SELECT 1"}),
    }

    text = markdown.render(
        run={"run_id": RUN_ID, "scope": "synthetic", "config_json": json.dumps({})},
        questions=questions,
        repeats=1,
        observations=[SimpleNamespace(status="completed")] * len(questions),
        scores=scores,
        diagnoses=[diag],
        recommendations=[rec],
        cost=_cost(),
        answer_checks=answer_checks,
        judge_trusted=False,
    )

    # All three sections present and strictly partitioned
    placed_idx = text.index("### Placed diagnoses with fixes")
    review_idx = text.index("### Failed checks needing review")
    unchecked_idx = text.index("### Unchecked (no ground truth)")
    assert placed_idx < review_idx < unchecked_idx

    placed_sec = text[placed_idx:review_idx]
    review_sec = text[review_idx:unchecked_idx]
    unchecked_sec = text[unchecked_idx:]

    assert "`q-placed`" in placed_sec
    assert "`q-review`" not in placed_sec
    assert "`q-unchecked`" not in placed_sec

    assert "`q-review`" in review_sec
    assert "`citation_match`" in review_sec
    assert "`correctness`" in review_sec
    assert "`q-placed`" not in review_sec

    assert "`q-unchecked`" in unchecked_sec
    assert "no_ground_truth" in unchecked_sec
    assert "`q-clean`" not in unchecked_sec

    # A-37 leak scan: zero raw judge rationales or emails ever enter report.md
    assert "SECRET_RAW_JUDGE_TEXT" not in text
    assert "user@secret.example.com" not in text
    markdown.scan(text)
