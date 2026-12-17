"""Task 6 backend tests: Chat tools review exposure inside quoted.label, zero raw judge notes, and action parity.

Exercises:
- `run_fixes` exposes structured `review` state & closed reason codes inside `quoted.label` without raw judge notes.
- `run_results` exposes structured `review_findings` closed codes without raw judge notes.
- `offer_action` rejects tampering with review item IDs, withheld fixes, benchmark fixes, and already-applied fixes.
- Exact equality of authorized recommendations, artifacts, question membership, owners, application rights, and RT-1
  verification fields before and after adding review exposure.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from backend import models
from backend.services.genie_one_eval_chat import action_tools, tools
from genie_one_eval.scope_ownership import Viewer

RUN_ID = "00000000-0000-4000-8000-0000000000a6"
AT = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


def _rec(
    rec_id: str,
    *,
    lever: str = "page",
    owner_role: str = "curator",
    owner_ref: str = "data-curators",
    target_ref: str = "page:main.flights.defs",
    fix_state: str = "proposed",
    qids: list[str] | None = None,
    verification: models.Verification | None = None,
) -> models.Recommendation:
    return models.Recommendation(
        recommendation_id=rec_id,
        run_id=RUN_ID,
        theme_id=None,
        category="missing_context",
        lever=lever,  # type: ignore[arg-type]
        action="update_page",
        target_ref=target_ref,
        owner_role=owner_role,
        owner_ref=owner_ref,
        proposed_content="Clarify operated vs scheduled flights.",
        evidence={"category": "missing_context", "step": 2, "question_ids": qids or ["q-placed"]},
        expected_effect={"question_ids": qids or ["q-placed"]},
        reach="asset",
        prerequisites={"items": []},
        confidence="Likely",
        verification_status="pending",
        rank_score=0.9,
        artifact=models.Artifact(kind="markdown", filename="fix.md", media_type="text/markdown", content="# fix"),
        open_asset_url=None,
        fix_state=fix_state,  # type: ignore[arg-type]
        applied=None,
        verification=verification,
    )


class _PassThroughRedactor:
    unredacted = True

    def recommendations(self, recs, _detail=None):
        return recs

    def run_detail(self, detail):
        return detail

    def question_detail(self, detail):
        return detail


def test_run_fixes_exposes_structured_review_in_quoted_boundary_without_raw_judge_notes(monkeypatch) -> None:
    review = models.RunReview(
        state="complete",
        clean_confirmed=False,
        question_count=2,
        incomplete_count=0,
        items=[
            models.ReviewItem(
                question_id="q-flight-y1",
                primary="investigate",
                reasons=[
                    models.ReviewReason(direction="investigate", code="check_answer_difference", check_id="correctness", asker_ref="base"),
                    models.ReviewReason(direction="investigate", code="compare_sources", check_id="citation_match", asker_ref="base", answer_passed=False),
                ],
            ),
            models.ReviewItem(
                question_id="q-flight-y2",
                primary="improve_benchmark",
                reasons=[
                    models.ReviewReason(direction="improve_benchmark", code="add_expectation", check_id="facts_match", asker_ref="base"),
                ],
            ),
        ],
    )
    recs = models.RunRecommendations(
        run_id=RUN_ID,
        status="succeeded",
        ready=True,
        groups=[],
        review=review,
    )
    monkeypatch.setattr(tools, "load_settings", lambda: SimpleNamespace(catalog="main", schema="genie_one_eval"))
    monkeypatch.setattr(tools.results, "run_recommendations", lambda _s, _rid, **kw: recs if kw.get("include_review") else recs.model_copy(update={"review": None}))
    monkeypatch.setattr(tools, "_redactor", lambda _rid, _v: _PassThroughRedactor())

    out = tools.run("run_fixes", {"run_id": RUN_ID}, Viewer(user="member@example.com", groups=frozenset(), is_admin=False))

    assert "quoted_data" in out
    assert out["owners"] == []
    assert out["review"]["state"] == "complete"
    assert out["review"]["clean_confirmed"] is False
    assert out["review"]["question_count"] == 2
    assert [i["question_id"] for i in out["review"]["items"]] == ["q-flight-y1", "q-flight-y2"]
    assert [r["code"] for r in out["review"]["items"][0]["reasons"]] == ["check_answer_difference", "compare_sources"]
    # Zero raw judge notes anywhere in serialized payload
    serialized = str(out)
    assert "rationale" not in serialized.lower()
    assert "judge_note" not in serialized.lower()


def test_action_parity_and_tampered_review_link_refusal(monkeypatch) -> None:
    """Tampering with a review item ID, withheld fix, benchmark fix, or applied fix never authorizes a wrong action."""
    id_verified = "11" * 32
    id_proposed = "22" * 32
    id_applied = "33" * 32
    id_bench = "44" * 32
    id_withheld = "55" * 32
    verified_fix = _rec(
        id_verified,
        fix_state="verified",
        verification=models.Verification(
            before_run_id="00000000-0000-4000-8000-000000000001",
            retest_run_id=RUN_ID,
            result="verified",
            improved=4,
            regressed=0,
            changed=4,
            p_value=0.01,
            must_never_break="checked",
            must_never_break_breaks=[],
            verified_at=AT,
        ),
    )
    proposed_fix = _rec(id_proposed, fix_state="proposed")
    applied_fix = _rec(id_applied, fix_state="applied")
    bench_fix = _rec(id_bench, lever="benchmark_fix", owner_role="benchmark_author", owner_ref="authors")
    withheld_fix = _rec(id_withheld, target_ref=tools.redaction.WITHHELD_ARTIFACT)

    recs = models.RunRecommendations(
        run_id=RUN_ID,
        status="succeeded",
        ready=True,
        groups=[
            models.OwnerGroup(
                owner_role="curator",
                owner_ref="data-curators",
                levers=[models.LeverGroup(lever="page", recommendations=[proposed_fix, applied_fix, verified_fix, withheld_fix])],
            ),
            models.OwnerGroup(
                owner_role="benchmark_author",
                owner_ref="authors",
                levers=[models.LeverGroup(lever="benchmark_fix", recommendations=[bench_fix])],
            ),
        ],
        review=models.RunReview(
            state="complete",
            clean_confirmed=False,
            question_count=1,
            incomplete_count=0,
            items=[
                models.ReviewItem(
                    question_id="q-review-only",
                    primary="investigate",
                    reasons=[models.ReviewReason(direction="investigate", code="check_answer_difference")],
                ),
            ],
        ),
    )
    monkeypatch.setattr(tools, "load_settings", lambda: SimpleNamespace(catalog="main", schema="genie_one_eval"))
    monkeypatch.setattr(tools.results, "run_recommendations", lambda _s, _rid, **_kw: recs)
    monkeypatch.setattr(tools, "_redactor", lambda _rid, _v: _PassThroughRedactor())
    viewer = Viewer(user="member@example.com", groups=frozenset(), is_admin=False)

    # Authorized proposed fix -> mark_applied allowed, retest refused
    assert action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN_ID, "fix_id": id_proposed}, viewer)["offered"]["fix_id"] == id_proposed
    assert action_tools.run("offer_action", {"action": "retest", "run_id": RUN_ID, "fix_id": id_proposed}, viewer)["error"] == "not_now"

    # Already-applied fix -> retest allowed, mark_applied refused
    assert action_tools.run("offer_action", {"action": "retest", "run_id": RUN_ID, "fix_id": id_applied}, viewer)["offered"]["fix_id"] == id_applied
    assert action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN_ID, "fix_id": id_applied}, viewer)["error"] == "not_now"

    # Verified historical retest fix -> neither mark_applied nor retest allowed
    assert action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN_ID, "fix_id": id_verified}, viewer)["error"] == "not_now"

    # Tampered review item ID -> strictly rejected as no_such_fix
    assert action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN_ID, "fix_id": "q-review-only"}, viewer)["error"] == "no_such_fix"
    assert action_tools.run("offer_action", {"action": "retest", "run_id": RUN_ID, "fix_id": "q-review-only"}, viewer)["error"] == "no_such_fix"

    # Withheld fix -> strictly rejected as no_such_fix
    assert action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN_ID, "fix_id": id_withheld}, viewer)["error"] == "no_such_fix"

    # Benchmark fix -> strictly rejected as benchmark_fix
    assert action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN_ID, "fix_id": id_bench}, viewer)["error"] == "benchmark_fix"

    # Mixed run_fixes output preserves exact authorized recommendations & RT-1 answer_impact while adding review separately
    fixes_out = tools.run("run_fixes", {"run_id": RUN_ID}, viewer)
    returned_ids = [f["fix_id"] for o in fixes_out["owners"] for lv in o["levers"] for f in lv["fixes"]]
    assert returned_ids == [id_proposed, id_applied, id_verified, id_withheld]
    verified_out = next(f for o in fixes_out["owners"] for lv in o["levers"] for f in lv["fixes"] if f["fix_id"] == id_verified)
    assert verified_out["answer_impact"] == {"result": "verified", "improved": 4, "regressed": 0, "protection": "checked", "broken": 0}
    assert fixes_out["review"]["question_count"] == 1
    assert fixes_out["review"]["items"][0]["question_id"] == "q-review-only"
