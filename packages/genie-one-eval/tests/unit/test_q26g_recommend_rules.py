"""Recommendation rules (from package/recommendation.yaml 1.9):

- L3-39: no fix is proposed from a held-out question (holdout true). Held-out questions check fixes fairly; they are
  never used to choose them. A Benchmark fix of a held-out item still goes to the question-set author.
- L3-14: a fix's subject is the asset or route it changes, never the question. A diagnosis with no asset proposes a
  fix only for benchmark_fix and a key term's create_page.

Synthetic diagnoses and questions only."""

from __future__ import annotations

from .test_wi_m2_10_recommend import MV, TBL, build, d, q


def test_q26g_a_held_out_question_proposes_no_fix():
    recs, refused = build([d("q-1"), d("q-2", asset=f"table:{MV}")], questions=[q("q-1", holdout=True), q("q-2", "Another question about stores?")])
    assert [r.evidence.question_ids for r in recs] == [["q-2"]]
    assert refused == []


def test_q26g_a_held_out_question_is_left_out_of_a_group_it_would_share():
    recs, _ = build([d("q-1"), d("q-2")], questions=[q("q-1", holdout=True), q("q-2", "Another question about stores?")])
    assert [r.evidence.question_ids for r in recs] == [["q-2"]]


def test_q26g_a_held_out_items_benchmark_fix_still_goes_to_the_question_set_author():
    fix = d("q-1", category="benchmark_fix", asset="question:q-1", step=4, owner="question_set_author")
    recs, _ = build([fix], questions=[q("q-1", holdout=True, reference_sql="SELECT 1")])
    assert [(r.category, r.target_ref) for r in recs] == [("benchmark_fix", "question:q-1")]


def test_q26g_a_conflicting_definitions_with_no_asset_proposes_no_fix_named_after_the_question():
    recs, refused = build([d("q-1", category="conflicting_definitions", asset=None, owner="curator")])
    assert recs == [] and refused == []


def test_q26g_a_key_terms_missing_context_with_no_asset_still_proposes_its_page():
    recs, _ = build([d("q-1", category="missing_context", asset=None, owner="curator")],
                    questions=[q("q-1", key_terms=["net revenue"])])
    assert [(r.lever, r.action) for r in recs] == [("page", "create_page")]


def test_q26g_l3_16_a_consolidation_names_each_field_for_what_it_holds():
    from .test_wi_m2_20_recommend_n1 import _run

    rec = _run("consolidate_pages")
    assert "<cited source definition>" in rec.proposed_content
    assert "<expected source definition>" in rec.proposed_content
    assert "<definition>" not in rec.proposed_content


def test_q26g_a_fix_with_an_asset_is_untouched():
    recs, _ = build([d("q-1", asset=f"table:{TBL}")])
    assert [r.target_ref for r in recs] == [f"table:{TBL}"]
