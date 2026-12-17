"""Lane SK2 (benchmark 1.62): the two live failures of dev evaluation 22, each fixed by one rule.

1. The out_of_scope builder took the outside table's first numeric column, an identifier, and the question named the
   asset's full catalog path; qualify excluded it. Now its measure is a real quantity (table_semantics.measure_like,
   the classifier's own rule) and the question names the asset and the measure in words.
2. Qualify's ambiguous items (ambiguity_test, draft) waited for approval: their failed round trip was read as a
   repair (review_rule's repaired:<check>). Approval vets an answer key; an item with no key has no approval reasons.
Synthetic data only."""

from __future__ import annotations

from genie_one_eval import review_rule
from genie_one_eval.generate import special
from genie_one_eval.generate.table_semantics import measure_like


def _table(name: str, *columns: tuple[str, str], kind: str = "MANAGED") -> dict:
    return {"full_name": name, "table_type": kind, "columns": [{"name": n, "type_text": t} for n, t in columns]}


# --- 1. the out_of_scope builder -------------------------------------------------------------------------------------


def test_sk2_measure_like_is_the_classifiers_rule_a_quantity_never_an_identifier_or_a_time_part():
    assert measure_like("parts_cost", "DOUBLE") and measure_like("materials_cost", "DECIMAL(18,2)")
    assert not measure_like("ad_compliance_id", "BIGINT")  # an identifier is never summed
    assert not measure_like("work_order_number", "INT")
    assert not measure_like("compliance_year", "INT")  # a time part is a dimension
    assert not measure_like("status", "STRING")


def test_sk2_the_outside_asset_skips_identifiers_and_time_parts_for_a_real_quantity():
    tables = [_table("main.demo.ad_compliance", ("ad_compliance_id", "BIGINT"), ("due_year", "INT"),
                     ("parts_cost", "DOUBLE"))]
    assert special.outside_asset(tables, []) == ("main.demo.ad_compliance", "parts_cost")


def test_sk2_a_table_with_no_quantity_is_skipped_for_the_next_and_none_at_all_excludes_the_cell():
    only_ids = _table("main.demo.a_codes", ("code_id", "BIGINT"), ("period_year", "INT"))
    good = _table("main.demo.b_costs", ("cost_id", "BIGINT"), ("materials_cost", "DECIMAL(18,2)"))
    assert special.outside_asset([only_ids, good], []) == ("main.demo.b_costs", "materials_cost")
    assert special.outside_asset([only_ids], []) is None


def test_sk2_the_question_names_the_asset_and_measure_in_words_never_a_catalog_path():
    question = special.out_of_scope_question("main.demo.ad_compliance", "parts_cost")
    assert question == "What is the total parts cost in ad compliance?"
    assert "main.demo" not in question and "_" not in question


def test_sk2_a_rate_column_is_asked_as_an_average():
    assert special.out_of_scope_question("main.demo.fleet", "dispatch_rate") == \
        "What is the average dispatch rate in fleet?"


# --- 2. an item with no key never waits for approval -----------------------------------------------------------------


def _item(item_id: str, pattern: str, strength: str, failed_before=(), holdout=False) -> review_rule.Item:
    return review_rule.Item(item_id=item_id, pattern_id=pattern, holdout=holdout, key_strength=strength,
                            failed_before=tuple(failed_before), runnable=True)


def test_sk2_a_keyless_item_has_no_approval_reasons_even_after_a_repair_was_tried():
    assert review_rule.approval_reasons("draft", ["round_trip", "quality"]) == []
    assert review_rule.approval_reasons("defined", ["quality"]) == ["repaired:quality"]  # a key still waits
    assert review_rule.approval_reasons("inferred", []) == ["inferred"]


def test_sk2_the_evaluation_22_patterns_an_ambiguous_draft_held_no_longer_wait():
    """Dev evaluation 22: maintenance_forecast's ambiguity_test item (draft, failed_before round_trip and quality) held
    its pattern; a Defined held-out item repaired for quality still holds its own pattern, as it should."""
    items = [_item("g-1300bc6a3dedcd6a", "forecasts:time_filter", "draft", ["round_trip", "quality"]),
             _item("g-4f24ede5c0c7a97a", "labour_cost:aggregation", "defined", ["quality"], holdout=True)]
    assert review_rule.waiting_patterns(items, frozenset()) == frozenset({"labour_cost:aggregation"})
