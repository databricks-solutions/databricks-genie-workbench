"""planted faults, one at a time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m3g_17.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant names the AC-.x of it breaks, each
one a decision that would fail open: access before the body, decided_by from the caller, the
in-place update, the ledger as the only write with an item's review derived from the current
decisions, unknown versions and patterns 404, stored rows off the contract, and upstream
containment.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

V = "backend/services/genie_one_eval_review.py"
S = "backend/services/genie_one_eval_scopes.py"
I = "packages/genie-one-eval/src/genie_one_eval/inventory.py" # j ( the engine's one builder
R = "backend/routers/genie_one_eval.py"
A = "backend/services/genie_one_eval_access.py"  # the gate and its route class (chat-lead-g)
M = "backend/models.py"
TV = "backend/tests/test_wi_m3g_17_review.py"
TF = "backend/tests/test_wi_m3g_17_review_fields.py"
TI = "backend/tests/test_wi_ux2_11_review_inventory.py"
T1 = "backend/tests/test_wi_m3g_01_route_stubs.py"
T19 = "backend/tests/test_wi_m3g_19_reads.py"
CONTROL = (TV, TF, TI, T1, T19, "backend/tests/test_wi_m3_20_route_stubs_and_models.py",
           "backend/tests/test_wi_m3_21_personas_transport.py")

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # AC-17.2: access first, before the decision's body is read, and contained.
    ("AC-17.2: the route class doesn't check access (the decision body is read first)", A,
     "                await run_in_threadpool(require_eval_access, request)\n",
     "",
     (f"{T1}::test_wi_m3g_01_access_comes_before_the_body_is_read",)),
    ("AC-17.2: the decision route left out of the contained paths", R,
     '    f"{_PREFIX}/scopes/{{scope_id}}/patterns/{{pattern_id}}/decision",\n',
     "",
     (f"{T19}::test_wi_m3g_19_every_filled_route_and_entry_point_is_contained",)),
    ("Containment: list_patterns runs outside the SDK and transport containment", V,
     "@scopes._contained\ndef list_patterns(",
     "def list_patterns(",
     (f"{TV}::test_wi_m3g_17_both_entry_points_are_contained",)),
    # AC-17.2: decided_by is the caller, never the body or a default.
    ("AC-17.2: decided_by isn't the forwarded caller", R,
     "scope_id, pattern_id, body, decided_by,",
     'scope_id, pattern_id, body, request.headers.get("X-Decided-By", "unknown"),',
     (f"{TV}::test_wi_m3g_17_a_decision_is_stored_as_the_calling_user",)),
    ("AC-17.2 (api 1.30): a caller who can't be named decides as \"unknown\"", R,
     "    if decided_by is None:\n",
     "    if False:\n",
     (f"{TV}::test_wi_m3g_17_a_caller_who_cant_be_named_decides_nothing",)),
    ("AC-17.2 (api 1.30): the caller helper falls back to \"unknown\"", R,
     '        or os.environ.get("DEV_USER_EMAIL")\n        or None\n',
     '        or os.environ.get("DEV_USER_EMAIL")\n        or "unknown"\n',
     (f"{TV}::test_wi_m3g_17_a_caller_who_cant_be_named_decides_nothing",)),
    ("AC-17.2: a read-back with another decider accepted", V,
     "            scope_id, pattern_id, body.decision, body.reason, caller,",
     "            scope_id, pattern_id, body.decision, body.reason, stored.decided_by,",
     (f"{TV}::test_wi_m3g_17_a_read_back_that_isnt_the_row_written_is_a_version_conflict",)),
    ("AC-17.2: a read-back with two rows accepted", V,
     "    if len(back) != 1:\n",
     "    if not back:\n",
     (f"{TV}::test_wi_m3g_17_a_read_back_that_isnt_the_row_written_is_a_version_conflict",)),
    # AC-17.2: one row per (scope_id, pattern_id), updated in place.
    ("AC-17.2: a re-decision keeps the old reason (the MERGE doesn't update it)", V,
     '"WHEN MATCHED{protect} THEN UPDATE SET t.decision = s.decision, t.reason = s.reason, "',
     '"WHEN MATCHED{protect} THEN UPDATE SET t.decision = s.decision, "',
     (f"{TV}::test_wi_m3g_17_the_decision_is_one_merge_keyed_by_scope_and_pattern",)),
    # AC-17.2: the ledger is the only write; benchmark_items rows are never updated (uc 1.17).
    ("AC-17.2: a decision updates the pattern's stored items", V,
     "    _write_decision(settings, row)\n    back =",
     ("    _write_decision(settings, row)\n"
      "    store.execute(settings, f\"UPDATE {settings.table('benchmark_items')} SET review = 'reviewed' \"\n"
      "                  \"WHERE scope_id = :scope_id AND pattern_id = :pattern_id\",\n"
      "                  {\"scope_id\": scope_id, \"pattern_id\": pattern_id})\n"
      "    back ="),
     (f"{TV}::test_wi_m3g_17_no_decision_writes_benchmark_items",)),
    # AC-17.1, AC-17.3: an item's review is derived from the scope's current decisions.
    ("AC-17.1: the items route ignores the decisions", S,
     "    return review.with_review(settings, scope_id, [_item(r) for r in rows])",
     "    return [_item(r) for r in rows]",
     (f"{TV}::test_wi_m3g_17_approval_never_marks_unseen_or_excluded_members_reviewed",)),
    ("AC-17.3: any decision, a rejection included, reads as reviewed", V,
     "if entry and entry.covers(member) else",
     "if entry else",
     (f"{TV}::test_wi_m3g_17_approve_then_reject_reads_auto_qualified",)),
    ("AC-17.3: the stored review column read where no approval holds", V,
     '"reviewed" if entry and entry.covers(member) else "auto_qualified"',
     '"reviewed" if entry and entry.covers(member) else item.review',
     (f"{TV}::test_wi_m3g_17_the_stored_review_column_isnt_read",)),
    ("Fail closed: an unreadable or malformed decisions read reads as no decisions", V,
     "    decisions = _decisions(settings, scope_id)\n",
     ("    try:\n"
      "        decisions = _decisions(settings, scope_id)\n"
      "    except Exception:\n"
      "        decisions = {}\n"),
     (f"{TV}::test_wi_m3g_17_malformed_decisions_fail_the_items_read",)),
    # AC-17.2: a pattern no item of the scope holds is 404 and writes nothing.
    ("AC-17.2: an unknown pattern decided", V,
     "    if not _pattern_exists(settings, scope_id, pattern_id):\n",
     "    if False:\n",
     (f"{TV}::test_wi_m3g_17_an_unknown_pattern_or_scope_is_404_and_writes_nothing",)),
    ("AC-17.2: a pattern of another scope counts as this scope's", V,
     '"WHERE scope_id = :scope_id AND pattern_id = :pattern_id",\n        {"scope_id": scope_id, "pattern_id": pattern_id},\n    )\n    return bool(rows)',
     '"WHERE pattern_id = :pattern_id",\n        {"scope_id": scope_id, "pattern_id": pattern_id},\n    )\n    return bool(rows)',
     (f"{TV}::test_wi_m3g_17_an_unknown_pattern_or_scope_is_404_and_writes_nothing",)),
    # AC-17.1: the cards.
    ("AC-17.1: an unknown benchmark version answers an empty list", V,
     "    if not rows:\n        raise ScopeNotFound(scope_id)\n    if int(rows[0][\"total_invalid\"]",
     "    if not rows:\n        return (benchmark_version or 0, {})\n    if int(rows[0][\"total_invalid\"]",
     (f"{TV}::test_wi_m3g_17_an_unknown_version_or_scope_is_404",)),
    ("AC-17.1: the latest version is one with no dataset", V,
     '        dataset = "" if newest else f" AND {scopes._runnable_where()}"',
     '        dataset = ""',
     (f"{TV}::test_wi_m3g_17_an_absent_version_is_the_newest_with_a_dataset",)),
    ("AC-17.1: excluded and retired items get cards", V,
     '        f"CASE WHEN {scopes._runnable_where()} THEN 1 ELSE 0 END AS is_run, "',
     '        "1 AS is_run, "',
     (f"{TV}::test_wi_m3g_17_one_card_per_pattern_of_the_versions_runnable_items",)),
    ("AC-17.1: excluded and retired items are counted", V,
     "item_count=len(items),",
     "item_count=len(items) + 1,",
     (f"{TV}::test_wi_m3g_17_one_card_per_pattern_of_the_versions_runnable_items",)),
    ("AC-17.1: a held-out item is the representative", V,
     "example = review_rule.representative(visible or members)",
     "example = members[0]",
     (f"{TV}::test_wi_m3g_17_the_representative_is_the_lowest_item_id_outside_the_holdout",)),
    ("AC-17.1: the key preview isn't cut to five rows", V,
     "KEY_PREVIEW_ROWS = 5\n",
     "KEY_PREVIEW_ROWS = 200\n",
     (f"{TV}::test_wi_m3g_17_the_key_preview_is_the_first_five_rows_and_null_without_a_key",)),
    # Fail closed: stored rows off the contract are 502, never a quieter answer.
    ("Fail closed: an item state off the contract reads as not runnable", V,
     "f\"CASE WHEN get_json_object(qualification_json, '$.state') IN ({_STATES_SQL}) \"",
     "f\"CASE WHEN get_json_object(qualification_json, '$.state') IS NOT NULL \"",
     (f"{TV}::test_wi_m3g_17_a_stored_row_off_the_contract_is_502_without_its_text",)),
    ("Fail closed: two decisions for one pattern, the last one shown", V,
     '        if decision.pattern_id in out:\n            raise StoredRowInvalid("benchmark_decisions: two rows for one pattern")\n',
     "",
     (f"{TV}::test_wi_m3g_17_a_stored_row_off_the_contract_is_502_without_its_text",)),
    ("Fail closed: a row of another scope shown", V,
     '        if item.scope_id != scope_id or item.benchmark_version != version:\n',
     "        if False:\n",
     (f"{TV}::test_wi_m3g_17_a_row_of_another_scope_is_502",)),
# Batch 4 review P2-1: the models tie an ambiguity test to its kind and a state to its reasons.
    ("Fail closed: a keyed ambiguity test read as runnable", M,
     '        if self.qualification.state == "ambiguity_test" and (\n',
     "        if False and (\n",
     (f"{TV}::test_wi_m3g_17_a_stored_row_off_the_contract_is_502_without_its_text",)),
    ("Fail closed: an ambiguity test with another check's reason read", M,
     '        if self.state == "ambiguity_test" and (\n',
     "        if False and (\n",
     (f"{TV}::test_wi_m3g_17_a_stored_row_off_the_contract_is_502_without_its_text",)),
    ("Fail closed: an excluded item with no reason read", M,
     '        if bool(self.reasons) == (self.state == "qualified"):\n            raise ValueError("reasons is empty exactly when qualified")\n',
     "",
     (f"{T19}::test_wi_m3g_19_a_stored_item_whose_reasons_dont_fit_its_state_is_502",)),
    # api 1.56: the card's expected inventory, from the representative item.
    ("AC-11.36: the card's inventory loses its behaviour line (the representative's is read whole)", V,
     "expected_inventory=[] if hidden else inventory.expected_inventory(item),",
     "expected_inventory=[] if hidden else inventory.expected_inventory(item)[:-1],",
     (f"{TI}::test_wi_ux2_11_36_the_inventory_is_the_representatives_not_the_first_items",)),
    ("AC-11.36: no fact line from the key", I,
     '    if key is not None:\n        lines.append(line("fact"',
     '    if False:\n        lines.append(line("fact"',
     (f"{TI}::test_wi_ux2_11_36_the_card_carries_the_representatives_inventory_in_contract_order",)),
    ("AC-11.36: the fact's row count is the preview's five rows, not the key's", I,
     'columns=[column.name for column in key.columns], row_count=key.row_count))',
     'columns=[column.name for column in key.columns], row_count=len(key.rows_sample[:5])))',
     (f"{TI}::test_wi_ux2_11_36_the_fact_line_has_the_keys_full_row_count_and_the_preview_is_five_rows",)),
    ("AC-11.36: reads from the asset refs, not the accepted sources", I,
     'for source in route.accepted_sources]',
     'for source in route.asset_refs]',
     (f"{TI}::test_wi_ux2_11_36_reads_are_the_accepted_sources_one_line_each",)),
    ("AC-11.36: a query line on an agent route", I,
     '        if route.kind != "agent":\n',
     "        if True:\n",
     (f"{TI}::test_wi_ux2_11_36_an_agent_route_has_an_agent_line_and_no_query_line",)),
    ("AC-11.36: no agent line for an agent route", I,
     '        elif route.agent is not None:\n',
     "        elif False:\n",
     (f"{TI}::test_wi_ux2_11_36_an_agent_route_has_an_agent_line_and_no_query_line",)),
    ("AC-11.36: the query line drops its measure", I,
     "            lines.append(line(\"query\", sql=route.sql, measure=route.measure,",
     "            lines.append(line(\"query\", sql=route.sql, measure=None,",
     (f"{TI}::test_wi_ux2_11_36_the_card_carries_the_representatives_inventory_in_contract_order",)),
    ("AC-11.36: the behaviour line is first, not last", I,
     '    lines.append(line("behaviour", behaviour=item.expect))\n    return lines',
     '    lines.insert(0, line("behaviour", behaviour=item.expect))\n    return lines',
     (f"{TI}::test_wi_ux2_11_36_the_card_carries_the_representatives_inventory_in_contract_order",)),
    ("AC-11.36: the behaviour line is the answer, not the item's expect", I,
     '    lines.append(line("behaviour", behaviour=item.expect))',
     '    lines.append(line("behaviour", behaviour="answer"))',
     (f"{TI}::test_wi_ux2_11_36_the_behaviour_line_is_the_items_expect",)),
    # api 1.63: the section, the approval reasons, the domains, the cross-asset flag and the set aside.
    # 1.63: "an Inferred card isn't sent for approval" moved with the rule to review_rule.py, so it is planted
    # in packages/genie-one-eval/tests/unit/plants_lane_k_approval.py, against the same test.
    ("1.63: the set aside leaves out a held-out item", V,
     "AND get_json_object(qualification_json, '$.state') = 'excluded' AND retired_reason IS NULL \"",
     "AND get_json_object(qualification_json, '$.state') = 'excluded' AND retired_reason IS NULL AND holdout = FALSE \"",
     (f"{TF}::test_wi_m3g_17_1_63_set_aside_lists_every_excluded_item_held_out_included_retired_out",)),
    ("1.63: the domains aren't sorted", V,
     "    return sorted(found)\n",
     "    return sorted(found, reverse=True)\n",
     (f"{TF}::test_wi_m3g_17_1_63_domains_and_cross_asset_come_from_the_scope_versions_resolution",)),
    ("1.63: a genie agent counts as a second asset", V,
     "    return sum(1 for ref in refs if ref.kind in DATA_KINDS) > 1\n",  # api 1.66: the one rule
     "    return len(refs) > 1\n",
     (f"{TF}::test_wi_m3g_17_1_63_cross_asset_counts_data_assets_only",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
