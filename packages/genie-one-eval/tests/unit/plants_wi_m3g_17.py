"""Planted faults in ``rejected_patterns``, run by path (see plantkit). Each breaks one fail-closed
rule of the decision-ledger read (.harness/sprints/009/app-backend/requirements-f093.md R-03), AC-WI-M3G-17.3's
reading or its retirement of carried items (benchmark 1.10), and the named test must fail on its own assertion."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

S = "src/genie_one_eval/generate/store.py"
E = "src/genie_one_eval/jobs/generate_entry.py"
C = "src/genie_one_eval/generate/ported/concepts.py"
T = "tests/unit/test_wi_m3g_17_rejected_patterns.py::"
G = "tests/unit/test_wi_m3g_17_generation.py::"

PLANTS = [
    # AC-17.3: only rejections, only this scope's.
    Plant("an approve or edit counted as a rejection", S,
          'if d == "reject")',
          'if d != "edit")', T + "test_wi_m3g_17_rejected_patterns_are_the_scopes_reject_decisions_only"),
    Plant("a row of another scope accepted", S,
          '        if set(row) != set(types) or row["scope_id"] != scope_id:',
          "        if set(row) != set(types):", T + "test_wi_m3g_17_reads_fail_closed"),
    # R-03: a failed or partial read is never "no rejections".
    Plant("a failed read, a missing table included, reads as no rejections", S,
          '        raise store_refusal("benchmark_decisions: read failed", "decisions_unreadable") from None',
          "        return frozenset()", T + "test_wi_m3g_17_a_missing_table_refuses_as_every_store_read_does"),
    Plant("a truncated read accepted", S, "    if read.incomplete is not None:\n", "    if False:\n",
          T + "test_wi_m3g_17_reads_fail_closed"),
    Plant("the upstream message in the refusal", S,
          "    except Exception:  # noqa: BLE001 -- the executor's, the SDK's, the transport's: never the text\n"
          '        raise store_refusal("benchmark_decisions: read failed", "decisions_unreadable") from None',
          "    except Exception as exc:  # noqa: BLE001\n"
          '        raise store_refusal(f"benchmark_decisions: read failed: {exc}", "decisions_unreadable") from None',
          T + "test_wi_m3g_17_reads_fail_closed"),
    # R-03: a row off the contract refuses the whole read.
    Plant("a row with a column missing accepted", S,
          '        if set(row) != set(types) or row["scope_id"] != scope_id:',
          '        if row.get("scope_id") != scope_id:', T + "test_wi_m3g_17_reads_fail_closed"),
    Plant("a decision off the contract accepted", S, ' or row["decision"] not in DECISIONS', "",
          T + "test_wi_m3g_17_reads_fail_closed"),
    Plant("a pattern_id off the contract accepted", S, "not _PATTERN_ID.fullmatch(pattern_id)", "not pattern_id",
          T + "test_wi_m3g_17_reads_fail_closed"),
    Plant("two rows for one pattern accepted", S, "        if pattern_id in seen:\n", "        if False:\n",
          T + "test_wi_m3g_17_reads_fail_closed"),
    Plant("the SDK's diagnostics not withheld before the read", S,
          "    diagnostics.install()\n    sql = f\"SELECT * FROM {store.full(BENCHMARK_DECISIONS)}",
          "    sql = f\"SELECT * FROM {store.full(BENCHMARK_DECISIONS)}",
          T + "test_wi_m3g_17_the_sdk_diagnostics_are_withheld_before_the_read"),
    # AC-17.3 at generation (benchmark 1.10): the next version retires a rejected pattern's carried items.
    Plant("a carried item of a rejected pattern stays runnable", S,
          '"rejected" if concepts.is_rejected(p.pattern_id, rejected) else None)', "None)",
          G + "test_wi_m3g_17_a_carried_item_of_a_rejected_pattern_retires_rejected"),
    Plant("a run reason loses to rejected", S,
          'retire.get(\n        p.item_id, "rejected" if concepts.is_rejected(p.pattern_id, rejected) else None)',
          '"rejected" if concepts.is_rejected(p.pattern_id, rejected) else retire.get(\n        p.item_id)',
          G + "test_wi_m3g_17_a_reason_the_run_gives_wins_and_retirement_frees_the_target"),
    # benchmark 1.21: decisions match by pattern key, whichever form recorded them.
    Plant("a carried item matched by its pattern_id alone", S,
          '"rejected" if concepts.is_rejected(p.pattern_id, rejected) else None)',
          '"rejected" if p.pattern_id in rejected else None)',
          G + "test_wi_m3g_17_a_carried_item_retires_rejected_under_either_form"),
    Plant("a cell's prediction matched by its pattern_id alone", E,
          "            if concepts.is_rejected(predicted_pattern_id(cell, certification), rejected):",
          "            if predicted_pattern_id(cell, certification) in rejected:",
          G + "test_wi_m3g_17_a_rejection_in_the_other_form_still_keeps_a_cell_from_being_routed"),
    Plant("a built route matched by its pattern_id alone", E,
          "                elif concepts.is_rejected(actual, rejected):",
          "                elif actual in rejected:",
          G + "test_wi_m3g_17_a_route_built_in_the_other_form_still_meets_its_rejection"),
    Plant("the key keeps mv_", C, '    return f"{first[3:]}{dot}{rest}" if first.startswith("mv_") and len(first) > 3 else pid',
          "    return pid", G + "test_wi_m3g_17_mr_ben_1_21_a_cells_pattern_key_never_moves_with_its_views_certification"),
    Plant("the key drops mv_ anywhere", C, '    first, dot, rest = pid.partition(".")\n',
          '    return pid.replace("mv_", "")\n', G + "test_wi_m3g_17_benchmark_1_21_a_pattern_key_drops_a_leading_mv_only"),
    Plant("the key drops a bare mv_ to nothing", C, ' and len(first) > 3 else pid', " else pid",
          G + "test_wi_m3g_17_benchmark_1_21_a_pattern_key_drops_a_leading_mv_only"),
    Plant("rejections compared as recorded, not by key", C,
          "    return key is not None and key in {pattern_key(r) for r in rejected}",
          "    return key is not None and key in rejected",
          G + "test_wi_m3g_17_mr_ben_1_21_a_cells_pattern_key_never_moves_with_its_views_certification"),
    Plant("unread decisions built as no rejections", S,
          '        raise StoreError("rejected: the scope\'s decisions weren\'t read")', "        rejected = ()",
          G + "test_wi_m3g_17_unread_decisions_are_never_no_rejections"),
    Plant("the store step stores with no rejected read", E,
          '        raise ValueError("store: the rejected patterns weren\'t read at route")', "        run.rejected = frozenset()",
          G + "test_wi_m3g_17_the_store_step_refuses_a_run_that_never_read_the_decisions",
          expect=r"Failed: DID NOT RAISE .*ValueError"),
    Plant("route's read not kept for the store step", E,
          "rejected = run.rejected = generate_store.rejected_patterns(", "rejected = generate_store.rejected_patterns(",
          G + "test_wi_m3g_17_the_next_generate_retires_a_rejected_patterns_items_and_routes_none"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
