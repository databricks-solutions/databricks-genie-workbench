"""F-156, the Scope check's decisions D4 (scope 1.32): the backend's planted faults. Each must fail a named
test on an assertion. Run by path, from the worktree (see plantkit):

    env -u G1E_JOB_ID uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/plants_wi_ux2_25.py --scratch DIR

The frontend's planted faults are in frontend_plants_wi_ux2_25.py (vitest, the same verdicts)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_ux2_25_scope_check_d4.py::"
SC = "src/genie_one_eval/generate/scope_check.py"
ASSERT = r"AssertionError|^E\s+assert\b"

PLANTS = [
    Plant("the after-share from a second formula (questions counted, not targets)", SC,
          '    return forecast_share([raised(c) for c in cells])["value"]',
          '    return forecast_share(cells)["value"] + sum(1 for c in cells if c["asset_ref"] in refs'
          ' and c["route_type"] in BUILT_ROUTE_TYPES) / len(cells)',
          T + "test_wi_ux2_25_d4_1_the_define_measures_after_share_is_the_forecast_share_of_the_raised_plan",
          expect=ASSERT),
    Plant("a dry-run reaches again (widen_scope carries a questions figure)", SC,
          'widen = [_action("widen_scope", "question_set_author")]',
          'widen = [_action("widen_scope", "question_set_author", questions=MIN_QUESTIONS)]',
          T + "test_wi_ux2_25_d4_2_adding_assets_carries_the_shortfall_source_only_never_a_dry_run",
          expect=ASSERT),
    Plant("cells counted by target, not one question per cell", SC,
          'not_built = len(planned) - len(built)',
          'not_built = sum(c["target_count"] for c in planned if c["route_type"] not in (*BUILT_ROUTE_TYPES, HANDOFF_ROUTE_TYPE))',
          T + "test_wi_ux2_25_d4_4_one_cell_with_a_target_of_three_is_one_question_not_asked_yet",
          expect=ASSERT),
    Plant("the Inferred count not counted (inferred questions read as 0)", SC,
          'inferred_questions = sum(1 for level in levels if level == "inferred")',
          "inferred_questions = 0",
          T + "test_wi_ux2_25_d4_3_the_inferred_count_is_the_exact_number_of_questions_forecast_inferred",
          expect=ASSERT),
]

if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--scratch", default=None)
    args, rest = ap.parse_known_args()
    argv = (["--scratch", args.scratch] if args.scratch else []) + rest
    raise SystemExit(run(PLANTS, argv))
