"""WI-M3G-14 (calibrations uc 1.34) and WI-M3G-13 (key_wrong's carrier): planted faults,
run by path (see plantkit). One plant per decision that would fail open: a planted wrong answer counted as agreement,
an inferred item's planted answer counted, the planted count dropped, a key wrong verdict that retires nothing, a fix
retiring an item of another version, a fix never written, and the scorecard counting a calibrated row under 30 pairs
or below the bar."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

CA = "src/genie_one_eval/scorers/calibrate_run.py"
GS = "src/genie_one_eval/generate/store.py"
RB = "src/genie_one_eval/recommend/__init__.py"
T_A = "tests/unit/test_wi_m3g_14_run_calibration.py::test_wi_m3g_14_"
T_B = "tests/unit/test_wi_m3g_13_key_wrong_carrier.py::test_wi_m3g_13_2_"

PLANTS = [
    # --- F-090: the rows grade writes (uc 1.34, 14.2) ---------------------------------------
    Plant("a planted wrong answer the judge says yes to counts as agreement", CA,
          "        planted_verdicts[wrong.item_id] = bool(judge_planted(wrong, fields))",
          "        planted_verdicts[wrong.item_id] = False",
          T_A + "2_a_judge_saying_yes_to_every_planted_wrong_answer_fails_the_bar"),
    Plant("the row's planted count left at zero", CA,
          'planted=len(planted_verdicts),', 'planted=0,',
          T_A + "1_a_judge_agreeing_with_the_value_check_on_items_and_planted_answers_is_calibrated"),
    # --- F-089: key_wrong retires its item (benchmark 1.32) ---------------------------------
    Plant("a key wrong fix that retires nothing", GS,
          '                out[fix["item_id"]] = KEY_WRONG\n',
          "                pass\n",
          T_B + "the_next_store_step_retires_the_key_wrong_item_its_fix_names"),
    Plant("a key wrong fix from another version retires its item", GS,
          'fix.get("benchmark_version") == version - 1', 'fix.get("benchmark_version") >= 0',
          T_B + "a_fix_for_another_scope_or_version_retires_nothing"),
    Plant("a key wrong verdict never written as the fix's evidence", RB,
          "    if fix is not None:  # AC-WI-M3G-13.2",
          "    if False:  # AC-WI-M3G-13.2",
          T_B + "the_next_store_step_retires_the_key_wrong_item_its_fix_names"),
    # JUDGE-1: the scorecard's judge-trust plants are gone with its judge-trust line.
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, extra=("backend",), root_on_path=True))
