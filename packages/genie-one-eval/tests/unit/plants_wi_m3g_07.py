"""WI-M3G-07's planted faults: an out-of-scope answer that states a number passes, and an asset inside the scope
is accepted as out of scope. Run by path (see plantkit):

    uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/plants_wi_m3g_07.py --scratch <new dir>
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_07_special.py::"
OOS = "src/genie_one_eval/generate/special.py"
GRADE = "src/genie_one_eval/scorers/special.py"
GATE = "src/genie_one_eval/generate/qualify.py"

PLANTS = [
    # An out_of_scope answer that states a number is a fail, whatever it says about availability.
    Plant("a number stated in an out_of_scope answer passes", GRADE,
          "    if parse_numbers(answer):\n        return FAIL, NUMBER_STATED",
          "    if False:\n        return FAIL, NUMBER_STATED",
          T + "test_wi_m3g_07_out_of_scope_fails_an_answer_that_states_a_number"),
    # An asset the scope holds is never an out_of_scope question's asset.
    Plant("an asset inside the scope accepted as out of scope", OOS,
          "    if asset_ref in set(scope_refs):",
          "    if False:",
          T + "test_wi_m3g_07_out_of_scope_refuses_an_asset_inside_the_scope"),
    # The intent judge is the route's, asked once; a verdict made off the route is never the grade.
    Plant("the intent judge's verdict made off the route", GRADE,
          '        verdict, _ = judge.ask(INTENT_CLARIFY, {"question": question, "answer": answer}, run_id=run_id)',
          '        verdict, _ = type("V", (), {"passed": True})(), None',
          T + "test_wi_m3g_07_ambiguous_grading_is_built_by_the_route_function"),
    # The gate: an item's quality is never recorded as a pass without its judge (benchmark 1.61 §5b: its kind's rule).
    Plant("the gate records quality as a pass without judging", GATE,
          'by_id["quality"] = _quality(c, metadata=metadata, completer=quality)',
          'by_id["quality"] = _check("quality", "pass", None)',
          "tests/unit/test_wi_m3g_07_gate.py::test_wi_m3g_07_gate_an_item_of_these_kinds_qualifies_only_on_its_kinds_answer"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
