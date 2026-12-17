"""benchmark 1.35 key_facts: planted faults in a generated item's expected facts at grade (scorers/facts.py
with_key_facts, and its one call in pipeline.py's grade), run by path (see plantkit). Each breaks one rule and the
named test must fail on its own assertion.

    .venv/bin/python packages/genie-one-eval/tests/unit/plants_wi_m3g_35.py [--scratch DIR]
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

F = "src/genie_one_eval/scorers/facts.py"
B = "src/genie_one_eval/pipeline.py"
KF = "tests/unit/test_wi_m3g_35_key_facts.py::"
LIMIT = "1 <= len(reference.rows) <= KEY_FACTS_MAX_ROWS"
STRENGTH = "    if (question.key_strength in CALIBRATION_STRENGTHS and reference is not None and reference.error is None\n"

PLANTS = [
    # key_facts.max_rows: a key of 1 to 3 rows gives facts, a larger one none
    Plant("the row limit off by one, over", F, LIMIT, "1 <= len(reference.rows) <= KEY_FACTS_MAX_ROWS + 1",
          KF + "test_wi_m3g_35_a_four_row_key_gives_no_facts"),
    Plant("the row limit off by one, under", F, LIMIT, "1 <= len(reference.rows) < KEY_FACTS_MAX_ROWS",
          KF + "test_wi_m3g_35_a_three_row_key_gives_one_fact_per_row_in_the_keys_row_order"),
    # only calibration_strengths: an Inferred or routing item has no facts
    Plant("Inferred items given facts", F, STRENGTH, "    if (reference is not None and reference.error is None\n",
          KF + "test_wi_m3g_35_an_inferred_item_gets_no_facts_and_never_keeps_any_of_its_own"),
    Plant("an Inferred item keeps facts of its own", F,
          "    facts: list[str] = []\n", "    facts: list[str] = list(question.expected_facts)\n",
          KF + "test_wi_m3g_35_an_inferred_item_gets_no_facts_and_never_keeps_any_of_its_own"),
    # a curated question keeps its own expected_facts
    Plant("a curated question's facts replaced", F,
          "    if question.key_strength is None:\n        return question\n", "",
          KF + "test_wi_m3g_35_a_curated_question_keeps_its_own_facts_untouched"),
    # no facts from an errored or unreadable key
    Plant("an errored reference's rows read as a key", F, " and reference.error is None\n", "\n",
          KF + "test_wi_m3g_35_an_errored_missing_or_empty_key_gives_no_facts"),
    Plant("a fact never read back (a quote inside a text value written anyway)", F,
          "        raise _Unreadable(fact)\n", "        pass\n", KF + "test_wi_m3g_35_an_unreadable_key_gives_no_facts"),
    Plant("a row that names no value written as an empty fact", F,
          '        raise _Unreadable("a row that names no value")\n', "        pass\n",
          KF + "test_wi_m3g_35_an_unreadable_key_gives_no_facts"),
    Plant("a number in exponent form written as the warehouse wrote it", F,
          '    if "e" in text.lower():\n        text = format(value, "f")\n', "",
          KF + "test_wi_m3g_35_the_facts_round_trip_through_facts_matchs_value_extraction"),
    # at grade, stored nowhere
    Plant("grade never gives the key's facts", B, "        q = with_key_facts(q, reference)\n", "",
          KF + "test_wi_m3g_35_grade_gives_a_certified_or_defined_item_its_keys_facts_and_stores_them_nowhere"),
    Plant("facts written into expectations_json", B, "        q = with_key_facts(q, reference)\n",
          "        q = with_key_facts(q, reference)\n        s.store.upsert_questions(run_id, \"target\", [q])\n",
          KF + "test_wi_m3g_35_grade_gives_a_certified_or_defined_item_its_keys_facts_and_stores_them_nowhere"),
    Plant("facts sent to MLflow as evaluate's expectations", B,
          "[as_stored[q.id] for q, _ in graded]", "[q for q, _ in graded]",
          KF + "test_wi_m3g_35_grade_gives_a_certified_or_defined_item_its_keys_facts_and_stores_them_nowhere"),
]

if __name__ == "__main__":
    raise SystemExit(run(PLANTS, sys.argv[1:]))
