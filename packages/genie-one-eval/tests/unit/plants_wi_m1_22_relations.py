"""C01's row-match relations (core harness MR-JDG-01, MR-JDG-02): planted faults, run by path (see plantkit).

Each plant makes the row check depend on what MR-JDG-01 or MR-JDG-02 says it never depends on: the
columns' names, or the order of an answer's rows when the question isn't order sensitive."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

T = "tests/unit/test_wi_m1_22_row_projection.py::"
X = "src/genie_one_eval/scorers/exact.py"

PLANTS = [
    Plant("a projection's candidate columns tried in the order of their names (MR-JDG-01)", X,
          "        ks = [k for k in range(len(result.columns)) if same(answer_col(k, j), column)]\n",
          "        ks = sorted((k for k in range(len(result.columns)) if same(answer_col(k, j), column)),\n"
          "                    key=lambda k: result.columns[k].name)\n",
          T + "test_wi_m1_22_renaming_columns_alike_in_answer_and_reference_changes_no_row_match"),
    Plant("a projection's rows compared as a list though order doesn't matter (MR-JDG-02)", X,
          "    same = (lambda a, b: a == b) if order_sensitive else (lambda a, b: Counter(a) == Counter(b))\n",
          "    same = lambda a, b: a == b  # noqa: E731\n",
          T + "test_wi_m1_22_permuting_an_answers_rows_changes_no_row_match"),
    Plant("the exact rule's rows compared as a list though order doesn't matter (MR-JDG-02)", X,
          "    equal = got == want if order_sensitive else Counter(got) == Counter(want)\n",
          "    equal = got == want\n",
          T + "test_wi_m1_22_permuting_an_answers_rows_changes_no_row_match"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
