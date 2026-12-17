"""ADR-055, the metric view lint (generate/mv_lint.py): planted faults, run by path (see plantkit). One plant per
rule the lint names, each caught by the conformance corpus the warehouse answered (tests/test_mv_lint.py), and one
for the case-insensitive compare Databricks resolves names by."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

L = "src/genie_one_eval/generate/mv_lint.py"
T = "-k test_mv_lint_"

PLANTS = [
    Plant("a bare measure passes", L,
          '            return {"measure_reaggregated" if self.call_of(i) in AGGREGATES else "measure_unwrapped"}\n',
          '            return {"measure_reaggregated"} if self.call_of(i) in AGGREGATES else set()\n', T),
    Plant("a measure re-aggregated over its wrapper passes", L,
          '            out.add("measure_reaggregated")  # SUM(MEASURE(m)) OVER () is a window over the grouped rows: allowed\n',
          "            pass\n", T),
    Plant("a measure in WHERE passes", L,
          '        if clause == "where":\n            return {"measure_in_where"}\n', "", T),
    Plant("a measure in GROUP BY passes", L,
          '        if clause == "group":\n            return {"measure_in_group_by"}\n', "", T),
    Plant("MEASURE() as a window passes", L,
          '            out.add("measure_as_window")\n', "            pass\n", T),
    Plant("SELECT * passes", L,
          '                out.add("select_star")\n', "                pass\n", T),
    Plant("a join at query time passes", L,
          '            out.add("join_at_query_time")\n', "            pass\n", T),
    Plant("a dimension selected with a measure and no GROUP BY passes", L,
          '            out.add("dimension_ungrouped")\n', "            pass\n", T),
    Plant("names compared by case, as Databricks never does", L,
          "        self.measures = {m.casefold() for m in measures}\n", "        self.measures = set(measures)\n", T),
    Plant("a select alias named like a measure read back as the measure", L,
          "            if bare is not None and bare in aliases and clause in _ALIAS_READS and self.call_of(i) not in AGGREGATES:\n",
          "            if False:\n", T),
    # Review r1: each measured shape the first lint got wrong.
    Plant("a select alias inside an aggregate read back as the alias", L,
          " and clause in _ALIAS_READS and self.call_of(i) not in AGGREGATES:\n", " and clause in _ALIAS_READS:\n", T),
    Plant("a window over a wrapped measure read as a re-aggregation", L,
          " in AGGREGATES and not self.windowed(outer[0]):\n", " in AGGREGATES:\n", T),
    Plant("an alias written without AS read as a column", L,
          "        implicit = {i for i in own if self.implicit_alias(i, d, clauses[i])}\n", "        implicit = set()\n",
          T),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
