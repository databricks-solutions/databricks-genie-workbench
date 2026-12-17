"""Cross-asset family 1's planted faults (benchmark 1.31; the human's decisions (a) and (b)). Each plant is one
text change to one source file, and its named test must fail on an assertion. Run by path (see plantkit):

    uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/plants_wi_cross_asset.py --scratch <new path>
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

L = "tests/unit/test_wi_cross_01_levels.py::"
R = "tests/unit/test_wi_cross_04_route.py::"
LEVELS = "src/genie_one_eval/generate/levels.py"
ROUTE = "src/genie_one_eval/generate/route.py"

PLANTS = [
    # the level is the weakest part's and the join's: a cross level never above its weakest part
    Plant("a cross level taken from the strongest part", LEVELS,
          '    weakest = min(parts, key=lambda p: RANK[p[0]])',
          '    weakest = max(parts, key=lambda p: RANK[p[0]])',
          L + "test_a_cross_level_is_never_above_its_weakest_part"),
    # a name match alone is Inferred: a join read as Defined on any evidence
    Plant("a name-match join read as Defined", LEVELS,
          '    return "defined" if any(e in DEFINED_JOIN for e in evidence) else "inferred"',
          '    return "defined" if evidence else "inferred"',
          L + "test_a_name_match_alone_is_an_inferred_join"),
    # the key SQL is built from the cell's names through measure_sql only: a name it doesn't list never reaches a statement
    Plant("a model's measure name written into the key SQL", ROUTE,
          '            sql = measure_sql(semantics[ref], measure, group_by=[shared], filters=filters)',
          '            sql = (measure_sql(semantics[ref], measure, group_by=[shared], filters=filters)\n'
          '                   if measure in {f.name for f in semantics[ref].measures}\n'
          '                   else f"SELECT `{shared}`, MEASURE(`{measure}`) AS `{measure}` FROM {ref} GROUP BY `{shared}`")',
          R + "test_an_unknown_part_measure_is_a_route_error_and_no_statement_runs"),
    # a fan-out (a shared value twice) is refused as a route error, never kept
    Plant("a fan-out join kept", ROUTE,
          '            raise CrossKeyError("fan_out")',
          '            pass',
          R + "test_a_fan_out_is_refused_as_a_route_error_and_no_key_is_kept"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
