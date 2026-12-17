"""The answer's tables and the loose cell match behind the hand-off content claim (ADR-011 amendment
2026-11-10). Loose on presentation, strict on content. D-LINKRE: no cell text makes it slow. Synthetic
data only."""

import ast
import json
import math
import os
import random
import re._constants as sre_constants
import re._parser as sre_parser
import string
import subprocess
import sys
from pathlib import Path

import pytest

from genie_one_eval.contracts.observation import query_result_from_mcp
from genie_one_eval.tracing import answer_tables as answer_tables_module
from genie_one_eval.tracing.answer_tables import answer_shows, answer_tables, cell_matches, might_show, shows

COLUMNS = [{"name": "region", "type_text": "STRING"}, {"name": "net_revenue", "type_text": "DECIMAL(18,2)"},
           {"name": "orders", "type_text": "BIGINT"}]
RESULT = query_result_from_mcp({"item_id": "handoff-1", "columns": COLUMNS,
                                "rows": [["west", "2000000.00", "120"], ["east", "1900000.00", "98"], ["north", "5.00", "1"]]})


def _table(*rows, header="| Region | Net revenue | Orders |"):
    return "\n".join([header, "|---|---|---|", *rows])


def test_wi_m2_02_tables_are_read_from_the_answer_text():
    text = "Revenue by region:\n\n" + _table("| West | 2.0M | 120 |") + "\n\nAnd a second:\n\n| a | b |\n|:-:|--:|\n| 1 | 2 |"
    tables = answer_tables(text)
    assert [t.headers for t in tables] == [("Region", "Net revenue", "Orders"), ("a", "b")]
    assert tables[0].rows == (("West", "2.0M", "120"),)


def test_wi_m2_02_a_ragged_table_or_a_comment_shows_nothing():
    assert answer_tables("| a | b |\n|---|---|\n| 1 |") == []
    assert answer_tables("<!-- | a | b |\n|---|---|\n| 1 | 2 | -->") == []
    assert answer_tables(None) == [] and answer_tables("no table | here") == []


def test_wi_m2_02_the_shown_rows_are_the_results_first_rows_in_order():
    assert answer_shows(_table("| West | $2.0M | 120 |", "| East | $1.9M | 98 |"), RESULT)
    assert not answer_shows(_table("| East | $1.9M | 98 |", "| West | $2.0M | 120 |"), RESULT)  # reordered
    assert not answer_shows(_table("| West | $2.0M | 120 |", "| North | 5 | 1 |"), RESULT)  # a row skipped


def test_wi_m2_02_a_column_may_be_left_out_or_moved_but_each_reads_its_own():
    assert answer_shows("| Orders | Region |\n|---|---|\n| 120 | West |\n| 98 | East |", RESULT)
    two_of_one = query_result_from_mcp({"item_id": "x", "columns": COLUMNS[:1], "rows": [["west"]]})
    assert not shows(answer_tables("| Region | Area |\n|---|---|\n| West | West |")[0], two_of_one)


def test_wi_m2_02_more_rows_than_the_result_or_a_different_value_shows_nothing():
    rows = ["| West | 2.0M | 120 |", "| East | 1.9M | 98 |", "| North | 5 | 1 |", "| South | 1 | 1 |"]
    assert not answer_shows(_table(*rows), RESULT)
    assert not answer_shows(_table("| West | $2.0M | 121 |"), RESULT)
    assert not answer_shows(_table("| West | $2.2M | 120 |"), RESULT)


def test_wi_m2_02_might_show_takes_the_rows_in_any_order_and_nothing_looser():
    # Only for ruling a conversation in: a re-sorted or skipped-row copy may still be that result.
    first = answer_tables(_table("| East | $1.9M | 98 |", "| West | $2.0M | 120 |"))[0]
    assert might_show(first, RESULT) and not shows(first, RESULT)
    assert might_show(answer_tables(_table("| North | 5 | 1 |", "| West | 2.0M | 120 |"))[0], RESULT)
    assert not might_show(answer_tables(_table("| West | $2.0M | 98 |", "| East | $1.9M | 120 |"))[0], RESULT)
    assert not might_show(answer_tables(_table("| West | $2.0M | 120 |", "| West | $2.0M | 120 |",
                                               "| East | $1.9M | 98 |", "| North | 5 | 1 |"))[0], RESULT)
    assert not might_show(answer_tables("| Region | Area |\n|---|---|\n| West | West |")[0],
                          query_result_from_mcp({"item_id": "x", "columns": COLUMNS[:1], "rows": [["west"]]}))


@pytest.mark.parametrize("shown, value", [
    ("West", "west"), ("**WEST**", "west"), ("[West](https://workspace.example.com/x)", "west"),
    ("  north   east ", "North East"), ("'west'", "west"),
    ("2,000,000", "2000000"), ("$2,000,000.00", "2000000.00"), ("2.0M", "2000000.00"), ("2 million", "2000000"),
    ("1.9M", "1940000"), ("1.94M", "1936000"), ("250K", "250000"), ("3.2B", "3.2E+9"), ("1bn", "1E+9"),
    ("-5", "-5"), ("\u22125", "-5"), ("$-5", "-5"),
    ("45%", "0.45"), ("45%", "45"), ("45.3%", "0.4532"),
    ("3.14", "3.14159"), ("3.1", "3.14159"), ("120", "120.4"), ("121", "121.9"),
    ("3.2", "3.15"),  # exactly half a unit off rounds either way
    ("", None), ("N/A", None), ("null", None), ("\u2014", None),
    ("Yes", "true"), ("no", "false"),
    ("2026-11-05", "2026-11-05T10:00:00Z"), ("2026-11", "2026-11-05"),
])
def test_wi_m2_02_a_cell_matches_loose_on_presentation(shown, value):
    assert cell_matches(shown, value)


@pytest.mark.parametrize("shown, value", [
    ("west", "east"), ("120", "121"), ("120", "121.6"), ("2.0M", "2200000"), ("3.1", "3.3"),
    ("45%", "0.47"), ("5", None), ("", "0"), ("yes", "false"), ("2026-11-05", "2026-11-06"),
    ("2026-1", "2026-11-05"), ("1,2,3", "123"), ("two", "2"),
    # Rounded within half a unit or cut toward zero by less than one, nothing looser.
    ("3.1", "3.2"), ("$2.0M", "1900000"), ("45%", "0.44"), ("45%", "44"), ("1K", "0"), ("1M", "0"),
    ("1%", "0"), ("121", "120.1"), ("-5", "5"), ("120", "-120.4"),
])
def test_wi_m2_02_a_cell_is_strict_on_content(shown, value):
    assert not cell_matches(shown, value)


@pytest.mark.parametrize("value", ["40938172655031e1277300591844", "1e-1277300591844", "-9E+999999999999"])
def test_wi_m2_02_a_value_past_the_arithmetics_range_matches_nothing(value):
    # Review r3 P1-A: an ID-shaped string must never raise out of the match.
    def matches(*args, f=cell_matches):
        try:
            return f(*args)
        except ArithmeticError as exc:  # decimal's errors included
            raise AssertionError(f"raised {type(exc).__name__}: {exc}") from None

    for shown in ("5", "5%", "2.0M", "-1.5K"):
        assert matches(shown, value) is False
    matches("0", value)  # a tiny value may round to 0; it only mustn't raise
    ids = [COLUMNS[0], {"name": "ref", "type_text": "STRING"}, COLUMNS[2]]  # an ID column, read as text
    result = query_result_from_mcp({"item_id": "x", "columns": ids, "rows": [["west", value, "120"]]})
    table = answer_tables(_table("| West | 2.0M | 120 |"))[0]
    assert not matches(table, result, f=shows) and not matches(table, result, f=might_show)


# --- D-LINKRE (G-ASK-07, PR-ASK-03): no cell text makes the grade slow ---------------------------

_TABLES_SOURCE = Path(answer_tables_module.__file__)
_REPEATS = (sre_constants.MAX_REPEAT, sre_constants.MIN_REPEAT, sre_constants.POSSESSIVE_REPEAT)


def _literal_patterns() -> list[str]:
    """Every pattern the module gives ``re`` as a literal: ``re.compile(r"...")``, ``re.sub(r"...", ...)``."""
    tree = ast.parse(_TABLES_SOURCE.read_text())
    return [node.args[0].value for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name) and node.func.value.id == "re"
            and node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str)]


def _children(op, av) -> list:
    if op in _REPEATS:
        return [av[2]]
    if op == sre_constants.SUBPATTERN:
        return [av[-1]]
    if op == sre_constants.BRANCH:
        return list(av[1])
    if op in (sre_constants.ASSERT, sre_constants.ASSERT_NOT):
        return [av[1]]
    if op == sre_constants.ATOMIC_GROUP:
        return [av]
    return []


def _unbounded(items) -> bool:
    return any((op in _REPEATS and av[1] == sre_constants.MAXREPEAT) or any(_unbounded(c) for c in _children(op, av))
               for op, av in items)


def _repeated_unbounded(items) -> list[str]:
    """Each repeat that can run more than once over a part holding an unbounded quantifier."""
    found = []
    for op, av in items:
        if op in _REPEATS and av[1] > 1 and _unbounded(av[2]):
            found.append(str(av[2]))
        for child in _children(op, av):
            found += _repeated_unbounded(child)
    return found


def test_wi_m2_02_no_pattern_repeats_a_group_that_holds_an_unbounded_quantifier():
    patterns = _literal_patterns()
    assert len(patterns) >= 5, patterns  # the reader found the module's patterns
    assert {p: found for p in patterns if (found := _repeated_unbounded(sre_parser.parse(p)))} == {}
    assert _repeated_unbounded(sre_parser.parse(r"(\|\s*-+)*"))  # the check sees the old separator's shape


def test_wi_m2_02_a_number_with_a_long_run_of_spaces_is_read_in_linear_time():
    """G-ASK-07 (CP1 review r1 P3-1): two space runs around an optional currency sign made the number
    pattern quadratic on its own; ``_text`` collapsing whitespace first was all that kept it fast."""
    import time

    # CPU time, not wall time: a loaded machine (parallel lanes, xdist) stalls the process without slowing the match,
    # so a wall-clock budget flakes while a quadratic pattern still spends its CPU and fails here.
    text = "-" + " " * 8000 + "x"
    started = time.process_time()
    assert answer_tables_module._NUMBER.match(text) is None
    assert time.process_time() - started < 0.25
    assert answer_tables_module._NUMBER.match("- $ 1,200").group("digits") == "1,200"
    assert answer_tables_module._NUMBER.match("$-5").group("sign2") == "-"


_CHILD = """
import json, sys, time
from genie_one_eval.contracts.observation import query_result_from_mcp
from genie_one_eval.tracing.answer_tables import answer_tables, cell_matches, might_show, shows
worst = 0.0
for cell in json.load(sys.stdin):
    result = query_result_from_mcp({"item_id": "x", "columns": [{"name": "a", "type_text": "STRING"}],
                                    "rows": [[cell]]})
    text = f"| a |\\n|---|\\n| {cell} |\\n\\n| a |\\n{cell}\\n| {cell} |\\n\\n{cell}"
    # The child's CPU time: contention for the core inflates wall time on a loaded machine, not the parse.
    start = time.process_time()
    for table in answer_tables(text):
        shows(table, result)
        might_show(table, result)
    cell_matches(cell, cell)
    worst = max(worst, time.process_time() - start)
print(worst)
"""


def _slowest_parse(cells: list[str]) -> float:
    """The slowest cell's parse in seconds, each as a table cell, a delimiter row, loose text and a result
    value. Timed in a child killed after 30 s, so a quadratic pattern fails here rather than hanging the run."""
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    try:
        child = subprocess.run([sys.executable, "-c", _CHILD], input=json.dumps(cells), capture_output=True,
                               text=True, timeout=30, env=env, check=False)
    except subprocess.TimeoutExpired:
        return math.inf
    assert child.returncode == 0, child.stderr[-2000:]  # nothing raises
    return float(child.stdout)


LONG = 200_000


@pytest.mark.parametrize("cell", [
    "[" * LONG,
    "[](" * (LONG // 3),
    "[a](" * (LONG // 4),
    "<!--" * (LONG // 4),
    "|" + " " * LONG,
    "|" + "-|" * (LONG // 2),
    "[" * (LONG // 2) + "](" * (LONG // 4),
], ids=["brackets", "bracket_pairs", "open_links", "open_comments", "blank_delimiter", "delimiter_cells",
        "brackets_then_pairs"])
def test_wi_m2_02_a_long_run_of_markup_parses_in_under_a_second(cell):
    assert _slowest_parse([cell]) < 1.0


def test_wi_m2_02_any_cell_of_markup_and_letters_parses_in_under_a_second_and_never_raises():
    rng = random.Random(20261111)
    alphabet = "[]()|-: " + string.ascii_letters
    cells = [""] + ["".join(rng.choice(alphabet) for _ in range(rng.choice((LONG, rng.randrange(1, LONG)))))
                    for _ in range(12)]
    assert _slowest_parse(cells) < 1.0
