"""WI-M3G-08 W-02: the ported SQL shape rules behind `deterministic` (lanes/qualify/requirements.md
R-01 "shape"). The first cases are Auto-Optimize's own (tests/unit/test_benchmark_quality.py @
ae8c4367, lines 565 to 596); the rest pin what the port changed."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

import genie_one_eval
from genie_one_eval.generate.ported.benchmark_checks import (
    CLOCK_FUNCTION,
    FINDINGS,
    NO_SQL,
    NONDETERMINISTIC_FUNCTION,
    SAMPLING,
    UNORDERED_LIMIT,
    UNPARSEABLE,
    shape_findings,
)

MODULE = Path(genie_one_eval.__file__).resolve().parent / "generate" / "ported" / "benchmark_checks.py"


# --- the source's cases, ported with the module ---------------------------------------

@pytest.mark.parametrize("sql,finding", [
    ("SELECT id FROM orders LIMIT 10", UNORDERED_LIMIT),
    ("SELECT * FROM (SELECT id FROM orders LIMIT 10) limited", UNORDERED_LIMIT),
    ("SELECT id FROM orders ORDER BY RAND()", NONDETERMINISTIC_FUNCTION),
    ("SELECT * FROM orders TABLESAMPLE (10 PERCENT)", SAMPLING),
    ("SELECT * FROM orders WHERE order_date >= CURRENT_DATE() - INTERVAL 7 DAYS", CLOCK_FUNCTION),
])
def test_wi_m3g_08_checks_shape_the_sources_unstable_cases_are_found(sql, finding):
    assert finding in shape_findings(sql)


@pytest.mark.parametrize("sql,finding", [
    ("SELECT id FROM orders ORDER BY revenue DESC, id LIMIT 10", UNORDERED_LIMIT),
    ("SELECT sample FROM sample_orders", SAMPLING),
    ("SELECT `sample` FROM `sample`", SAMPLING),
    ("SELECT `limit` FROM account_limits", UNORDERED_LIMIT),
])
def test_wi_m3g_08_checks_shape_the_sources_stable_cases_are_not_found(sql, finding):
    assert finding not in shape_findings(sql)


# --- each rule, and its controls ---------------------------------------------------------------

@pytest.mark.parametrize("sql", [
    "SELECT region, MEASURE(net_revenue) AS r FROM main.demo.mv GROUP BY region",
    "WITH t AS (SELECT a FROM x ORDER BY a LIMIT 5) SELECT * FROM t",
    "SELECT a FROM x UNION ALL SELECT a FROM y ORDER BY a LIMIT 3",
    "SELECT a FROM (SELECT a FROM x ORDER BY a LIMIT 2) s ORDER BY a LIMIT 1",
    "SELECT rand_score, uuid_col, now_flag FROM t",  # names that start like a rule's word
    "SELECT `rand`, `now`, `current_date` FROM t",  # back-quoted and not called: columns
])
def test_wi_m3g_08_checks_shape_a_stable_route_has_no_finding(sql):  # every rule's control
    assert shape_findings(sql) == ()


@pytest.mark.parametrize("sql, finding", [  # qualify review r1 P1: Databricks calls `rand`() as rand()
    ("SELECT `rand`(1) AS r FROM t", NONDETERMINISTIC_FUNCTION),
    ("SELECT `UUID`() AS r FROM t", NONDETERMINISTIC_FUNCTION),
    ("SELECT `monotonically_increasing_id` () AS r FROM t", NONDETERMINISTIC_FUNCTION),
    ("SELECT a FROM t WHERE d >= `current_timestamp`()", CLOCK_FUNCTION),
    ("SELECT a FROM t WHERE d >= `Now`()", CLOCK_FUNCTION),
])
def test_wi_m3g_08_checks_shape_a_back_quoted_call_is_found(sql, finding):
    assert shape_findings(sql) == (finding,)


def test_wi_m3g_08_checks_shape_a_back_quoted_tablesample_is_no_sampling():
    """Batch 2 review P3-3: Databricks never reads a back-quoted name as the TABLESAMPLE clause. It is a call
    to a function off the stable list (G-BEN-03), so that, not sampling, is its finding."""
    assert shape_findings("SELECT `tablesample`(x) FROM t ORDER BY 1") == (NONDETERMINISTIC_FUNCTION,)
    assert shape_findings("SELECT a FROM t TABLESAMPLE (10 PERCENT)") == (SAMPLING,)


@pytest.mark.parametrize("sql", [
    "SELECT a FROM x ORDER BY a LIMIT 5 UNION ALL SELECT a FROM (SELECT a FROM y LIMIT 2) s",
    "WITH t AS (SELECT a FROM x LIMIT 5) SELECT * FROM t ORDER BY a",  # the ORDER BY is in another scope
    "SELECT a FROM x WHERE b IN (SELECT b FROM y ORDER BY b) LIMIT 4",  # the inner ORDER BY doesn't order this LIMIT
    "SELECT a FROM x ORDER BY a UNION ALL SELECT b FROM y LIMIT 3",  # an earlier SELECT's ORDER BY, same depth
])
def test_wi_m3g_08_checks_shape_a_limit_is_ordered_only_in_its_own_scope(sql):
    assert UNORDERED_LIMIT in shape_findings(sql)


@pytest.mark.parametrize("call", ["rand()", "RANDOM()", "randn(7)", "uuid()", "monotonically_increasing_id()",
                                  "RAND (3)"])
def test_wi_m3g_08_checks_shape_each_nondeterministic_call_is_found(call):
    assert shape_findings(f"SELECT {call} AS r FROM t") == (NONDETERMINISTIC_FUNCTION,)


@pytest.mark.parametrize("sql", ["SELECT * FROM t TABLESAMPLE(5 ROWS)", "SELECT * FROM t SAMPLE BERNOULLI (10)",
                                 "SELECT * FROM t sample system (1)"])
def test_wi_m3g_08_checks_shape_sampling_is_found(sql):
    assert shape_findings(sql) == (SAMPLING,)


@pytest.mark.parametrize("word", ["CURRENT_DATE", "current_timestamp()", "LOCALTIMESTAMP", "now()", "curdate()"])
def test_wi_m3g_08_checks_shape_a_clock_function_is_a_finding(word):
    assert shape_findings(f"SELECT a FROM t WHERE d >= {word}") == (CLOCK_FUNCTION,)


# --- what the port changed --------------------------------------------------------------------

@pytest.mark.parametrize("sql", [
    "SELECT a FROM t WHERE s = 'it''s LIMIT 5'",  # '' read as Databricks does: two literals, no word between
    "SELECT a FROM t WHERE s = 'a\\' rand() LIMIT 1'",  # a backslash-escaped quote inside one literal
    "SELECT a FROM t -- LIMIT 1 rand() now\n",
    "SELECT a FROM t /* outer /* nested LIMIT */ rand() */",
])
def test_wi_m3g_08_checks_shape_words_in_literals_and_comments_are_never_matched(sql):
    assert shape_findings(sql) == ()


@pytest.mark.parametrize("sql,finding", [
    (None, NO_SQL), ("", NO_SQL), ("   \n", NO_SQL), ("-- only a comment", NO_SQL),
    ("SELECT a FROM t WHERE s = 'open", UNPARSEABLE), ("SELECT a /* open", UNPARSEABLE), (7, NO_SQL),
])
def test_wi_m3g_08_checks_shape_an_unreadable_sql_is_a_finding_never_stable(sql, finding):
    assert shape_findings(sql) == (finding,)


def test_wi_m3g_08_checks_shape_findings_come_in_their_order():
    sql = "SELECT rand() FROM t TABLESAMPLE (1 PERCENT) WHERE d < now() LIMIT 3"
    assert shape_findings(sql) == (UNORDERED_LIMIT, NONDETERMINISTIC_FUNCTION, SAMPLING, CLOCK_FUNCTION)
    assert FINDINGS == (NO_SQL, UNPARSEABLE, UNORDERED_LIMIT, NONDETERMINISTIC_FUNCTION, SAMPLING, CLOCK_FUNCTION)


def test_wi_m3g_08_checks_shape_the_port_names_its_source_and_imports_no_auto_optimize():
    text = MODULE.read_text()
    assert "genie_space_optimizer/optimization/benchmark_quality.py` @ ae8c4367" in text
    assert "Rules\nported, matching rewritten" in text or "Rules ported, matching rewritten" in text
    tree = ast.parse(text)
    imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    imported |= {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    assert imported == {"__future__", "re", "itertools", "genie_one_eval.sqlcheck", "genie_one_eval.generate.scope"}


# --- G-BEN-03, MR-BEN-02 (review m3g-routes-qualify r1 P1-2): the stable set is an allow-list ---------

# Every call a route's writer or curated statement may make (route.py: scope._AGGREGATES | _SCALAR_FUNCTIONS),
# read here as a clock or random function when called with these arguments. Any other name on those lists is
# stable. A name added to the lists is a failure below until it's classified.
VOLATILE_CALLS = {
    "CURRENT_DATE": "", "CURRENT_TIMESTAMP": "", "NOW": "", "CURDATE": "", "LOCALTIMESTAMP": "",
    "UNIX_TIMESTAMP": "",  # with no argument it reads the clock; unix_timestamp(<expr>) is stable
    "ANY_VALUE": "a",  # documented non-deterministic: which row's value is the engine's choice
    "CURRENT_TIMEZONE": "",  # the session's setting, not the route's (slice 1 review A P3)
}
STABLE_ARGS = {"UNIX_TIMESTAMP": "d"}


def _route_calls():
    from genie_one_eval.generate.scope import _AGGREGATES, _SCALAR_FUNCTIONS

    return sorted(_AGGREGATES | _SCALAR_FUNCTIONS)


def test_wi_m3g_08_g_ben_03_unix_timestamp_with_no_argument_reads_the_clock():
    sql = ("SELECT region, SUM(amount) AS amount FROM t "
           "WHERE d >= from_unixtime(unix_timestamp() - 2592000) GROUP BY region")
    assert shape_findings(sql) == (CLOCK_FUNCTION,)
    assert shape_findings("SELECT region FROM t WHERE unix_timestamp(d) > 0 GROUP BY region") == ()


@pytest.mark.parametrize("name", sorted(VOLATILE_CALLS))
def test_wi_m3g_08_g_ben_03_each_clock_or_random_call_on_the_route_lists_is_a_finding(name):
    finding = shape_findings(f"SELECT region, {name}({VOLATILE_CALLS[name]}) AS x FROM t GROUP BY region")
    assert finding and set(finding) <= {CLOCK_FUNCTION, NONDETERMINISTIC_FUNCTION}, name


def test_wi_m3g_08_g_ben_03_every_name_on_the_route_lists_is_classified():
    """Stable unless listed volatile: a stable name called gives no finding, so the classification above is
    the whole list. A name new to the route's lists that reads the clock fails here, never silently passes."""
    wrong = []
    for name in _route_calls():
        if name in VOLATILE_CALLS and name not in STABLE_ARGS:
            continue
        args = STABLE_ARGS.get(name, "a" if name not in ("CURRENT_TIMEZONE",) else "")
        if shape_findings(f"SELECT {name}({args}) AS x FROM t") != ():
            wrong.append(name)
    assert wrong == []
    assert set(VOLATILE_CALLS) <= set(_route_calls())


def test_wi_m3g_08_g_ben_03_a_call_on_no_list_is_never_read_as_stable():
    """The deterministic set is an allow-list (G-BEN-03): a call that is neither a known stable built-in nor
    a known volatile one (a UDF, a name from a newer runtime) can't be shown stable."""
    assert NONDETERMINISTIC_FUNCTION in shape_findings("SELECT region, my_catalog_fn(amount) AS x FROM t GROUP BY region")
    assert NONDETERMINISTIC_FUNCTION in shape_findings("SELECT region, try_random_new(amount) AS x FROM t GROUP BY region")


MR_BEN_SEED = int(__import__("os").environ.get("G1E_PROPERTY_SEED", "20261112"))
MR_BEN_RUNS = int(__import__("os").environ.get("G1E_PROPERTY_RUNS", "500"))
STABLE_ROUTES = [
    "SELECT region, SUM(amount) AS amount FROM t GROUP BY region",
    "SELECT SUM(amount) AS amount FROM t WHERE d BETWEEN '2026-01-01' AND '2026-03-31'",
    "SELECT date_trunc('MONTH', d) AS month, AVG(amount) AS amount FROM t GROUP BY date_trunc('MONTH', d)",
    "SELECT `region`, MEASURE(`net_revenue`) AS `net_revenue` FROM `m`.`d`.`mv` WHERE `q` IN ('2026-Q2') GROUP BY `region`",
]


def test_wi_m3g_08_mr_ben_02_adding_a_clock_or_random_call_can_only_exclude_a_route():
    """MR-BEN-02: a stable route stays stable; the same route with one volatile call added in its SELECT
    list or its WHERE clause always has a finding. Seeded; a failure names the seed and run."""
    for sql in STABLE_ROUTES:
        assert shape_findings(sql) == (), sql
    for n in range(MR_BEN_RUNS):
        rng = __import__("random").Random(f"{MR_BEN_SEED}:mr_ben_02:{n}")
        base = rng.choice(STABLE_ROUTES)
        name = rng.choice(sorted(VOLATILE_CALLS))
        call = f"{rng.choice([name, name.lower(), f'`{name.lower()}`'])}({VOLATILE_CALLS[name]})"
        if rng.random() < 0.5:
            sql = base.replace(" FROM ", f", {call} AS v FROM ", 1)
        else:
            sql = base.replace(" FROM t", f" FROM t WHERE {call} IS NOT NULL", 1) if " WHERE " not in base \
                else base.replace(" WHERE ", f" WHERE {call} IS NOT NULL AND ", 1)
        assert shape_findings(sql) != (), f"seed {MR_BEN_SEED}, run {n}: {sql}"


# --- the clock read by a literal (slice 1 review A, round 2: standing rule 2, an allow-list) ---------------------
# On dev's warehouse, DATE 'today', DATE 'yesterday', TIMESTAMP 'now', CAST('today' AS DATE) and
# to_date('today') each returned the current date: a string cast to a date reads the clock by its value, whatever
# the form of the cast.

def _where(expr: str) -> str:
    return f"SELECT region, SUM(amount) AS amount FROM t WHERE d >= {expr} GROUP BY region"


@pytest.mark.parametrize("expr", [
    "DATE 'today'", "DATE'yesterday'", "TIMESTAMP 'now' - INTERVAL 1 DAY", "timestamp_ntz 'tomorrow'",
    "TIMESTAMP_LTZ 'epoch'", "CAST('today' AS DATE)", "try_cast('now' AS TIMESTAMP)", "to_date('today')",
    "TO_TIMESTAMP('Now')", "date('  TODAY ')", "'today'", "\"today\"",  # compared with a date column, cast implicitly
    "DATE 'to' 'day'", "DATE 'to' || 'day'", "'yes' 'terday'", "'to' || 'day'", "DATE 't\\oday'",  # one literal
    "DATE '\\ttoday'", "DATE 'now UTC'", "DATE '2026'", "DATE '2026-1-5'",  # trimmed; a zone; not ISO
])
def test_wi_m3g_08_checks_shape_a_literal_that_reads_the_clock_is_a_finding(expr):
    assert CLOCK_FUNCTION in shape_findings(_where(expr)), expr


@pytest.mark.parametrize("expr", [
    "concat('to', 'day')", "CAST(concat_ws('', 'to', 'day') AS DATE)", "lower('TODAY')", "replace('tXday', 'X', 'o')",
    "CAST(upper(trim(' today ')) AS DATE)", "date_add(DATE '2026-01-01', 1)", "`concat`('to', 'day')",
    "to_date('2026-01-01', 'yyyy-MM-dd')", "to_date('20260101')",
])
def test_wi_m3g_08_checks_shape_a_string_built_from_constants_is_never_shown_stable(expr):
    """A call whose brackets hold a string and no column builds a value the engine may read as a special value;
    only one ISO literal converted is allowed."""
    assert NONDETERMINISTIC_FUNCTION in shape_findings(_where(expr)), expr


@pytest.mark.parametrize("sql", [
    "SELECT a FROM t WHERE d >= DATE '2026-01-01' AND ts < TIMESTAMP '2026-01-01 08:00:00'",
    "SELECT a FROM t WHERE ts < TIMESTAMP_NTZ '2026-01-01T08:00:00.5' AND ts > TIMESTAMP '2026-01-01 08:00+05:30'",
    "SELECT a FROM t WHERE d >= CAST('2026-01-01' AS DATE) AND d < to_date('2026-02-01')",
    "SELECT a FROM t WHERE d >= try_cast('2026-01-01' AS TIMESTAMP) AND d < TIMESTAMP('2026-02-01 00:00')",
    "SELECT date_trunc('MONTH', date) AS m, SUM(x) AS s FROM t WHERE day > 3 GROUP BY date_trunc('MONTH', date)",
    "SELECT a FROM t WHERE region IN ('West', 'East') AND d >= d - INTERVAL '7' DAY",
    "SELECT concat(region, '-', city) AS k FROM t",
    "SELECT a FROM t WHERE s = 'Nowell' OR s = 'todays_special' OR s = 'Epochal'",  # a special word starts a longer one
    "SELECT COUNT(*) AS n, COUNT(1) AS m FROM t WHERE flag = TRUE",
    "SELECT IF(x > 0, 'up', 'down') AS dir FROM t",
])
def test_wi_m3g_08_checks_shape_an_iso_literal_and_a_string_over_a_column_stay_stable(sql):
    assert shape_findings(sql) == (), sql


def test_wi_m3g_08_checks_shape_the_column_word_copy_covers_the_routes_sql_words():
    """``_KEYWORDS``, ``_TYPES`` and ``_UNITS`` decide what in a call's brackets isn't a column: together they cover
    every word a writer's statement may hold besides names (route._SQL_WORDS)."""
    from genie_one_eval.generate import route
    from genie_one_eval.generate.ported import benchmark_checks as bc
    assert route._SQL_WORDS <= bc._KEYWORDS | bc._TYPES | bc._UNITS


SPECIAL = ("today", "yesterday", "tomorrow", "now", "epoch")
CLOCK_RUNS = int(__import__("os").environ.get("G1E_PROPERTY_RUNS", "500")) * 4


def _clock_literal(rng, value: str) -> str:
    """``value`` as a string expression Databricks reads as one literal: quoted either way, split into adjacent or
    ||-joined pieces, or with a letter backslash-escaped."""
    q = rng.choice(["'", '"'])
    k = rng.randrange(1, len(value)) if len(value) > 1 else 1
    a, b = value[:k], value[k:]
    if not b:
        return f"{q}{a}{q}"
    form = rng.choice(["one", "adjacent", "joined", "escaped"])
    if form == "adjacent":
        return f"{q}{a}{q} {q}{b}{q}"
    if form == "joined":
        return f"{q}{a}{q} || {q}{b}{q}"
    if form == "escaped":
        return q + value.replace("o", "\\o", 1) + q
    return f"{q}{value}{q}"


def _clock_expr(rng, word: str) -> tuple[str, str]:
    """(an expression whose value reads the clock, the wrapper's name)."""
    w = "".join(c.upper() if rng.random() < 0.5 else c for c in word)
    v = rng.choice(["", " ", "\t", "\n ", "\x01", " \x0b"]) + w + rng.choice(["", " ", " UTC", "\x00"])
    lit = _clock_literal(rng, v)
    typed = rng.choice(["DATE", "TIMESTAMP", "timestamp_ntz", "Timestamp_Ltz"])
    k = rng.randrange(1, len(word))
    wrappers = {
        "typed": f"{typed} {lit}", "cast": f"CAST({lit} AS {typed})", "try_cast": f"try_cast({lit} AS DATE)",
        "to_date": f"to_date({lit})", "to_timestamp": f"TO_TIMESTAMP({lit})", "date": f"date({lit})", "bare": lit,
        "concat": f"concat('{word[:k]}', '{word[k:]}')", "concat_ws": f"concat_ws('', '{word[:k]}', '{word[k:]}')",
        "lower": f"lower({lit})", "nested": f"CAST(upper(trim({lit})) AS DATE)", "date_add": f"date_add({typed} {lit}, 1)",
    }
    name = rng.choice(sorted(wrappers))
    return wrappers[name], name


def test_wi_m3g_08_pr_ben_04_any_special_value_in_any_literal_form_is_a_finding():
    """PR-BEN-04, the offline adversarial check (standing rule 2): any special value, in any case, padded with
    whitespace or control characters, quoted either way, split, joined or escaped, under any cast, conversion or
    string call, placed in a stable route's WHERE clause, gives a finding. Seeded; a failure names the seed and run."""
    for n in range(CLOCK_RUNS):
        rng = __import__("random").Random(f"{MR_BEN_SEED}:pr_ben_04:{n}")
        expr, wrapper = _clock_expr(rng, rng.choice(SPECIAL))
        base = rng.choice(STABLE_ROUTES)
        sql = (base.replace(" FROM t", f" FROM t WHERE d >= {expr}", 1) if " WHERE " not in base
               else base.replace(" WHERE ", f" WHERE d >= {expr} AND ", 1))
        assert shape_findings(sql) != (), f"seed {MR_BEN_SEED}, run {n} ({wrapper}): {sql!r}"


@pytest.mark.parametrize("wrapper", ["DATE {}", "TIMESTAMP {}", "CAST({} AS DATE)", "to_date({})", "date({})", "{}"])
def test_wi_m3g_08_mr_ben_04_the_same_form_with_an_iso_date_is_stable(wrapper):
    """MR-BEN-04, the control: the rules refuse the special value, not the form. Each allowed form over an ISO date
    gives no finding; the same form over 'today' gives one."""
    assert shape_findings(_where(wrapper.format("'2026-01-01'"))) == ()
    assert CLOCK_FUNCTION in shape_findings(_where(wrapper.format("'today'")))
