"""Golden routes and keys using real route module implementations. On modules from slice 007;
test_wi_m3g_05_doubles provides stubs where real modules are absent. The governed tests record ``measure_sql``
with a spy on whichever function route.py imported (``measure_spy``).
"""

import copy
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from . import test_wi_m3g_05_doubles as doubles  # noqa: F401 -- first: the doubles, where the real modules are absent

from genie_one_eval.contracts import benchmark as bm  # noqa: E402
from genie_one_eval.contracts.rows import rows_hash  # noqa: E402
from genie_one_eval.contracts.scope import PlanCell  # noqa: E402
from genie_one_eval.generate import mv_lint  # noqa: E402
from genie_one_eval.generate import route as rt  # noqa: E402
from genie_one_eval.generate.curated_sql import CuratedSource  # noqa: E402
from genie_one_eval.generate.semantics import AssetSemantics, Field  # noqa: E402
from genie_one_eval.store.sql import SqlError, SqlResult  # noqa: E402

ROOT = Path(__file__).resolve().parents[4]
FIX = json.loads((Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_05" / "route_cells.json").read_text())
NOW = datetime(2026, 11, 5, 12, 0, tzinfo=timezone.utc)
TZ = "America/New_York"
COLS = [{"name": "region", "type_text": "STRING"}, {"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]
ROWS = [["East", "10.50"], ["West", "7.25"]]
ORDERS_SQL = "SELECT region, sum(amount) AS amount FROM main.demo.orders WHERE status BETWEEN 'a' AND 'm' GROUP BY region"
ORDERS_SQL_2 = "SELECT o.region, SUM(o.amount) FROM main.demo.orders AS o WHERE o.status BETWEEN 'a' AND 'm' GROUP BY 1"


def semantics(fix=FIX):
    out = {}
    for ref, s in fix["semantics"].items():
        dims = tuple(Field(n, t) for n, t in s["dimensions"])
        out[ref] = AssetSemantics(ref, tuple(Field(n, t) for n, t in s["measures"]), dims,
                                  tuple(d for d in dims if d.name in s["time_dimensions"]))
    return out


class Executor:
    """Answers map a SQL (or "*") to (columns, rows), an exception, or a SqlResult. Each answer
    goes through key_from_result, as the entry point's executor does."""

    def __init__(self, answers=None):
        self.answers = answers if answers is not None else {"*": (COLS, ROWS)}
        self.calls = []

    def __call__(self, sql, *, run_as):
        self.calls.append((sql, run_as))
        got = self.answers.get(sql, self.answers.get("*"))
        if isinstance(got, BaseException):
            raise got
        result = got if isinstance(got, SqlResult) else SqlResult(copy.deepcopy(got[0]), copy.deepcopy(got[1]))
        return rt.key_from_result(result, executed_at=NOW)


class Writer:
    """A completer with ``model`` (benchmark 1.1 model calls)."""

    def __init__(self, model, answer):
        self.model, self.answer, self.calls = model, answer, []

    def __call__(self, prompt, payload):
        self.calls.append((prompt, copy.deepcopy(payload)))
        if isinstance(self.answer, BaseException):
            raise self.answer
        return self.answer


def writers(a=ORDERS_SQL, b=ORDERS_SQL_2, models=("databricks-claude-sonnet-4-5", "databricks-gpt-5")):
    return [Writer(models[0], a), Writer(models[1], b)]


def cell(name, **change):
    return PlanCell.model_validate({**copy.deepcopy(FIX["cells"][name]), **change})


def curated(**change):
    return CuratedSource(**{**FIX["curated"], **change})


MV_CURATED = "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region"


def on_orders(sql):
    """A curated statement over a metric view moved onto the table cell's own asset. A metric view whose
    certification was read is built by ``measure_sql``, so only a table's curated statement runs."""
    return sql.replace("main.demo.mv_revenue", "main.demo.orders")


def route(name="governed", *, c=None, sem=None, cur=(), ex=None, ws="default", run_as="app_sp", cert=None):
    """``cert`` is the cell's asset's certification.status; by default a metric view's is certified and a table's
    none, by route type, never by the cell's forecast word."""
    ex = ex or Executor()
    ws = writers() if ws == "default" else ws
    c = c or cell(name)
    cert = cert or ("certified" if c.route_type == "metric_view" else "none")
    out = rt.route_cell(c, semantics=sem if sem is not None else semantics(), curated=list(cur),
                        execute=ex, writers=ws, run_as=run_as, as_of=None, timezone=TZ, certification=cert)
    return out, ex, ws


def calls(ws):
    return [w.calls for w in ws or []]


@pytest.fixture
def measure_spy(monkeypatch):
    """Every call route.py makes to the ``measure_sql`` it imported (the semantics lane's real builder, or its
    double where that module is absent), passed through unchanged: (view, measure, group_by, filters, time_grain,
    the SQL it returned)."""
    real = rt.measure_sql
    seen = []

    def spy(semantics, measure, *, group_by=(), filters=(), time_grain=None, time_dimension=None):
        sql = real(semantics, measure, group_by=group_by, filters=filters, time_grain=time_grain,
                   time_dimension=time_dimension)
        seen.append((semantics.asset_ref, measure, tuple(group_by),
                     tuple((f["dimension"], f["op"], tuple(f["values"])) for f in filters), time_grain, sql))
        return sql

    monkeypatch.setattr(rt, "measure_sql", spy)
    return seen


def test_wi_m3g_05_governed_route_no_model_call(measure_spy):
    out, ex, ws = route()
    assert out.excluded is None and out.key_strength == "certified" and out.cell_id == "c-feedfacecafe00a1"
    assert out.route.kind == "metric_view" and out.route.corroboration is None and out.route.curated is None
    # the SQL is measure_sql's, called once for this view, measure, grouping and filters (ops as GoldenRoute's)
    assert [c[:5] for c in measure_spy] == [("main.demo.mv_revenue", "net_revenue", ("region",),
                                             (("fiscal_quarter", "in", ("2026-Q2", "2026-Q3")),), None)]
    assert out.route.sql == measure_spy[0][5]
    assert ex.calls == [(out.route.sql, "app_sp")] and "MEASURE(`net_revenue`)" in out.route.sql
    assert calls(ws) == [[], []]  # no model call on the governed path
    assert out.key.rows_hash == rows_hash(COLS, ROWS) and out.key.row_count == 2
    assert out.route.run_as == "app_sp" and out.route.timezone == TZ
    out_none, _, _ = route(ws=None)  # writers=None: governed still routes
    assert out_none.key_strength == "certified"
    # built only over a view whose certification was read: never by route type alone
    mv = "SELECT region, MEASURE(net_revenue) FROM main.demo.mv_revenue GROUP BY region"
    measure_spy.clear()
    out, _, _ = route(cert="unknown", ws=writers(a=mv, b=mv + " ORDER BY 1"))
    assert out.route.kind == "corroborated_sql" and measure_spy == []


def test_wi_m3g_05_outcome_validates_against_the_contract():
    for name, kw in (("governed", {}), ("trusted", {"cur": [curated()]}),
                     ("table", {}), ("table", {"ws": writers(b="SELECT 1 AS x FROM main.demo.orders")})):
        out, _, _ = route(name, **kw)
        bm.GoldenRoute.model_validate(out.route.model_dump())
        if out.key is not None:
            bm.Key.model_validate(out.key.model_dump())
    with pytest.raises(ValueError):
        rt._outcome("c-feedfacecafe00a1", None, None, "certified", None)  # neither route nor exclusion
    with pytest.raises(ValueError):
        rt._outcome("c-feedfacecafe00a1", route()[0].route, None, "certified", None)  # no key off a draft


def test_wi_m3g_05_trusted_route_curated_as_written(measure_spy):
    """A table's curated statement is the owner's definition, run as written once, with no proof statement beside it
    (test_wi_m3g_34_route holds its levels and the statements that aren't the cell's)."""
    out, ex, ws = route("trusted", cur=[curated()])
    assert out.route.kind == "curated_sql" and out.route.sql == curated().sql
    assert ex.calls == [(curated().sql, "app_sp")] and measure_spy == [] and calls(ws) == [[], []]
    lookup_sql = "SELECT region FROM main.demo.orders GROUP BY region"  # a lookup's too
    out, ex, _ = route(c=cell("trusted", measure=None, shape="lookup"), cur=[curated(sql=lookup_sql)])
    assert out.excluded is None and out.route.kind == "curated_sql" and [s for s, _ in ex.calls] == [lookup_sql]


def test_wi_m3g_05_an_unplaceable_curated_statement_refuses_the_cell():
    """Review r1 P1-3: a curated statement the parser can't place may read the asset, so the cell is refused, never
    routed to model SQL instead."""
    for sql in ("SELECT o.region FROM main.demo.orders o JOIN range(10) r ON true", 42):
        out, ex, ws = route("trusted", cur=[curated(sql=sql)])
        assert out.excluded is not None, sql
        assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == [] and calls(ws) == [[], []], sql


@pytest.mark.parametrize("answer", [
    "SELECT SUM(unlisted_cost) FROM main.demo.orders", "SELECT region, SUM(`unlisted cost`) FROM main.demo.orders",
    "SELECT o.* FROM main.demo.orders o", "SELECT region, secret_udf(amount) FROM main.demo.orders GROUP BY region",
    "SELECT region, SUM(amount) FROM main.demo.orders WHERE region = :r GROUP BY region",
    "SELECT region, SUM(amount) FROM main.demo.orders o WHERE o.margin > 0 GROUP BY region",
    # A defined name is never a column, a star never projects in a call, a call is never
    # accepted for its name being known, and a number token is a literal
    "SELECT ssn AS ssn FROM main.demo.orders",
    "SELECT region, SUM(amount) AS total, MAX(ssn) AS ssn FROM main.demo.orders GROUP BY region",
    "SELECT region, ssn FROM main.demo.orders ssn",
    "WITH ssn AS (SELECT region FROM main.demo.orders) SELECT ssn FROM main.demo.orders",
    "SELECT CONCAT(*) FROM main.demo.orders", "SELECT region, COALESCE(*) FROM main.demo.orders",
    "SELECT ai_query('ep', region) AS ai_query FROM main.demo.orders",
    "SELECT region, 2fa_secret FROM main.demo.orders",
    "SELECT total.region, SUM(amount) AS total FROM main.demo.orders GROUP BY 1",
    "SELECT region, main.demo.round(amount) FROM main.demo.orders",
    "SELECT region, SUM(amount) AS total FROM main.demo.orders GROUP BY region ORDER BY COALESCE(region, total, region)",
    "SELECT orders FROM main.demo.orders", "SELECT region, * FROM main.demo.orders",
    # its re-review: one query block, so a name has one scope; no FROM but the relation's places a name
    "WITH ssn AS (SELECT region FROM main.demo.orders) SELECT TRIM(FROM ssn) FROM main.demo.orders",
    "WITH dob AS (SELECT region FROM main.demo.orders) SELECT EXTRACT(YEAR FROM dob), COUNT(*) FROM main.demo.orders",
    "SELECT COUNT(*) FROM main.demo.orders WHERE region IS DISTINCT FROM ssn",
    "SELECT region FROM main.demo.orders AS abs(region, amount, status, status)",
    "SELECT region FROM main.demo.orders abs(region, amount, status, status)",
    "SELECT region FROM main.demo.orders AS year(region, amount, status, status)",
    "SELECT region FROM main.demo.orders AS decimal(region, amount, status, status)",
    "WITH attrs AS (SELECT region FROM main.demo.orders) SELECT attrs.region FROM main.demo.orders",
    "SELECT o.region FROM main.demo.orders WHERE region IN (SELECT region FROM main.demo.orders o)",
    "SELECT attrs.region FROM main.demo.orders WINDOW region AS (ORDER BY amount), attrs AS (ORDER BY amount)",
    "SELECT orders.region FROM main.demo.orders o", "SELECT region FROM main.demo.orders, main.demo.orders",
    "SELECT CURRENT(region) FROM main.demo.orders", "SELECT UNBOUNDED(region), ROWS(region) FROM main.demo.orders",
    "SELECT region FROM main.demo.orders WHERE PARTITION(region) IS NOT NULL", "SELECT OVER(region) FROM main.demo.orders",
    "SELECT region, 1e5L FROM main.demo.orders", "SELECT region, date FROM main.demo.orders",
    "SELECT region FROM main.demo.orders WHERE varchar IS NOT NULL",
    "SELECT SUM(amount) AS total FROM main.demo.orders HAVING total > 1",
    # its second re-review: what the check reads must be what Databricks runs
    "SELECT region -- note\r, ssn\nFROM main.demo.orders",
    "SELECT region -- note \\\n, '\n, ssn\n-- ' AS x\nFROM main.demo.orders",
    "SELECT /*+ FOO('*/') */ ssn /* ' AS x FROM main.demo.orders -- */ FROM main.demo.orders",
    "SELECT region /* a note */ FROM main.demo.orders", "SELECT region FROM main.demo.orders\r WHERE region = 'x'",
    'SELECT region FROM main.demo.orders WHERE "ssn" IS NOT NULL', "SELECT `ſtatus` FROM main.demo.orders",
    # its third: substitution rewrites the text first, and a number is ASCII digits
    "SELECT region, SUM(amount) AS amount, '${env:DATABRICKS_TOKEN}' AS t FROM main.demo.orders GROUP BY region",
    "SELECT region, １ FROM main.demo.orders",
    # A built-in a dashboard may call (scope.BUILT_IN_CALLS) that a writer's closed list doesn't hold
    "SELECT region, uuid() AS u FROM main.demo.orders",
    "SELECT region, ROW_NUMBER() OVER (ORDER BY amount) AS n FROM main.demo.orders",
])
def test_wi_m3g_05_a_writers_sql_runs_only_over_listed_fields(answer):
    """The executed SQL, not only the prompt, is held to the asset's fields."""
    out, ex, _ = route("table", ws=writers(b=answer))
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == [], answer


@pytest.mark.parametrize("answer", [
    ORDERS_SQL_2, "SELECT `region`, SUM(`amount`) AS total FROM `main`.`demo`.`orders` GROUP BY `region` ORDER BY total",
    "SELECT o.region, ROUND(SUM(o.amount), 2) FROM main.demo.orders o WHERE o.status IN ('a', 'b') GROUP BY o.region",
    "SELECT region, CAST(SUM(amount) AS DECIMAL(18, 2)) FROM main.demo.orders WHERE status IS NOT NULL GROUP BY 1",
    "SELECT region, COUNT(*) FROM main.demo.orders GROUP BY region",
    "SELECT region, SUM(amount) AS total FROM main.demo.orders GROUP BY region ORDER BY total DESC LIMIT 10",
    "SELECT o.region, SUM(o.amount) * 1.5e2 FROM main.demo.orders AS o GROUP BY o.region",
    ("SELECT region, SUM(amount) FILTER (WHERE status IS DISTINCT FROM 'x') FROM main.demo.orders WHERE "
     "CAST(status AS DATE) BETWEEN DATE '2026-01-01' AND CURRENT_DATE AND EXTRACT(YEAR FROM status) > 2020 GROUP BY region"),
    "SELECT orders.region, SUM(amount) FROM main.demo.orders GROUP BY orders.region",
])
def test_wi_m3g_05_a_writers_sql_over_listed_fields_runs(answer):
    out, ex, _ = route("table", ws=writers(b=answer))
    assert out.excluded is None and len(ex.calls) == 2, answer


@pytest.mark.parametrize("names, head", [("true AS `distinct`", "NOT distinct"), ("1 AS `is`", "is distinct")])
def test_wi_m3g_05_a_name_called_distinct_never_hides_a_curated_statements_from(names, head):
    """DISTINCT FROM is the predicate only after IS [NOT] after an operand. A column named `distinct` leaves
    the clause's FROM and the unlisted table it reads in view."""
    sql = ("WITH desc AS (SELECT region, MEASURE(net_revenue) AS m FROM main.demo.mv_revenue GROUP BY region) "
           f"SELECT {names}, 1 AS `from`, {head} FROM main.demo.secret ORDER BY from desc")
    out, ex, _ = route("trusted", cur=[curated(sql=on_orders(sql))])
    assert out.excluded is not None, sql
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == []


@pytest.mark.parametrize("rest", [
    "FROM x where, main.demo.secret",
    "FROM x limit, main.demo.secret",
    "FROM x where, main.demo.secret s WHERE s.region = x.region",
    "FROM x JOIN x y ON y.where, main.demo.secret",
    "FROM x JOIN x y ON CAST(NULL AS STRUCT<where: BOOLEAN>).where IS NULL, main.demo.secret",
    "FROM x window, secret AS (a, b) WHERE b = 'x'",  # re-review r6: `secret` aliased `as`, (a, b) its columns
    "FROM x window, main.demo.secret AS (a, b)",
])
def test_wi_m3g_05_a_name_called_like_a_clause_never_hides_a_curated_statements_relation(rest):
    """An alias or field named after a clause word ends the relation list. A comma join to an unlisted table
    reads as an expression list and the statement runs as the app service principal."""
    sql = ("WITH x AS (SELECT region, MEASURE(net_revenue) AS m FROM main.demo.mv_revenue GROUP BY region) "
           f"SELECT x.region, x.m {rest}")
    out, ex, _ = route("trusted", cur=[curated(sql=on_orders(sql))])
    assert out.excluded is not None, sql
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == []


def test_wi_m3g_05_curated_and_built_sql_call_only_listed_built_ins():
    """A curated statement runs as the app service principal. A call off the closed list (network, model, or secret
    function) refuses the cell before anything runs on curated and built paths."""
    for call in ("http_request(conn => 'c', method => 'GET', path => '/x')", "ai_query('ep', region)",
                 "secret('s', 'k')", "`round`(1)", "main.demo.round(1)", "0exfil(region)", "1cat.s.fn(region)",
                 "CURRENT(region)", "ROWS(region)", "uuid()", "having(region)", "by(region)", "is(region)",
                 "distinct(region)", "all(region)", "myudf((SELECT 1))", "EXTRACT(YEAR FROM from(region))",
                 "TRIM(from(region) FROM region)", "region RLIKE all(region)", "CAST(distinct(region) AS STRING)",
                 "TRY_CAST(distinct(region) AS STRING)", "CAST(all(region) AS STRING)",
                 "region LIKE all(region) ESCAPE '!'", "region LIKE all(region) || '%'", "on(region)",
                 "ſum(region)", "mın(region)", "region LIKE all(all region)", "all(all region)",
                 "count(distinct(all region)) > 0"):
        sql = f"SELECT region, MEASURE(net_revenue) FROM main.demo.mv_revenue WHERE {call} IS NOT NULL GROUP BY region"
        out, ex, _ = route("trusted", cur=[curated(sql=on_orders(sql))])
        assert out.excluded is not None, call
        assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == [], call
    import genie_one_eval.generate.route as module
    real = module.measure_sql
    module.measure_sql = lambda *a, **k: "SELECT MEASURE(net_revenue), ai_query('ep', 'x') FROM main.demo.mv_revenue"
    try:
        out, ex, _ = route()
    finally:
        module.measure_sql = real
    assert out.excluded is not None
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == []
    out, ex, _ = route("trusted", cur=[curated(sql=on_orders(MV_CURATED.replace("region,", "UPPER(region),")))])
    assert not (out.excluded or "").startswith("route_error:RouteRefused") and ex.calls  # a listed built-in runs


def test_wi_m3g_05_a_statement_nested_past_the_parsers_depth_refuses_the_cell():
    """The grammar recurses once per level, so a deep statement refuses, never raises."""
    nest = "region IN (SELECT region FROM main.demo.mv_revenue WHERE "
    deep = "SELECT region, MEASURE(net_revenue) FROM main.demo.mv_revenue WHERE " + nest * 600 + "1 = 1" + ")" * 600
    out, ex, _ = route("trusted", cur=[curated(sql=on_orders(deep))])
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == []
    out, ex, _ = route("table", ws=writers(b=deep.replace("mv_revenue", "orders")))
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == []


def test_wi_m3g_05_corroborated_agree_keys():
    out, ex, ws = route("table")
    assert out.key_strength == "inferred" and out.route.kind == "corroborated_sql"
    assert out.route.corroboration.model_dump() == {"models": ["databricks-claude-sonnet-4-5", "databricks-gpt-5"],
                                                    "agreed": True}
    assert out.route.sql == ORDERS_SQL and [s for s, _ in ex.calls] == [ORDERS_SQL, ORDERS_SQL_2]
    assert out.route.filters[0].model_dump() == {"dimension": "status", "op": "between", "values": ["a", "m"]}
    same = Executor({ORDERS_SQL: (COLS, ROWS), ORDERS_SQL_2: ([{"name": "r", "type_text": "STRING"},
                                                              {"name": "a", "type_text": "DECIMAL(18,4)"}],
                                                             [["West", "7.2500"], ["East", "10.5000"]])})
    assert route("table", ex=same)[0].key_strength == "inferred"  # the row check's normalisation
    assert route("table", ws=writers(a="```sql\n" + ORDERS_SQL + "\n```"))[0].key_strength == "inferred"


def test_wi_m3g_05_corroborated_disagree_is_draft():
    for other in ([["East", "10.50"], ["West", "7.26"]], [["East", "10.50"]]):
        out, _, _ = route("table", ex=Executor({ORDERS_SQL: (COLS, ROWS), ORDERS_SQL_2: (COLS, other)}))
        assert out.key_strength == "draft" and out.key is None and out.excluded is None
        assert out.route.corroboration.agreed is False and out.route.sql == ORDERS_SQL
    for b in ((COLS[:1], [["East"], ["West"]]), (COLS[:1], [])):
        a = (COLS, ROWS if b[1] else [])
        assert route("table", ex=Executor({ORDERS_SQL: a, ORDERS_SQL_2: b}))[0].key_strength == "draft"


def test_wi_m3g_05_writers_of_one_family_or_failing_are_draft():
    for models in (("databricks-claude-sonnet-4-5", "databricks-claude-opus-4-1"),  # one family
                   ("databricks-claude-sonnet-4-5", "my-house-model")):              # one unknown
        out, ex, ws = route("table", ws=writers(models=models))
        assert out.key_strength == "draft" and out.key is None and out.route.corroboration.agreed is False
        assert calls(ws) == [[], []] and ex.calls == []  # no corroboration attempted
    for exc in (RuntimeError("gateway 503 SECRET-TEXT"), TimeoutError("slow SECRET-TEXT")):
        out, ex, _ = route("table", ws=writers(b=exc))
        assert out.key_strength == "draft" and out.key is None and ex.calls == []
        assert "SECRET" not in repr(out)
    for ws in (None, writers()[:1], writers(models=("databricks-gpt-5", "databricks-gpt-5"))):
        ex = Executor()
        try:
            out, _, _ = route("table", ws=ws, ex=ex)
        except Exception as exc:  # noqa: BLE001 -- a crash is the wrong outcome, not a refusal
            out = exc
        assert isinstance(out, rt.RouteOutcome) and out.excluded == "route_error:NoWriters", ws  # lane routes A-05
        assert out.route is None and ex.calls == []


def test_wi_m3g_05_writer_input_holds_no_key_value():
    """Layering: the writers' input is the allow-listed meaning; no key value, row or hash reaches it."""
    secret_rows = [["Atlantis-77", "999.99"]]
    ex = Executor({"*": (COLS, secret_rows)})
    out, _, ws = route("table", ex=ex)
    for w in ws:
        (prompt, payload), = w.calls
        assert prompt is rt.ROUTE_SQL_V5  # The writers are asked route_sql@5 (the aggregate, and the alias of FD-12)
        assert set(payload) == {"kind", "asset", "measures", "dimensions", "time_dimensions", "measure", "group_by",
                                "filters", "time_grain", "aggregate"}  # The aggregate the measure is computed with
        assert payload["kind"] == "table"
        text = json.dumps(payload)
        assert "Atlantis-77" not in text and "999.99" not in text and out.key.rows_hash not in text


def test_wi_m3g_05_executor_error_excluded_with_its_class():
    """Review r1 P0-2: the shared allow-list's most specific class, else other; never collapsed to Exception."""
    from databricks.sdk.errors import (
        DatabricksError,
        PermissionDenied,
        ResourceDoesNotExist,
    )

    class OwnSqlError(SqlError):
        pass

    for error, name in ((SqlError("denied SECRET-TEXT", access_denied=True), "SqlError"),
                        (OwnSqlError("SECRET-TEXT"), "SqlError"),
                        (PermissionDenied("SECRET-TEXT"), "PermissionDenied"), (DatabricksError("SECRET-TEXT"), "DatabricksError"),
                        (ResourceDoesNotExist("SECRET-TEXT"), "ResourceDoesNotExist"),
                        (TimeoutError("SECRET-TEXT"), "TimeoutError"), (KeyError("SECRET-TEXT"), "KeyError"),  # lane M4
                        (RuntimeError("SECRET-TEXT"), "other")):
        for name_, kw in (("governed", {}), ("trusted", {"cur": [curated()]}), ("table", {})):
            out, _, _ = route(name_, ex=Executor({"*": error}), **kw)
            assert out.excluded == f"route_error:{name}" and out.route is None and out.key is None, (name, name_)
            assert "SECRET" not in repr(out)

    class NotAKey:
        def __call__(self, sql, *, run_as):
            return {"rows_hash": "x"}
    assert route(ex=NotAKey())[0].excluded == "route_error:IncompleteResult"


@pytest.mark.parametrize("result", [
    SqlResult(COLS, ROWS, incomplete="chunk 1 brought no rows"), SqlResult(COLS, ROWS, incomplete="not stated untruncated"),
    SqlResult([], ROWS), SqlResult(COLS, [["East"]]), SqlResult([{"name": "region"}], [["East"]]),
])
def test_wi_m3g_05_key_from_result_refuses_incomplete(result):
    with pytest.raises(rt.IncompleteResult):
        rt.key_from_result(result, executed_at=NOW)
    out, _, _ = route(ex=Executor({"*": result}))
    assert out.excluded == "route_error:IncompleteResult" and out.key is None


def test_wi_m3g_05_empty_result_keeps_a_key():
    out, _, _ = route(ex=Executor({"*": (COLS, [])}))
    assert out.key_strength == "certified" and out.key.row_count == 0 and out.key.rows_sample == []
    many = [[f"r{i}", "1.00"] for i in range(250)]
    k = rt.key_from_result(SqlResult(COLS, many), executed_at=NOW)
    assert k.row_count == 250 and len(k.rows_sample) == 200 and k.rows_hash == rows_hash(COLS, many)
    assert k.executed_at == "2026-11-05T12:00:00Z" or str(k.executed_at).startswith("2026-11-05")


@pytest.mark.parametrize("answer", ["Here is the SQL: SELECT 1", "SELECT 1; SELECT 2",
                                    "SELECT * FROM main.demo.orders WHERE x = 'open", "", "   ", None,
                                    "SELECT * FROM main.demo.customers",
                                    "SELECT * FROM main.demo.orders JOIN main.demo.customers ON 1=1",
                                    "DROP TABLE main.demo.orders", "SELECT * FROM orders"])
def test_wi_m3g_05_only_read_only_sql_runs(answer):
    out, ex, _ = route("table", ws=writers(b=answer))
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == [], answer


def test_wi_m3g_05_only_read_only_curated_or_built_sql_runs():
    for sql in ("DELETE FROM main.demo.orders", "SELECT * FROM main.demo.orders; SELECT 2",
                "SELECT * FROM main.demo.orders JOIN main.demo.secret ON 1=1"):
        out, ex, _ = route("trusted", cur=[curated(sql=sql)], ws=None)
        assert (out.excluded or "").startswith(("route_error:RouteRefused:", "route_error:NoWriters")) and ex.calls == [], sql
    import genie_one_eval.generate.route as module
    real = module.measure_sql
    for sql in ("SELECT MEASURE(net_revenue) FROM main.demo.mv_revenue JOIN main.demo.secret ON 1=1",
                "SELECT MEASURE(net_revenue) FROM main.demo.other", "INSERT INTO main.demo.mv_revenue VALUES (1)",
                "SELECT MEASURE(net_revenue) FROM main.demo.mv_revenue VERSION AS OF 1"):  # read-only, unplaceable
        module.measure_sql = lambda *a, sql=sql, **k: sql
        try:
            out, ex, _ = route()
        finally:
            module.measure_sql = real
        assert out.excluded is not None, sql
        assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == [], sql


def test_wi_m3g_05_names_outside_semantics_refused(measure_spy):
    for change in (dict(measure="gross_margin"), dict(group_by=["planet"]),
                   dict(filters=[{"dimension": "planet", "op": "eq", "values": ["x"]}])):
        out, ex, ws = route(c=cell("governed", **change))
        assert out.excluded.startswith("route_error:RouteRefused:"), change
        assert measure_spy == [] and ex.calls == [] and calls(ws) == [[], []]  # refused before the builder
    s = semantics()
    # names are semantics.is_field_name's: a display name passes, a back-quote never does
    for bad, refused in (("re`gion", True), ("Re Gion", False)):
        weird = dict(s, **{"main.demo.mv_revenue": AssetSemantics(
            "main.demo.mv_revenue", (Field("net_revenue", "DECIMAL(18,2)"),), (Field(bad, "STRING"),), ())})
        got = route(c=cell("governed", group_by=[], filters=[]), sem=weird)[0]
        assert ((got.excluded or "").startswith("route_error:RouteRefused:")) is refused and (got.excluded is None) is not refused, bad
    other = dict(s, **{"main.demo.mv_revenue": AssetSemantics("main.demo.mv_other", s["main.demo.mv_revenue"].measures,
                                                                s["main.demo.mv_revenue"].dimensions, ())})
    assert route(sem=other)[0].excluded.startswith("route_error:RouteRefused:")
    # on the corroborated path nothing but the asset check stops it: the writers write over the cell's asset
    o = s["main.demo.orders"]
    mislabelled = dict(s, **{"main.demo.orders": AssetSemantics("main.demo.other", o.measures, o.dimensions, ())})
    out, ex, ws = route("table", sem=mislabelled)
    assert out.excluded.startswith("route_error:RouteRefused:") and ex.calls == [] and calls(ws) == [[], []]
    assert route(sem={})[0].excluded.startswith("route_error:RouteRefused:")
    assert route(c=cell("governed", measure="refuse_me"),
                 sem=dict(s, **{"main.demo.mv_revenue": AssetSemantics(
                     "main.demo.mv_revenue", (*s["main.demo.mv_revenue"].measures, Field("refuse_me", None)),
                     s["main.demo.mv_revenue"].dimensions, ())}))[0].excluded == "route_error:MeasureSqlError"


def test_wi_m3g_05_caller_errors_raise():
    with pytest.raises(ValueError, match="route_type"):
        route(c=cell("governed", route_type="agent_handoff"))


def test_wi_m3g_05_model_families_equal_the_contract():
    doc = load_yaml(ROOT / "contracts" / "package" / "benchmark.yaml")
    assert bm.MODEL_FAMILIES == tuple((f["family"], tuple(f["tokens"])) for f in doc["model_families"])
    assert rt.model_family is bm.model_family  # one family rule: the contract module's (F-084 R4)
    family = bm.model_family
    assert family("databricks-claude-sonnet-4-5") == "anthropic" and family("databricks-gpt-5") == "openai"
    assert family("databricks-dbrx-instruct") == "databricks" and family("my-house-model") is None
    assert family("claude-on-gpt-proxy") == "anthropic"  # the first family in the contract's order
    assert family("gpt4o") is None  # a token must be a whole word
    assert family("gpt-5") == "openai" and family("o3-mini") == "openai" and family(None) is None
    assert family("databricks-meta-llama-3-3-70b-instruct") == "meta"


def test_wi_m3g_05_route_prompt_pinned():
    assert rt.ROUTE_SQL_V2.ref == "route_sql@2"
    assert rt.ROUTE_SQL_V2.sha256 == "6aadcbfd5f6930a734541976eee76ae7f76a6ce2b7a7ef0a48b68cc46d37ff0b"
    # v3: the metric view rules (mv_lint.RULES, the round trip's too), a lookup and the time dimension
    assert rt.ROUTE_SQL_V3.ref == "route_sql@3"
    assert rt.ROUTE_SQL_V3.sha256 == "e9e1c17b8c8b8cc6076c4ff8a9d1cfc693c935a84acdfb5e2dad225e1e325438"
    assert mv_lint.RULES in rt.ROUTE_SQL_V3.text
    # FD-12 (route_sql@4): v3 plus the measure's alias, pinned
    assert rt.ROUTE_SQL_V4.ref == "route_sql@4"
    assert rt.ROUTE_SQL_V4.sha256 == "11e4171d5e48405e82e186ed3162e2dbfbefca9fd477e763c990853ac9baa139"
    assert "alias `<measure>` exactly" in rt.ROUTE_SQL_V4.text and mv_lint.RULES in rt.ROUTE_SQL_V4.text


def test_wi_m3g_05_adr055_a_governed_lookup_is_built_with_no_writer(measure_spy):
    c = cell("governed", measure=None, shape="lookup", group_by=["region"], filters=[])
    out, ex, ws = route(c=c)
    assert out.excluded is None and out.key_strength == "certified" and out.route.kind == "metric_view"
    assert out.route.sql == "SELECT `region` FROM `main`.`demo`.`mv_revenue` GROUP BY `region`"
    assert calls(ws) == [[], []] and [s for s, _ in ex.calls] == [out.route.sql]


@pytest.mark.parametrize("sql,codes", [
    ("SELECT region, net_revenue FROM main.demo.mv_revenue", ("measure_unwrapped",)),
    ("SELECT region, SUM(net_revenue) AS n FROM main.demo.mv_revenue GROUP BY region", ("measure_reaggregated",)),
    ("SELECT region, MEASURE(net_revenue) AS n FROM main.demo.mv_revenue", ("dimension_ungrouped",)),
])
def test_wi_m3g_05_adr055_a_writers_metric_view_misuse_is_never_run(sql, codes):
    """A corroborated metric view cell whose writer breaks a metric view rule: excluded MetricViewMisuse before the
    warehouse sees it. A curated statement over a view whose certification was read is never run: measure_sql
    builds the cell. An owner's statement over it is its proof, so the lint applies
    to it too (benchmark 1.8): flagged, it is MetricViewMisuse and never run."""
    from genie_one_eval.generate.mv_lint import lint

    sem = semantics()["main.demo.mv_revenue"]
    assert lint(sql, asset_ref=sem.asset_ref, measures=[f.name for f in sem.measures],
                dimensions=[f.name for f in sem.dimensions]) == codes
    ex = Executor()
    out, _, _ = route(cert="unknown", ws=writers(sql, sql), ex=ex)
    assert out.excluded == "route_error:MetricViewMisuse" and ex.calls == []
    ex = Executor()
    out, _, _ = route(cur=[curated(sql=sql)], ex=ex)
    assert out.excluded == "route_error:MetricViewMisuse" and out.route is None
    assert sql not in [s for s, _ in ex.calls]
