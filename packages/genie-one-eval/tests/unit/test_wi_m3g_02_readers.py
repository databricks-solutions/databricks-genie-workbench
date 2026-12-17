"""The SDK and warehouse readers (R-01, R-03 to R-06) and the identity split.

The SDK fakes raise the SDK's own exception classes (databricks-python-sdk-notes): PermissionDenied,
NotFound and DatabricksError are what ``w.tables``, ``w.genie`` and ``w.lakeview`` raise.
"""

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import DatabricksError, NotFound, PermissionDenied
from databricks.sdk.service.catalog import TableType

from genie_one_eval.generate import scope as sc
from genie_one_eval.store.sql import SqlError, SqlResult

from . import test_wi_m3g_02_resolve as rs

NOW = datetime(2026, 11, 5, 9, 0, tzinfo=timezone.utc)
TAG_COLUMNS = [{"name": n, "type_text": "STRING"} for n in
               ("catalog_name", "schema_name", "table_name", "tag_name", "tag_value")]


class Executor:
    """A warehouse executor: one answer per statement prefix; records every statement."""

    def __init__(self, *, tags=None, usage=None, incomplete=None, error=None):
        self.tags, self.usage, self.incomplete, self.error = tags, usage, incomplete, error
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append((sql, [p.value for p in params]))
        if self.error is not None:
            raise self.error
        if "table_tags" in sql:
            rows = [[r[c["name"]] for c in TAG_COLUMNS] for r in self.tags or []]
            return SqlResult(TAG_COLUMNS, rows, incomplete=self.incomplete)
        cols = [{"name": "ref", "type_text": "STRING"}, {"name": "queries", "type_text": "BIGINT"}]
        return SqlResult(cols, [list(r) for r in self.usage or []], incomplete=self.incomplete)


def info(full_name, table_type="MANAGED", comment=None):
    return SimpleNamespace(full_name=full_name, table_type=TableType(table_type) if table_type else None,
                           comment=comment)


class Recorder:
    """A WorkspaceClient fake that records every top-level attribute asked for."""

    def __init__(self, **services):
        self._services, self.asked = services, []

    def __getattr__(self, name):
        if name.startswith("_") or name == "asked":
            raise AttributeError(name)
        self.asked.append(name)
        if name not in self._services:
            raise AssertionError(f"client asked for {name}")
        return self._services[name]


def sp_client(meta=rs.FIX["metadata"], *, error=None, dash_error=None):
    def get(full_name):
        if error is not None:
            raise error
        if full_name not in meta:
            raise NotFound(full_name)
        m = meta[full_name]
        return info(full_name, {"table": "MANAGED", "view": "VIEW", "metric_view": "METRIC_VIEW"}[m["kind"]], m["comment"])

    def get_dashboard(dashboard_id):  # scope 1.54: the app SP reads a dashboard's definition
        if dash_error is not None:
            raise dash_error
        return SimpleNamespace(serialized_dashboard=json.dumps(rs.FIX["serialized_dashboard"]))
    return Recorder(tables=SimpleNamespace(get=get, list=lambda **kw: iter(())),
                    schemas=SimpleNamespace(list=lambda **kw: iter(())), lakeview=SimpleNamespace(get=get_dashboard))


def user_client(*, space_error=None):
    """The caller's token: Genie Agents only (scope 1.54). It has no lakeview service, so asking it for one fails."""
    def get_space(space_id, include_serialized_space=None):
        if space_error is not None:
            raise space_error
        assert include_serialized_space is True
        return SimpleNamespace(serialized_space=json.dumps(rs.FIX["serialized_space"]))
    return Recorder(genie=SimpleNamespace(get_space=get_space))


def usage_rows():
    return [[r, str(n)] for r, n in rs.FIX["use_30d"].items()]


def test_wi_m3g_02_identity_split_user_token_only_for_agents_and_the_app_sp_reads_dashboards():
    sp, user = sp_client(), user_client()
    ex = Executor(tags=rs.FIX["table_tags"], usage=usage_rows())
    r = sc.resolve_with_clients(rs.definition(), sp_client=sp, sp_executor=ex, user_client=user, now=NOW)
    assert r.resolution["error"] is None and len(r.resolution["assets"]) == 5
    assert set(user.asked) == {"genie"}  # scope 1.54: the caller's token reads Genie Agents only
    assert "genie" not in sp.asked and set(sp.asked) <= {"tables", "schemas", "lakeview"}
    assert "lakeview" in sp.asked
    assert all("genie" not in s and "lakeview" not in s for s, _ in ex.statements)
    agent = {a["ref"]: a for a in r.resolution["assets"]}["agent-finance-01"]
    assert agent["read_as"] == "user"


def test_wi_m3g_02_tag_reader_refuses_incomplete():
    for gap in ("not stated untruncated", "chunk 1 brought no rows", "counts differ"):
        ex = Executor(tags=rs.FIX["table_tags"], usage=usage_rows(), incomplete=gap)
        reader = sc.SdkAppSpReader(sp_client(), ex)
        with pytest.raises(OSError):
            reader.table_tags()
        r = sc.resolve(rs.definition(), reader, rs.FakeUser(), now=NOW)
        assert {"kind": "domain", "ref": "finance", "reason": "tags_unreadable"} in r.resolution["excluded"]
        assert {a["certification"]["status"] for a in r.resolution["assets"] if a["kind"] != "genie_agent"} == {"unknown"}


@pytest.mark.parametrize("error, kind", [(SqlError("denied", access_denied=True), PermissionError),
                                         (SqlError("boom"), OSError), (TimeoutError("slow"), OSError)])
def test_wi_m3g_02_usage_reader_converts_errors(error, kind):
    with pytest.raises(kind):
        sc.SqlUsageReader(Executor(error=error)).use_30d(["main.demo.orders"])


def test_wi_m3g_02_usage_reader_reads_counts_and_refuses_outside_shape():
    reader = sc.SqlUsageReader(Executor(usage=[["main.demo.orders", "40"]]))
    assert reader.use_30d(["main.demo.orders", "main.demo.customers"]) == {"main.demo.orders": 40}
    for rows in ([["main.demo.other", "1"]], [["main.demo.orders", "1"], ["main.demo.orders", "2"]],
                 [["main.demo.orders", "-1"]], [["main.demo.orders", None]], [["main.demo.orders", "4.5"]]):
        with pytest.raises(OSError):
            sc.SqlUsageReader(Executor(usage=rows)).use_30d(["main.demo.orders"])
    with pytest.raises(OSError):
        sc.SqlUsageReader(Executor(usage=[], incomplete="no manifest")).use_30d(["main.demo.orders"])


@pytest.mark.parametrize("error", [PermissionDenied("no"), NotFound("gone"), DatabricksError("boom"), OSError("net")])
def test_wi_m3g_02_sdk_metadata_errors_fail_closed(error):
    ex = Executor(tags=rs.FIX["table_tags"], usage=usage_rows())
    r = sc.resolve_with_clients(rs.definition(), sp_client=sp_client(error=error), sp_executor=ex,
                                user_client=user_client(), now=NOW)
    data = [a for a in r.resolution["assets"] if a["kind"] != "genie_agent"]
    assert data and {a["status"] for a in data} == {"no_metadata_access"}
    assert all("table_lineage" not in s for s, _ in ex.statements)  # nothing ok, so no use read


@pytest.mark.parametrize("error", [PermissionDenied("no"), NotFound("gone"), DatabricksError("boom")])
def test_wi_m3g_02_sdk_user_errors_fail_closed(error):
    ex = Executor(tags=rs.FIX["table_tags"], usage=usage_rows())
    r = sc.resolve_with_clients(rs.definition(), sp_client=sp_client(dash_error=error), sp_executor=ex,
                                user_client=user_client(space_error=error), now=NOW)
    assert {"kind": "genie_agent", "ref": "agent-finance-01", "reason": "no_metadata_access"} in r.resolution["excluded"]
    assert {"kind": "dashboard", "ref": "dash-revenue-01", "reason": "no_metadata_access"} in r.resolution["excluded"]


def test_wi_m3g_02_sdk_listing_types_and_refusals():
    def tables_list(catalog_name, schema_name):
        if schema_name == "broken":
            raise DatabricksError("page 2")
        yield info(f"{catalog_name}.{schema_name}.t1", "MANAGED", "c")
        yield info(f"{catalog_name}.{schema_name}.mv", "METRIC_VIEW")
    schemas = [SimpleNamespace(name="demo"), SimpleNamespace(name="information_schema")]
    client = Recorder(tables=SimpleNamespace(list=tables_list), schemas=SimpleNamespace(list=lambda catalog_name: iter(schemas)))
    reader = sc.SdkAppSpReader(client, Executor())
    got = reader.list_assets("main", None)
    assert [(m.ref, m.kind) for m in got] == [("main.demo.t1", "table"), ("main.demo.mv", "metric_view")]
    with pytest.raises(DatabricksError):
        reader.list_assets("main", "broken")
    for bad in (info("main.demo.x", None), info("demo.x"), SimpleNamespace(full_name="main.demo.x", table_type="ODD", comment=None)):
        with pytest.raises(OSError):
            sc._meta(bad)


def test_wi_m3g_02_dashboard_query_tables():
    assert sc.query_tables("WITH d AS (SELECT * FROM main.demo.v_daily) SELECT EXTRACT(YEAR FROM day) FROM d") == [
        "main.demo.v_daily"]
    assert sc.query_tables("SELECT * FROM `Main`.demo.T x JOIN main.demo.u ON 1=1") == ["main.demo.t", "main.demo.u"]
    for bad in ("SELECT * FROM orders", "SELECT a AS d, b FROM d", "SELECT * FROM range(10)", "SELECT 'x",
                "SELECT * FROM demo.orders"):
        with pytest.raises(OSError):
            sc.query_tables(bad)
    # P-05: a CTE with a column list, and names a dataset's stated catalog and schema qualify
    assert sc.query_tables("WITH a (x, y) AS (SELECT p, q FROM t), b AS (SELECT * FROM orders) SELECT * FROM a JOIN b",
                           catalog="main", schema="demo") == ["main.demo.t", "main.demo.orders"]
    assert sc.query_tables("SELECT * FROM ops.tickets JOIN `Orders`", catalog="main", schema="demo") == [
        "main.ops.tickets", "main.demo.orders"]
    with pytest.raises(OSError):  # a catalog alone doesn't qualify a one-part name
        sc.query_tables("SELECT * FROM orders", catalog="main")


def tables(sql, **kw):
    """query_tables' answer, or "refused": so a wrong refusal fails an assertion, not with an error."""
    try:
        return sc.query_tables(sql, **kw)
    except OSError:
        return "refused"


def test_wi_m3g_02_dashboard_comma_join_reads_every_relation():
    """Review r1 P1: `FROM a.b.c x, a.b.d y` reads both tables, not only the first."""
    assert tables("SELECT * FROM a.b.c x, a.b.d y") == ["a.b.c", "a.b.d"]
    assert tables("SELECT * FROM a.b.c, a.b.d, a.b.e WHERE 1 = 1") == ["a.b.c", "a.b.d", "a.b.e"]
    assert tables("SELECT * FROM c x, d y", catalog="a", schema="b") == ["a.b.c", "a.b.d"]
    assert tables("SELECT * FROM a.b.c x, d y") == "refused"  # the second, unqualified, can't be accounted for
    doc = {"datasets": [{"name": "d", "displayName": "D", "queryLines": ["SELECT * FROM main.demo.orders o, main.demo.customers c"]}]}
    assert sc.dashboard_read(json.dumps(doc)).tables == ("main.demo.orders", "main.demo.customers")


def test_wi_m3g_02_dashboard_join_chains():
    assert tables("SELECT * FROM a.b.c x JOIN a.b.d y ON x.id = y.id LEFT OUTER JOIN a.b.e z ON y.k = z.k "
                  "CROSS JOIN a.b.f NATURAL LEFT JOIN a.b.g USING (k) FULL JOIN a.b.h ON LEFT(x.n, 2) = 'ab'") == [
        "a.b.c", "a.b.d", "a.b.e", "a.b.f", "a.b.g", "a.b.h"]
    assert tables("SELECT * FROM a.b.c x JOIN a.b.d y ON x.id = y.id, a.b.e z LEFT SEMI JOIN a.b.f w ON 1 = 1") == [
        "a.b.c", "a.b.d", "a.b.e", "a.b.f"]
    for bad in ("SELECT * FROM a.b.c OUTER JOIN a.b.d ON 1=1", "SELECT * FROM a.b.c LEFT RIGHT JOIN a.b.d ON 1=1",
                "SELECT * FROM a.b.c JOIN", "SELECT * FROM a.b.c JOIN a.b.d USING k",
                "SELECT * FROM a.b.c WHERE 1 = 1 JOIN a.b.d ON 1 = 1"):  # the last: a JOIN in no FROM's list
        assert tables(bad) == "refused", bad


def test_wi_m3g_02_dashboard_aliases():
    assert tables("SELECT * FROM a.b.c AS x JOIN a.b.d AS y ON x.i = y.i") == ["a.b.c", "a.b.d"]
    assert tables("SELECT * FROM a.b.c x JOIN `a`.`b`.`d` `y` ON 1 = 1") == ["a.b.c", "a.b.d"]
    assert tables("SELECT * FROM a.b.c AS x (p, q), a.b.d y (r)") == ["a.b.c", "a.b.d"]
    for bad in ("SELECT * FROM a.b.c AS", "SELECT * FROM a.b.c AS JOIN a.b.d", "SELECT * FROM a.b.c x (p q)",
                "SELECT * FROM a.b.c x ()"):
        assert tables(bad) == "refused", bad


def _dashboard_excluded(sql: str) -> bool:
    """Through dashboard_read and resolve: the whole dashboard excluded no_metadata_access, the resolution's error
    null (the reviewer's probe shape)."""
    doc = {"datasets": [{"name": "ok", "queryLines": ["SELECT * FROM main.demo.orders"]}, {"name": "q", "queryLines": [sql]}]}
    r = rs.run(sp=_sp_with(json.dumps(doc)))
    return (r.resolution["error"] is None and "dash-revenue-01" not in str(
        [a["included_because"] for a in r.resolution["assets"]])
            and {"kind": "dashboard", "ref": "dash-revenue-01", "reason": "no_metadata_access"} in r.resolution["excluded"])


def _dashboard_tables(sql: str) -> set[str] | None:
    """Through dashboard_read and resolve: the tables the dashboard brought in, or None when it was excluded."""
    doc = {"datasets": [{"name": "q", "queryLines": [sql]}]}
    r = rs.run(sp=_sp_with(json.dumps(doc)))
    if {"kind": "dashboard", "ref": "dash-revenue-01", "reason": "no_metadata_access"} in r.resolution["excluded"]:
        return None
    return {a["ref"] for a in r.resolution["assets"]
            if {"via": "dashboard", "ref": "dash-revenue-01"} in a["included_because"]}


@pytest.mark.parametrize("name, sql, read", [
    ("table_in_parentheses", "SELECT * FROM (TABLE main.demo.secret) t", {"main.demo.secret"}),
    ("union_all_table", "SELECT * FROM main.demo.orders UNION ALL TABLE main.demo.secret",
     {"main.demo.orders", "main.demo.secret"}),
    ("nested_with_shadowing", "WITH x AS (SELECT * FROM main.demo.orders) "
                              "SELECT * FROM (WITH x AS (SELECT * FROM main.demo.secret) SELECT * FROM x) y",
     {"main.demo.orders", "main.demo.secret"}),
])
def test_wi_m3g_02_review_r2_probes_account_for_every_relation(name, sql, read):
    """reviewer-resolve r2's three probes (each resolved with excluded [] and error null on eb1b73e2, dropping
    main.demo.secret): named regressions. Each now reads every relation, through dashboard_read and resolve."""
    assert set(tables(sql)) == read, name
    assert _dashboard_tables(sql) == read, name


@pytest.mark.parametrize("form, sql, read", [
    ("subquery in FROM", "SELECT * FROM (SELECT * FROM a.b.c) s", ["a.b.c"]),
    ("a parenthesised relation with no alias", "SELECT * FROM a.b.c, (TABLE a.b.d)", ["a.b.c", "a.b.d"]),
    ("subquery in JOIN", "SELECT * FROM a.b.c x JOIN (SELECT k FROM a.b.d) t ON x.k = t.k", ["a.b.c", "a.b.d"]),
    ("IN subquery", "SELECT * FROM a.b.c WHERE k IN (SELECT k FROM a.b.d)", ["a.b.c", "a.b.d"]),
    ("EXISTS subquery", "SELECT * FROM a.b.c WHERE EXISTS (SELECT 1 FROM a.b.d x, a.b.e y)", ["a.b.c", "a.b.d", "a.b.e"]),
    ("scalar subquery", "SELECT (SELECT max(k) FROM a.b.d) AS m FROM a.b.c", ["a.b.d", "a.b.c"]),
    ("subquery in ON", "SELECT * FROM a.b.c x JOIN a.b.d y ON x.k IN (SELECT k FROM a.b.e)", ["a.b.c", "a.b.d", "a.b.e"]),
    ("subquery in a generator", "SELECT * FROM a.b.c LATERAL VIEW explode((SELECT max(x) FROM a.b.d)) t",
     ["a.b.c", "a.b.d"]),
    ("a parenthesised query", "(SELECT * FROM a.b.c)", ["a.b.c"]),
    ("UNION", "SELECT * FROM a.b.c UNION SELECT * FROM a.b.d", ["a.b.c", "a.b.d"]),
    ("UNION ALL of three", "SELECT k FROM a.b.c UNION ALL SELECT k FROM a.b.d UNION ALL SELECT k FROM a.b.e",
     ["a.b.c", "a.b.d", "a.b.e"]),
    ("INTERSECT DISTINCT", "SELECT k FROM a.b.c INTERSECT DISTINCT SELECT k FROM a.b.d", ["a.b.c", "a.b.d"]),
    ("EXCEPT", "SELECT k FROM a.b.c EXCEPT SELECT k FROM a.b.d", ["a.b.c", "a.b.d"]),
    ("MINUS", "SELECT k FROM a.b.c MINUS SELECT k FROM a.b.d", ["a.b.c", "a.b.d"]),
    ("parenthesised operands, ordered", "(SELECT * FROM a.b.c) UNION (SELECT * FROM a.b.d) ORDER BY 1",
     ["a.b.c", "a.b.d"]),
    ("a set operation in a subquery", "SELECT * FROM (SELECT k FROM a.b.c UNION SELECT k FROM a.b.d) u",
     ["a.b.c", "a.b.d"]),
    ("a TABLE statement", "TABLE a.b.c", ["a.b.c"]),
    ("a nested WITH in a CTE body", "WITH x AS (WITH y AS (SELECT * FROM a.b.c) SELECT * FROM y) SELECT * FROM x",
     ["a.b.c"]),
    ("an unused CTE still read", "WITH x AS (SELECT * FROM a.b.c) SELECT * FROM a.b.d", ["a.b.c", "a.b.d"]),
    ("a pure constant select", "SELECT 1 AS k, 'a' AS s, NULL AS n, -2.5 AS f, (3) AS p", []),
    ("a constant select in a union", "SELECT k FROM a.b.c UNION ALL SELECT 0 AS k", ["a.b.c"]),
    # amendment 2: a no-FROM select whose every token is placed reads no table
    ("a no-FROM scalar function", "SELECT current_date() AS d, date_add(current_date(), -7) AS w", []),
    ("a no-FROM parameter", "SELECT :start_date AS s, :region AS r", []),
    ("a no-FROM cast", "SELECT CAST(:start_date AS DATE) AS s, '2026-01-01'::date AS t", []),
    ("allow-listed built-ins, no FROM", "SELECT date_trunc('month', current_timestamp()) AS m, upper(:r) AS u, "
                                        "round(abs(-2.5), 1) AS n, CASE WHEN :p IN (1, 2) THEN coalesce(:a, 0) END AS c",
     []),
    ("listed built-ins beside a FROM", "SELECT upper(k), variant_get(v, '$.x'), uuid() FROM a.b.c", ["a.b.c"]),
    ("a no-FROM name", "SELECT k", []),
    ("a no-FROM select with a clause", "SELECT 1 AS k WHERE 1 = 1", []),
    ("FROM inside a string is not a FROM", "SELECT 'SELECT * FROM a.b.c' AS s", []),
    ("a CTE body with no FROM", "WITH a AS (SELECT :k + 1 AS j) SELECT * FROM a, a.b.c", ["a.b.c"]),
])
def test_wi_m3g_02_recursive_grammar_accepts_each_form(form, sql, read):
    assert tables(sql) == read, form


def test_wi_m3g_02_cte_scope_is_lexical():
    """An inner WITH shadows only inside itself; its names don't leak; every body is read."""
    shadow = "WITH x AS (SELECT * FROM a.b.c) SELECT * FROM (WITH x AS (SELECT * FROM a.b.d) SELECT * FROM x) y, x"
    assert tables(shadow) == ["a.b.c", "a.b.d"]  # the outer x is the outer CTE again after the inner query
    leak = "SELECT * FROM (WITH x AS (SELECT * FROM a.b.c) SELECT * FROM x) s, x"
    assert tables(leak) == "refused"  # outside its query, x is no CTE: an unqualified name, refused
    assert tables(leak, catalog="m", schema="n") == ["a.b.c", "m.n.x"]  # completed as the dataset's own table
    inner_sees_outer = "WITH o AS (SELECT * FROM a.b.c) SELECT * FROM (WITH i AS (SELECT * FROM o) SELECT * FROM i) s"
    assert tables(inner_sees_outer) == ["a.b.c"]
    in_subquery = "WITH o AS (SELECT * FROM a.b.c) SELECT * FROM a.b.d WHERE k IN (SELECT k FROM o)"
    assert tables(in_subquery) == ["a.b.c", "a.b.d"]
    # a forward or self reference refuses even when the dataset's defaults would complete the name to a table
    for sql in ("WITH a AS (SELECT * FROM b), b AS (SELECT * FROM a.b.c) SELECT * FROM a",
                "WITH a AS (SELECT * FROM a) SELECT * FROM a"):
        assert tables(sql, catalog="m", schema="n") == "refused", sql


@pytest.mark.parametrize("form, sql", [
    ("WITH RECURSIVE", "WITH RECURSIVE x AS (SELECT * FROM a.b.c) SELECT * FROM x"),
    ("a CTE used before it's bound", "WITH a AS (SELECT * FROM b), b AS (SELECT * FROM a.b.c) SELECT * FROM a"),
    ("a CTE used in its own body", "WITH a AS (SELECT * FROM a) SELECT * FROM a"),
    ("an inner CTE used before it's bound", "SELECT * FROM (WITH p AS (SELECT * FROM q), q AS (SELECT * FROM a.b.c) "
                                            "SELECT * FROM p) s"),
    ("a CTE named twice", "WITH a AS (SELECT * FROM a.b.c), a AS (SELECT * FROM a.b.d) SELECT * FROM a"),
    ("a name neither three-part nor bound", "WITH a AS (SELECT * FROM a.b.c) SELECT * FROM b"),
    # amendment 2's refusals: a no-FROM select may hold no subquery, no table function and no FROM
    ("a hidden subquery in a no-FROM select", "SELECT coalesce((SELECT max(k) FROM a.b.c), 0) AS m"),
    ("a hidden subquery with no FROM of its own", "SELECT (SELECT 1) AS m"),
    ("a table function in a no-FROM select", "SELECT explode(sequence(1, 3)) AS v"),
    ("a file reader in a no-FROM select", "SELECT read_files('/Volumes/x') AS f"),
    # the ruling past the cap (qa ec939ed6): a no-FROM select calls only unquoted, single-part, allow-listed built-ins
    ("a backquoted explode", "SELECT `explode`(array(1, 2)) AS v"),
    ("a backquoted read_files", "SELECT `read_files`('/Volumes/x') AS f"),
    ("variant_explode", "SELECT variant_explode(parse_json('[1]')) AS v"),
    ("read_state_metadata", "SELECT read_state_metadata('/checkpoints/x') AS m"),
    ("vector_search", "SELECT vector_search(index => 'i', query => 'q') AS r"),
    ("ai_forecast", "SELECT ai_forecast(observed => 1, horizon => '2026-12-01') AS f"),
    ("table_changes", "SELECT table_changes('t', 1) AS c"),
    ("remote_query", "SELECT remote_query('conn', query => 'q') AS r"),
    ("a qualified call in a no-FROM select", "SELECT main.demo.fn() AS x"),
    ("a qualified call in a select list", "SELECT main.demo.fn(k) AS x FROM a.b.c"),
    ("a two-part call in a WHERE clause", "SELECT k FROM a.b.c WHERE demo.fn(k) > 0"),
    ("a backquoted qualified call in ON", "SELECT * FROM a.b.c x JOIN a.b.d y ON `main`.`demo`.`fn`(x.k) = y.k"),
    ("a qualified call in a CTE body", "WITH w AS (SELECT a.b.fn(k) AS j FROM a.b.c) SELECT * FROM w"),
    # A single-part call resolves to a built-in first, else to a schema's UDF: only listed built-ins are placed
    ("IDENTIFIER in a select list", "SELECT IDENTIFIER(:col) FROM a.b.c"),
    ("IDENTIFIER in a WHERE clause", "SELECT k FROM a.b.c WHERE IDENTIFIER('k') = 1"),
    ("a single-part UDF in a select list", "SELECT fn(k) AS j FROM a.b.c"),
    ("a single-part UDF in a WHERE clause", "SELECT k FROM a.b.c WHERE fn(k) > 0"),
    ("a single-part UDF in ON", "SELECT * FROM a.b.c x JOIN a.b.d y ON fn(x.k) = y.k"),
    ("a single-part UDF in a subquery", "SELECT * FROM a.b.c WHERE k IN (SELECT fn(k) FROM a.b.d)"),
    ("a single-part UDF in a CTE body", "WITH w AS (SELECT fn(k) AS j FROM a.b.c) SELECT * FROM w"),
    ("a single-part UDF inside a built-in", "SELECT upper(fn(k)) FROM a.b.c"),
    ("a single-part UDF in a generator", "SELECT * FROM a.b.c LATERAL VIEW explode(fn(x)) t AS v"),
    ("a back-quoted built-in beside a FROM", "SELECT `upper`(k) FROM a.b.c"),
    ("ai_query beside a FROM", "SELECT ai_query('ep', k) FROM a.b.c"),
    ("http_request beside a FROM", "SELECT http_request(conn => 'c', method => 'GET', path => '/x') FROM a.b.c"),
    ("read_files beside a FROM", "SELECT read_files('/Volumes/x') AS f FROM a.b.c"),
    ("a UDF as a LATERAL VIEW generator", "SELECT * FROM a.b.c LATERAL VIEW fn(x) t AS v"),
    ("variant_explode as a LATERAL VIEW generator", "SELECT * FROM a.b.c LATERAL VIEW variant_explode(v) t"),
    ("a non-reserved clause word called", "SELECT qualify(k) FROM a.b.c"),
    ("ROLLUP called outside GROUP BY", "SELECT rollup(k) FROM a.b.c"),
    ("OVER called, not after a call", "SELECT over(k) FROM a.b.c"),
    ("a type's parenthesis not after AS", "SELECT varchar(5) FROM a.b.c"),
    ("SETS called outside GROUPING SETS", "SELECT sets(k) FROM a.b.c"),
    ("a qualified call named like a built-in", "SELECT main.demo.upper(k) FROM a.b.c"),
    # batch 2 review P1-1: a call whose argument is a scalar subquery is still a call
    ("a UDF over a scalar subquery", "SELECT myudf((SELECT 1)) AS x FROM a.b.c"),
    ("a UDF over a subquery in WHERE", "SELECT k FROM a.b.c WHERE myudf((SELECT max(k) FROM a.b.d)) > 0"),
    ("a back-quoted UDF over a subquery", "SELECT `myudf`((SELECT 1)) AS x FROM a.b.c"),
    ("IDENTIFIER over a subquery", "SELECT IDENTIFIER((SELECT 'main.demo.f')) AS x FROM a.b.c"),
    ("ai_query over a subquery", "SELECT ai_query((SELECT 'ep')) AS x FROM a.b.c"),
    ("a UDF over a subquery in a generator", "SELECT * FROM a.b.c LATERAL VIEW explode(myudf((SELECT 1))) v AS e"),
    ("a UDF over a subquery in ON", "SELECT * FROM a.b.c x JOIN a.b.d y ON myudf((SELECT 1)) = x.k"),
    ("a UDF over a subquery in a CTE body", "WITH w AS (SELECT myudf((SELECT 1)) AS j FROM a.b.c) SELECT * FROM w"),
    # Databricks reads a digit-led token as a name where our lexer reads a number
    ("a digit-led call", "SELECT 0exfil(k) FROM a.b.c"),
    ("a qualified digit-led call", "SELECT main.demo.1udf(k) AS x FROM a.b.c"),
    ("a digit-led call with no FROM", "SELECT 1udf(1)"),
    ("a string called", "SELECT 'x'(1) FROM a.b.c"),
    ("a cast to an unlisted type called", "SELECT k::myudf(1) FROM a.b.c"),
    # A keyword is a function name unless the words around it force the keyword
    ("having after an operator", "SELECT k FROM a.b.c WHERE k = having(j)"),
    ("by after an operator", "SELECT k + by(j) AS x FROM a.b.c"),
    ("for outside SUBSTRING", "SELECT k FROM a.b.c WHERE k = for(j)"),
    ("is called", "SELECT k FROM a.b.c WHERE k = is(j)"),
    ("as after an operator", "SELECT k FROM a.b.c WHERE k = as(j)"),
    ("distinct after an operator", "SELECT k FROM a.b.c WHERE k = distinct(j)"),
    ("distinct inside a UDF", "SELECT f(distinct(j)) FROM a.b.c"),
    ("all after an operator", "SELECT k FROM a.b.c WHERE k = all(j)"),
    ("from outside EXTRACT", "SELECT k FROM a.b.c WHERE k = from(j)"),
    ("when after an operator", "SELECT k FROM a.b.c WHERE k = when(j)"),
    ("case called", "SELECT k FROM a.b.c WHERE k = case(j)"),
    ("having after a comma", "SELECT k, having(j) FROM a.b.c"),
    ("having after THEN", "SELECT CASE WHEN k THEN having(j) END FROM a.b.c"),
    ("having after DIV", "SELECT k FROM a.b.c WHERE k DIV having(j) > 0"),
    ("by after REGEXP", "SELECT k FROM a.b.c WHERE k REGEXP by(j)"),
    ("qualify after an operator", "SELECT k FROM a.b.c WHERE k = qualify(j)"),
    # P1-3 re-review: a FROM-taking function's own words don't make every FROM, FOR or DISTINCT inside it a keyword
    ("from as EXTRACT's source", "SELECT EXTRACT(YEAR FROM from(j)) AS y FROM a.b.c"),
    ("from as POSITION's first operand", "SELECT POSITION(from(j) IN k) AS p FROM a.b.c"),
    ("from as TRIM's trim string", "SELECT TRIM(from(j) FROM k) AS p FROM a.b.c"),
    ("from after TRIM's BOTH", "SELECT TRIM(BOTH from(j) FROM k) AS p FROM a.b.c"),
    ("for as SUBSTRING's comma argument", "SELECT substring(k, for(j)) AS p FROM a.b.c"),
    ("for as SUBSTRING's first operand", "SELECT substring(for(j), 1) AS p FROM a.b.c"),
    ("for after SUBSTRING's FOR", "SELECT substring(k FROM 1 FOR for(j)) AS p FROM a.b.c"),
    ("for after OVERLAY's PLACING", "SELECT overlay(k PLACING for(j) FROM 1) AS p FROM a.b.c"),
    ("all after RLIKE", "SELECT k FROM a.b.c WHERE k RLIKE all(j)"),
    ("all after NOT RLIKE", "SELECT k FROM a.b.c WHERE k NOT RLIKE all(j)"),
    ("distinct inside CAST", "SELECT CAST(distinct(j) AS INT) AS x FROM a.b.c"),
    ("distinct inside TRY_CAST", "SELECT TRY_CAST(distinct(j) AS INT) AS x FROM a.b.c"),
    ("all inside CAST", "SELECT CAST(all(j) AS INT) AS x FROM a.b.c"),
    ("distinct inside POSITION", "SELECT POSITION(distinct(j) IN k) AS p FROM a.b.c"),
    ("distinct inside CAST in ON", "SELECT * FROM a.b.c x JOIN a.b.d y ON CAST(distinct(x.k) AS INT) = y.k"),
    ("distinct inside struct", "SELECT struct(distinct(j)) AS s FROM a.b.c"),
    ("distinct inside first", "SELECT first(distinct(j)) AS s FROM a.b.c"),
    ("distinct inside LIKE ANY", "SELECT k FROM a.b.c WHERE k LIKE ANY (distinct(j))"),
    ("where inside the filter function", "SELECT filter(where(j), x -> x > 0) AS f FROM a.b.c"),
    ("when as a simple CASE's value", "SELECT CASE when(j) WHEN 1 THEN 'y' END AS x FROM a.b.c"),
    ("when after ROWS", "SELECT sum(k) OVER (ORDER BY j ROWS when(1) PRECEDING) AS s FROM a.b.c"),
    # P1-3 re-review r2: what follows or fills the parenthesis can rule the keyword out; ON isn't reserved
    ("LIKE all() before ESCAPE", "SELECT k FROM a.b.c WHERE k LIKE all(j) ESCAPE '!'"),
    ("LIKE all() before an operator", "SELECT k FROM a.b.c WHERE k LIKE all(j) || '%'"),
    ("NOT ILIKE all() before a comparison", "SELECT k FROM a.b.c WHERE k NOT ILIKE all(j) = 'x'"),
    ("LIKE all() before a cast", "SELECT k FROM a.b.c WHERE k LIKE all(j)::string"),
    ("LIKE all() before COLLATE", "SELECT k FROM a.b.c WHERE k LIKE all(j) COLLATE utf8_lcase"),
    ("an empty quantifier", "SELECT count(distinct()) FROM a.b.c"),
    ("an empty ALL", "SELECT max(all()) FROM a.b.c"),
    ("a named argument after a quantifier", "SELECT count(distinct(k => j)) FROM a.b.c"),
    ("a named argument after SELECT DISTINCT", "SELECT distinct(k => j) FROM a.b.c"),
    ("a star after a quantifier", "SELECT count(distinct(*)) FROM a.b.c"),
    ("a lambda after a quantifier", "SELECT count(distinct(x -> x)) FROM a.b.c"),
    ("a named argument after a clause word", "SELECT k FROM a.b.c WHERE having(k => j)"),
    ("on called", "SELECT on(k) FROM a.b.c"),
    ("on called in ON", "SELECT * FROM a.b.c x JOIN a.b.d y ON on(x.k) = y.k"),
    ("on called with no FROM", "SELECT on(1)"),
    ("a long-s sum", "SELECT ſum(k) FROM a.b.c"),
    ("a dotless-i min", "SELECT mın(k) FROM a.b.c"),
    ("a long-s call with no FROM", "SELECT ſqrt(4)"),
    ("a non-ASCII generator", "SELECT * FROM a.b.c LATERAL VIEW ëxplode(k) v AS e"),
    ("an empty ROLLUP", "SELECT k FROM a.b.c GROUP BY rollup()"),
    ("a named argument to CUBE", "SELECT k FROM a.b.c GROUP BY cube(k => j)"),
    ("a column named then in a CASE", "SELECT CASE when(k) + then WHEN 1 THEN 2 END FROM a.b.c"),
    # P1-3 re-review r3: a nested quantifier, a field named end, a call's own suffix
    ("a nested quantifier after SELECT", "SELECT distinct(all k) FROM a.b.c"),
    ("a nested quantifier in an aggregate", "SELECT count(distinct(all k)) FROM a.b.c"),
    ("a nested quantifier after LIKE ALL", "SELECT k FROM a.b.c WHERE k NOT ILIKE all(all j) AND x = 1"),
    ("a nested quantifier in ROLLUP", "SELECT k FROM a.b.c GROUP BY rollup(all k)"),
    ("a field named end in a nested CASE", ("SELECT CASE when(k) = CASE WHEN named_struct('end', true).end THEN 2 END "
                                            "WHEN 3 THEN 4 END AS x FROM a.b.c")),
    ("a column named end in a nested CASE", "SELECT CASE when(k) = CASE WHEN end THEN 2 END WHEN 3 THEN 4 END FROM a.b.c"),
    ("a nested CASE in WHEN's condition (fail-closed)",
     "SELECT CASE WHEN (k) = CASE WHEN j THEN 1 END THEN 1 END FROM a.b.c"),
    ("distinct() before OVER", "SELECT distinct(k) OVER (PARTITION BY j) FROM a.b.c"),
    ("distinct() before FILTER", "SELECT distinct(k) FILTER (WHERE j) FROM a.b.c"),
    ("all() before IGNORE NULLS", "SELECT all(k) IGNORE NULLS FROM a.b.c"),
    # A comparison's "<" opens no type's brackets
    ("numeric after a comparison", "SELECT k FROM a.b.c WHERE k < numeric(5)"),
    ("dec after a comparison", "SELECT k FROM a.b.c WHERE k < dec(j)"),
    ("varchar after a comparison", "SELECT k FROM a.b.c WHERE k < varchar(j)"),
    ("numeric after a column named map", "SELECT k FROM a.b.c WHERE map < numeric(5)"),
    ("numeric after a cast's bracket", "SELECT CAST(k AS map) < numeric(5) FROM a.b.c"),
    # A script transform; a grouping word that starts an expression
    ("a script TRANSFORM", "SELECT TRANSFORM(k) USING 'cat' AS (j) FROM a.b.c"),
    ("CUBE in an expression", "SELECT k FROM a.b.c GROUP BY cube(k) + 1"),
    ("ROLLUP in an expression", "SELECT k FROM a.b.c GROUP BY rollup(k) * 2"),
    ("GROUPING SETS in an expression", "SELECT k FROM a.b.c GROUP BY GROUPING SETS ((k)) * 2"),
    ("a function's FROM in a no-FROM select", "SELECT EXTRACT(YEAR FROM current_date()) AS y"),
    ("TRIM's FROM in a no-FROM select", "SELECT trim(BOTH 'x' FROM :s) AS t"),
    ("a FROM position not placed", "SELECT * FROM a.b.c WHERE x = 1 FROM a.b.d"),
    ("a JOIN in no FROM's list", "SELECT * FROM a.b.c WHERE 1 = 1 JOIN a.b.d ON 1 = 1"),
    ("a parenthesised relation that isn't a query", "SELECT * FROM (a.b.c)"),
    ("a parenthesised join", "SELECT * FROM (a.b.c x JOIN a.b.d y ON 1 = 1)"),
    ("a set operation with no right operand", "SELECT * FROM a.b.c UNION"),
    ("a set operation with no left operand", "UNION SELECT * FROM a.b.c"),
    ("VALUES as a query", "VALUES (1), (2)"),
    ("VALUES as a relation", "SELECT * FROM (VALUES (1)) t"),
    ("a table function", "SELECT * FROM range(10)"),
    ("a table function in a subquery", "SELECT * FROM a.b.c WHERE k IN (SELECT k FROM read_files('x'))"),
    ("a TABLE statement with a stray token", "TABLE a.b.c x"),
    ("a token after a parenthesised query", "(SELECT * FROM a.b.c) a.b.d"),
])
def test_wi_m3g_02_closed_grammar_refuses_each_form(form, sql):
    # no stated catalog and schema: with them, a one-part name is completed to a three-part one (P-05)
    assert tables(sql) == "refused", form
    assert _dashboard_excluded(sql), form


@pytest.mark.parametrize("sql", [
    "SELECT NOT distinct FROM a.b.c ORDER BY from DESC",  # NOT over a column named `distinct`
    "SELECT is distinct FROM a.b.c ORDER BY from DESC",  # a column named `is`, aliased `distinct`
    "SELECT NOT distinct from(a.b.c) ORDER BY from DESC",
])
def test_wi_m3g_02_a_column_named_distinct_never_hides_the_clauses_from(sql):
    """Batch 2 re-review r4: DISTINCT FROM is the predicate only after IS [NOT] after an operand. With the
    dashboard's stated catalog and schema, the hidden FROM read `DESC` as the table and never counted a.b.c."""
    assert tables(sql, catalog="main", schema="demo") == "refused"
    assert tables("SELECT NOT distinct FROM a.b.c", catalog="main", schema="demo") == ["a.b.c"]


@pytest.mark.parametrize("sql", [
    "SELECT * FROM o where, a.b.c",  # an alias named after a clause word, then a comma join
    "SELECT * FROM o group, a.b.c",
    "SELECT * FROM o order, a.b.c",
    "SELECT * FROM o sort, a.b.c",
    "SELECT * FROM o cluster, a.b.c",
    "SELECT * FROM o distribute, a.b.c",
    "SELECT * FROM o limit, a.b.c",
    "SELECT * FROM o offset, a.b.c",
    "SELECT * FROM o having, a.b.c",
    "SELECT * FROM o qualify, a.b.c",
    "SELECT * FROM o fetch, a.b.c",
    "SELECT * FROM o window, a.b.c",
    "SELECT * FROM o window w AS (PARTITION BY k), a.b.c",
    "SELECT * FROM o window, a.b.c AS (x, y)",  # re-review r6: `AS` is a.b.c's alias, (x, y) its column list
    "SELECT * FROM o window, secret AS (x, y)",
    "SELECT * FROM o JOIN u window, secret AS (x, y)",
    "SELECT * FROM (SELECT * FROM o) window, secret AS (x, y), other AS (z)",
    "SELECT * FROM o where(x, y), a.b.c",  # an alias with a column list
    "SELECT * FROM o where, a.b.c s WHERE s.k = 1",
    "SELECT * FROM o where CROSS JOIN a.b.c",
    "SELECT * FROM o where LEFT ANTI JOIN a.b.c ON true",
    "SELECT * FROM o where, LATERAL (SELECT * FROM a.b.c)",
    "SELECT * FROM o x JOIN u y USING (k) where, a.b.c",
    "SELECT * FROM o LATERAL VIEW explode(e) v AS f where, a.b.c",
    "WITH x AS (SELECT 1 AS a) SELECT * FROM x limit, a.b.c",
])
def test_wi_m3g_02_a_relation_named_like_a_clause_never_ends_the_relation_list(sql):
    """Batch 2 re-review r5: Databricks reads a clause word right after a relation as its alias when no clause fits
    (`FROM o where, s`), so each clause must have its shape. With the stated catalog and schema, `a.b.c` was never
    counted: the list ended at the alias and the tail read the comma join as an expression list."""
    assert tables(sql, catalog="main", schema="demo") == "refused"


@pytest.mark.parametrize("sql, read", [
    ("SELECT * FROM o x JOIN u y ON y.where, a.b.c", ["main.demo.o", "main.demo.u", "a.b.c"]),
    ("SELECT * FROM o x JOIN u y ON x.k = y.order, a.b.c", ["main.demo.o", "main.demo.u", "a.b.c"]),
    ("SELECT * FROM o x JOIN u y ON CAST(NULL AS STRUCT<where: BOOLEAN>).where IS NULL, a.b.c",
     ["main.demo.o", "main.demo.u", "a.b.c"]),
    ("SELECT * FROM o x JOIN u y ON x.k = where, a.b.c", ["main.demo.o", "main.demo.u", "a.b.c"]),
])
def test_wi_m3g_02_an_on_condition_ends_only_after_an_operand(sql, read):
    """Batch 2 re-review r5: a clause word after ".", "=" or a keyword is a field or a column, so the ON condition
    goes on and the comma join after it is a relation."""
    assert tables(sql, catalog="main", schema="demo") == read


def test_wi_m3g_02_a_column_named_like_a_clause_is_read_as_a_name():
    """Dev dashboards bucket by `window(ts, ...)` and read its `window` struct: after an operator, a keyword or "."
    a clause word is a name, never the start of its clause."""
    assert tables("SELECT window.start, window FROM a.b.c WHERE window.end < now() AND k = 1 "
                  "GROUP BY window, k ORDER BY window.end DESC, k LIMIT 10") == ["a.b.c"]
    assert tables("SELECT * FROM a.b.c x JOIN a.b.c y ON x.window = y.window AND x.order = y.order") == ["a.b.c", "a.b.c"]
    assert tables("SELECT a, sum(b) FROM a.b.c WHERE a IN (1, 2) AND (a, b) IN (SELECT a, b FROM a.b.c) "
                  "GROUP BY a, b HAVING count(*) > 1 QUALIFY row_number() OVER w = 1 "
                  "WINDOW w AS (PARTITION BY a ORDER BY b), v AS (ORDER BY a) ORDER BY a, b LIMIT 10 OFFSET 5") == [
        "a.b.c", "a.b.c"]
    assert tables("SELECT * FROM a.b.c CLUSTER BY a, b") == ["a.b.c"]
    assert tables("SELECT * FROM a.b.c DISTRIBUTE BY a SORT BY b, c") == ["a.b.c"]


def test_wi_m3g_02_closed_grammar_controls():
    """Every accepted form reads its tables (and only its tables)."""
    assert tables("WITH w AS (SELECT * FROM a.b.c), v (k) AS (SELECT k FROM w) SELECT * FROM w, v JOIN a.b.d ON 1=1") == [
        "a.b.c", "a.b.d"]
    assert tables("WITH x AS (SELECT * FROM a.b.c) SELECT * FROM x JOIN a.b.d d ON x.k = d.k "
                  "WHERE EXTRACT(YEAR FROM d.t) = 2026 AND TRIM(BOTH ' ' FROM d.n) = 'a'") == ["a.b.c", "a.b.d"]
    assert tables("SELECT * FROM a.b.c WHERE x IS DISTINCT FROM y AND p IS NOT DISTINCT FROM q",
                  catalog="m", schema="n") == ["a.b.c"]  # a comparison, not a relation
    assert tables("SELECT a IS DISTINCT FROM b AS f FROM a.b.c") == ["a.b.c"]
    assert tables("SELECT region, sum(x) FILTER (WHERE y > 0) OVER (PARTITION BY k ORDER BY t) FROM a.b.c "
                  "GROUP BY ALL HAVING count(*) > 1 ORDER BY 1 LIMIT 10") == ["a.b.c"]
    assert tables("WITH x AS (SELECT * FROM t) SELECT * FROM x, u", catalog="m", schema="n") == ["m.n.t", "m.n.u"]
    assert tables("SELECT * FROM (SELECT * FROM a.b.c") == "refused"


@pytest.mark.parametrize("form, sql", [
    ("window functions, IGNORE NULLS", ("SELECT row_number() OVER (PARTITION BY k ORDER BY t) AS rn, "
                                        "lag(x) IGNORE NULLS OVER (ORDER BY t) AS p FROM a.b.c QUALIFY rn = 1")),
    ("WITHIN GROUP", "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM a.b.c"),
    ("parameterised types", ("SELECT CAST(x AS DECIMAL(18, 2)), CAST(y AS STRUCT<a: VARCHAR(3)>), "
                             "CAST(z AS ARRAY<DECIMAL(9, 1)>), w::DECIMAL(10, 2) FROM a.b.c")),
    ("keywords their neighbours force", ("SELECT count(DISTINCT (k)), EXTRACT(YEAR FROM (t)), "
                                         "substring(s FROM 1 FOR (2)), s LIKE ALL ('a%', 'b%') FROM a.b.c")),
    ("a clause's parenthesis", ("SELECT DISTINCT (k) FROM a.b.c WHERE (k > 1) GROUP BY k HAVING (sum(x) > 1) "
                                "QUALIFY (row_number() OVER (ORDER BY k) = 1) ORDER BY (k)")),
    ("HAVING after GROUP BY ALL", "SELECT k, count(*) FROM a.b.c GROUP BY ALL HAVING (count(*) > 1)"),
    ("CASE's parentheses", "SELECT CASE WHEN (k > 1) THEN (j) ELSE (x) END FROM a.b.c"),
    ("a searched CASE's conditions", "SELECT CASE WHEN (k) IN (1, 2) THEN 1 WHEN (j) THEN 2 END FROM a.b.c"),
    ("FROM-taking functions' own words", ("SELECT TRIM(BOTH 'x' FROM (k)), substring(s, 1, 2), "
                                          "overlay(k PLACING 'x' FROM 1 FOR (2)), sum(ALL k), "
                                          "collect_set(DISTINCT (j)) FROM a.b.c")),
    ("a window frame", "SELECT sum(x) OVER (ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM a.b.c"),
    ("LIKE ALL's list", ("SELECT k LIKE ALL ('x%') AS f FROM a.b.c WHERE k LIKE ALL ('x%', 'y%') AND j = 1 "
                         "OR k NOT ILIKE ALL ('z%')")),
    ("ON's parenthesis and an empty window", "SELECT sum(x.k) OVER () FROM a.b.c x JOIN a.b.c y ON (x.k = y.k)"),
    ("a non-ASCII column", "SELECT Ñame, sum(k) FROM a.b.c GROUP BY Ñame"),
    ("a column named distinct before the clause's FROM", "SELECT NOT distinct FROM a.b.c"),
    ("BETWEEN's parentheses", "SELECT k FROM a.b.c WHERE x BETWEEN (1) AND (2) AND y NOT BETWEEN (3) AND (4)"),
    ("a named window", "SELECT sum(x) OVER w FROM a.b.c WINDOW w AS (PARTITION BY k)"),
    ("FILTER's WHERE", "SELECT count(*) FILTER (WHERE (x > 0)) FROM a.b.c"),
    ("IS DISTINCT FROM's parenthesis", "SELECT k FROM a.b.c WHERE x IS DISTINCT FROM (y) AND z IS NOT DISTINCT FROM (w)"),
    ("types in a type's brackets", ("SELECT CAST(m AS MAP<STRING, VARCHAR(10)>), "
                                    "CAST(s AS ARRAY<STRUCT<a: DECIMAL(3, 1), b: VARCHAR(2)>>), x::ARRAY<DECIMAL(9, 1)> "
                                    "FROM a.b.c")),
    ("subqueries beside a call", "SELECT (SELECT max(j) FROM a.b.c) AS m, k FROM a.b.c WHERE EXISTS (SELECT 1 FROM a.b.c)"),
    ("built-ins a dashboard calls", ("SELECT current_catalog(), typeof(k), monthname(d), array_prepend(a, 1), "
                                     "to_timestamp_ntz(d) FROM a.b.c")),
    ("ROLLUP", "SELECT k, sum(x) FROM a.b.c GROUP BY ROLLUP (k)"),
    ("CUBE", "SELECT k, sum(x) FROM a.b.c GROUP BY CUBE(k)"),
    ("GROUPING SETS", "SELECT k, grouping(k), sum(x) FROM a.b.c GROUP BY GROUPING SETS ((k), ())"),
    ("higher-order functions", ("SELECT transform(arr, x -> upper(x)), filter(arr, x -> x > 0), "
                                "exists(arr, x -> x IS NULL) FROM a.b.c")),
    ("a listed generator", "SELECT * FROM a.b.c LATERAL VIEW json_tuple(j, 'a') t AS a"),
])
def test_wi_m3g_02_f075_a_listed_built_in_or_a_forced_keyword_before_a_parenthesis_is_placed(form, sql):
    """F-075's controls: each context that reads a parenthesis as no call, and the built-ins dashboards call."""
    read = tables(sql)
    assert read != "refused" and set(read) == {"a.b.c"}, form


def test_wi_m3g_02_dashboard_lateral_views_and_write_words():
    """P-05 re-run: generators read no table; a column named like a write word is no reason to refuse."""
    assert tables("SELECT * FROM a.b.c x LATERAL VIEW explode(x.items) t AS item") == ["a.b.c"]
    assert tables("SELECT * FROM a.b.c, a.b.d LATERAL VIEW OUTER posexplode(m) p AS pos, v "
                  "LATERAL VIEW stack(2, 'a', 1, 'b', 2) s AS k, n WHERE 1 = 1") == ["a.b.c", "a.b.d"]
    for bad in ("SELECT * FROM a.b.c LATERAL VIEW explode(x) t AS v, a.b.d y",  # no relation after a lateral view
                "SELECT * FROM a.b.c LATERAL VIEW explode(x) t AS v JOIN a.b.d ON 1=1",
                "SELECT * FROM a.b.c LATERAL VIEW explode(x)", "SELECT * FROM a.b.c LATERAL VIEW t AS v",
                "SELECT * FROM a.b.c LATERAL VIEW explode(x) t AS"):
        assert tables(bad) == "refused", bad
    assert tables("SELECT owner, use, comment FROM a.b.c WHERE owner = 'x'") == ["a.b.c"]
    assert tables("WITH w AS (SELECT owner FROM a.b.c) SELECT * FROM w") == ["a.b.c"]
    assert tables("SELECT delete, update, merge, insert FROM a.b.c") == ["a.b.c"]  # columns, not statements
    for bad in ("WITH x AS (SELECT 1) INSERT INTO a.b.d SELECT * FROM x", "INSERT INTO a.b.d SELECT * FROM a.b.c",
                "MERGE INTO a.b.d USING a.b.c ON 1=1 WHEN MATCHED THEN DELETE", "UPDATE a.b.c SET x = 1",
                "WITH x (k) AS (SELECT 1), y AS (SELECT 2) INSERT INTO a.b.d SELECT * FROM x",
                "WITH RECURSIVE x AS (SELECT 1) UPDATE a.b.c SET k = 1", "WITH x AS SELECT 1 SELECT * FROM a.b.c"):
        assert tables(bad) == "refused", bad


@pytest.mark.parametrize("sql", [
    "SELECT * FROM a.b.c LATERAL VIEW", "SELECT * FROM a.b.c, LATERAL (SELECT 1)",
    "SELECT * FROM a.b.c TABLESAMPLE (10 PERCENT)", "SELECT * FROM a.b.c PIVOT (sum(v) FOR k IN ('a'))",
    "SELECT * FROM VALUES (1), (2) AS t(x)", "SELECT * FROM a.b.c VERSION AS OF 3",
    "SELECT * FROM a.b.c TIMESTAMP AS OF '2026-01-01'", "SELECT * FROM IDENTIFIER(:t)", "SELECT * FROM range(10)",
    "SELECT * FROM :t", "SELECT * FROM 'a.b.c'", "SELECT * FROM a.b.c.d", "DELETE FROM a.b.c",
    "CREATE TABLE a.b.d AS SELECT * FROM a.b.c",  # a target in no FROM: only the SELECT/WITH head rule catches it
    "SELECT * FROM a.b.c; SELECT * FROM a.b.d", "SELECT * FROM a.b.c x y",
])
def test_wi_m3g_02_dashboard_relation_outside_the_grammar_refuses(sql):
    assert tables(sql, catalog="a", schema="b") == "refused"
    doc = {"datasets": [{"name": "ok", "queryLines": ["SELECT * FROM main.demo.orders"]},
                        {"name": "bad", "queryLines": [sql]}]}
    r = rs.run(sp=_sp_with(json.dumps(doc)))
    assert {"kind": "dashboard", "ref": "dash-revenue-01", "reason": "no_metadata_access"} in r.resolution["excluded"]


def _sp_with(dash: str):
    """The app SP's reader, whose dashboard read answers ``dash`` (scope 1.54)."""
    s = rs.FakeSp()
    s.dash = dash
    return s


def test_wi_m3g_02_dashboard_datasets_with_stated_catalog_and_schema():
    doc = {"datasets": [
        {"name": "a", "displayName": "A", "catalog": "main", "schema": "demo", "queryLines": ["SELECT * FROM orders"]},
        {"name": "b", "displayName": "B", "asset_name": "mv_revenue", "catalog": "main", "schema": "demo"}]}
    read = sc.dashboard_read(json.dumps(doc))
    assert read == sc.DashboardRead(("main.demo.orders", "main.demo.mv_revenue"))  # no statements asked: none read
    full = {"asset_name": "Main.Demo.MV_Revenue", "catalog": "main", "schema": "demo"}  # P-05's shape
    assert sc.dashboard_read(json.dumps({"datasets": [full]})).tables == ("main.demo.mv_revenue",)
    for ds in ({**full, "schema": "ops"}, {**full, "catalog": "other"},
               {"asset_name": "demo.mv_revenue", "catalog": "main", "schema": "demo"},{"catalog": "main", "schema": "", "queryLines": ["SELECT * FROM orders"]},
               {"catalog": "main.x", "schema": "demo", "queryLines": ["SELECT * FROM orders"]},
               {"catalog": 7, "schema": "demo", "queryLines": ["SELECT * FROM orders"]},
               {"asset_name": "mv_revenue", "catalog": "main"},
               {"asset_name": None, "catalog": "main", "schema": "demo"}):
        with pytest.raises(OSError):
            sc.dashboard_read(json.dumps({"datasets": [ds]}))
