"""GQ4 (generate quality part 4; benchmark): every set-aside candidate carries a closed class, a qualify re-run's
statement error its condition and SQLSTATE, and the condition is read with its subclass from the message's leading bracket
only; a ratio cross pairs only related facts, by the assets' own metadata (one source table, a declared relationship,
or a shared entity key), never by a shared dimension name alone (the walk's "elevation per seat"). Synthetic names only."""

from __future__ import annotations

from types import SimpleNamespace

from genie_one_eval.contracts.benchmark import Check
from genie_one_eval.contracts.scope import JoinEdge, JoinKey, SemanticSource
from genie_one_eval.generate import plan as P
from genie_one_eval.generate import qualify_checks as QC
from genie_one_eval.generate import route as R
from genie_one_eval.generate.join_evidence import JoinInputs, declared_relationship, evidence, same_source
from genie_one_eval.generate.semantics import metric_view_semantics
from genie_one_eval.generate.table_semantics import as_asset_semantics, entity_key_like, table_semantics
from genie_one_eval.jobs.generate_entry import _excluded_detail
from genie_one_eval.store.sql import SqlError, sql_error_detail

UNRESOLVED = ("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `colx_9` cannot be "
              "resolved. Did you mean one of the following? [`cola`, `colb`]. SQLSTATE: 42703; line 1 pos 7")
DIVIDE = "BadRequest: [DIVIDE_BY_ZERO] Division by zero. SQLSTATE: 22012"


# --- the closed class of a statement error ---------------------------------------------------------------------------

def test_a_subclassed_condition_is_read_whole_with_its_sqlstate():
    assert sql_error_detail(UNRESOLVED) == {"condition": "UNRESOLVED_COLUMN.WITH_SUGGESTION", "sqlstate": "42703"}
    assert "colx_9" not in repr(sql_error_detail(UNRESOLVED))


def test_the_sdk_class_prefix_is_skipped_and_a_data_error_reads_its_class():
    assert sql_error_detail(DIVIDE) == {"condition": "DIVIDE_BY_ZERO", "sqlstate": "22012"}


def test_a_bracket_inside_the_message_is_never_read_as_the_condition():
    detail = sql_error_detail("Statement failed near '[SECRET_VALUE_7]' in the filter. SQLSTATE: 42601")
    assert detail == {"sqlstate": "42601"}


class _Raising:
    def __init__(self, message):
        self.message = message

    def __call__(self, sql, *, run_as):
        raise SqlError(self.message)


def test_a_qualify_re_run_route_error_carries_the_statements_closed_detail_never_its_message():
    check = QC.route_error_check("deterministic", SqlError(UNRESOLVED))
    assert (check.outcome, check.reason) == ("not_run", "route_error")
    assert check.detail == {"error_class": "SqlError", "condition": "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                            "sqlstate": "42703"}
    assert "colx_9" not in repr(check.detail)


def test_a_route_stop_carries_its_statement_detail_into_a_cross_re_route_check():
    stop = R._stop("SqlError", detail=sql_error_detail(DIVIDE))
    assert QC.sql_detail(stop) == {"condition": "DIVIDE_BY_ZERO", "sqlstate": "22012"}
    assert QC.sql_detail(ValueError("x")) == {}


def _q(state, reasons, checks=()):
    return SimpleNamespace(qualification=SimpleNamespace(state=state, reasons=list(reasons), checks=list(checks)))


def test_every_item_qualify_excluded_counts_under_its_first_reason_with_its_statement_detail():
    rerun = Check(check="deterministic", outcome="not_run", reason="route_error",
                  detail={"error_class": "SqlError", "condition": "DIVIDE_BY_ZERO", "sqlstate": "22012"})
    cross = Check(check="deterministic", outcome="fail", reason="route_error",
                  detail={"error_class": "SqlError", "sqlstate": "42703"})
    qualified = [_q("excluded", ["route_error:SqlError"], [rerun]),
                 _q("excluded", ["quality:judged_unrealistic", "round_trip:key_not_reproduced"]),
                 _q("excluded", ["quality:judged_unrealistic"]),
                 _q("excluded", ["degenerate_key:null_group_only"]),
                 _q("excluded", ["deterministic:route_error"], [cross]),
                 _q("qualified", []), _q("ambiguity_test", ["round_trip:key_not_reproduced"])]
    run = SimpleNamespace(plan=SimpleNamespace(cells=[SimpleNamespace(cell_id="c1", target_count=2)]),
                          routes=[SimpleNamespace(cell_id="c1", excluded="route_error:RouteRefused:x",
                                                  excluded_detail={"field": "f1"})],
                          qualified=qualified)
    rows = {(r["reason"], r.get("condition"), r.get("sqlstate")): r["count"] for r in _excluded_detail(run)}
    assert rows == {("route_error:RouteRefused:x", None, None): 2, ("quality:judged_unrealistic", None, None): 2,
                    ("route_error:SqlError", "DIVIDE_BY_ZERO", "22012"): 1,
                    ("degenerate_key:null_group_only", None, None): 1, ("deterministic:route_error", None, "42703"): 1}


# --- a ratio pairs only related facts ----------------------------------------------------------------------------

DEFINITION = {"scope_id": "scope-gq4", "personas": [], "rubric_items": [], "cost_cap": {"asks": None, "model_calls": None}}
PLACES, FLEET = "main.geo.t_places", "main.ops.t_fleet"
PLACE_COLUMNS = [{"name": "place_id", "type": "STRING"}, {"name": "country", "type": "STRING"},
                 {"name": "elevation", "type": "INT"}]
FLEET_COLUMNS = [{"name": "craft_id", "type": "STRING"}, {"name": "country", "type": "STRING"},
                 {"name": "seats", "type": "INT"}]


def _table(ref, columns, use):
    asset = {"ref": ref, "kind": "table", "status": "ok", "certification": {"status": "none"}, "use_30d": use}
    return asset, as_asset_semantics(table_semantics(ref, columns))


def _plan(entries, joins=None):
    resolution = {"scope_version": 1, "error": None, "assets": [a for a, _ in entries]}
    return P.default_plan(DEFINITION, resolution, [s for _, s in entries], created_by="t",
                          created_at="2026-12-09T00:00:00Z", joins=joins).plan


def _ratios(plan):
    return [c for c in plan["cells"] if c["route_type"] == "cross_asset" and c["cross"]["kind"] == "ratio"]


def _fk(child, parent, column):
    return JoinKey(kind="foreign", columns=[column], parent_table=parent, parent_columns=[column],
                   source=SemanticSource(kind="table_columns", id=child))


def test_two_facts_sharing_only_a_dimension_name_make_no_ratio():
    # the walk's "elevation per seat": two tables that both have a country, and nothing else relating them
    entries = [_table(PLACES, PLACE_COLUMNS, 9), _table(FLEET, FLEET_COLUMNS, 5)]
    assert _ratios(_plan(entries)) == []
    assert P.ratio_relation(PLACES, FLEET, {s.asset_ref: s for _, s in entries}, None) is None


def test_a_declared_foreign_key_relates_the_two_facts_and_the_ratio_is_planned():
    fleet = [*FLEET_COLUMNS, {"name": "place_id", "type": "STRING"}]
    entries = [_table(PLACES, PLACE_COLUMNS, 9), _table(FLEET, fleet, 5)]
    joins = JoinInputs(sources={PLACES: PLACES, FLEET: FLEET}, constraints={FLEET: (_fk(FLEET, PLACES, "place_id"),)})
    assert declared_relationship(joins, FLEET, PLACES) and declared_relationship(joins, PLACES, FLEET)
    cells = _ratios(_plan(entries, joins))
    assert len(cells) == 1 and cells[0]["cross"]["shared"] == "country"
    # related on place_id; the join on the shared country is still a name match (its level is read as before)
    assert evidence(joins, cells[0]["asset_ref"], cells[0]["cross"]["second"], "country") == ["name_match"]


def test_an_owners_join_edge_relates_the_two_facts():
    entries = [_table(PLACES, PLACE_COLUMNS, 9), _table(FLEET, FLEET_COLUMNS, 5)]
    edge = JoinEdge(left_table=FLEET, right_table=PLACES, left_columns=["craft_id"], right_columns=["place_id"],
                    source=SemanticSource(kind="genie_snippet", id="space-x/agent-1"))
    joins = JoinInputs(sources={PLACES: PLACES, FLEET: FLEET}, edges=(edge,))
    assert P.ratio_relation(PLACES, FLEET, {s.asset_ref: s for _, s in entries}, joins) == "declared_relationship"


def test_a_shared_entity_key_relates_two_tables_and_a_bare_id_does_not():
    flights = [{"name": "leg_id", "type": "STRING"}, {"name": "country", "type": "STRING"},
               {"name": "revenue", "type": "DECIMAL(18,2)"}]
    bookings = [{"name": "leg_id", "type": "STRING"}, {"name": "country", "type": "STRING"},
                {"name": "passengers", "type": "INT"}]
    entries = [_table("main.ops.t_legs", flights, 9), _table("main.ops.t_bookings", bookings, 5)]
    sem = {s.asset_ref: s for _, s in entries}
    assert P.ratio_relation("main.ops.t_legs", "main.ops.t_bookings", sem, None) == "shared_entity_key"
    assert len(_ratios(_plan(entries))) == 1
    bare = [_table("main.ops.t_a", [{"name": "id", "type": "STRING"}, *PLACE_COLUMNS[1:]], 9),
            _table("main.ops.t_b", [{"name": "id", "type": "STRING"}, *FLEET_COLUMNS[1:]], 5)]
    assert _ratios(_plan(bare)) == []
    assert entity_key_like("carrier_id") and entity_key_like("flight_number")
    assert not entity_key_like("id") and not entity_key_like("code") and not entity_key_like("country")


MV_A = "main.sales.mv_amounts"
MV_B = "main.sales.mv_units"
YAML = """
version: 1.1
source: main.sales.lines
dimensions:
  - name: region
    expr: region
measures:
  - name: {name}
    expr: SUM({col})
"""


def test_two_metric_views_over_one_source_table_are_related_and_unread_sources_relate_nothing():
    a = metric_view_semantics(MV_A, YAML.format(name="net_amount", col="amount"), column_types={"region": "STRING"})
    b = metric_view_semantics(MV_B, YAML.format(name="units", col="qty"), column_types={"region": "STRING"})
    entries = [({"ref": MV_A, "kind": "metric_view", "status": "ok", "certification": {"status": "certified"},
                 "use_30d": 9}, a),
               ({"ref": MV_B, "kind": "metric_view", "status": "ok", "certification": {"status": "certified"},
                 "use_30d": 5}, b)]
    joins = JoinInputs(sources={MV_A: "main.sales.lines", MV_B: "main.sales.lines"})
    assert same_source(joins, MV_A, MV_B)
    assert len(_ratios(_plan(entries, joins))) == 1
    assert _ratios(_plan(entries)) == []  # no source read: nothing relates them
