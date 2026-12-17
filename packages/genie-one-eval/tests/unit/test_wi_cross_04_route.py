"""Cross-asset family 1, the key (decision (a)): one statement, a CTE over the two parts'
``measure_sql`` MEASURE() statements, joined on the shared dimension, the ratio at six decimals and NULL on a zero
denominator. No model writes any of it. Its errors are ``route_error:CrossKeyError`` (a route error, never a plan
refusal). The level is the weakest part's or the join's, capped at Defined. Synthetic data only."""

import re

import pytest
from genie_one_eval.contracts.benchmark import GoldenRoute
from genie_one_eval.contracts.scope import PlanCell
from genie_one_eval.generate import route as R
from genie_one_eval.generate.measure_sql import measure_sql
from genie_one_eval.generate.route import CrossKeyError

from . import crossfixture as fx

ALL_EVIDENCE = ["name_match", "uc_key"]


def _cell(measure="net_revenue", second_measure="order_count", shared="region", filters=(), first=fx.REVENUE,
          second=fx.ORDERS, route_type="cross_asset", cert_first=None):
    cross = None if route_type != "cross_asset" else {"second": second, "second_measure": second_measure,
                                                        "shared": shared}
    return PlanCell.model_validate({
        "cell_id": "c-0123456789abcdef", "asset_ref": first, "shape": "aggregation", "route_type": route_type,
        "measure": measure, "group_by": [shared] if route_type == "cross_asset" else [], "filters": list(filters),
        "time_grain": None, "target_count": 1, "forecast_strength": "defined",
        "forecast_reason": "join_backed", "weight": {"use": 0.5, "centrality": 0.1, "centrality_source": "degree"},
        "seeds": [], **({"cross": cross} if cross else {})})


def _route(cell=None, *, certs=None, evidence=ALL_EVIDENCE, execute=None, semantics=None):
    fake = execute or fx.FakeWarehouse()
    return R.route_cross(cell or _cell(), semantics=semantics or fx.semantics(),
                         certification=certs or fx.certified(), evidence=evidence, execute=fake, run_as="app_sp",
                         as_of=None, timezone=fx.TZ), fake


def test_the_key_is_one_statement_over_the_two_parts_joined_on_the_shared_dimension():
    outcome, fake = _route()
    assert outcome.excluded is None and outcome.key is not None
    assert len(fake.statements) == 1  # the composed statement only: no part is run on its own
    sql = fake.statements[0]
    assert sql.startswith("WITH part_1 AS (") and "), part_2 AS (" in sql
    assert "INNER JOIN part_2" in sql and "ON part_1.`region` = part_2.`region`" in sql
    assert sql.count("MEASURE(") == 2


def test_the_ratio_is_at_six_decimals_and_null_on_a_zero_denominator():
    outcome, fake = _route()
    sql = fake.statements[0]
    assert "ROUND(" in sql and ", 6)" in sql and "NULLIF(" in sql and "DECIMAL(38,6)" in sql
    # a zero denominator gives NULL (the fake's oracle), not a division error or a zero
    rows = fx.FakeWarehouse(tables={fx.REVENUE: [{"region": "North", "product_line": "A", "net_revenue": 100}],
                                    fx.ORDERS: [{"region": "North", "product_line": "A", "order_count": 0}]})
    outcome, _ = _route(execute=rows)
    assert outcome.key.rows_sample == [["North", "100", "0", None]]


def test_the_ratio_is_rounded_to_six_places_half_up():
    tables = {fx.REVENUE: [{"region": "North", "product_line": "A", "net_revenue": 2}],
              fx.ORDERS: [{"region": "North", "product_line": "A", "order_count": 3}]}
    outcome, _ = _route(execute=fx.FakeWarehouse(tables=tables))
    assert outcome.key.rows_sample[0][3] == "0.666667"


def test_the_composed_statement_is_built_from_the_cells_own_names_and_measure_sql():
    outcome, fake = _route()
    part_a = measure_sql(fx.semantics()[fx.REVENUE], "net_revenue", group_by=["region"], filters=[])
    part_b = measure_sql(fx.semantics()[fx.ORDERS], "order_count", group_by=["region"], filters=[])
    assert fake.statements[0].startswith(f"WITH part_1 AS ({part_a}), part_2 AS ({part_b}) ")


def test_the_route_holds_both_views_the_parts_the_shared_dimension_and_the_ratio():
    outcome, _ = _route()
    route = outcome.route
    assert isinstance(route, GoldenRoute) and route.kind == "cross_asset"
    refs = [a.ref for a in route.asset_refs]
    assert refs == [fx.REVENUE, fx.ORDERS] and [a.ref for a in route.accepted_sources] == refs
    assert all(a.kind == "metric_view" for a in route.accepted_sources)
    assert route.group_by == ["region"] and route.filters == [] and route.corroboration is None
    assert route.cross.shared == "region" and route.cross.combination.op == "ratio"
    assert [(p.asset_ref, p.measure) for p in route.cross.parts] == [(fx.REVENUE, "net_revenue"),
                                                                    (fx.ORDERS, "order_count")]


def test_a_uc_key_backed_join_of_certified_views_is_defined_and_the_join_says_so():
    outcome, _ = _route()
    assert outcome.key_strength == "defined"
    assert outcome.route.cross.join.evidence == "uc_key" and outcome.route.cross.join.level == "defined"
    assert [p.level for p in outcome.route.cross.parts] == ["certified", "certified"]


def test_a_name_match_join_is_inferred_and_the_level_is_the_join_not_the_parts():
    outcome, _ = _route(evidence=["name_match"])
    assert outcome.key_strength == "inferred"
    assert outcome.route.cross.join.evidence == "name_match" and outcome.route.cross.join.level == "inferred"


def test_the_level_is_the_weakest_parts_when_a_part_is_unknown():
    outcome, _ = _route(certs={fx.REVENUE: "unknown", fx.ORDERS: "certified"})
    assert outcome.key_strength == "inferred"
    assert [p.level for p in outcome.route.cross.parts] == ["inferred", "certified"]


def test_a_cross_key_is_never_certified_even_over_certified_views_and_a_backed_join():
    outcome, _ = _route()
    assert outcome.key_strength != "certified" and outcome.route.cross.join.level != "certified"


def test_a_fan_out_is_refused_as_a_route_error_and_no_key_is_kept():
    dup = fx.FakeWarehouse(duplicate_shared=True)
    outcome, _ = _route(execute=dup)
    assert outcome.key is None and outcome.route is None
    assert outcome.excluded == "route_error:CrossKeyError:fan_out"  # The class and its closed code, never a value


def test_a_part_that_is_not_a_metric_view_is_a_route_error():
    tables = fx.semantics()
    from genie_one_eval.generate.semantics import AssetSemantics
    not_a_view = AssetSemantics(asset_ref=fx.ORDERS, measures=tables[fx.ORDERS].measures,
                                dimensions=tables[fx.ORDERS].dimensions, time_dimensions=(), kind="table")
    outcome, _ = _route(semantics={**tables, fx.ORDERS: not_a_view})
    assert outcome.excluded == "route_error:CrossKeyError:part_no_writers"


def test_a_shared_dimension_one_view_lacks_is_a_route_error():
    outcome, _ = _route(_cell(shared="product_line_x"))
    assert outcome.excluded == "route_error:CrossKeyError:shared_dimension_missing"


def test_a_shared_dimension_that_is_filtered_is_a_route_error():
    # the plan cell contract refuses a grouped and filtered dimension itself; the route refuses the spec too
    spec = R.CrossSpec(fx.REVENUE, "net_revenue", fx.ORDERS, "order_count", "region",
                       (("region", "eq", ("North",)),))
    with pytest.raises(CrossKeyError) as err:
        R.cross_route(spec, semantics=fx.semantics(), certification=fx.certified(), evidence=ALL_EVIDENCE,
                      execute=fx.FakeWarehouse(), run_as="app_sp", as_of=None, timezone=fx.TZ)
    assert err.value.args[0] == "cell_shape"


def test_an_unknown_part_measure_is_a_route_error_and_no_statement_runs():
    fake = fx.FakeWarehouse()
    outcome, _ = _route(_cell(second_measure="not_a_measure"), execute=fake)
    assert outcome.excluded == "route_error:CrossKeyError:part_sql"
    assert fake.statements == []


def test_the_key_error_class_is_on_the_route_error_allow_list():
    assert (CrossKeyError, "CrossKeyError") in R._OWN_CLASSES


def test_a_route_for_a_cell_that_is_not_cross_asset_is_a_caller_error():
    with pytest.raises(ValueError):
        R.route_cross(_cell(route_type="metric_view"), semantics=fx.semantics(), certification=fx.certified(),
                      evidence=ALL_EVIDENCE, execute=fx.FakeWarehouse(), run_as="app_sp", as_of=None,
                      timezone=fx.TZ)


def test_the_statement_reads_only_the_two_views_and_calls_only_listed_built_ins():
    outcome, fake = _route()
    assert not re.search(r"\b(?:JOIN|UNION)\b.*\bJOIN\b", fake.statements[0])  # one join, the one we write
    assert R.reads_only(fake.statements[0], allowed={fx.REVENUE, fx.ORDERS}, must=fx.REVENUE)
    assert not R.reads_only(fake.statements[0], allowed={fx.REVENUE}, must=fx.REVENUE)
