"""D3 (scope.yaml 1.30 materialization_tables): resolution never keeps a materialized view's
backing table. A schema or catalog pick lists it, and an explicit or tagged ref names it; none is resolved, and none
is excluded or counted, since the rule leaves it out silently.
"""

from genie_one_eval.generate.scope import AssetMeta

from .test_wi_m3g_02_resolve import FakeSp, by_ref, definition, run

BACKING = "main.demo.__materialization_mat_9f2"


def test_d3_a_schema_pick_leaves_out_the_materialization_table():
    listings = {"main.demo": [AssetMeta("main.demo.orders", "table", None), AssetMeta(BACKING, "table", None)]}
    r = run(definition(domains=[], assets=[{"kind": "schema", "ref": "main.demo"}]), sp=FakeSp(listings=listings))
    assert sorted(by_ref(r)) == ["main.demo.orders"]
    assert r.resolution["excluded"] == [] and r.resolution["error"] is None


def test_d3_an_explicit_materialization_ref_is_listed_excluded_never_dropped():
    # The human's choice on D3's open question: a named system table is reported with system_table.
    r = run(definition(domains=[], assets=[{"kind": "table", "ref": BACKING}]))
    assert by_ref(r) == {}
    assert r.resolution["excluded"] == [{"kind": "table", "ref": BACKING, "reason": "system_table"}]
    assert r.resolution["error"] is None
