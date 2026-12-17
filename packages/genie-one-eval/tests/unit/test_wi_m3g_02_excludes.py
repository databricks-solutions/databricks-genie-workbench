"""scope.yaml 1.9: a definition's excludes, on fakes.

The resolver drops each excluded asset it reached, before the asset cap, and lists it excluded_by_user; nothing about
the assets that stay changes. A definition without excludes resolves as before.
"""

import pytest

from genie_one_eval.contracts import scope as contract
from genie_one_eval.contracts.benchmark import ContractError

from . import test_wi_m3g_02_shapes as shapes
from .test_wi_m3g_02_resolve import FakeSp, FakeUser, by_ref, definition, run

ORDERS = {"kind": "table", "ref": "main.demo.orders"}


def _without(resolution, ref):
    return [a for a in resolution["assets"] if a["ref"] != ref]


def test_wi_m3g_02_excludes_a_definition_without_excludes_resolves_as_before():
    before = run()
    assert run(definition(excludes=[])).resolution == before.resolution
    assert run(definition(excludes=[])).curated_sql == before.curated_sql
    assert "excludes" not in definition()


def test_wi_m3g_02_excludes_an_excluded_asset_is_dropped_and_listed_never_silently():
    before, after = run(), run(definition(excludes=[ORDERS]))
    assert shapes.problems(after.resolution, shapes.SCOPE["resolution"]) == []
    contract.Resolution.model_validate(after.resolution)
    assert "main.demo.orders" not in by_ref(after)
    assert after.resolution["excluded"] == [{"kind": "table", "ref": "main.demo.orders", "reason": "excluded_by_user"}]
    # what stays is resolved exactly as before: inclusion, certification, comment, use, status
    assert after.resolution["assets"] == _without(before.resolution, "main.demo.orders")
    assert after.curated_sql == before.curated_sql


def test_wi_m3g_02_excludes_match_the_ref_as_resolved_and_ignore_an_asset_not_reached():
    r = run(definition(excludes=[{"kind": "table", "ref": "`MAIN`.demo.Orders"},
                                 {"kind": "table", "ref": "main.ops.tickets"}]))
    assert r.resolution["excluded"] == [{"kind": "table", "ref": "main.demo.orders", "reason": "excluded_by_user"}]
    assert "main.ops.tickets" not in by_ref(r)


def test_wi_m3g_02_excludes_are_listed_in_ref_order_after_the_entries_that_couldnt_be_expanded():
    d = definition(domains=[*definition()["domains"], {"domain_id": None, "tag_key": "nobody", "name": None}],
                   excludes=[{"kind": "view", "ref": "main.demo.v_daily"}, ORDERS])
    assert run(d).resolution["excluded"] == [
        {"kind": "domain", "ref": "nobody", "reason": "no_visible_tagged_assets"},
        {"kind": "table", "ref": "main.demo.orders", "reason": "excluded_by_user"},
        {"kind": "view", "ref": "main.demo.v_daily", "reason": "excluded_by_user"}]


def test_wi_m3g_02_excludes_are_dropped_before_the_asset_cap():
    over = run(definition(asset_cap=4)).resolution
    assert over["error"] == {"code": "scope_too_large", "count": 5, "cap": 4}
    under = run(definition(asset_cap=4, excludes=[ORDERS])).resolution
    assert under["error"] is None and len(under["assets"]) == 4


def test_wi_m3g_02_excludes_an_excluded_agent_leaves_its_tables_and_its_curated_sql_isnt_counted():
    before = run()
    no_agent = run(definition(assets=[a for a in definition()["assets"] if a["kind"] != "genie_agent"]))
    after = run(definition(excludes=[{"kind": "genie_agent", "ref": "agent-finance-01"}]))
    assert "agent-finance-01" not in by_ref(after) and "main.demo.orders" in by_ref(after)
    assert after.resolution["excluded"] == [
        {"kind": "genie_agent", "ref": "agent-finance-01", "reason": "excluded_by_user"}]
    assert after.curated_sql == no_agent.curated_sql < before.curated_sql


def test_wi_m3g_02_excludes_a_data_ref_that_isnt_catalog_schema_name_is_refused_naming_excludes():
    with pytest.raises(ValueError, match="excludes: table ref 'orders'"):
        run(definition(excludes=[{"kind": "table", "ref": "orders"}]), FakeSp(), FakeUser())


# --- the contract (contracts/scope.py) -----------------------------------------------------------
def _stored(**changes):
    return {**definition(), "schema_version": 1, "scope_id": "demo-finance", "version": 1, "personas": [],
            "owners": [], "rubric_items": [], "user_timezone": None, "cost_cap": {"asks": None, "model_calls": None},
            "created_by": "someone", "created_at": "2026-11-15T06:00:00Z", **changes}


def test_wi_m3g_02_excludes_the_contract_reads_a_definition_saved_before_1_9_as_none():
    doc = _stored()
    doc.pop("excludes", None)
    assert contract.parse_scope_definition(doc).excludes == []
    assert contract.parse_scope_definition(_stored(excludes=[ORDERS])).excludes[0].ref == "main.demo.orders"


@pytest.mark.parametrize("excludes, field", [
    ([ORDERS, ORDERS], "excludes[1]"),
    ([{"kind": "dashboard", "ref": "dash-revenue-01"}], "excludes"),
    ([{"kind": "table", "ref": ""}], "excludes"),
])
def test_wi_m3g_02_excludes_the_contract_refuses_a_repeat_a_kind_never_resolved_and_an_empty_ref(excludes, field):
    with pytest.raises(ContractError) as err:
        contract.parse_scope_definition(_stored(excludes=excludes))
    assert err.value.path.startswith(field)


@pytest.mark.parametrize("entry", [
    {"kind": "table", "ref": "main.demo.orders", "reason": "no_metadata_access"},
    {"kind": "domain", "ref": "finance", "reason": "excluded_by_user"},
    {"kind": "dashboard", "ref": "dash-revenue-01", "reason": "excluded_by_user"},
])
def test_wi_m3g_02_excludes_a_data_kind_is_excluded_by_the_user_only_and_the_user_excludes_resolved_kinds(entry):
    with pytest.raises(Exception, match="isn't excluded"):
        contract.Excluded.model_validate(entry)
    contract.Excluded.model_validate({"kind": "genie_agent", "ref": "a", "reason": "no_metadata_access"})
    contract.Excluded.model_validate({"kind": "genie_agent", "ref": "a", "reason": "excluded_by_user"})
