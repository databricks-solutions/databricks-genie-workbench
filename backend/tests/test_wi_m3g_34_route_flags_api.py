"""'s API mirror (api 1.45, package/benchmark.yaml 1.19): GoldenRoute.flags.

A corroborated route over a deprecated asset is served with flags [deprecated_asset]; a route with none is served
without the key, as every route stored before 1.45 was.
"""

from __future__ import annotations

import pytest

from backend import models
from backend.tests._g1e_fakes import contract, validate_against

ROUTE = {
    "schema_version": 1, "kind": "corroborated_sql", "asset_refs": [{"kind": "table", "ref": "main.demo.orders"}],
    "sql": "SELECT region, sum(amount) FROM main.demo.orders GROUP BY region", "measure": "amount",
    "group_by": ["region"], "filters": [], "time_grain": None, "as_of": None, "timezone": "America/New_York",
    "run_as": "app_sp", "curated": None, "corroboration": {"models": ["a-model", "b-model"], "agreed": True},
    "agent": None, "accepted_sources": [],
}


def test_wi_m3g_34_a_flagged_route_is_served_with_its_flags():
    served = models.GoldenRoute.model_validate({**ROUTE, "flags": ["deprecated_asset"]}).model_dump(mode="json")
    assert served["flags"] == ["deprecated_asset"]
    validate_against(contract("api/openapi.yaml"), "GoldenRoute", served)


@pytest.mark.parametrize("stored", [ROUTE, {**ROUTE, "flags": []}])
def test_wi_m3g_34_a_route_with_no_flags_is_served_as_before(stored):
    served = models.GoldenRoute.model_validate(stored).model_dump(mode="json")
    assert served == ROUTE
    validate_against(contract("api/openapi.yaml"), "GoldenRoute", served)


@pytest.mark.parametrize("flags", [["stale"], ["deprecated_asset", "deprecated_asset"]])
def test_wi_m3g_34_a_flag_off_the_contract_is_refused(flags):
    with pytest.raises(AssertionError, match="flags"):
        validate_against(contract("api/openapi.yaml"), "GoldenRoute", {**ROUTE, "flags": flags})
