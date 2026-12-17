"""DB3 follow-up: one reader of a dataset's ``catalog`` and ``schema``. scope._stated (the validated reader) and
dashboard_semantics._dataset_table must read a stated value the same way: a value that isn't a name (blank, dotted,
not a string) is never used to place a table. Each case below is one dataset with an invalid stated value, read by
both places; they must give the same answer.
"""

import json

import pytest
from genie_one_eval.generate import dashboard_semantics as ds_mod
from genie_one_eval.generate import scope as sc

BARE = "SELECT region FROM orders"
INVALID = ["", "   ", "a.b", 5]  # blank, blank with spaces, dotted, not a string


def _pair(key, value):
    """The stated catalog and schema, with ``key`` set to the invalid ``value`` and the other one valid."""
    return {"catalog": value, "schema": "demo"} if key == "catalog" else {"catalog": "main", "schema": value}


def _ds(query=None, asset=None, **stated):
    base = {"name": "d1", "displayName": "Orders", **stated}
    if asset is None:
        return {**base, "queryLines": [query or BARE]}
    return {**base, "asset_name": asset}


@pytest.mark.parametrize("value", INVALID)
@pytest.mark.parametrize("key", ["catalog", "schema"])
def test_db3_stated_1_the_validated_reader_refuses_each_invalid_value(key, value):
    with pytest.raises(OSError):
        sc._stated({key: value}, key)


@pytest.mark.parametrize("value", INVALID)
@pytest.mark.parametrize("key", ["catalog", "schema"])
def test_db3_stated_2_a_query_dataset_with_an_invalid_stated_value_is_unparseable_in_both_places(key, value):
    dataset = _ds(**_pair(key, value))
    # semantics: the dataset's reason; scope: its table list refuses the dashboard, never a guessed table
    assert ds_mod._dataset_table(dataset, {}) == (None, "unparseable_sql")
    with pytest.raises(OSError):
        sc.dashboard_read(json.dumps({"datasets": [dataset]}), "dash-revenue-01")


@pytest.mark.parametrize("value", INVALID)
@pytest.mark.parametrize("key", ["catalog", "schema"])
def test_db3_stated_3_an_asset_dataset_with_an_invalid_stated_value_places_no_table_in_both_places(key, value):
    dataset = _ds(asset="orders", **_pair(key, value))
    assert ds_mod._dataset_table(dataset, {}) == (None, "not_one_table")
    with pytest.raises(OSError):
        sc.dashboard_read(json.dumps({"datasets": [dataset]}), "dash-revenue-01")


def test_db3_stated_4_a_valid_stated_pair_reads_the_same_table_in_both_places():
    dataset = _ds(asset="orders", catalog=" main ", schema="demo")
    assert ds_mod._dataset_table(dataset, {}) == ("main.demo.orders", None)
    assert sc.dashboard_read(json.dumps({"datasets": [dataset]}), "dash-revenue-01").tables == ("main.demo.orders",)
