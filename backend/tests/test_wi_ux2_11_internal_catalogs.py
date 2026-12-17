"""Smoke C1: the picker never lists the workspace's internal catalogs (``__databricks_internal*``).

One predicate, in SQL so LIMIT counts only real catalogs, on every listing that reaches a catalog:
catalogs, a catalog's schemas, and data assets (a search, or a schema's children).
"""

from __future__ import annotations

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import rig  # noqa: F401
from backend.tests.test_wi_m3g_19_reads import system  # noqa: F401 - a fixture

PREDICATE = "NOT startswith({col}, '__databricks_internal')"


def _sql(system, table):  # noqa: F811
    return [sql for sql, _ in system.seen if f"information_schema.{table} " in sql]


def test_the_catalog_list_leaves_out_internal_catalogs(rig, system):  # noqa: F811
    assert rig.get("/scopes/assets").status_code == 200
    (catalogs,) = _sql(system, "catalogs")
    assert PREDICATE.format(col="catalog_name") in catalogs


def test_a_catalogs_schemas_leave_out_internal_catalogs(rig, system):  # noqa: F811
    assert rig.get("/scopes/assets", params={"under": "main"}).status_code == 200
    (schemata,) = _sql(system, "schemata")
    assert PREDICATE.format(col="catalog_name") in schemata


def test_data_assets_leave_out_internal_catalogs(rig, system):  # noqa: F811
    assert rig.get("/scopes/assets", params={"q": "orders"}).status_code == 200
    listing = [s for s in _sql(system, "tables") if "SELECT table_catalog, table_schema, table_name" in s]
    assert listing and all(PREDICATE.format(col="table_catalog") in s for s in listing)


def test_the_predicate_has_one_home():
    assert scopes.not_internal_catalog("catalog_name") == PREDICATE.format(col="catalog_name")
